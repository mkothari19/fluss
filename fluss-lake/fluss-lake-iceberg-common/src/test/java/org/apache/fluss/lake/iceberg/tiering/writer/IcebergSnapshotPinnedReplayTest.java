/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.iceberg.tiering.writer;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.lake.iceberg.lookup.HistoricalPartitionIndex;
import org.apache.fluss.lake.iceberg.lookup.IcebergScanBasedTableLookuper;
import org.apache.fluss.lake.iceberg.lookup.IcebergSnapshotPin;
import org.apache.fluss.lake.iceberg.lookup.PersistentSnapshotPartitionIndex;
import org.apache.fluss.lake.iceberg.lookup.RocksDbSnapshotPartitionIndex;
import org.apache.fluss.lake.iceberg.utils.IcebergCatalogUtils;
import org.apache.fluss.lake.lakestorage.LakeTableLookuper.LookupContext;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LakeLookupMode;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.record.BinaryValue;
import org.apache.fluss.record.TestingSchemaGetter;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.encode.ValueDecoder;
import org.apache.fluss.row.encode.iceberg.IcebergKeyEncoder;
import org.apache.fluss.types.DataTypes;
import org.apache.fluss.types.RowType;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Local replay of two explicit saved Iceberg pins, not a Flink checkpoint integration test. */
class IcebergSnapshotPinnedReplayTest {

    private static final short SCHEMA_ID = 7;
    private static final TablePath TABLE_PATH = TablePath.of("lookup_db", "orders");
    private static final String FIRST_PARTITION = "20261201";
    private static final String SECOND_PARTITION = "20261202";

    private static final Schema ICEBERG_SCHEMA =
            new Schema(
                    Arrays.asList(
                            required(1, "id", Types.IntegerType.get()),
                            required(2, "ds", Types.StringType.get()),
                            optional(3, "payload", Types.StringType.get())),
                    new HashSet<>(Arrays.asList(1, 2)));

    // Deliberately different from the physical Iceberg field order.
    private static final RowType VALUE_TYPE =
            RowType.builder()
                    .field("payload", DataTypes.STRING())
                    .field("ds", DataTypes.STRING())
                    .field("id", DataTypes.INT())
                    .build();

    @TempDir private File warehouse;

    private Configuration lakeConfig;
    private Catalog catalog;
    private Table table;

    @BeforeEach
    void setUp() {
        lakeConfig = new Configuration();
        lakeConfig.setString("warehouse", warehouse.toURI().toString());
        lakeConfig.setString("type", "hadoop");
        lakeConfig.setString("name", "historical_lookup_test");
        catalog = IcebergCatalogUtils.createIcebergCatalog(lakeConfig);
        ((SupportsNamespaces) catalog).createNamespace(Namespace.of(TABLE_PATH.getDatabaseName()));

        Map<String, String> properties = new HashMap<>();
        properties.put(TableProperties.FORMAT_VERSION, "2");
        properties.put(TableProperties.DEFAULT_FILE_FORMAT, "parquet");
        table =
                catalog.createTable(
                        toIceberg(TABLE_PATH),
                        ICEBERG_SCHEMA,
                        PartitionSpec.builderFor(ICEBERG_SCHEMA)
                                .identity("ds")
                                .bucket("id", 1)
                                .build(),
                        properties);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (catalog instanceof AutoCloseable) {
            ((AutoCloseable) catalog).close();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"scan", "hash", "rocksdb"})
    void testTwoRestoredPinsAgainstChangingSharedTable(String engine) throws Exception {
        append(
                FIRST_PARTITION,
                record(1, FIRST_PARTITION, "S1"),
                record(2, FIRST_PARTITION, "will-delete"));
        append(SECOND_PARTITION, record(1, SECOND_PARTITION, "other-date"));
        long first = table.currentSnapshot().snapshotId();
        Path directory = warehouse.toPath().resolve("pin-" + engine);
        Path checkpointA = warehouse.toPath().resolve("checkpoint-A.pin");
        Path checkpointB = warehouse.toPath().resolve("checkpoint-B.pin");
        LookupContext context = lookupContext(FIRST_PARTITION, new ArrayList<>());
        try (HistoricalPartitionIndex index = index(directory, engine);
                IcebergScanBasedTableLookuper lookup = lookuper(index)) {
            IcebergSnapshotPin pinA = lookup.pinSnapshot(first, context);
            Files.write(checkpointA, pinA.serialize());
            assertValue(
                    lookup.lookupAtSnapshot(key(1), context, pinA),
                    KvFormat.COMPACTED,
                    1,
                    FIRST_PARTITION,
                    "S1");
            assertThat(lookup.lookupAtSnapshot(key(3), context, pinA)).isNull();

            try (GenericRecordDeltaWriter writer = writer(HISTORICAL_PARTITION_VALUE)) {
                writer.delete(record(1, FIRST_PARTITION, "S1"));
                writer.write(record(1, FIRST_PARTITION, "S2"));
                writer.delete(record(2, FIRST_PARTITION, "will-delete"));
                writer.write(record(3, FIRST_PARTITION, "late-insert"));
                commit(writer.complete());
            }
            long second = table.currentSnapshot().snapshotId();
            assertThat(second).isNotEqualTo(first);
            IcebergSnapshotPin pinB = lookup.pinSnapshot(second, context);
            Files.write(checkpointB, pinB.serialize());
            assertValue(
                    lookup.lookupAtSnapshot(key(1), context, pinB),
                    KvFormat.COMPACTED,
                    1,
                    FIRST_PARTITION,
                    "S2");
            assertThat(lookup.lookupAtSnapshot(key(2), context, pinB)).isNull();
        }

        // Both consumers have stopped; the shared dataset evolves once more.
        try (GenericRecordDeltaWriter writer = writer(HISTORICAL_PARTITION_VALUE)) {
            writer.delete(record(1, FIRST_PARTITION, "S2"));
            writer.write(record(1, FIRST_PARTITION, "S3"));
            writer.delete(record(3, FIRST_PARTITION, "late-insert"));
            commit(writer.complete());
        }
        IcebergSnapshotPin pinA = IcebergSnapshotPin.deserialize(Files.readAllBytes(checkpointA));
        IcebergSnapshotPin pinB = IcebergSnapshotPin.deserialize(Files.readAllBytes(checkpointB));
        assertThat(pinA.snapshotId()).isEqualTo(first);
        assertThat(pinB.snapshotId()).isNotEqualTo(pinA.snapshotId());
        assertThat(table.currentSnapshot().snapshotId())
                .isNotIn(pinA.snapshotId(), pinB.snapshotId());

        try (HistoricalPartitionIndex index = index(directory, engine);
                IcebergScanBasedTableLookuper jobA = lookuper(index);
                IcebergScanBasedTableLookuper jobB = lookuper(index)) {
            assertValue(
                    jobB.lookupAtSnapshot(key(1), context, pinB),
                    KvFormat.COMPACTED,
                    1,
                    FIRST_PARTITION,
                    "S2");
            assertValue(
                    jobA.lookupAtSnapshot(key(1), context, pinA),
                    KvFormat.COMPACTED,
                    1,
                    FIRST_PARTITION,
                    "S1");
            assertValue(
                    jobA.lookupAtSnapshot(key(2), context, pinA),
                    KvFormat.COMPACTED,
                    2,
                    FIRST_PARTITION,
                    "will-delete");
            assertThat(jobB.lookupAtSnapshot(key(2), context, pinB)).isNull();
            assertThat(jobA.lookupAtSnapshot(key(3), context, pinA)).isNull();
            assertValue(
                    jobB.lookupAtSnapshot(key(3), context, pinB),
                    KvFormat.COMPACTED,
                    3,
                    FIRST_PARTITION,
                    "late-insert");
            if (index != null) {
                assertThat(index.statistics()).contains("builds=0", "fallbacks=0");
            }
            // The existing latest lookup API is unchanged and may select S3.
            assertValue(jobA.lookup(key(1), context), KvFormat.COMPACTED, 1, FIRST_PARTITION, "S3");
            assertThat(jobA.lookup(key(3), context)).isNull();
            // Latest lookup must not mutate the independently held pin.
            assertValue(
                    jobA.lookupAtSnapshot(key(1), context, pinA),
                    KvFormat.COMPACTED,
                    1,
                    FIRST_PARTITION,
                    "S1");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"scan", "hash", "rocksdb"})
    void testExpiredSnapshotFailsEvenWithExistingIndex(String engine) throws Exception {
        append(FIRST_PARTITION, record(1, FIRST_PARTITION, "old"));
        long first = table.currentSnapshot().snapshotId();
        Path directory = warehouse.toPath().resolve("expired-" + engine);
        LookupContext context = lookupContext(FIRST_PARTITION, new ArrayList<>());
        try (HistoricalPartitionIndex index = index(directory, engine);
                IcebergScanBasedTableLookuper lookup = lookuper(index)) {
            IcebergSnapshotPin pin = lookup.pinSnapshot(first, context);
            assertValue(
                    lookup.lookupAtSnapshot(key(1), context, pin),
                    KvFormat.COMPACTED,
                    1,
                    FIRST_PARTITION,
                    "old");
            append(FIRST_PARTITION, record(2, FIRST_PARTITION, "latest-only"));
            table.expireSnapshots().expireSnapshotId(first).commit();
            table.refresh();
            assertThat(table.snapshot(first)).isNull();
            assertThatThrownBy(() -> lookup.lookupAtSnapshot(key(1), context, pin))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("snapshot is unavailable");
            assertThatThrownBy(() -> lookup.lookupAtSnapshot(key(99), context, pin))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("snapshot is unavailable");
            assertValue(
                    lookup.lookup(key(2), context),
                    KvFormat.COMPACTED,
                    2,
                    FIRST_PARTITION,
                    "latest-only");
        }
    }

    @Test
    void testRejectSchemaEvolutionAndCorruptedToken() throws Exception {
        append(FIRST_PARTITION, record(1, FIRST_PARTITION, "old"));
        LookupContext context = lookupContext(FIRST_PARTITION, new ArrayList<>());
        try (IcebergScanBasedTableLookuper lookup = lookuper(null)) {
            IcebergSnapshotPin pin =
                    lookup.pinSnapshot(table.currentSnapshot().snapshotId(), context);
            // Unsupported token versions must never silently become latest-state lookups.
            byte[] corrupted = pin.serialize();
            corrupted[3] = 99;
            assertThatThrownBy(() -> IcebergSnapshotPin.deserialize(corrupted))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Unsupported");
            table.updateSchema().addColumn("extra", Types.StringType.get()).commit();
            table.refresh();
            assertThatThrownBy(() -> lookup.lookupAtSnapshot(key(1), context, pin))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("schema or partition spec changed");
        }
    }

    @Test
    void testRejectRecreatedTable() throws Exception {
        append(FIRST_PARTITION, record(1, FIRST_PARTITION, "old"));
        LookupContext context = lookupContext(FIRST_PARTITION, new ArrayList<>());
        try (IcebergScanBasedTableLookuper lookup = lookuper(null)) {
            IcebergSnapshotPin pin =
                    lookup.pinSnapshot(table.currentSnapshot().snapshotId(), context);
            assertThat(catalog.dropTable(toIceberg(TABLE_PATH), true)).isTrue();
            Map<String, String> props = new HashMap<>();
            props.put(TableProperties.FORMAT_VERSION, "2");
            props.put(TableProperties.DEFAULT_FILE_FORMAT, "parquet");
            table =
                    catalog.createTable(
                            toIceberg(TABLE_PATH),
                            ICEBERG_SCHEMA,
                            PartitionSpec.builderFor(ICEBERG_SCHEMA)
                                    .identity("ds")
                                    .bucket("id", 1)
                                    .build(),
                            props);
            append(FIRST_PARTITION, record(1, FIRST_PARTITION, "recreated"));
            assertThatThrownBy(() -> lookup.lookupAtSnapshot(key(1), context, pin))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("table identity changed");
            assertValue(
                    lookup.lookup(key(1), context),
                    KvFormat.COMPACTED,
                    1,
                    FIRST_PARTITION,
                    "recreated");
        }
    }

    private IcebergScanBasedTableLookuper lookuper(HistoricalPartitionIndex index) {
        Configuration config = new Configuration();
        config.set(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.ICEBERG);
        config.set(
                ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_LOOKUP_MODE, LakeLookupMode.SCAN);
        config.set(ConfigOptions.TABLE_KV_FORMAT, KvFormat.COMPACTED);
        config.set(ConfigOptions.TABLE_KV_FORMAT_VERSION, 2);
        return new IcebergScanBasedTableLookuper(
                lakeConfig, TABLE_PATH, new TableConfig(config), index, () -> {});
    }

    private static HistoricalPartitionIndex index(Path path, String engine) {
        if ("scan".equals(engine)) {
            return null;
        }
        return "rocksdb".equals(engine)
                ? new RocksDbSnapshotPartitionIndex(
                        path, 64L * 1024 * 1024, Duration.ofHours(1), 8L * 1024 * 1024, 10)
                : new PersistentSnapshotPartitionIndex(
                        path, 64L * 1024 * 1024, Duration.ofHours(1));
    }

    private static LookupContext lookupContext(String partition, List<Boolean> fileDownloads) {
        return new LookupContext(
                ResolvedPartitionSpec.fromPartitionValue("ds", partition),
                0,
                SCHEMA_ID,
                VALUE_TYPE,
                (elapsed, downloaded) -> fileDownloads.add(downloaded));
    }

    private static byte[] key(int id) {
        return new IcebergKeyEncoder(VALUE_TYPE, Collections.singletonList("id"))
                .encodeKey(GenericRow.of(null, null, id));
    }

    private static void assertValue(
            byte[] bytes, KvFormat format, int id, String partition, String payload) {
        assertThat(bytes).isNotNull();
        BinaryValue value =
                new ValueDecoder(new TestingSchemaGetter(SCHEMA_ID, VALUE_TYPE), format)
                        .decodeValue(bytes);
        assertThat(value.schemaId).isEqualTo(SCHEMA_ID);
        assertThat(value.row.getInt(2)).isEqualTo(id);
        assertThat(value.row.getString(1).toString()).isEqualTo(partition);
        assertThat(value.row.getString(0).toString()).isEqualTo(payload);
    }

    private static Record record(int id, String partition, String payload) {
        GenericRecord record = GenericRecord.create(ICEBERG_SCHEMA);
        record.set(0, id);
        record.set(1, partition);
        record.set(2, payload);
        return record;
    }

    private GenericRecordDeltaWriter writer(String partition) {
        table.refresh();
        return (GenericRecordDeltaWriter) TaskWriterFactory.createTaskWriter(table, partition, 0);
    }

    private void append(String partition, Record... records) throws Exception {
        try (GenericRecordDeltaWriter writer = writer(partition)) {
            for (Record record : records) {
                writer.write(record);
            }
            commit(writer.complete());
        }
    }

    private void commit(WriteResult result) {
        RowDelta delta = table.newRowDelta();
        for (DataFile dataFile : result.dataFiles()) {
            delta.addRows(dataFile);
        }
        for (DeleteFile deleteFile : result.deleteFiles()) {
            delta.addDeletes(deleteFile);
        }
        delta.commit();
        table.refresh();
    }
}
