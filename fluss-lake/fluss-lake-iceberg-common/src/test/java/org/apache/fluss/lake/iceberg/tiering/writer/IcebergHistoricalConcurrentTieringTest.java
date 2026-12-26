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
import org.apache.fluss.lake.iceberg.lookup.PersistentSnapshotPartitionIndex;
import org.apache.fluss.lake.iceberg.lookup.RocksDbSnapshotPartitionIndex;
import org.apache.fluss.lake.iceberg.utils.IcebergCatalogUtils;
import org.apache.fluss.lake.lakestorage.LakeTableLookuper;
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
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

/** Deterministic overlap of a historical point lookup and a late-data Iceberg commit. */
class IcebergHistoricalConcurrentTieringTest {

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
    @ValueSource(strings = {"hash", "rocksdb"})
    void testConcurrentHistoricalTieringDuringColdLookup(String engine) throws Exception {
        append(
                FIRST_PARTITION,
                record(1, FIRST_PARTITION, "old"),
                record(2, FIRST_PARTITION, "delete-me"));
        append(SECOND_PARTITION, record(1, SECOND_PARTITION, "other-business-date"));
        long before = table.currentSnapshot().snapshotId();
        Path directory = warehouse.toPath().resolve("concurrent-" + engine);
        CountDownLatch pinned = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        AtomicBoolean pauseOnce = new AtomicBoolean();
        Runnable guard =
                () -> {
                    if (pauseOnce.compareAndSet(false, true)) {
                        pinned.countDown();
                        try {
                            assertThat(resume.await(30, TimeUnit.SECONDS)).isTrue();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError("Interrupted while awaiting tiering", e);
                        }
                    }
                };
        Configuration config = new Configuration();
        config.set(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.ICEBERG);
        config.set(
                ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_LOOKUP_MODE, LakeLookupMode.SCAN);
        config.set(ConfigOptions.TABLE_KV_FORMAT, KvFormat.COMPACTED);
        config.set(ConfigOptions.TABLE_KV_FORMAT_VERSION, 2);
        TableConfig tableConfig = new TableConfig(config);
        LookupContext beforeContext = lookupContext(FIRST_PARTITION, new ArrayList<>());
        LookupContext afterContext = lookupContext(FIRST_PARTITION, new ArrayList<>());
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (HistoricalPartitionIndex index = index(directory, engine);
                LakeTableLookuper inFlight =
                        new IcebergScanBasedTableLookuper(
                                lakeConfig, TABLE_PATH, tableConfig, index, guard);
                LakeTableLookuper current =
                        new IcebergScanBasedTableLookuper(
                                lakeConfig, TABLE_PATH, tableConfig, index, () -> {})) {
            Future<byte[]> oldLookup =
                    executor.submit(() -> inFlight.lookup(key(1), beforeContext));
            try {
                // The guard is invoked after the lookuper has captured its snapshot, before
                // generation publication. Advance the shared Iceberg table on this thread.
                assertThat(pinned.await(30, TimeUnit.SECONDS)).isTrue();
                try (GenericRecordDeltaWriter writer = writer(HISTORICAL_PARTITION_VALUE)) {
                    writer.delete(record(1, FIRST_PARTITION, "old"));
                    writer.write(record(1, FIRST_PARTITION, "new"));
                    writer.delete(record(2, FIRST_PARTITION, "delete-me"));
                    writer.write(record(3, FIRST_PARTITION, "late-insert"));
                    commit(writer.complete());
                }
                assertThat(table.currentSnapshot().snapshotId()).isNotEqualTo(before);
                // The older generation is still being built; current lookup may use safe
                // point-scan fallback instead of waiting for its shared index lock.
                assertValue(
                        current.lookup(key(1), afterContext),
                        KvFormat.COMPACTED,
                        1,
                        FIRST_PARTITION,
                        "new");
                assertThat(current.lookup(key(2), afterContext)).isNull();
                assertValue(
                        current.lookup(key(3), afterContext),
                        KvFormat.COMPACTED,
                        3,
                        FIRST_PARTITION,
                        "late-insert");
            } finally {
                resume.countDown();
            }
            // S1 was pinned before the independent S2 mutation; do not mix versions mid-call.
            assertValue(
                    oldLookup.get(30, TimeUnit.SECONDS),
                    KvFormat.COMPACTED,
                    1,
                    FIRST_PARTITION,
                    "old");
            // Both lookupers now choose the latest S2. An old index must not be mislabeled S2.
            assertValue(
                    inFlight.lookup(key(1), beforeContext),
                    KvFormat.COMPACTED,
                    1,
                    FIRST_PARTITION,
                    "new");
            assertThat(inFlight.lookup(key(2), beforeContext)).isNull();
            assertValue(
                    inFlight.lookup(key(3), beforeContext),
                    KvFormat.COMPACTED,
                    3,
                    FIRST_PARTITION,
                    "late-insert");
            assertValue(
                    current.lookup(key(1), lookupContext(SECOND_PARTITION, new ArrayList<>())),
                    KvFormat.COMPACTED,
                    1,
                    SECOND_PARTITION,
                    "other-business-date");
            assertThat(index.statistics()).contains("builds=3");
        } finally {
            resume.countDown();
            executor.shutdownNow();
            executor.awaitTermination(30, TimeUnit.SECONDS);
        }
        // Reconcile every live row independently, including the absence of deleted rows.
        List<String> actual = new ArrayList<>();
        try (CloseableIterable<Record> live = IcebergGenerics.read(table).build()) {
            for (Record row : live) {
                actual.add(
                        row.getField("id")
                                + "|"
                                + row.getField("ds")
                                + "|"
                                + row.getField("payload"));
            }
        }
        assertThat(actual)
                .containsExactlyInAnyOrder(
                        "1|" + FIRST_PARTITION + "|new",
                        "3|" + FIRST_PARTITION + "|late-insert",
                        "1|" + SECOND_PARTITION + "|other-business-date");
    }

    private static HistoricalPartitionIndex index(Path path, String engine) {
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
