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
import org.apache.fluss.exception.KvStorageException;
import org.apache.fluss.lake.iceberg.IcebergLakeStorage;
import org.apache.fluss.lake.iceberg.utils.IcebergCatalogUtils;
import org.apache.fluss.lake.lakestorage.LakeTableLookuper;
import org.apache.fluss.lake.lakestorage.LakeTableLookuper.LookupContext;
import org.apache.fluss.lake.lakestorage.LakeTableLookuperManager;
import org.apache.fluss.lake.lakestorage.LakeTableLookuperManager.Context;
import org.apache.fluss.lake.lakestorage.LakeTableLookuperManager.LookupCacheOptions;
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
import org.junit.jupiter.params.provider.EnumSource;

import java.io.File;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests the Iceberg scan lookup plugin against real data and delete files.
 *
 * <p>This test lives in the writer package to reuse the existing package-private equality delta
 * writer instead of duplicating Iceberg delete-file creation.
 */
class IcebergScanBasedTableLookuperTest {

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
    @EnumSource(KvFormat.class)
    void testPointLookupAndPartitionIsolation(KvFormat kvFormat) throws Exception {
        append(
                FIRST_PARTITION,
                record(1, FIRST_PARTITION, "alpha"),
                record(2, FIRST_PARTITION, "beta"));
        append(SECOND_PARTITION, record(1, SECOND_PARTITION, "other-partition"));

        List<Boolean> fileDownloads = new ArrayList<>();
        try (LakeTableLookuperManager manager = manager();
                LakeTableLookuper lookuper =
                        manager.createLakeTableLookuper(
                                TABLE_PATH, context(kvFormat, LakeLookupMode.SCAN))) {
            assertValue(
                    lookuper.lookup(key(1), lookupContext(FIRST_PARTITION, fileDownloads)),
                    kvFormat,
                    1,
                    FIRST_PARTITION,
                    "alpha");
            assertValue(
                    lookuper.lookup(key(2), lookupContext(FIRST_PARTITION, fileDownloads)),
                    kvFormat,
                    2,
                    FIRST_PARTITION,
                    "beta");
            assertValue(
                    lookuper.lookup(key(1), lookupContext(SECOND_PARTITION, fileDownloads)),
                    kvFormat,
                    1,
                    SECOND_PARTITION,
                    "other-partition");
            assertThat(lookuper.lookup(key(2), lookupContext(SECOND_PARTITION, fileDownloads)))
                    .isNull();
            assertThat(lookuper.lookup(key(99), lookupContext(FIRST_PARTITION, fileDownloads)))
                    .isNull();
            assertThat(fileDownloads).containsExactly(false, false, false, false, false);
            assertThat(manager.fileCacheCapacityEvictions()).isZero();
        }
    }

    @Test
    void testRefreshAndApplyEqualityAndPositionDeletes() throws Exception {
        append(FIRST_PARTITION, record(1, FIRST_PARTITION, "old"));
        append(SECOND_PARTITION, record(1, SECOND_PARTITION, "unchanged"));
        List<Boolean> fileDownloads = new ArrayList<>();

        try (LakeTableLookuperManager manager = manager();
                LakeTableLookuper lookuper =
                        manager.createLakeTableLookuper(
                                TABLE_PATH, context(KvFormat.COMPACTED, LakeLookupMode.SCAN))) {
            assertValue(
                    lookuper.lookup(key(1), lookupContext(FIRST_PARTITION, fileDownloads)),
                    KvFormat.COMPACTED,
                    1,
                    FIRST_PARTITION,
                    "old");

            // Delete a row from an earlier commit and insert the replacement in the same delta.
            try (GenericRecordDeltaWriter writer = writer(FIRST_PARTITION)) {
                writer.delete(record(1, FIRST_PARTITION, "old"));
                writer.write(record(1, FIRST_PARTITION, "new"));
                WriteResult result = writer.complete();
                assertThat(result.deleteFiles()).hasSize(1);
                commit(result);
            }

            // No explicit invalidation: a new lookup must refresh the current snapshot.
            assertValue(
                    lookuper.lookup(key(1), lookupContext(FIRST_PARTITION, fileDownloads)),
                    KvFormat.COMPACTED,
                    1,
                    FIRST_PARTITION,
                    "new");
            assertValue(
                    lookuper.lookup(key(1), lookupContext(SECOND_PARTITION, fileDownloads)),
                    KvFormat.COMPACTED,
                    1,
                    SECOND_PARTITION,
                    "unchanged");

            try (GenericRecordDeltaWriter writer = writer(FIRST_PARTITION)) {
                Record deletedInTask = record(3, FIRST_PARTITION, "deleted");
                writer.write(deletedInTask);
                writer.delete(deletedInTask);
                WriteResult result = writer.complete();
                assertThat(result.deleteFiles()).hasSize(1);
                commit(result);
            }
            lookuper.requestRefresh();
            assertThat(lookuper.lookup(key(3), lookupContext(FIRST_PARTITION, fileDownloads)))
                    .isNull();

            try (GenericRecordDeltaWriter writer = writer(FIRST_PARTITION)) {
                writer.delete(record(1, FIRST_PARTITION, "new"));
                commit(writer.complete());
            }
            assertThat(lookuper.lookup(key(1), lookupContext(FIRST_PARTITION, fileDownloads)))
                    .isNull();
        }
    }

    @Test
    void testEmptyTableAndClosedLookuper() throws Exception {
        try (LakeTableLookuperManager manager = manager();
                LakeTableLookuper lookuper =
                        manager.createLakeTableLookuper(
                                TABLE_PATH, context(KvFormat.COMPACTED, LakeLookupMode.SCAN))) {
            LookupContext context = lookupContext(FIRST_PARTITION, new ArrayList<>());
            assertThat(lookuper.lookup(key(1), context)).isNull();
            lookuper.close();
            assertThatThrownBy(() -> lookuper.lookup(key(1), context))
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void testRejectSstMode() throws Exception {
        try (LakeTableLookuperManager manager = manager()) {
            assertThatThrownBy(
                            () ->
                                    manager.createLakeTableLookuper(
                                            TABLE_PATH,
                                            context(KvFormat.COMPACTED, LakeLookupMode.SST)))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("SCAN");
        }
    }

    @Test
    void testRejectDuplicateLiveKeys() throws Exception {
        append(FIRST_PARTITION, record(1, FIRST_PARTITION, "first"));
        append(FIRST_PARTITION, record(1, FIRST_PARTITION, "second"));
        try (LakeTableLookuperManager manager = manager();
                LakeTableLookuper lookuper =
                        manager.createLakeTableLookuper(
                                TABLE_PATH, context(KvFormat.COMPACTED, LakeLookupMode.SCAN))) {
            assertThatThrownBy(
                            () ->
                                    lookuper.lookup(
                                            key(1),
                                            lookupContext(FIRST_PARTITION, new ArrayList<>())))
                    .isInstanceOf(KvStorageException.class)
                    .hasMessageContaining("Multiple live rows");
        }
    }

    private LakeTableLookuperManager manager() {
        return new IcebergLakeStorage(lakeConfig)
                .createLakeTableLookuperManager(
                        warehouse.getAbsolutePath(),
                        new LookupCacheOptions(1024 * 1024, Duration.ofMinutes(1)));
    }

    private Context context(KvFormat kvFormat, LakeLookupMode lookupMode) {
        Configuration config = new Configuration();
        config.set(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.ICEBERG);
        config.set(ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_LOOKUP_MODE, lookupMode);
        config.set(ConfigOptions.TABLE_KV_FORMAT, kvFormat);
        config.set(ConfigOptions.TABLE_KV_FORMAT_VERSION, 2);
        return new Context(
                lakeConfig,
                "lookup-test",
                new TableConfig(config),
                () -> {
                    throw new AssertionError("Scan lookup must not write local lookup files.");
                });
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
