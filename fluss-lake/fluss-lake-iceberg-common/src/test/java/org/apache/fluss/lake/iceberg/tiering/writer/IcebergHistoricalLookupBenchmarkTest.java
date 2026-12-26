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
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

/** Opt-in local benchmark of scan, persistent hash, and RocksDB SST historical lookup. */
class IcebergHistoricalLookupBenchmarkTest {

    private static final short SCHEMA_ID = 7;
    private static final TablePath TABLE_PATH = TablePath.of("lookup_db", "orders");
    private static final String FIRST_PARTITION = "20261201";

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

    @Test
    @EnabledIfSystemProperty(named = "historical.benchmark", matches = "true")
    void compareHistoricalLookups() throws Exception {
        int rows =
                Integer.parseInt(
                        System.getProperties().getProperty("historical.benchmark.rows", "20000"));
        int requests =
                Integer.parseInt(
                        System.getProperties().getProperty("historical.benchmark.requests", "300"));
        assertThat(rows).isBetween(100, 1000000);
        assertThat(requests).isBetween(30, 100000);
        int batch = Math.max(1, rows / 8);
        for (int offset = 0; offset < rows; offset += batch) {
            try (GenericRecordDeltaWriter writer = writer(FIRST_PARTITION)) {
                for (int i = offset; i < Math.min(rows, offset + batch); i++) {
                    int id = 2 * i;
                    writer.write(record(id, FIRST_PARTITION, payload(id)));
                }
                commit(writer.complete());
            }
        }
        long snapshot = table.currentSnapshot().snapshotId();
        System.out.printf(
                "BENCH dataset rows=%d requests=%d snapshot=%d%n", rows, requests, snapshot);
        List<Integer> keys = new ArrayList<>();
        Random random = new Random(42);
        for (int i = 0; i < requests; i++) {
            keys.add(2 * random.nextInt(rows) + i % 2);
        }
        Collections.shuffle(keys, random);
        for (String engine :
                Arrays.asList(
                        System.getProperties()
                                .getProperty("historical.benchmark.engines", "scan,hash,rocksdb")
                                .split(","))) {
            Path path = warehouse.toPath().resolve("bench-" + engine);
            try (HistoricalPartitionIndex index = createIndex(path, engine);
                    LakeTableLookuper lookuper = newLookuper(index)) {
                Sample cold = sample(lookuper, 0);
                print(engine, "cold-first-lookup", 1, Collections.singletonList(cold), cold.callNs);
                for (int i = 0; i < 20; i++) {
                    sample(lookuper, keys.get(i % keys.size()));
                }
                printIndex(engine, "before-measurement", index, path);
                measure(engine, "warm", lookuper, keys, 1);
                printIndex(engine, "after-one-caller", index, path);
                measure(engine, "warm", lookuper, keys, 3);
                printIndex(engine, "after-three-callers", index, path);
                if (index != null) {
                    assertThat(index.statistics()).contains("builds=1", "fallbacks=0");
                }
            }
            try (HistoricalPartitionIndex index = createIndex(path, engine);
                    LakeTableLookuper lookuper = newLookuper(index)) {
                Sample reopened = sample(lookuper, 0);
                print(
                        engine,
                        "reopen-first-lookup",
                        1,
                        Collections.singletonList(reopened),
                        reopened.callNs);
                printIndex(engine, "reopened", index, path);
                if (index != null) {
                    assertThat(index.statistics()).contains("builds=0", "fallbacks=0");
                }
            }
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
        }
    }

    private static String payload(int id) {
        return "historical-record-" + id + "-abcdefghijklmnopqrstuvwxyz0123456789";
    }

    private static HistoricalPartitionIndex createIndex(Path path, String engine) {
        if ("scan".equals(engine)) {
            return null;
        }
        if ("rocksdb".equals(engine) || engine.startsWith("rocksdb-bloom-")) {
            double bits =
                    "rocksdb".equals(engine)
                            ? 10
                            : Double.parseDouble(engine.substring("rocksdb-bloom-".length()));

            long cacheBytes =
                    Long.parseLong(
                            System.getProperties()
                                    .getProperty("historical.benchmark.cacheBytes", "33554432"));

            return new RocksDbSnapshotPartitionIndex(
                    path, 512L * 1024 * 1024, Duration.ofHours(1), cacheBytes, bits);
        }

        assertThat(engine).isEqualTo("hash");
        return new PersistentSnapshotPartitionIndex(path, 512L * 1024 * 1024, Duration.ofHours(1));
    }

    private LakeTableLookuper newLookuper(HistoricalPartitionIndex index) {
        Configuration config = new Configuration();
        config.set(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.ICEBERG);
        config.set(
                ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_LOOKUP_MODE, LakeLookupMode.SCAN);
        config.set(ConfigOptions.TABLE_KV_FORMAT, KvFormat.COMPACTED);
        config.set(ConfigOptions.TABLE_KV_FORMAT_VERSION, 2);
        return new IcebergScanBasedTableLookuper(
                lakeConfig, TABLE_PATH, new TableConfig(config), index, () -> {});
    }

    private static Sample sample(LakeTableLookuper lookuper, int id) throws Exception {
        long[] service = new long[1];
        LookupContext context =
                new LookupContext(
                        ResolvedPartitionSpec.fromPartitionValue("ds", FIRST_PARTITION),
                        0,
                        SCHEMA_ID,
                        VALUE_TYPE,
                        (elapsed, downloaded) -> service[0] = elapsed);
        byte[] encoded = key(id);
        long start = System.nanoTime();
        byte[] result = lookuper.lookup(encoded, context);
        long call = System.nanoTime() - start;
        if (id % 2 == 0) {
            assertValue(result, KvFormat.COMPACTED, id, FIRST_PARTITION, payload(id));
        } else {
            assertThat(result).isNull();
        }
        return new Sample(call, service[0], id % 2 == 0);
    }

    private static void measure(
            String engine,
            String phase,
            LakeTableLookuper lookuper,
            List<Integer> keys,
            int callers)
            throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(callers);
        CountDownLatch ready = new CountDownLatch(callers);
        CountDownLatch go = new CountDownLatch(1);
        List<Future<List<Sample>>> futures = new ArrayList<>();
        try {
            for (int c = 0; c < callers; c++) {
                final int caller = c;
                futures.add(
                        pool.submit(
                                () -> {
                                    ready.countDown();
                                    go.await();
                                    List<Sample> samples = new ArrayList<>();
                                    for (int i = caller; i < keys.size(); i += callers) {
                                        samples.add(sample(lookuper, keys.get(i)));
                                    }
                                    return samples;
                                }));
            }
            ready.await();
            long start = System.nanoTime();
            go.countDown();
            List<Sample> samples = new ArrayList<>();
            for (Future<List<Sample>> future : futures) {
                samples.addAll(future.get());
            }
            long elapsed = System.nanoTime() - start;
            print(engine, phase, callers, samples, elapsed);
        } finally {
            go.countDown();
            pool.shutdownNow();
            pool.awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    private static void print(
            String engine, String phase, int callers, List<Sample> samples, long durationNs) {
        long[] all = samples.stream().mapToLong(s -> s.callNs).sorted().toArray();
        long[] service = samples.stream().mapToLong(s -> s.serviceNs).sorted().toArray();
        long[] positive =
                samples.stream().filter(s -> s.hit).mapToLong(s -> s.callNs).sorted().toArray();
        long[] negative =
                samples.stream().filter(s -> !s.hit).mapToLong(s -> s.callNs).sorted().toArray();
        System.out.printf(
                Locale.ROOT,
                "BENCH engine=%s phase=%s callers=%d n=%d hits=%d misses=%d "
                        + "p50_ms=%.3f p95_ms=%.3f p99_ms=%.3f service_p99_ms=%.3f "
                        + "hit_p99_ms=%.3f miss_p99_ms=%.3f requests_per_sec=%.2f%n",
                engine,
                phase,
                callers,
                all.length,
                positive.length,
                negative.length,
                percentile(all, .50),
                percentile(all, .95),
                percentile(all, .99),
                percentile(service, .99),
                percentile(positive, .99),
                percentile(negative, .99),
                all.length * 1_000_000_000.0 / Math.max(1, durationNs));
    }

    private static double percentile(long[] sorted, double fraction) {
        if (sorted.length == 0) {
            return Double.NaN;
        }
        return sorted[(int) Math.ceil(sorted.length * fraction) - 1] / 1_000_000.0;
    }

    private static void printIndex(
            String engine, String phase, HistoricalPartitionIndex index, Path path)
            throws Exception {
        if (index != null) {
            long bytes = 0;
            if (Files.exists(path)) {
                try (Stream<Path> files = Files.walk(path)) {
                    for (Path file :
                            (Iterable<Path>) files.filter(Files::isRegularFile)::iterator) {
                        bytes += Files.size(file);
                    }
                }
            }
            System.out.printf(
                    Locale.ROOT,
                    "BENCH engine=%s phase=%s index_bytes=%d %s%n",
                    engine,
                    phase,
                    bytes,
                    index.statistics());
        }
    }

    /** Result of one caller-observed lookup. */
    private static final class Sample {
        private final long callNs;
        private final long serviceNs;
        private final boolean hit;

        private Sample(long callNs, long serviceNs, boolean hit) {
            this.callNs = callNs;
            this.serviceNs = serviceNs;
            this.hit = hit;
        }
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
