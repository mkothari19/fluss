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

package org.apache.fluss.lake.iceberg.tiering;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.lookup.Lookuper;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.AutoPartitionTimeUnit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.lake.iceberg.testutils.FlinkIcebergTieringTestBase;
import org.apache.fluss.metadata.ChangelogImage;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.LakeLookupMode;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableChange;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.server.zk.data.PartitionRegistration;
import org.apache.fluss.testutils.TestTableNames;
import org.apache.fluss.types.DataTypes;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.io.CloseableIterable;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.apache.fluss.testutils.InternalRowAssert.assertThatRow;
import static org.apache.fluss.testutils.common.CommonTestUtils.retry;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.assertj.core.api.Assertions.assertThat;

/** End-to-end historical lookup, late writes and recovery using real Iceberg snapshots. */
class IcebergHistoricalPartitionITCase extends FlinkIcebergTieringTestBase {

    private static final String FIRST_DATE = "20240101";
    private static final String SECOND_DATE = "20240102";

    private static final Schema SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("ds", DataTypes.STRING())
                    .column("payload", DataTypes.STRING())
                    .primaryKey("id", "ds")
                    .build();

    private final TestTableNames tableNames = new TestTableNames();

    @Test
    void testExpiredPartitionLookupLateWritesAndRecovery() throws Exception {
        TablePath tablePath = tableNames.tablePath("fluss", "historical_iceberg");
        long tableId = createTable(tablePath, historicalDescriptor());
        try {
            TableBucket historicalBucket = historicalBucket(tablePath, tableId);
            TableBucket firstBucket = createPartition(tablePath, tableId, FIRST_DATE);
            TableBucket secondBucket = createPartition(tablePath, tableId, SECOND_DATE);

            InternalRow first = row(7, FIRST_DATE, "first");
            InternalRow second = row(7, SECOND_DATE, "second");
            writeRows(tablePath, Arrays.asList(first, second), false);
            FLUSS_CLUSTER_EXTENSION.triggerAndWaitSnapshots(
                    Arrays.asList(firstBucket, secondBucket));

            // Both business partitions are initially regular Fluss partitions.
            tierAndAssertOffsets(Arrays.asList(firstBucket, secondBucket), 1L);
            assertIcebergRows(
                    tablePath, "7|" + FIRST_DATE + "|first", "7|" + SECOND_DATE + "|second");

            // Expire the regular Fluss partitions only after all their data is tiered.
            admin.alterTable(
                            tablePath,
                            Collections.singletonList(
                                    TableChange.set(
                                            ConfigOptions.TABLE_AUTO_PARTITION_NUM_RETENTION.key(),
                                            "1")),
                            false)
                    .get();
            waitUntilExpired(tablePath);

            // The historical bucket is empty. Both full-key lookups must read Iceberg.
            assertThat(getLeaderReplica(historicalBucket).getLocalLogEndOffset()).isZero();
            assertLookup(tablePath, 7, FIRST_DATE, first);
            assertLookup(tablePath, 7, SECOND_DATE, second);
            assertLookup(tablePath, 999, FIRST_DATE, null);

            InternalRow updated = row(7, FIRST_DATE, "updated");
            InternalRow inserted = row(8, SECOND_DATE, "inserted");

            // UPDATE_BEFORE, UPDATE_AFTER, INSERT and DELETE route to the same system bucket.
            try (Table table = conn.getTable(tablePath)) {
                UpsertWriter writer = table.newUpsert().createWriter();
                writer.upsert(updated).get();
                writer.upsert(inserted).get();
                writer.delete(second).get();
                writer.flush();
            }
            assertThat(getLeaderReplica(historicalBucket).getLocalLogEndOffset()).isEqualTo(4L);
            waitUntilExpired(tablePath);
            assertLookup(tablePath, 7, FIRST_DATE, updated);
            assertLookup(tablePath, 8, SECOND_DATE, inserted);
            assertLookup(tablePath, 7, SECOND_DATE, null);

            // Restart the actual leader before tiering the late changes.
            restartTabletServer(historicalBucket);
            assertLookup(tablePath, 7, FIRST_DATE, updated);
            assertLookup(tablePath, 8, SECOND_DATE, inserted);
            assertLookup(tablePath, 7, SECOND_DATE, null);

            // Recovered previous values must still support another FULL-changelog update.
            InternalRow recoveredUpdate = row(7, FIRST_DATE, "after-restart");
            writeRows(tablePath, Collections.singletonList(recoveredUpdate), false);
            assertThat(getLeaderReplica(historicalBucket).getLocalLogEndOffset()).isEqualTo(6L);

            // A new tiering job commits the historical bucket's pending changes.
            tierAndAssertOffsets(Collections.singletonList(historicalBucket), 6L);
            assertIcebergRows(
                    tablePath,
                    "7|" + FIRST_DATE + "|after-restart",
                    "8|" + SECOND_DATE + "|inserted");
            assertLookup(tablePath, 7, FIRST_DATE, recoveredUpdate);
            assertLookup(tablePath, 7, SECOND_DATE, null);
        } finally {
            admin.dropTable(tablePath, true).get();
        }
    }

    private static TableDescriptor historicalDescriptor() {
        return TableDescriptor.builder()
                .schema(SCHEMA)
                .distributedBy(1, "id")
                .partitionedBy("ds")
                .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 1)
                .property(ConfigOptions.TABLE_MIN_IN_SYNC_REPLICAS, 1)
                .property(ConfigOptions.TABLE_CHANGELOG_IMAGE, ChangelogImage.FULL)
                .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, true)
                .property(ConfigOptions.TABLE_AUTO_PARTITION_TIME_UNIT, AutoPartitionTimeUnit.DAY)
                .property(ConfigOptions.TABLE_AUTO_PARTITION_NUM_RETENTION, 100000)
                .property(ConfigOptions.TABLE_AUTO_PARTITION_TIMEZONE, "UTC")
                .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                .property(ConfigOptions.TABLE_DATALAKE_FORMAT, DataLakeFormat.ICEBERG)
                .property(ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED, true)
                .property(
                        ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_LOOKUP_MODE,
                        LakeLookupMode.SCAN)
                .property(ConfigOptions.TABLE_DATALAKE_FRESHNESS, Duration.ofMillis(500))
                .build();
    }

    private static TableBucket historicalBucket(TablePath tablePath, long tableId)
            throws Exception {
        Optional<PartitionRegistration> historical =
                FLUSS_CLUSTER_EXTENSION
                        .getZooKeeperClient()
                        .getPartition(tablePath, HISTORICAL_PARTITION_VALUE);
        assertThat(historical).isPresent();
        long partitionId = historical.get().getPartitionId();
        FLUSS_CLUSTER_EXTENSION.waitUntilTablePartitionReady(tableId, partitionId);
        return new TableBucket(tableId, partitionId, 0);
    }

    private static TableBucket createPartition(TablePath tablePath, long tableId, String date)
            throws Exception {
        admin.createPartition(
                        tablePath, new PartitionSpec(Collections.singletonMap("ds", date)), false)
                .get();
        List<PartitionInfo> partitions = admin.listPartitionInfos(tablePath).get();
        long partitionId =
                partitions.stream()
                        .filter(p -> date.equals(p.getPartitionName()))
                        .findFirst()
                        .orElseThrow(() -> new AssertionError("Missing partition " + date))
                        .getPartitionId();
        FLUSS_CLUSTER_EXTENSION.waitUntilTablePartitionReady(tableId, partitionId);
        return new TableBucket(tableId, partitionId, 0);
    }

    private static void waitUntilExpired(TablePath tablePath) {
        retry(
                Duration.ofMinutes(1),
                () ->
                        assertThat(admin.listPartitionInfos(tablePath).get())
                                .noneMatch(
                                        p ->
                                                FIRST_DATE.equals(p.getPartitionName())
                                                        || SECOND_DATE.equals(
                                                                p.getPartitionName())));
    }

    private void tierAndAssertOffsets(List<TableBucket> buckets, long offset) throws Exception {
        StreamExecutionEnvironment tieringEnv =
                StreamExecutionEnvironment.getExecutionEnvironment();
        tieringEnv.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        tieringEnv.setParallelism(2);
        tieringEnv.enableCheckpointing(1000L);
        JobClient job = buildTieringJob(tieringEnv);
        try {
            for (TableBucket bucket : buckets) {
                assertReplicaStatus(bucket, offset);
            }
        } finally {
            job.cancel().get();
        }
    }

    private void assertIcebergRows(TablePath tablePath, String... expected) throws Exception {
        List<String> actual =
                getIcebergRecords(tablePath).stream()
                        .map(
                                record ->
                                        record.getField("id")
                                                + "|"
                                                + record.getField("ds")
                                                + "|"
                                                + record.getField("payload"))
                        .collect(Collectors.toList());
        assertThat(actual).containsExactlyInAnyOrder(expected);

        org.apache.iceberg.Table lakeTable = icebergCatalog.loadTable(toIceberg(tablePath));
        try (CloseableIterable<FileScanTask> tasks = lakeTable.newScan().planFiles()) {
            for (FileScanTask task : tasks) {
                String date = task.file().partition().get(0, CharSequence.class).toString();
                assertThat(date).isIn(FIRST_DATE, SECOND_DATE);
            }
        }
    }

    private static void assertLookup(TablePath tablePath, int id, String date, InternalRow expected)
            throws Exception {
        try (Connection connection = ConnectionFactory.createConnection(clientConf);
                Table table = connection.getTable(tablePath)) {
            Lookuper lookuper = table.newLookup().createLookuper();
            InternalRow actual = lookuper.lookup(row(id, date)).get().getSingletonRow();
            if (expected == null) {
                assertThat(actual).isNull();
            } else {
                assertThatRow(actual).withSchema(SCHEMA.getRowType()).isEqualTo(expected);
            }
        }
    }

    private static void restartTabletServer(TableBucket bucket) throws Exception {
        int leader = FLUSS_CLUSTER_EXTENSION.waitAndGetLeader(bucket);
        FLUSS_CLUSTER_EXTENSION.stopTabletServer(leader);
        try {
            FLUSS_CLUSTER_EXTENSION.startTabletServer(leader);
            FLUSS_CLUSTER_EXTENSION.waitAndGetLeaderReplica(bucket);
        } finally {
            if (FLUSS_CLUSTER_EXTENSION.getTabletServerById(leader) == null) {
                FLUSS_CLUSTER_EXTENSION.startTabletServer(leader);
            }
        }
    }
}
