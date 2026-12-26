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

import org.apache.fluss.config.Configuration;
import org.apache.fluss.lake.committer.CommittedLakeSnapshot;
import org.apache.fluss.lake.committer.LakeCommitter.CommitContext;
import org.apache.fluss.lake.iceberg.tiering.writer.TaskWriterFactory;
import org.apache.fluss.metadata.TablePath;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.apache.fluss.lake.iceberg.testutils.IcebergTestUtils.interceptCommit;
import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Fault-injection tests for ordinary historical Iceberg commits and row reconciliation. */
class IcebergHistoricalCommitRecoveryTest {

    private static final TablePath TABLE_PATH = TablePath.of("recovery_db", "historical_orders");
    private static final String FIRST_DATE = "20240101";
    private static final String SECOND_DATE = "20240102";
    private static final String ROUND_ID = "test-round-id";

    @TempDir private Path warehouse;
    private IcebergCatalogProvider provider;
    private Catalog catalog;
    private Table table;

    @BeforeEach
    void setUp() {
        Configuration config = new Configuration();
        config.setString("warehouse", warehouse.toUri().toString());
        config.setString("type", "hadoop");
        config.setString("name", "historical_recovery");
        provider = new IcebergCatalogProvider(config);
        catalog = provider.get();
        ((SupportsNamespaces) catalog).createNamespace(Namespace.of(TABLE_PATH.getDatabaseName()));
        Schema schema =
                new Schema(
                        Arrays.asList(
                                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                                Types.NestedField.required(2, "ds", Types.StringType.get()),
                                Types.NestedField.optional(3, "payload", Types.StringType.get())),
                        new HashSet<>(Arrays.asList(1, 2)));
        Map<String, String> props = new HashMap<>();
        props.put(TableProperties.FORMAT_VERSION, "2");
        props.put(TableProperties.COMMIT_NUM_RETRIES, "0");
        props.put(TableProperties.DEFAULT_FILE_FORMAT, "parquet");
        table =
                catalog.createTable(
                        toIceberg(TABLE_PATH),
                        schema,
                        PartitionSpec.builderFor(schema).identity("ds").bucket("id", 1).build(),
                        props);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (catalog instanceof AutoCloseable) {
            ((AutoCloseable) catalog).close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testUnknownOutcomeAndRecovery(boolean commitActuallySucceeded) throws Exception {
        IcebergCommittable initial = prepare(row(1, FIRST_DATE, "original"));
        long base = commit(initial, "base");
        IcebergCommittable late =
                prepare(row(2, FIRST_DATE, "late-a"), row(1, SECOND_DATE, "late-b"));

        // At this exact fault point we know whether the catalog commit ran; the
        // production caller only receives an ambiguous IOException in either case.
        Catalog faultCatalog = provider.get();
        Table faultTable =
                interceptCommit(
                        faultCatalog.loadTable(toIceberg(TABLE_PATH)),
                        (snapshot, action) -> {
                            if (commitActuallySucceeded) {
                                action.run();
                            }
                            throw new CommitStateUnknownException(new IOException("response lost"));
                        });
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(faultCatalog, faultTable, false)) {
            assertThatThrownBy(() -> committer.commit(late, context("late")))
                    .isInstanceOf(IOException.class)
                    .hasCauseInstanceOf(CommitStateUnknownException.class);
        }
        table.refresh();
        // Never abort ambiguous data; the current snapshot might already reference these files.
        for (DataFile file : late.getDataFiles()) {
            assertThat(table.io().newInputFile(file.location()).exists()).isTrue();
        }
        Catalog recoveredCatalog = provider.get();
        long recoveredId;
        try (IcebergLakeCommitter recovered =
                new IcebergLakeCommitter(
                        recoveredCatalog,
                        recoveredCatalog.loadTable(toIceberg(TABLE_PATH)),
                        false)) {
            CommittedLakeSnapshot missing = recovered.getMissingLakeSnapshot(base);
            if (commitActuallySucceeded) {
                assertThat(missing).isNotNull();
                recoveredId = missing.getLakeSnapshotId();
                assertThat(recoveredId).isNotEqualTo(base);
                assertThat(missing.getSnapshotProperties()).containsEntry(ROUND_ID, "late");
                // Simulates advancing the registered boundary; no coordinator mutation in this
                // test.
                // A recovered committed round must not be submitted again.
                assertThat(recovered.getMissingLakeSnapshot(recoveredId)).isNull();
            } else {
                assertThat(missing).isNull();
                assertThat(table.currentSnapshot().snapshotId()).isEqualTo(base);
                // Safe ONLY because the deterministic fault injection never called action.run().
                recoveredId = recovered.commit(late, context("late")).getCommittedSnapshotId();
            }
        }
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(recoveredId);
        assertThat(table.currentSnapshot().parentId()).isEqualTo(base);
        assertThat(table.currentSnapshot().summary()).containsEntry(ROUND_ID, "late");

        List<String> actual = new ArrayList<>();
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
            for (Record row : rows) {
                actual.add(
                        row.getField("id")
                                + "|"
                                + row.getField("ds")
                                + "|"
                                + row.getField("payload"));
            }
        }
        // Exact multiset check catches both duplicate and missing rows.
        assertThat(actual)
                .containsExactlyInAnyOrder(
                        "1|" + FIRST_DATE + "|original",
                        "2|" + FIRST_DATE + "|late-a",
                        "1|" + SECOND_DATE + "|late-b");
        try (CatalogScope scope = new CatalogScope(provider.get())) {
            Table reopened = scope.catalog.loadTable(toIceberg(TABLE_PATH));
            assertThat(reopened.currentSnapshot().snapshotId()).isEqualTo(recoveredId);
        }
    }

    private Record row(int id, String date, String payload) {
        GenericRecord row = GenericRecord.create(table.schema());
        row.set(0, id);
        row.set(1, date);
        row.set(2, payload);
        return row;
    }

    private IcebergCommittable prepare(Record... rows) throws Exception {
        table.refresh();
        try (TaskWriter<Record> writer =
                TaskWriterFactory.createTaskWriter(table, HISTORICAL_PARTITION_VALUE, 0)) {
            for (Record row : rows) {
                writer.write(row);
            }
            WriteResult files = writer.complete();
            IcebergCommittable.Builder builder =
                    IcebergCommittable.builder().addSpecs(table.specs());
            for (DataFile dataFile : files.dataFiles()) {
                builder.addDataFile(dataFile);
            }
            assertThat(files.deleteFiles()).isEmpty();
            return builder.build();
        }
    }

    private long commit(IcebergCommittable files, String round) throws Exception {
        Catalog writerCatalog = provider.get();
        try (IcebergLakeCommitter committer =
                new IcebergLakeCommitter(
                        writerCatalog, writerCatalog.loadTable(toIceberg(TABLE_PATH)), false)) {
            return committer.commit(files, context(round)).getCommittedSnapshotId();
        }
    }

    private static CommitContext context(String round) {
        return new CommitContext(Collections.singletonMap(ROUND_ID, round), Collections.emptyMap());
    }

    /** Closes the catalog when that implementation supports closing. */
    private static final class CatalogScope implements AutoCloseable {
        private final Catalog catalog;

        private CatalogScope(Catalog catalog) {
            this.catalog = catalog;
        }

        @Override
        public void close() throws Exception {
            if (catalog instanceof AutoCloseable) {
                ((AutoCloseable) catalog).close();
            }
        }
    }
}
