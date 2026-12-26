/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.lake.iceberg.tiering.writer;

import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;

import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests routing historical primary-key writes to original Iceberg partitions. */
class HistoricalIcebergTaskWriterTest {

    private static final String FIRST_PARTITION = "20261201";
    private static final String SECOND_PARTITION = "20261202";

    private static final Schema SCHEMA =
            new Schema(
                    Arrays.asList(
                            required(1, "id", Types.IntegerType.get()),
                            required(2, "ds", Types.StringType.get()),
                            optional(3, "payload", Types.StringType.get())),
                    new HashSet<>(Arrays.asList(1, 2)));

    private static final PartitionSpec SPEC =
            PartitionSpec.builderFor(SCHEMA).identity("ds").bucket("id", 1).build();

    private InMemoryCatalog catalog;

    @BeforeEach
    void setUp() {
        catalog = new InMemoryCatalog();
        catalog.initialize(
                "historical_writer_catalog",
                Collections.singletonMap(CatalogProperties.WAREHOUSE_LOCATION, "/warehouse"));
        catalog.createNamespace(Namespace.of("test_db"));
    }

    @AfterEach
    void tearDown() throws IOException {
        catalog.close();
    }

    @Test
    void testLateInsertsUseOriginalPartitions() throws IOException {

        Table table = createTable("late_inserts");

        try (GenericRecordDeltaWriter writer =
                (GenericRecordDeltaWriter)
                        TaskWriterFactory.createTaskWriter(table, HISTORICAL_PARTITION_VALUE, 0)) {

            writer.write(row(7, FIRST_PARTITION, "a"));
            writer.write(row(7, SECOND_PARTITION, "b"));

            WriteResult result = writer.complete();

            assertThat(result.dataFiles())
                    .hasSize(2)
                    .extracting(file -> file.partition().get(0, CharSequence.class).toString())
                    .containsExactlyInAnyOrder(FIRST_PARTITION, SECOND_PARTITION);

            assertThat(result.dataFiles())
                    .allMatch(file -> file.partition().get(1, Integer.class) == 0);

            assertThat(result.deleteFiles()).isEmpty();
        }
    }

    @Test
    void testLateUpdatesRouteEqualityDeletesAndNewRowsToOriginalPartitions() throws IOException {

        Table table = createTable("late_updates");

        try (GenericRecordDeltaWriter writer =
                (GenericRecordDeltaWriter)
                        TaskWriterFactory.createTaskWriter(table, HISTORICAL_PARTITION_VALUE, 0)) {

            writer.delete(row(7, FIRST_PARTITION, "old-a"));
            writer.write(row(7, FIRST_PARTITION, "new-a"));

            writer.delete(row(7, SECOND_PARTITION, "old-b"));
            writer.write(row(7, SECOND_PARTITION, "new-b"));

            WriteResult result = writer.complete();

            assertThat(result.dataFiles())
                    .hasSize(2)
                    .extracting(file -> file.partition().get(0, CharSequence.class).toString())
                    .containsExactlyInAnyOrder(FIRST_PARTITION, SECOND_PARTITION);

            assertThat(result.deleteFiles())
                    .hasSize(2)
                    .allMatch(file -> file.content() == FileContent.EQUALITY_DELETES)
                    .extracting(file -> file.partition().get(0, CharSequence.class).toString())
                    .containsExactlyInAnyOrder(FIRST_PARTITION, SECOND_PARTITION);

            assertThat(result.deleteFiles())
                    .allMatch(file -> file.partition().get(1, Integer.class) == 0);
        }
    }

    private Table createTable(String name) {
        return catalog.createTable(
                TableIdentifier.of("test_db", name),
                SCHEMA,
                SPEC,
                Collections.singletonMap(TableProperties.DEFAULT_FILE_FORMAT, "parquet"));
    }

    private static Record row(int id, String ds, String payload) {

        GenericRecord record = GenericRecord.create(SCHEMA);
        record.setField("id", id);
        record.setField("ds", ds);
        record.setField("payload", payload);
        return record;
    }
}
