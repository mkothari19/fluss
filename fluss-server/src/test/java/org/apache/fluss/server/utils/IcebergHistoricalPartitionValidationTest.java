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

package org.apache.fluss.server.utils;

import org.apache.fluss.config.AutoPartitionTimeUnit;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.exception.InvalidConfigException;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.LakeLookupMode;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.types.DataTypes;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Validates the supported layout for Iceberg historical partition access. */
class IcebergHistoricalPartitionValidationTest {

    private static final Schema PK_SCHEMA =
            Schema.newBuilder()
                    .column("id", DataTypes.INT())
                    .column("ds", DataTypes.STRING())
                    .column("payload", DataTypes.STRING())
                    .primaryKey("id", "ds")
                    .build();

    @Test
    void testAcceptsIcebergHistoricalPrimaryKeyTable() {
        assertThatCode(() -> validate(icebergTable(PK_SCHEMA).build())).doesNotThrowAnyException();
    }

    @Test
    void testRejectsIcebergSstLookup() {
        assertRejected(
                icebergTable(PK_SCHEMA)
                        .property(
                                ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_LOOKUP_MODE,
                                LakeLookupMode.SST)
                        .build(),
                "SCAN");
    }

    @Test
    void testRejectsIcebergLogTable() {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("ds", DataTypes.STRING())
                        .build();
        assertRejected(icebergTable(schema).build(), "primary key table");
    }

    @Test
    void testRejectsCompositePhysicalPrimaryKey() {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("sub_id", DataTypes.INT())
                        .column("ds", DataTypes.STRING())
                        .primaryKey("id", "sub_id", "ds")
                        .build();
        assertRejected(icebergTable(schema).build(), "one non-partition primary-key column");
    }

    @Test
    void testRejectsNonStringPartitionKey() {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("ds", DataTypes.DATE())
                        .primaryKey("id", "ds")
                        .build();
        assertRejected(
                icebergTable(schema)
                        .property(ConfigOptions.TABLE_AUTO_PARTITION_TIME_FORMAT, "yyyy-MM-dd")
                        .build(),
                "string partition key");
    }

    @Test
    void testRejectsDeletionVectors() {
        assertRejected(
                icebergTable(PK_SCHEMA)
                        .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                        .build(),
                "deletion vectors");
    }

    @Test
    void testPaimonSstStillSupported() {
        TableDescriptor table =
                historicalTable(PK_SCHEMA, DataLakeFormat.PAIMON)
                        .property(
                                ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_LOOKUP_MODE,
                                LakeLookupMode.SST)
                        .build();
        assertThatCode(
                        () ->
                                TableDescriptorValidation.validateTableDescriptor(
                                        table, 100, DataLakeFormat.PAIMON))
                .doesNotThrowAnyException();
    }

    private static TableDescriptor.Builder icebergTable(Schema schema) {
        return historicalTable(schema, DataLakeFormat.ICEBERG)
                .property(
                        ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_LOOKUP_MODE,
                        LakeLookupMode.SCAN);
    }

    private static TableDescriptor.Builder historicalTable(Schema schema, DataLakeFormat format) {
        return TableDescriptor.builder()
                .schema(schema)
                .distributedBy(1, "id")
                .partitionedBy("ds")
                .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 1)
                .property(ConfigOptions.TABLE_AUTO_PARTITION_ENABLED, true)
                .property(ConfigOptions.TABLE_AUTO_PARTITION_TIME_UNIT, AutoPartitionTimeUnit.DAY)
                .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                .property(ConfigOptions.TABLE_DATALAKE_FORMAT, format)
                .property(ConfigOptions.TABLE_DATALAKE_HISTORICAL_PARTITION_ENABLED, true);
    }

    private static void validate(TableDescriptor table) {
        TableDescriptorValidation.validateTableDescriptor(table, 100, DataLakeFormat.ICEBERG);
    }

    private static void assertRejected(TableDescriptor table, String message) {
        assertThatThrownBy(() -> validate(table))
                .isInstanceOf(InvalidConfigException.class)
                .hasMessageContaining(message);
    }
}
