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

package org.apache.fluss.lake.iceberg.lookup;

import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.exception.KvStorageException;
import org.apache.fluss.lake.iceberg.source.IcebergRecordAsFlussRow;
import org.apache.fluss.lake.iceberg.utils.IcebergCatalogUtils;
import org.apache.fluss.lake.lakestorage.LakeTableLookuper;
import org.apache.fluss.metadata.DataLakeFormat;
import org.apache.fluss.metadata.ResolvedPartitionSpec;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.row.ProjectedRow;
import org.apache.fluss.row.decode.KeyDecoder;
import org.apache.fluss.row.encode.KeyEncoder;
import org.apache.fluss.row.encode.RowEncoder;
import org.apache.fluss.row.encode.ValueEncoder;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.RowType;
import org.apache.fluss.utils.ExceptionUtils;
import org.apache.fluss.utils.IOUtils;

import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.data.IcebergGenericReader;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.types.Types;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;

import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIceberg;
import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toIcebergLiteral;
import static org.apache.fluss.lake.iceberg.utils.IcebergPartitionSpecUtils.isBucketTransform;
import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/**
 * Scan-based point lookup for a partitioned Iceberg primary-key table.
 *
 * <p>This implementation supports one string partition column and one physical primary-key column
 * that is also the bucket key. The restricted layout avoids inferring the order of composite Fluss
 * keys from Iceberg's unordered identifier-field IDs. Each lookup refreshes the table metadata and
 * pins one snapshot. Iceberg applies its delete files and residual filters while reading candidate
 * files. No lookup files are cached locally.
 *
 * <p>The initial implementation serializes access to each table lookuper, including close, to keep
 * catalog and scan lifetimes independent of concurrent calls.
 */
public class IcebergScanBasedTableLookuper implements LakeTableLookuper {

    private final Configuration icebergConfig;
    private final TablePath tablePath;
    private final TableConfig tableConfig;

    private @Nullable Catalog catalog;
    private @Nullable Table icebergTable;
    private boolean closed;

    /** Creates a scan-based Iceberg lookuper. */
    public IcebergScanBasedTableLookuper(
            Configuration icebergConfig, TablePath tablePath, TableConfig tableConfig) {
        this.icebergConfig = checkNotNull(icebergConfig, "icebergConfig must not be null.");
        this.tablePath = checkNotNull(tablePath, "tablePath must not be null.");
        this.tableConfig = checkNotNull(tableConfig, "tableConfig must not be null.");
        if (tableConfig.getDataLakeFormat().orElse(null) != DataLakeFormat.ICEBERG) {
            throw new IllegalArgumentException("Iceberg lake format must be configured.");
        }
        if (tableConfig.getDataLakeBranch().isPresent()) {
            throw new UnsupportedOperationException(
                    "Iceberg historical point lookup does not support lake branches.");
        }
    }

    @Override
    public synchronized @Nullable byte[] lookup(byte[] key, LookupContext context)
            throws Exception {
        checkNotNull(key, "key must not be null.");
        checkNotNull(context, "context must not be null.");
        checkState(!closed, "Iceberg scan-based lookuper has been closed.");
        long startNanos = System.nanoTime();
        try {
            if (catalog == null) {
                catalog = IcebergCatalogUtils.createIcebergCatalog(icebergConfig);
            }
            if (icebergTable == null) {
                icebergTable = catalog.loadTable(toIceberg(tablePath));
            }
            icebergTable.refresh();
            return scanLookup(icebergTable, key, context);
        } catch (Exception e) {
            if (ExceptionUtils.findThrowable(e, IOException.class).isPresent()) {
                throw new KvStorageException(
                        "Failed to scan historical data from Iceberg for " + tablePath + ".", e);
            }
            throw e;
        } finally {
            context.lookupMetricRecorder().recordLookup(System.nanoTime() - startNanos, false);
        }
    }

    @Override
    public void requestRefresh() {
        // Each lookup refreshes the table metadata and plans a new snapshot scan.
    }

    @Override
    public synchronized void close() {
        if (!closed) {
            closed = true;
            if (catalog instanceof AutoCloseable) {
                IOUtils.closeQuietly((AutoCloseable) catalog, "Iceberg historical lookup catalog");
            }
            catalog = null;
            icebergTable = null;
        }
    }

    private @Nullable byte[] scanLookup(Table table, byte[] key, LookupContext context)
            throws Exception {
        Schema schema = table.schema();
        ResolvedPartitionSpec partition = context.partitionSpec();
        String keyName = physicalKeyName(table, partition);
        String partitionName = partition.getPartitionKeys().get(0);
        String partitionValue =
                checkNotNull(partition.getPartitionValues().get(0), "Partition value is missing.");
        RowType rowType = context.valueRowType();
        List<String> keyFields = Collections.singletonList(keyName);
        int partitionIndex = rowType.getFieldIndex(partitionName);
        checkState(partitionIndex >= 0, "Partition field is missing from the Fluss value schema.");

        KeyDecoder decoder =
                KeyDecoder.ofPrimaryKeyDecoder(
                        rowType,
                        keyFields,
                        tableConfig.getKvFormatVersion().orElse(1).shortValue(),
                        DataLakeFormat.ICEBERG,
                        true);
        DataType keyType = rowType.getField(keyName).getType();
        Object decodedKey =
                InternalRow.createFieldGetter(keyType, 0).getFieldOrNull(decoder.decodeKey(key));
        Expression filter =
                Expressions.and(
                        Expressions.equal(partitionName, partitionValue),
                        Expressions.equal(
                                keyName,
                                toIcebergLiteral(schema.findField(keyName), keyType, decodedKey)));

        // Project in Fluss schema order, excluding legacy Iceberg system columns.
        List<Types.NestedField> fields = new ArrayList<>();
        for (String name : rowType.getFieldNames()) {
            Types.NestedField field = schema.findField(name);
            if (field == null || !field.name().equals(name)) {
                throw new IllegalArgumentException(
                        "Cannot find Fluss value field in Iceberg schema: " + name);
            }
            fields.add(field);
        }

        Snapshot snapshot = table.currentSnapshot();
        if (snapshot == null) {
            return null;
        }

        TableScan scan =
                table.newScan()
                        .useSnapshot(snapshot.snapshotId())
                        .filter(filter)
                        .project(new Schema(fields));
        IcebergGenericReader reader = new IcebergGenericReader(scan, true);
        KeyEncoder keyEncoder =
                KeyEncoder.ofPrimaryKeyEncoder(rowType, keyFields, tableConfig, true);

        byte[] result = null;
        try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
            for (FileScanTask task : tasks) {
                try (CloseableIterator<Record> records = reader.open(task).iterator()) {
                    while (records.hasNext()) {
                        Record record = records.next();
                        InternalRow row = projectRow(record, rowType);
                        // File pruning is not a point-lookup guarantee. Verify the full physical
                        // key and partition before returning any row.
                        if (row.isNullAt(partitionIndex)
                                || !partitionValue.equals(row.getString(partitionIndex).toString())
                                || !Arrays.equals(key, keyEncoder.encodeKey(row))) {
                            continue;
                        }
                        if (result != null) {
                            throw new KvStorageException(
                                    "Multiple live rows for the historical primary key in "
                                            + tablePath
                                            + ".");
                        }
                        result = encodeValue(row, context);
                    }
                }
            }
        }
        return result;
    }

    private static String physicalKeyName(Table table, ResolvedPartitionSpec partition) {
        Schema schema = table.schema();
        if (partition.getPartitionKeys().size() != 1) {
            throw new UnsupportedOperationException(
                    "Iceberg historical point lookup requires one partition key.");
        }
        String partitionName = partition.getPartitionKeys().get(0);
        Types.NestedField partitionField = schema.findField(partitionName);
        Set<Integer> identifiers = schema.identifierFieldIds();
        if (partitionField == null
                || !partitionField.type().equals(Types.StringType.get())
                || identifiers.size() != 2
                || !identifiers.contains(partitionField.fieldId())) {
            throw new UnsupportedOperationException(
                    "Iceberg historical point lookup requires a string partition key and "
                            + "one non-partition primary-key column.");
        }

        int keyId =
                identifiers.stream().filter(id -> id != partitionField.fieldId()).findFirst().get();
        String keyName = schema.findColumnName(keyId);
        boolean identityPartition = false;
        boolean defaultBucketKey = false;
        for (PartitionField field : table.spec().fields()) {
            if (field.sourceId() == partitionField.fieldId() && field.transform().isIdentity()) {
                identityPartition = true;
            }
            if (field.sourceId() == keyId && isBucketTransform(field)) {
                defaultBucketKey = true;
            }
        }
        if (!identityPartition || !defaultBucketKey || table.spec().fields().size() != 2) {
            throw new UnsupportedOperationException(
                    "Iceberg historical point lookup requires an identity partition and "
                            + "the physical primary key as the bucket key.");
        }

        return keyName;
    }

    private static InternalRow projectRow(Record record, RowType rowType) {
        // Iceberg schema projection may reorder fields relative to Fluss schema order.
        int[] mapping = new int[rowType.getFieldCount()];
        List<Types.NestedField> recordFields = record.struct().fields();
        for (int i = 0; i < mapping.length; i++) {
            String fieldName = rowType.getFields().get(i).getName();
            int pos = 0;
            while (pos < recordFields.size() && !recordFields.get(pos).name().equals(fieldName)) {
                pos++;
            }
            checkState(pos < recordFields.size(), "Missing projected field: %s", fieldName);
            mapping[i] = pos;
        }
        return ProjectedRow.from(mapping).replaceRow(new IcebergRecordAsFlussRow(record));
    }

    private byte[] encodeValue(InternalRow row, LookupContext context) throws Exception {
        RowType rowType = context.valueRowType();
        InternalRow.FieldGetter[] getters = InternalRow.createFieldGetters(rowType);
        try (RowEncoder encoder = RowEncoder.create(tableConfig.getKvFormat(), rowType)) {
            encoder.startNewRow();
            for (int i = 0; i < getters.length; i++) {
                encoder.encodeField(i, getters[i].getFieldOrNull(row));
            }
            return ValueEncoder.encodeValue(context.schemaId(), encoder.finishRow());
        }
    }
}
