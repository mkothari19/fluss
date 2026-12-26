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

import org.apache.fluss.utils.IOUtils;

import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.types.Types;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.fluss.lake.iceberg.utils.IcebergConversions.toPartition;
import static org.apache.fluss.lake.iceberg.utils.IcebergPartitionSpecUtils.isBucketTransform;
import static org.apache.fluss.utils.PartitionUtils.HISTORICAL_PARTITION_VALUE;
import static org.apache.fluss.utils.Preconditions.checkState;

/** Writes records and deletes for tables with equality fields. */
class GenericRecordDeltaWriter extends BaseTaskWriterAdapter {
    private final Schema schema;
    private final Schema deleteSchema;
    private final PartitionSpec partitionSpec;
    private final int bucket;
    private final @Nullable String historicalPartitionColumn;
    private final @Nullable GenericEqualityDeltaWriter fixedWriter;
    private final Map<String, GenericEqualityDeltaWriter> historicalWriters = new LinkedHashMap<>();
    private boolean closed;

    GenericRecordDeltaWriter(
            Table icebergTable,
            Schema deleteSchema,
            int[] equalityFieldIds,
            FileFormat format,
            OutputFileFactory fileFactory,
            long targetFileSize,
            @Nullable String partition,
            int bucket) {
        super(icebergTable, format, fileFactory, targetFileSize, equalityFieldIds);
        this.schema = icebergTable.schema();
        this.deleteSchema = deleteSchema;
        this.partitionSpec = icebergTable.spec();
        this.bucket = bucket;

        if (HISTORICAL_PARTITION_VALUE.equals(partition)) {
            this.historicalPartitionColumn = historicalPartitionColumn(schema, partitionSpec);
            this.fixedWriter = null;
        } else {
            this.historicalPartitionColumn = null;
            this.fixedWriter =
                    new GenericEqualityDeltaWriter(
                            toPartition(icebergTable, partition, bucket), schema, deleteSchema);
        }
    }

    @Override
    public void write(Record row) throws IOException {
        writerFor(row).write(row);
    }

    /** Deletes the row by position if written in this task, or by equality otherwise. */
    public void delete(Record row) throws IOException {
        writerFor(row).delete(row);
    }

    private GenericEqualityDeltaWriter writerFor(Record row) {
        checkState(!closed, "Iceberg delta writer is closed.");
        if (fixedWriter != null) {
            return fixedWriter;
        }

        // A historical Fluss bucket contains records for multiple retired business partitions.
        // Keep each original partition's delta writer for the task so deletes can still resolve
        // previously written rows in that partition to position deletes.
        Object value = row.getField(historicalPartitionColumn);
        checkState(
                value instanceof CharSequence,
                "Historical Iceberg row must contain a non-null string partition value.");
        String originalPartition = value.toString();
        checkState(
                !originalPartition.isEmpty() && !originalPartition.startsWith("__"),
                "Invalid original partition value for historical Iceberg write: %s.",
                originalPartition);
        return historicalWriters.computeIfAbsent(originalPartition, this::createHistoricalWriter);
    }

    private GenericEqualityDeltaWriter createHistoricalWriter(String originalPartition) {
        PartitionKey partitionKey = new PartitionKey(partitionSpec, schema);
        partitionKey.set(0, originalPartition);
        // Historical partition access does not permit bucket rescaling. Retain the authoritative
        // Fluss bucket, just as the normal Iceberg writer does.
        partitionKey.set(1, bucket);
        return new GenericEqualityDeltaWriter(partitionKey, schema, deleteSchema);
    }

    private static String historicalPartitionColumn(Schema schema, PartitionSpec spec) {
        List<PartitionField> fields = spec.fields();
        Set<Integer> identifiers = schema.identifierFieldIds();
        if (fields.size() != 2
                || !fields.get(0).transform().isIdentity()
                || !Types.StringType.get().equals(schema.findType(fields.get(0).sourceId()))
                || !isBucketTransform(fields.get(1))
                || identifiers.size() != 2
                || !identifiers.contains(fields.get(0).sourceId())
                || !identifiers.contains(fields.get(1).sourceId())
                || fields.get(0).sourceId() == fields.get(1).sourceId()) {
            throw new UnsupportedOperationException(
                    "Iceberg historical writes require one string identity partition and "
                            + "one non-partition primary-key column as the bucket key.");
        }
        return schema.findColumnName(fields.get(0).sourceId());
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        List<AutoCloseable> closeables = new ArrayList<>();
        if (fixedWriter != null) {
            closeables.add(fixedWriter::close);
        }
        for (GenericEqualityDeltaWriter writer : historicalWriters.values()) {
            closeables.add(writer::close);
        }
        closeables.add(super::close);
        try {
            IOUtils.closeAll(closeables);
        } catch (IOException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException("Failed to close Iceberg delta writers.", e);
        } finally {
            historicalWriters.clear();
        }
    }

    private class GenericEqualityDeltaWriter extends BaseEqualityDeltaWriter {
        private final InternalRecordWrapper wrapper;
        private final InternalRecordWrapper keyWrapper;

        private GenericEqualityDeltaWriter(
                PartitionKey partition, Schema schema, Schema eqDeleteSchema) {
            super(partition, schema, eqDeleteSchema);
            this.wrapper = new InternalRecordWrapper(schema.asStruct());
            this.keyWrapper = new InternalRecordWrapper(eqDeleteSchema.asStruct());
        }

        @Override
        protected StructLike asStructLike(Record record) {
            return wrapper.wrap(record);
        }

        @Override
        protected StructLike asStructLikeKey(Record record) {
            return keyWrapper.wrap(record);
        }
    }
}
