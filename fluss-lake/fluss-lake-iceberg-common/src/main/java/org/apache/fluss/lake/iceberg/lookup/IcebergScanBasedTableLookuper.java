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

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.data.IcebergGenericReader;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantReadWriteLock;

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
 * files. When the optional shared index is enabled, a complete snapshot-scoped partition may be
 * indexed on a dedicated persistent local filesystem.
 *
 * <p>Concurrent historical worker requests use independent immutable table metadata and
 * request-local scan state. The lifecycle lock only excludes close; the catalog initializer runs
 * once.
 */
public class IcebergScanBasedTableLookuper implements LakeTableLookuper {

    private static final Logger LOG = LoggerFactory.getLogger(IcebergScanBasedTableLookuper.class);
    private static final int MAX_INDEX_FILES = 2048;
    private static final int MAX_INDEX_ROWS = 2_000_000;

    private final Configuration icebergConfig;
    private final TablePath tablePath;
    private final TableConfig tableConfig;
    private final @Nullable HistoricalPartitionIndex partitionIndexCache;
    private final Runnable indexWriteGuard;

    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock(true);
    private final Object catalogInitLock = new Object();
    private volatile @Nullable Catalog catalog;
    private boolean closed;

    /** Creates a scan-based Iceberg lookuper. */
    public IcebergScanBasedTableLookuper(
            Configuration icebergConfig, TablePath tablePath, TableConfig tableConfig) {
        this(icebergConfig, tablePath, tableConfig, null, () -> {});
    }

    /** Creates a lookuper with an optional manager-owned snapshot partition index. */
    public IcebergScanBasedTableLookuper(
            Configuration icebergConfig,
            TablePath tablePath,
            TableConfig tableConfig,
            @Nullable HistoricalPartitionIndex partitionIndexCache,
            Runnable indexWriteGuard) {
        this.partitionIndexCache = partitionIndexCache;
        this.indexWriteGuard = checkNotNull(indexWriteGuard, "indexWriteGuard must not be null.");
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

    private final AtomicInteger activeLookups = new AtomicInteger();
    private final AtomicInteger peakConcurrentLookups = new AtomicInteger();
    private final LongAdder lookupCount = new LongAdder();
    private final LongAdder lockWaitNanos = new LongAdder();
    private final LongAdder serviceNanos = new LongAdder();
    private final LongAdder metadataNanos = new LongAdder();
    private final LongAdder planningNanos = new LongAdder();
    private final LongAdder dataTasksOpened = new LongAdder();
    private final LongAdder plannedDataBytes = new LongAdder();
    private final LongAdder referencedDeleteBytes = new LongAdder();

    private static final class LookupTiming {
        private long metadata;
        private long planning;
        private long tasks;
        private long bytes;
        private long deletes;
    }

    // Called only under the shared lifecycle lease. Do not retain a mutable Table across calls.
    private Table loadPinnedTable() {
        Catalog current = catalog;
        if (current == null) {
            synchronized (catalogInitLock) {
                current = catalog;
                if (current == null) {
                    current = IcebergCatalogUtils.createIcebergCatalog(icebergConfig);
                    catalog = current;
                }
            }
        }
        Table loaded = current.loadTable(toIceberg(tablePath));
        checkState(loaded instanceof HasTableOperations, "Unsupported Iceberg table operations.");
        TableOperations ops = ((HasTableOperations) loaded).operations();
        TableMetadata metadata = ops.refresh();
        EncryptionManager encryption = ops.encryption();
        return new BaseTable(
                new StaticTableOperations(metadata, ops.io()) {
                    @Override
                    public EncryptionManager encryption() {
                        return encryption;
                    }
                },
                loaded.name());
    }

    @Override
    public @Nullable byte[] lookup(byte[] key, LookupContext context) throws Exception {
        return lookupInternal(key, context, null);
    }

    /**
     * Captures an explicit snapshot identity chosen by the caller, never implicitly the head. A
     * separate coordinator must supply the registered lake snapshot and Fluss read boundary.
     */
    public IcebergSnapshotPin pinSnapshot(long snapshotId, LookupContext context) {
        lifecycle.readLock().lock();
        try {
            checkState(!closed, "Iceberg scan-based lookuper has been closed.");
            checkNotNull(context, "context must not be null.");
            Table table = loadPinnedTable();
            Snapshot snapshot = table.snapshot(snapshotId);
            checkState(snapshot != null, "Pinned Iceberg snapshot is unavailable: %s", snapshotId);
            checkState(
                    Objects.equals(snapshot.schemaId(), table.schema().schemaId()),
                    "Pinned Iceberg snapshot has an incompatible schema: %s",
                    snapshotId);
            // Conservative initial contract: no partition-spec evolution within the pinned
            // snapshot.
            for (ManifestFile manifest : snapshot.allManifests(table.io())) {
                checkState(
                        manifest.partitionSpecId() == table.spec().specId(),
                        "Pinned Iceberg snapshot has an incompatible partition spec: %s",
                        snapshotId);
            }
            return new IcebergSnapshotPin(
                    table.uuid().toString(),
                    snapshotId,
                    table.schema().schemaId(),
                    table.spec().specId(),
                    context.schemaId(),
                    context.valueRowType().asSerializableString(),
                    tableConfig.getKvFormat().toString(),
                    tableConfig.getKvFormatVersion().toString());
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    /**
     * Looks up a key at the exact serialized Iceberg pin. Unavailable or incompatible snapshots
     * fail before consulting the persistent index; latest-state fallback is forbidden.
     */
    public @Nullable byte[] lookupAtSnapshot(
            byte[] key, LookupContext context, IcebergSnapshotPin pin) throws Exception {
        return lookupInternal(key, context, checkNotNull(pin, "pin must not be null."));
    }

    private @Nullable byte[] lookupInternal(
            byte[] key, LookupContext context, @Nullable IcebergSnapshotPin pin) throws Exception {
        long arrivalNanos = System.nanoTime();
        lifecycle.readLock().lock();
        try {
            checkNotNull(key, "key must not be null.");
            checkNotNull(context, "context must not be null.");
            checkState(!closed, "Iceberg scan-based lookuper has been closed.");
            long startNanos = System.nanoTime();
            long wait = startNanos - arrivalNanos;
            LookupTiming timing = new LookupTiming();
            int active = activeLookups.incrementAndGet();
            peakConcurrentLookups.accumulateAndGet(active, Math::max);
            try {
                long metadataStart = System.nanoTime();
                Table table;
                try {
                    table = loadPinnedTable();
                } finally {
                    timing.metadata = System.nanoTime() - metadataStart;
                }
                Snapshot snapshot =
                        pin == null ? table.currentSnapshot() : validatePin(table, context, pin);
                if (snapshot == null) {
                    return null;
                }
                return scanLookup(table, key, context, snapshot, timing);
            } catch (Exception e) {
                if (ExceptionUtils.findThrowable(e, IOException.class).isPresent()) {
                    throw new KvStorageException(
                            "Failed to scan historical data from Iceberg for " + tablePath + ".",
                            e);
                }
                throw e;
            } finally {
                long service = System.nanoTime() - startNanos;
                activeLookups.decrementAndGet();
                lookupCount.increment();
                lockWaitNanos.add(wait);
                serviceNanos.add(service);
                metadataNanos.add(timing.metadata);
                planningNanos.add(timing.planning);
                dataTasksOpened.add(timing.tasks);
                plannedDataBytes.add(timing.bytes);
                referencedDeleteBytes.add(timing.deletes);
                context.lookupMetricRecorder().recordLookup(service, false);
                if (LOG.isDebugEnabled()) {
                    LOG.debug(
                            "Iceberg lookup table={} lockWaitNs={} serviceNs={} localCallNs={} "
                                    + "metadataNs={} planningNs={} dataTasks={} "
                                    + "plannedDataBytes={} referencedDeleteBytes={}",
                            tablePath,
                            wait,
                            service,
                            wait + service,
                            timing.metadata,
                            timing.planning,
                            timing.tasks,
                            timing.bytes,
                            timing.deletes);
                }
            }
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    @Override
    public void requestRefresh() {
        // Each lookup refreshes the table metadata and plans a new snapshot scan.
    }

    @Override
    public void close() {
        lifecycle.writeLock().lock();
        try {
            if (!closed) {
                closed = true;
                LOG.info(
                        "Iceberg lookup totals table={} calls={} peakConcurrentLookups={} "
                                + "lockWaitNs={} serviceNs={} "
                                + "metadataNs={} planningNs={} dataTasks={} plannedDataBytes={} "
                                + "referencedDeleteBytes={}",
                        tablePath,
                        lookupCount.sum(),
                        peakConcurrentLookups.get(),
                        lockWaitNanos.sum(),
                        serviceNanos.sum(),
                        metadataNanos.sum(),
                        planningNanos.sum(),
                        dataTasksOpened.sum(),
                        plannedDataBytes.sum(),
                        referencedDeleteBytes.sum());
                if (catalog instanceof AutoCloseable) {
                    IOUtils.closeQuietly(
                            (AutoCloseable) catalog, "Iceberg historical lookup catalog");
                }
                catalog = null;
            }
        } finally {
            lifecycle.writeLock().unlock();
        }
    }

    private Snapshot validatePin(Table table, LookupContext context, IcebergSnapshotPin pin) {
        checkState(
                pin.tableUuid.equals(table.uuid().toString()),
                "Pinned Iceberg table identity changed");
        Snapshot snapshot = table.snapshot(pin.snapshotId);
        checkState(snapshot != null, "Pinned Iceberg snapshot is unavailable: %s", pin.snapshotId);
        checkState(
                Objects.equals(snapshot.schemaId(), pin.icebergSchemaId)
                        && table.schema().schemaId() == pin.icebergSchemaId
                        && table.spec().specId() == pin.specId,
                "Pinned Iceberg schema or partition spec changed");
        checkState(
                context.schemaId() == pin.flussSchemaId
                        && context.valueRowType().asSerializableString().equals(pin.rowType)
                        && tableConfig.getKvFormat().toString().equals(pin.kvFormat)
                        && tableConfig.getKvFormatVersion().toString().equals(pin.kvFormatVersion),
                "Pinned Fluss row encoding changed");
        return snapshot;
    }

    private @Nullable byte[] scanLookup(
            Table table, byte[] key, LookupContext context, Snapshot snapshot, LookupTiming timing)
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

        Schema projection = new Schema(fields);
        KeyEncoder keyEncoder =
                KeyEncoder.ofPrimaryKeyEncoder(rowType, keyFields, tableConfig, true);
        if (partitionIndexCache != null && partitionIndexCache.enabled()) {

            try {
                PersistentSnapshotPartitionIndex.Scope scope =
                        new PersistentSnapshotPartitionIndex.Scope(
                                table.uuid().toString(),
                                table.location(),
                                tablePath.toString(),
                                partitionName,
                                partitionValue,
                                keyName,
                                Integer.toString(schema.schemaId()),
                                Integer.toString(table.spec().specId()),
                                Short.toString(context.schemaId()),
                                rowType.asSerializableString(),
                                tableConfig.getKvFormat().toString(),
                                tableConfig.getKvFormatVersion().toString());
                PersistentSnapshotPartitionIndex.Result indexed =
                        partitionIndexCache.lookupOrBuild(
                                scope,
                                reusableSnapshots(table, snapshot),
                                key,
                                indexWriteGuard,
                                sink ->
                                        buildPartitionIndex(
                                                table,
                                                snapshot.snapshotId(),
                                                partitionName,
                                                partitionValue,
                                                partitionIndex,
                                                projection,
                                                keyEncoder,
                                                context,
                                                sink,
                                                timing));
                if (indexed.complete) {
                    return indexed.value;
                }
            } catch (Exception e) {
                // Index population is optional. A failed full-partition scan must never be
                // interpreted as a missing key or prevent the existing point-scan path.
                LOG.debug("Unable to build historical partition index for {}.", tablePath, e);
            }
        }

        TableScan scan =
                table.newScan()
                        .useSnapshot(snapshot.snapshotId())
                        .filter(filter)
                        .project(projection);
        IcebergGenericReader reader = new IcebergGenericReader(scan, true);

        byte[] result = null;
        try (CloseableIterable<FileScanTask> tasks = timedPlanFiles(scan, timing)) {
            Iterator<FileScanTask> iterator = timedIterator(tasks, timing);
            FileScanTask task;
            while ((task = nextPlannedTask(iterator, timing)) != null) {
                recordScanTask(task, timing);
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

    /**
     * Exact pinned snapshot first; only traverse documented data-preserving replacements. Missing
     * or schema-incompatible ancestry ends the search, never guesses a generation.
     */
    private static List<Long> reusableSnapshots(Table table, Snapshot snapshot) {
        List<Long> ids = new ArrayList<>();
        ids.add(snapshot.snapshotId());
        Snapshot child = snapshot;
        while (ids.size() < 64
                && DataOperations.REPLACE.equals(child.operation())
                && child.parentId() != null
                && child.schemaId() != null) {
            Snapshot parent = table.snapshot(child.parentId());
            if (parent == null
                    || !Objects.equals(parent.schemaId(), child.schemaId())
                    || ids.contains(parent.snapshotId())) {
                break;
            }
            ids.add(parent.snapshotId());
            child = parent;
        }
        return ids;
    }

    private boolean buildPartitionIndex(
            Table table,
            long snapshotId,
            String partitionName,
            String partitionValue,
            int partitionIndex,
            Schema projection,
            KeyEncoder keyEncoder,
            LookupContext context,
            PersistentSnapshotPartitionIndex.Sink sink,
            LookupTiming timing)
            throws Exception {
        TableScan scan =
                table.newScan()
                        .useSnapshot(snapshotId)
                        .filter(Expressions.equal(partitionName, partitionValue))
                        .project(projection);
        IcebergGenericReader reader = new IcebergGenericReader(scan, true);
        int files = 0;
        int rows = 0;
        try (CloseableIterable<FileScanTask> tasks = timedPlanFiles(scan, timing)) {
            Iterator<FileScanTask> iterator = timedIterator(tasks, timing);
            FileScanTask task;
            while ((task = nextPlannedTask(iterator, timing)) != null) {
                if (++files > MAX_INDEX_FILES) {
                    return false;
                }
                recordScanTask(task, timing);
                try (CloseableIterator<Record> records = reader.open(task).iterator()) {
                    while (records.hasNext()) {
                        if (++rows > MAX_INDEX_ROWS) {
                            return false;
                        }
                        InternalRow row = projectRow(records.next(), context.valueRowType());
                        if (row.isNullAt(partitionIndex)
                                || !partitionValue.equals(
                                        row.getString(partitionIndex).toString())) {
                            continue;
                        }
                        // The Iceberg reader applies equality/position deletes in this snapshot.
                        // Only publish the map after all planned files have been read.
                        if (!sink.add(keyEncoder.encodeKey(row), encodeValue(row, context))) {
                            return false;
                        }
                    }
                }
            }
        }
        return true;
    }

    private CloseableIterable<FileScanTask> timedPlanFiles(TableScan scan, LookupTiming timing) {
        long start = System.nanoTime();
        try {
            return scan.planFiles();
        } finally {
            timing.planning += System.nanoTime() - start;
        }
    }

    private Iterator<FileScanTask> timedIterator(
            CloseableIterable<FileScanTask> tasks, LookupTiming timing) {
        long start = System.nanoTime();
        try {
            return tasks.iterator();
        } finally {
            timing.planning += System.nanoTime() - start;
        }
    }

    private @Nullable FileScanTask nextPlannedTask(
            Iterator<FileScanTask> iterator, LookupTiming timing) {
        long start = System.nanoTime();
        try {
            return iterator.hasNext() ? iterator.next() : null;
        } finally {
            timing.planning += System.nanoTime() - start;
        }
    }

    private void recordScanTask(FileScanTask task, LookupTiming timing) {
        timing.tasks++;
        timing.bytes += task.length();
        for (DeleteFile deleteFile : task.deletes()) {
            timing.deletes += deleteFile.fileSizeInBytes();
        }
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
