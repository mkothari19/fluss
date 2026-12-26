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

package org.apache.fluss.lake.iceberg;

import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.TableConfig;
import org.apache.fluss.lake.iceberg.lookup.HistoricalPartitionIndex;
import org.apache.fluss.lake.iceberg.lookup.IcebergScanBasedTableLookuper;
import org.apache.fluss.lake.iceberg.lookup.PersistentSnapshotPartitionIndex;
import org.apache.fluss.lake.iceberg.lookup.RocksDbSnapshotPartitionIndex;
import org.apache.fluss.lake.iceberg.source.IcebergLakeSource;
import org.apache.fluss.lake.iceberg.source.IcebergSplit;
import org.apache.fluss.lake.iceberg.tiering.IcebergLakeTieringFactory;
import org.apache.fluss.lake.lakestorage.LakeStorage;
import org.apache.fluss.lake.lakestorage.LakeTableLookuper;
import org.apache.fluss.lake.lakestorage.LakeTableLookuperManager;
import org.apache.fluss.lake.lakestorage.LakeTableLookuperManager.LookupCacheOptions;
import org.apache.fluss.lake.source.LakeSource;
import org.apache.fluss.lake.writer.LakeTieringFactory;
import org.apache.fluss.metadata.LakeLookupMode;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.utils.IOUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.fluss.utils.Preconditions.checkNotNull;
import static org.apache.fluss.utils.Preconditions.checkState;

/** Iceberg implementation of {@link LakeStorage}. */
public class IcebergLakeStorage implements LakeStorage {

    private final Configuration icebergConfig;

    public IcebergLakeStorage(Configuration configuration) {
        this.icebergConfig = configuration;
    }

    @Override
    public LakeTieringFactory<?, ?> createLakeTieringFactory() {
        return new IcebergLakeTieringFactory(icebergConfig);
    }

    @Override
    public IcebergLakeCatalog createLakeCatalog() {
        return new IcebergLakeCatalog(icebergConfig);
    }

    @Override
    public LakeSource<IcebergSplit> createLakeSource(TablePath tablePath, TableConfig tableConfig) {
        return new IcebergLakeSource(icebergConfig, tablePath);
    }

    @Override
    public LakeTableLookuperManager createLakeTableLookuperManager(
            String ioTmpDir, LookupCacheOptions options) {
        checkNotNull(options, "options must not be null.");
        return new IcebergLakeTableLookuperManager(options);
    }

    /** Creates scan-based lookupers with an optional shared persistent partition index. */
    private static final class IcebergLakeTableLookuperManager implements LakeTableLookuperManager {

        private static final Logger LOG =
                LoggerFactory.getLogger(IcebergLakeTableLookuperManager.class);

        private final HistoricalPartitionIndex partitionIndex;
        private boolean closed;

        private IcebergLakeTableLookuperManager(LookupCacheOptions options) {
            String engine =
                    System.getProperty(HistoricalPartitionIndex.ENGINE_PROPERTY, "hash").trim();
            if ("hash".equalsIgnoreCase(engine)) {
                partitionIndex =
                        PersistentSnapshotPartitionIndex.fromSystemProperties(
                                options.localCacheMaxBytes(), options.expireAfterAccess());
            } else if ("rocksdb".equalsIgnoreCase(engine)) {
                partitionIndex =
                        RocksDbSnapshotPartitionIndex.fromSystemProperties(
                                options.localCacheMaxBytes(), options.expireAfterAccess());
            } else {
                throw new IllegalArgumentException(
                        "Unsupported historical index engine: " + engine);
            }
        }

        @Override
        public synchronized LakeTableLookuper createLakeTableLookuper(
                TablePath tablePath, Context context) {
            checkState(!closed, "Iceberg lake lookuper manager has been closed.");
            if (context.tableConfig().getHistoricalLookupMode() != LakeLookupMode.SCAN) {
                throw new UnsupportedOperationException(
                        "Iceberg historical point lookup requires SCAN mode.");
            }
            return new IcebergScanBasedTableLookuper(
                    new Configuration(context.lakeConfiguration()),
                    tablePath,
                    context.tableConfig(),
                    partitionIndex,
                    context.diskWriteGuard());
        }

        @Override
        public void reconfigure(LookupCacheOptions options) {
            checkNotNull(options, "options must not be null.");
            partitionIndex.reconfigure(options.localCacheMaxBytes(), options.expireAfterAccess());
        }

        @Override
        public long fileCacheCapacityEvictions() {
            return partitionIndex.capacityEvictions();
        }

        @Override
        public synchronized void close() {
            if (!closed) {
                closed = true;
                if (partitionIndex.enabled()) {
                    LOG.info("Iceberg historical partition index: {}", partitionIndex.statistics());
                }
                IOUtils.closeQuietly(partitionIndex, "Iceberg persistent historical index");
            }
        }
    }
}
