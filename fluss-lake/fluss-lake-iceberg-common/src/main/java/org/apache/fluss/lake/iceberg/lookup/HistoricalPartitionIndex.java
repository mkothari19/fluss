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

import java.io.IOException;
import java.time.Duration;
import java.util.List;

/** Shared contract for immutable snapshot-scoped historical index engines. */
public interface HistoricalPartitionIndex extends AutoCloseable {

    String ENGINE_PROPERTY = "fluss.iceberg.historical.partition-index.engine";

    boolean enabled();

    PersistentSnapshotPartitionIndex.Result lookupOrBuild(
            PersistentSnapshotPartitionIndex.Scope scope,
            List<Long> snapshots,
            byte[] key,
            Runnable writeGuard,
            PersistentSnapshotPartitionIndex.Loader loader)
            throws Exception;

    void reconfigure(long maxBytes, Duration expiration);

    long capacityEvictions();

    String statistics();

    @Override
    void close() throws IOException;
}
