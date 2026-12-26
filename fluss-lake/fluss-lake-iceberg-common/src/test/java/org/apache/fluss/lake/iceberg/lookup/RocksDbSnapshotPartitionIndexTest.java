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

import org.apache.fluss.lake.iceberg.lookup.PersistentSnapshotPartitionIndex.Scope;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests the actual Fluss RocksDB JNI, SST persistence, Bloom usefulness and safe rebuild rules. */
class RocksDbSnapshotPartitionIndexTest {

    @TempDir Path directory;

    private static final Scope SCOPE = new Scope("table-uuid", "ds", "20261226", "schema-1");
    private static final long BUDGET = 64L * 1024 * 1024;

    @Test
    void testSstAndBloomFilterSurviveReopen() throws Exception {
        try (RocksDbSnapshotPartitionIndex index = index(directory)) {
            assertThat(
                            index.lookupOrBuild(
                                            SCOPE,
                                            Collections.singletonList(1L),
                                            key(100),
                                            () -> {},
                                            sink -> {
                                                // Unsorted input: RocksDB creates sorted SSTs.
                                                for (int i = 4000; i >= 0; i -= 2) {
                                                    if (!sink.add(key(i), key(i))) {
                                                        return false;
                                                    }
                                                }
                                                return true;
                                            })
                                    .value)
                    .isEqualTo(key(100));
            assertThat(index.statistics()).contains("builds=1");
        }
        try (Stream<Path> files = Files.walk(directory)) {
            assertThat(files.anyMatch(p -> p.getFileName().toString().endsWith(".sst"))).isTrue();
        }
        try (RocksDbSnapshotPartitionIndex index = index(directory)) {
            assertThat(
                            index.lookupOrBuild(
                                            SCOPE,
                                            Collections.singletonList(1L),
                                            key(100),
                                            () -> {},
                                            sink -> {
                                                throw new AssertionError(
                                                        "Persistent SST must be reused.");
                                            })
                                    .value)
                    .isEqualTo(key(100));
            long before = index.ticker("BLOOM_FILTER_USEFUL");
            for (int i = 1; i < 4000; i += 2) {
                PersistentSnapshotPartitionIndex.Result result =
                        index.lookupOrBuild(
                                SCOPE,
                                Collections.singletonList(1L),
                                key(i),
                                () -> {},
                                sink -> {
                                    throw new AssertionError("Negative read must not rebuild.");
                                });
                assertThat(result.complete).isTrue();
                assertThat(result.value).isNull();
            }
            assertThat(before).isGreaterThanOrEqualTo(0);
            assertThat(index.ticker("BLOOM_FILTER_USEFUL")).isGreaterThan(before);
            assertThat(
                            index.lookupOrBuild(
                                            SCOPE,
                                            Arrays.asList(2L, 1L),
                                            key(100),
                                            () -> {},
                                            sink -> {
                                                throw new AssertionError(
                                                        "Verified REPLACE ancestor must be reused.");
                                            })
                                    .value)
                    .isEqualTo(key(100));
            assertThat(index.statistics()).contains("builds=0", "compactionReuses=1");

            assertThat(
                            index.lookupOrBuild(
                                            SCOPE,
                                            Collections.singletonList(3L),
                                            key(100),
                                            () -> {},
                                            sink -> sink.add(key(100), key(999)))
                                    .value)
                    .isEqualTo(key(999));
            assertThat(
                            index.lookupOrBuild(
                                            SCOPE,
                                            Collections.singletonList(4L),
                                            key(100),
                                            () -> {},
                                            sink -> true)
                                    .value)
                    .isNull();
        }
    }

    @Test
    void testDuplicateIncompleteAndCorruptSstNeverServeUnsafeMiss() throws Exception {
        try (RocksDbSnapshotPartitionIndex index = index(directory)) {
            assertThat(
                            index.lookupOrBuild(
                                            SCOPE,
                                            Collections.singletonList(1L),
                                            key(2),
                                            () -> {},
                                            sink ->
                                                    sink.add(key(2), key(2))
                                                            && sink.add(key(2), key(3)))
                                    .complete)
                    .isFalse();
            assertThat(
                            index.lookupOrBuild(
                                            SCOPE,
                                            Collections.singletonList(2L),
                                            key(2),
                                            () -> {},
                                            sink -> {
                                                sink.add(key(2), key(2));
                                                return false;
                                            })
                                    .complete)
                    .isFalse();
            assertThat(
                            index.lookupOrBuild(
                                            SCOPE,
                                            Collections.singletonList(3L),
                                            key(2),
                                            () -> {},
                                            sink -> sink.add(key(2), key(2)))
                                    .value)
                    .isEqualTo(key(2));
        }
        Path sst;
        try (Stream<Path> files = Files.walk(directory)) {
            sst =
                    files.filter(p -> p.getFileName().toString().endsWith(".sst"))
                            .findFirst()
                            .orElseThrow(() -> new AssertionError("Missing SST."));
        }
        try (RandomAccessFile file = new RandomAccessFile(sst.toFile(), "rw")) {
            file.seek(file.length() - 1);
            int last = file.read();
            file.seek(file.length() - 1);
            file.write(last ^ 1);
        }
        try (RocksDbSnapshotPartitionIndex index = index(directory)) {
            assertThat(
                            index.lookupOrBuild(
                                            SCOPE,
                                            Collections.singletonList(3L),
                                            key(2),
                                            () -> {},
                                            sink -> sink.add(key(2), key(9)))
                                    .value)
                    .isEqualTo(key(9));
            assertThat(index.statistics()).contains("invalidGenerations=1");
        }
    }

    @Test
    void testBudgetAndExclusiveDirectory() throws Exception {
        try (RocksDbSnapshotPartitionIndex index =
                new RocksDbSnapshotPartitionIndex(
                        directory, 1024, Duration.ofHours(1), 8L * 1024 * 1024, 10)) {
            assertThat(
                            index.lookupOrBuild(
                                            SCOPE,
                                            Collections.singletonList(1L),
                                            key(1),
                                            () -> {},
                                            sink -> {
                                                throw new AssertionError(
                                                        "Tiny budget must bypass.");
                                            })
                                    .complete)
                    .isFalse();
        }
        try (RocksDbSnapshotPartitionIndex primary = index(directory);
                RocksDbSnapshotPartitionIndex competing = index(directory)) {
            assertThat(
                            primary.lookupOrBuild(
                                            SCOPE,
                                            Collections.singletonList(1L),
                                            key(1),
                                            () -> {},
                                            sink -> sink.add(key(1), key(1)))
                                    .complete)
                    .isTrue();
            assertThatThrownBy(
                            () ->
                                    competing.lookupOrBuild(
                                            SCOPE,
                                            Collections.singletonList(1L),
                                            key(1),
                                            () -> {},
                                            sink -> {
                                                throw new AssertionError(
                                                        "Competing owner cannot build.");
                                            }))
                    .isInstanceOfAny(IOException.class, OverlappingFileLockException.class);
        }
    }

    private RocksDbSnapshotPartitionIndex index(Path path) {
        return new RocksDbSnapshotPartitionIndex(
                path, BUDGET, Duration.ofHours(1), 8L * 1024 * 1024, 10);
    }

    private static byte[] key(int number) {
        return ByteBuffer.allocate(4).putInt(number).array();
    }
}
