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
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

/** Independent executable storage-layer checks; no external dependencies. */
public final class PersistentIndexSmoke {
    private static final long BUDGET = 16L * 1024 * 1024;
    private static final byte[] KEY = {1, 2};
    private static final byte[] COLLISION = {0, 33};
    private static final byte[] VALUE = {3, 4};
    private static final byte[] UPDATED = {5, 6};
    private static final PersistentSnapshotPartitionIndex.Scope SCOPE =
            new PersistentSnapshotPartitionIndex.Scope("uuid-1", "partition-1", "schema-1");

    private PersistentIndexSmoke() {}

    public static void main(String[] args) throws Exception {
        Path root = Files.createTempDirectory("fluss-persistent-index-smoke");
        try {
            run(root);
        } finally {
            try (Stream<Path> files = Files.walk(root)) {
                for (Path p :
                        files.sorted(java.util.Comparator.reverseOrder()).toArray(Path[]::new)) {
                    Files.deleteIfExists(p);
                }
            }
        }
    }

    public static void run(Path root) throws Exception {
        restartAndSnapshots(root.resolve("restart"));
        rejectIncomplete(root.resolve("incomplete"));
        corruptAndRecover(root.resolve("corrupt"));
        concurrency(root.resolve("concurrent"));
        limitsAndExpiry(root.resolve("limits"));
        guardAndEviction(root.resolve("guard"));
        System.out.println("PASS: persistent storage checks (6 scenario groups)");
    }

    private static void restartAndSnapshots(Path dir) throws Exception {
        AtomicInteger builds = new AtomicInteger();
        try (PersistentSnapshotPartitionIndex index = index(dir)) {
            check(
                    index.lookupOrBuild(
                            SCOPE,
                            Collections.singletonList(11L),
                            KEY,
                            () -> {},
                            sink -> {
                                builds.incrementAndGet();
                                return sink.add(KEY, VALUE) && sink.add(COLLISION, UPDATED);
                            }),
                    VALUE,
                    "cold build");
            check(
                    index.lookupOrBuild(
                            SCOPE,
                            Collections.singletonList(11L),
                            COLLISION,
                            () -> {},
                            sink -> {
                                throw new AssertionError("Unexpected rebuild");
                            }),
                    UPDATED,
                    "hash collision");
            check(
                    index.lookupOrBuild(
                            SCOPE,
                            Collections.singletonList(11L),
                            new byte[] {99},
                            () -> {},
                            sink -> {
                                throw new AssertionError("Unexpected rebuild");
                            }),
                    null,
                    "authoritative negative");
        }
        try (PersistentSnapshotPartitionIndex index = index(dir)) {
            check(
                    index.lookupOrBuild(
                            SCOPE,
                            Collections.singletonList(11L),
                            KEY,
                            () -> {},
                            sink -> {
                                throw new AssertionError("Restart must reuse");
                            }),
                    VALUE,
                    "restart reuse");
            check(
                    index.lookupOrBuild(
                            SCOPE,
                            Arrays.asList(22L, 11L),
                            KEY,
                            () -> {},
                            sink -> {
                                throw new AssertionError("Replace must reuse");
                            }),
                    VALUE,
                    "verified replace ancestor supplied");
            check(
                    index.lookupOrBuild(
                            SCOPE,
                            Collections.singletonList(33L),
                            KEY,
                            () -> {},
                            sink -> {
                                builds.incrementAndGet();
                                return sink.add(KEY, UPDATED);
                            }),
                    UPDATED,
                    "data-changing snapshot");
            check(
                    index.lookupOrBuild(
                            SCOPE,
                            Collections.singletonList(44L),
                            KEY,
                            () -> {},
                            sink -> {
                                builds.incrementAndGet();
                                return true;
                            }),
                    null,
                    "deleted key in complete empty generation");
            check(
                    index.lookupOrBuild(
                            SCOPE,
                            Collections.singletonList(11L),
                            KEY,
                            () -> {},
                            sink -> {
                                throw new AssertionError("Retained rollback generation");
                            }),
                    VALUE,
                    "exact rollback snapshot");
            PersistentSnapshotPartitionIndex.Scope recreated =
                    new PersistentSnapshotPartitionIndex.Scope("uuid-2", "partition-1", "schema-1");
            check(
                    index.lookupOrBuild(
                            recreated,
                            Collections.singletonList(11L),
                            KEY,
                            () -> {},
                            sink -> {
                                builds.incrementAndGet();
                                return sink.add(KEY, UPDATED);
                            }),
                    UPDATED,
                    "table recreation isolation");
            PersistentSnapshotPartitionIndex.Scope otherPartition =
                    new PersistentSnapshotPartitionIndex.Scope("uuid-1", "partition-2", "schema-1");
            check(
                    index.lookupOrBuild(
                            otherPartition,
                            Collections.singletonList(11L),
                            KEY,
                            () -> {},
                            sink -> {
                                builds.incrementAndGet();
                                return true;
                            }),
                    null,
                    "partition isolation");
            PersistentSnapshotPartitionIndex.Scope changedSchema =
                    new PersistentSnapshotPartitionIndex.Scope("uuid-1", "partition-1", "schema-2");
            check(
                    index.lookupOrBuild(
                            changedSchema,
                            Collections.singletonList(11L),
                            KEY,
                            () -> {},
                            sink -> {
                                builds.incrementAndGet();
                                return sink.add(KEY, UPDATED);
                            }),
                    UPDATED,
                    "schema isolation");
            require(builds.get() == 6, "Expected exactly six builds");
            require(index.statistics().contains("compactionReuses=1"), "Replace reuse counter");
        }
        System.out.println(
                "PASS: cold/warm/restart/replace/update/delete/rollback/isolation/collision");
    }

    private static void rejectIncomplete(Path dir) throws Exception {
        try (PersistentSnapshotPartitionIndex index = index(dir)) {
            require(
                    !index.lookupOrBuild(
                                    SCOPE,
                                    Collections.singletonList(1L),
                                    KEY,
                                    () -> {},
                                    sink -> {
                                        sink.add(KEY, VALUE);
                                        return false;
                                    })
                            .complete,
                    "Incomplete image cannot answer");
            require(
                    !index.lookupOrBuild(
                                    SCOPE,
                                    Collections.singletonList(2L),
                                    KEY,
                                    () -> {},
                                    sink -> sink.add(KEY, VALUE) && sink.add(KEY, UPDATED))
                            .complete,
                    "Duplicate key cannot publish");
            try {
                index.lookupOrBuild(
                        SCOPE,
                        Collections.singletonList(3L),
                        KEY,
                        () -> {},
                        sink -> {
                            sink.add(KEY, VALUE);
                            throw new IOException("Injected failure");
                        });
                throw new AssertionError("Expected failure");
            } catch (IOException expected) {
                require(
                        "Injected failure".equals(expected.getMessage()),
                        "Expected injected error");
            }
            require(count(dir, ".idx") == 0, "No partial generations");
            require(count(dir, ".tmp") == 0, "No temporary leftovers");
        }
        System.out.println("PASS: duplicate, incomplete build, scan failure and cleanup");
    }

    private static void corruptAndRecover(Path dir) throws Exception {
        try (PersistentSnapshotPartitionIndex index = index(dir)) {
            check(
                    index.lookupOrBuild(
                            SCOPE,
                            Collections.singletonList(1L),
                            KEY,
                            () -> {},
                            sink -> sink.add(KEY, VALUE)),
                    VALUE,
                    "build");
        }
        // Simulates a crash before atomic publication, then corrupts a complete header.
        Files.write(dir.resolve("fluss-pk-abandoned.tmp"), VALUE);
        Path complete;
        try (Stream<Path> files = Files.list(dir)) {
            complete = files.filter(p -> p.toString().endsWith(".idx")).findFirst().get();
        }
        try (RandomAccessFile file = new RandomAccessFile(complete.toFile(), "rw")) {
            file.seek(0);
            file.writeInt(0);
        }
        try (PersistentSnapshotPartitionIndex index = index(dir)) {
            check(
                    index.lookupOrBuild(
                            SCOPE,
                            Collections.singletonList(1L),
                            KEY,
                            () -> {},
                            sink -> sink.add(KEY, UPDATED)),
                    UPDATED,
                    "Corrupt generation rebuilt");
            require(count(dir, ".tmp") == 0, "abandoned temporary cleaned after ownership lock");
        }
        // A row corruption must not be interpreted as a key miss.
        try (RandomAccessFile file = new RandomAccessFile(complete.toFile(), "rw")) {
            file.seek(file.length() - 1);
            int last = file.read();
            file.seek(file.length() - 1);
            file.write(last ^ 1);
        }
        try (PersistentSnapshotPartitionIndex index = index(dir)) {
            check(
                    index.lookupOrBuild(
                            SCOPE,
                            Collections.singletonList(1L),
                            KEY,
                            () -> {},
                            sink -> sink.add(KEY, VALUE)),
                    VALUE,
                    "Corrupt row rebuilt");
        }
        System.out.println("PASS: crash residue, header corruption, row checksum corruption");
    }

    private static void concurrency(Path dir) throws Exception {
        try (PersistentSnapshotPartitionIndex owner = index(dir);
                PersistentSnapshotPartitionIndex competitor = index(dir)) {
            CountDownLatch started = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicReference<Throwable> error = new AtomicReference<>();
            Thread thread =
                    new Thread(
                            () -> {
                                try {
                                    check(
                                            owner.lookupOrBuild(
                                                    SCOPE,
                                                    Collections.singletonList(1L),
                                                    KEY,
                                                    () -> {},
                                                    sink -> {
                                                        started.countDown();
                                                        if (!release.await(5, TimeUnit.SECONDS)) {
                                                            throw new IOException(
                                                                    "Test barrier timeout");
                                                        }
                                                        return sink.add(KEY, VALUE);
                                                    }),
                                            VALUE,
                                            "Concurrent builder");
                                } catch (Throwable t) {
                                    error.set(t);
                                }
                            });
            thread.start();
            try {
                require(started.await(5, TimeUnit.SECONDS), "Builder started");
                require(
                        !owner.lookupOrBuild(
                                        SCOPE,
                                        Collections.singletonList(1L),
                                        KEY,
                                        () -> {},
                                        sink -> {
                                            throw new AssertionError("Competing build");
                                        })
                                .complete,
                        "Same process concurrent request must fall back");
                boolean rejectedOwner = false;
                try {
                    competitor.lookupOrBuild(
                            SCOPE,
                            Collections.singletonList(1L),
                            KEY,
                            () -> {},
                            sink -> {
                                throw new AssertionError("Two owners");
                            });
                } catch (IOException | java.nio.channels.OverlappingFileLockException expected) {
                    rejectedOwner = true;
                }
                require(rejectedOwner, "Competing directory owner prevented");
            } finally {
                release.countDown();
                thread.join(6000);
            }
            require(!thread.isAlive() && error.get() == null, "Builder completed: " + error.get());
        }
        System.out.println("PASS: competing request fallback and exclusive directory ownership");
    }

    private static void limitsAndExpiry(Path dir) throws Exception {
        try (PersistentSnapshotPartitionIndex index = index(dir)) {
            // Total budget below the fixed bucket directory causes safe bypass.
            index.reconfigure(1024, Duration.ofHours(1));
            require(
                    !index.lookupOrBuild(
                                    SCOPE,
                                    Collections.singletonList(1L),
                                    KEY,
                                    () -> {},
                                    sink -> {
                                        throw new AssertionError("Budget bypass");
                                    })
                            .complete,
                    "Tiny budget");
            index.reconfigure(BUDGET, Duration.ofHours(1));
            require(
                    !index.lookupOrBuild(
                                    SCOPE,
                                    Collections.singletonList(1L),
                                    KEY,
                                    () -> {},
                                    sink -> sink.add(KEY, new byte[9 * 1024 * 1024]))
                            .complete,
                    "Oversized generation");
            check(
                    index.lookupOrBuild(
                            SCOPE,
                            Collections.singletonList(2L),
                            KEY,
                            () -> {},
                            sink -> sink.add(KEY, VALUE)),
                    VALUE,
                    "Complete generation");
        }
        try (Stream<Path> files = Files.list(dir)) {
            for (Path p : files.filter(f -> f.toString().endsWith(".idx")).toArray(Path[]::new)) {
                Files.setLastModifiedTime(p, FileTime.fromMillis(1));
            }
        }
        try (PersistentSnapshotPartitionIndex index = index(dir)) {
            check(
                    index.lookupOrBuild(
                            SCOPE,
                            Collections.singletonList(2L),
                            KEY,
                            () -> {},
                            sink -> sink.add(KEY, UPDATED)),
                    UPDATED,
                    "Expired generation rebuilt");
        }
        System.out.println("PASS: capacity bypass, oversized generation, idle expiry");
    }

    private static void guardAndEviction(Path dir) throws Exception {
        Path denied = dir.resolve("denied");
        try (PersistentSnapshotPartitionIndex index = index(denied)) {
            try {
                index.lookupOrBuild(
                        SCOPE,
                        Collections.singletonList(1L),
                        KEY,
                        () -> {
                            throw new IllegalStateException("write denied");
                        },
                        sink -> {
                            throw new AssertionError("Denied guard ran loader");
                        });
                throw new AssertionError("Expected guard rejection");
            } catch (IllegalStateException expected) {
                require("write denied".equals(expected.getMessage()), "Expected guard error");
            }
            require(!Files.exists(denied), "Denied guard must not create directory");
        }
        try (PersistentSnapshotPartitionIndex index =
                new PersistentSnapshotPartitionIndex(null, BUDGET, Duration.ofHours(1))) {
            require(
                    !index.lookupOrBuild(
                                    SCOPE,
                                    Collections.singletonList(1L),
                                    KEY,
                                    () -> {
                                        throw new AssertionError("Disabled index invoked guard");
                                    },
                                    sink -> {
                                        throw new AssertionError("Disabled index ran loader");
                                    })
                            .complete,
                    "Disabled index safe bypass");
        }
        Path evict = dir.resolve("evict");
        try (PersistentSnapshotPartitionIndex index =
                new PersistentSnapshotPartitionIndex(
                        evict, 2L * 1024 * 1024, Duration.ofHours(1))) {
            for (long id = 1; id <= 3; id++) {
                check(
                        index.lookupOrBuild(
                                SCOPE,
                                Collections.singletonList(id),
                                KEY,
                                () -> {},
                                sink -> sink.add(KEY, VALUE)),
                        VALUE,
                        "Bounded generation publication");
            }
            require(index.capacityEvictions() >= 1, "Capacity eviction occurred");
            require(count(evict, ".idx") <= 2, "Disk capacity reservation respected");
        }
        System.out.println("PASS: write guard, disabled index, actual budget eviction");
    }

    private static PersistentSnapshotPartitionIndex index(Path path) {
        return new PersistentSnapshotPartitionIndex(path, BUDGET, Duration.ofHours(1));
    }

    private static long count(Path dir, String suffix) throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(p -> p.toString().endsWith(suffix)).count();
        }
    }

    private static void check(
            PersistentSnapshotPartitionIndex.Result result, byte[] expected, String context) {
        require(result.complete && Arrays.equals(result.value, expected), context);
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
