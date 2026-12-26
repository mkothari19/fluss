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
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileTime;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.zip.CRC32;

/**
 * Optional immutable disk-backed index of live historical rows. One complete partition image is
 * published atomically for a snapshot and encoding identity. The stored values, not physical file
 * positions, allow verified data-preserving rewrite ancestors to be reused.
 *
 * <p>One manager owns a dedicated directory on a persistent local filesystem. The directory lock
 * prevents another manager from cleaning or replacing files in use. A failed or incomplete index is
 * never an authoritative miss. Iceberg remains the source of truth.
 */
public final class PersistentSnapshotPartitionIndex implements HistoricalPartitionIndex {

    public static final String DIRECTORY_PROPERTY = "fluss.iceberg.historical.partition-index.dir";

    private static final int MAGIC = 0x464c5049;
    private static final int VERSION = 1;
    private static final int BUCKETS = 65536;
    private static final int HEADER_BYTES = 56;
    private static final int SLOT_BYTES = 12;
    private static final int DATA_START = HEADER_BYTES + BUCKETS * SLOT_BYTES;
    private static final int MAX_FIELD_BYTES = 16 * 1024 * 1024;
    private static final int MAX_FILES = 128;
    private static final int MAX_CHAIN = 256;
    private static final int MAX_REJECTED = 256;
    private static final String PREFIX = "fluss-pk-";
    private static final Result BYPASS = new Result(false, null);

    private final Path directory;
    private final ReentrantLock lock = new ReentrantLock();
    private final ReentrantReadWriteLock readerLifecycle = new ReentrantReadWriteLock(true);
    private volatile boolean directoryReady;
    private final Map<String, Boolean> rejected = new LinkedHashMap<>();
    private FileChannel lockChannel;
    private FileLock directoryLock;
    private volatile long maxBytes;
    private volatile long expiryMillis;
    private volatile boolean dirty = true;
    private volatile boolean closed;
    private final AtomicLong hits = new AtomicLong();
    private final AtomicLong negativeHits = new AtomicLong();
    private final AtomicLong compactionReuses = new AtomicLong();
    private long builds;
    private long evictions;
    private long fallbacks;
    private long invalidFiles;
    private long failedAttempts;
    private final AtomicLong busyBypasses = new AtomicLong();
    private final AtomicLong warmReads = new AtomicLong();
    private final AtomicInteger activeWarmReads = new AtomicInteger();
    private final AtomicInteger peakWarmReads = new AtomicInteger();

    /** Creates a persistent file index with bounded disk resources. */
    public PersistentSnapshotPartitionIndex(Path directory, long maxBytes, Duration expiration) {
        this.directory = directory;
        reconfigure(maxBytes, expiration);
    }

    /** Disabled unless a dedicated absolute local PVC directory is explicitly configured. */
    public static PersistentSnapshotPartitionIndex fromSystemProperties(
            long maxBytes, Duration expiration) {
        String configured = System.getProperties().getProperty(DIRECTORY_PROPERTY, "").trim();
        Path path = configured.isEmpty() ? null : Paths.get(configured);
        if (path != null && !path.isAbsolute()) {
            throw new IllegalArgumentException(DIRECTORY_PROPERTY + " must be an absolute path.");
        }
        return new PersistentSnapshotPartitionIndex(path, maxBytes, expiration);
    }

    @Override
    public boolean enabled() {
        return directory != null;
    }

    /** Stable, unambiguous scope across lookuper and TabletServer restarts. */
    public static final class Scope {
        private final String[] identity;

        /** Constructs a stable identity for a table, partition and row encoding. */
        public Scope(String... identity) {
            this.identity = identity.clone();
        }

        byte[] digest(long snapshot) {
            MessageDigest digest = sha256();
            for (String item : identity) {
                byte[] bytes = item.getBytes(StandardCharsets.UTF_8);
                digest.update(ByteBuffer.allocate(4).putInt(bytes.length).array());
                digest.update(bytes);
            }
            digest.update(ByteBuffer.allocate(8).putLong(snapshot).array());
            return digest.digest();
        }
    }

    /** Accepts live key-value records during index construction. */
    @FunctionalInterface
    public interface Sink {
        boolean add(byte[] key, byte[] value) throws IOException;
    }

    /** Loads a complete partition from a pinned Iceberg snapshot. */
    @FunctionalInterface
    public interface Loader {
        boolean load(Sink sink) throws Exception;
    }

    /** A null value is an authoritative negative lookup only when complete is true. */
    public static final class Result {
        public final boolean complete;
        public final byte[] value;

        Result(boolean complete, byte[] value) {
            this.complete = complete;
            this.value = value;
        }
    }

    /**
     * snapshots[0] is the pinned snapshot. Remaining IDs must be verified replacement-only
     * ancestors from the caller. If busy, another lookup may use the baseline point scan.
     */
    public Result lookupOrBuild(
            Scope scope, List<Long> snapshots, byte[] key, Runnable writeGuard, Loader loader)
            throws Exception {
        if (!enabled() || snapshots.isEmpty()) {
            return BYPASS;
        }
        Result warm = lookupPublished(scope, snapshots, key);
        if (warm != null) {
            return warm;
        }
        if (!lock.tryLock()) {
            busyBypasses.incrementAndGet();
            return BYPASS;
        }
        try {
            if (closed || maxBytes / 2 < DATA_START || key.length > MAX_FIELD_BYTES) {
                return bypass();
            }
            openDirectory(writeGuard);
            if (dirty) {
                trim(maxBytes, MAX_FILES);
                dirty = false;
            }
            for (int i = 0; i < snapshots.size(); i++) {
                byte[] digest = scope.digest(snapshots.get(i));
                Path file = file(digest);
                if (!Files.isRegularFile(file)) {
                    continue;
                }
                if (expired(file)) {
                    deleteGeneration(file);
                    continue;
                }
                byte[] value;
                try (RandomAccessFile input = new RandomAccessFile(file.toFile(), "r")) {
                    validateHeader(input, digest);
                    value = find(input, key);
                } catch (IOException corrupt) {
                    // Never convert a damaged index into a negative lookup.
                    invalidFiles++;
                    deleteGeneration(file);
                    continue;
                }
                try {
                    Files.setLastModifiedTime(
                            file, FileTime.fromMillis(System.currentTimeMillis()));
                } catch (IOException ignored) {
                    // Access timestamp is only eviction bookkeeping.
                }
                if (value == null) {
                    negativeHits.incrementAndGet();
                } else {
                    hits.incrementAndGet();
                }
                if (i > 0) {
                    compactionReuses.incrementAndGet();
                }
                return new Result(true, value);
            }
            byte[] digest = scope.digest(snapshots.get(0));
            Path target = file(digest);
            String id = target.getFileName().toString();
            if (rejected.containsKey(id)) {
                return bypass();
            }
            writeGuard.run();
            long buildLimit = maxBytes / 2;
            // Reserve room for the unpublished file, including its bucket directory.
            trim(maxBytes - buildLimit, MAX_FILES - 1);
            Path tmp = Files.createTempFile(directory, PREFIX, ".tmp");
            try {
                byte[] value;
                try (RandomAccessFile output = new RandomAccessFile(tmp.toFile(), "rw")) {
                    Builder builder = new Builder(output, buildLimit);
                    if (!loader.load(builder::add) || builder.rejected) {
                        rememberRejected(id);
                        return bypass();
                    }
                    writeHeader(output, digest);
                    output.getFD().sync();
                    value = find(output, key);
                }
                readerLifecycle.writeLock().lock();
                try {
                    Files.move(
                            tmp,
                            target,
                            StandardCopyOption.ATOMIC_MOVE,
                            StandardCopyOption.REPLACE_EXISTING);
                } finally {
                    readerLifecycle.writeLock().unlock();
                }
                builds++;
                return new Result(true, value);
            } finally {
                Files.deleteIfExists(tmp);
            }
        } catch (Exception failure) {
            failedAttempts++;
            throw failure;
        } finally {
            lock.unlock();
        }
    }

    // Every request has its own file cursor. The lease prevents deletion/replacement
    // during a read; an ongoing build of a different generation does not block this path.
    private Result lookupPublished(Scope scope, List<Long> snapshots, byte[] key) {
        try {
            if (!readerLifecycle.readLock().tryLock(0, TimeUnit.NANOSECONDS)) {
                return null;
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return null;
        }
        try {
            if (closed
                    || dirty
                    || !directoryReady
                    || maxBytes / 2 < DATA_START
                    || key.length > MAX_FIELD_BYTES) {
                return null;
            }
            for (int i = 0; i < snapshots.size(); i++) {
                byte[] digest = scope.digest(snapshots.get(i));
                Path file = file(digest);
                try {
                    if (!Files.isRegularFile(file) || expired(file)) {
                        continue;
                    }
                    byte[] value;
                    int active = activeWarmReads.incrementAndGet();
                    peakWarmReads.accumulateAndGet(active, Math::max);
                    try (RandomAccessFile input = new RandomAccessFile(file.toFile(), "r")) {
                        validateHeader(input, digest);
                        value = find(input, key);
                    } finally {
                        activeWarmReads.decrementAndGet();
                    }
                    try {
                        Files.setLastModifiedTime(
                                file, FileTime.fromMillis(System.currentTimeMillis()));
                    } catch (IOException ignored) {
                        // Access timestamp is only eviction bookkeeping.
                    }
                    if (value == null) {
                        negativeHits.incrementAndGet();
                    } else {
                        hits.incrementAndGet();
                    }
                    if (i > 0) {
                        compactionReuses.incrementAndGet();
                    }
                    warmReads.incrementAndGet();
                    return new Result(true, value);
                } catch (IOException invalid) {
                    // Recheck under the mutation lock or fall back to Iceberg.
                    return null;
                }
            }
            return null;
        } finally {
            readerLifecycle.readLock().unlock();
        }
    }

    private void deleteGeneration(Path file) throws IOException {
        readerLifecycle.writeLock().lock();
        try {
            Files.deleteIfExists(file);
        } finally {
            readerLifecycle.writeLock().unlock();
        }
    }

    @Override
    public void reconfigure(long maxBytes, Duration expiration) {
        if (maxBytes <= 0 || expiration.isZero() || expiration.isNegative()) {
            throw new IllegalArgumentException("Invalid disk index resource limits.");
        }
        lock.lock();
        try {
            this.maxBytes = maxBytes;
            this.expiryMillis = Math.max(1, expiration.toMillis());
            rejected.clear();
            dirty = true;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public long capacityEvictions() {
        lock.lock();
        try {
            return evictions;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public String statistics() {
        lock.lock();
        try {
            return "hits="
                    + hits.get()
                    + ", negativeHits="
                    + negativeHits.get()
                    + ", builds="
                    + builds
                    + ", compactionReuses="
                    + compactionReuses.get()
                    + ", capacityEvictions="
                    + evictions
                    + ", fallbacks="
                    + fallbacks
                    + ", warmReads="
                    + warmReads.get()
                    + ", peakConcurrentWarmReads="
                    + peakWarmReads.get()
                    + ", busyBypasses="
                    + busyBypasses.get()
                    + ", invalidFiles="
                    + invalidFiles
                    + ", failedAttempts="
                    + failedAttempts;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void close() throws IOException {
        lock.lock();
        readerLifecycle.writeLock().lock();
        try {
            closed = true;
            directoryReady = false;
            if (directoryLock != null) {
                directoryLock.release();
                directoryLock = null;
            }
            if (lockChannel != null) {
                lockChannel.close();
                lockChannel = null;
            }
            // Complete generations deliberately remain on the PVC.
        } finally {
            readerLifecycle.writeLock().unlock();
            lock.unlock();
        }
    }

    private void openDirectory(Runnable guard) throws IOException {
        if (directoryLock != null) {
            return;
        }
        guard.run();
        Files.createDirectories(directory);
        FileChannel channel =
                FileChannel.open(
                        directory.resolve(".fluss-pk.lock"),
                        StandardOpenOption.CREATE,
                        StandardOpenOption.WRITE);
        try {
            FileLock acquired = channel.tryLock();
            if (acquired == null) {
                throw new IOException("Historical index directory already owned.");
            }
            try (DirectoryStream<Path> ssts =
                    Files.newDirectoryStream(directory, "fluss-sst-*.db")) {
                if (ssts.iterator().hasNext()) {
                    throw new IOException("Choose a separate directory for the hash index engine.");
                }
            }
            // Only the lock owner may remove abandoned build files.
            try (DirectoryStream<Path> paths =
                    Files.newDirectoryStream(directory, PREFIX + "*.tmp")) {
                for (Path path : paths) {
                    Files.deleteIfExists(path);
                }
            }
            lockChannel = channel;
            directoryLock = acquired;
            directoryReady = true;
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
    }

    private void trim(long targetBytes, int targetCount) throws IOException {
        List<Path> existing = new ArrayList<>();
        long total = 0;
        try (DirectoryStream<Path> files = Files.newDirectoryStream(directory, PREFIX + "*.idx")) {
            for (Path file : files) {
                if (!file.getFileName().toString().matches("fluss-pk-[0-9a-f]{64}\\.idx")) {
                    continue;
                }
                if (expired(file)) {
                    deleteGeneration(file);
                } else {
                    existing.add(file);
                    total = Math.addExact(total, Files.size(file));
                }
            }
        }
        Map<Path, Long> timestamps = new HashMap<>();
        for (Path path : existing) {
            timestamps.put(path, lastModified(path));
        }
        existing.sort(Comparator.comparingLong(timestamps::get));
        int rows = existing.size();
        for (Path file : existing) {
            if (total <= targetBytes && rows <= targetCount) {
                break;
            }
            long size = Files.size(file);
            deleteGeneration(file);
            total -= size;
            rows--;
            evictions++;
        }
    }

    private long lastModified(Path path) {
        try {
            return Files.getLastModifiedTime(path).toMillis();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private boolean expired(Path file) throws IOException {
        return System.currentTimeMillis() - Files.getLastModifiedTime(file).toMillis()
                >= expiryMillis;
    }

    private void rememberRejected(String id) {
        if (rejected.size() >= MAX_REJECTED) {
            rejected.remove(rejected.keySet().iterator().next());
        }
        rejected.put(id, true);
    }

    private Result bypass() {
        fallbacks++;
        return BYPASS;
    }

    private Path file(byte[] digest) {
        StringBuilder name = new StringBuilder(PREFIX);
        for (byte b : digest) {
            name.append(Character.forDigit((b >>> 4) & 15, 16));
            name.append(Character.forDigit(b & 15, 16));
        }
        return directory.resolve(name + ".idx");
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    // Header: magic, format, bucket count, scope digest, recorded file length, CRC.
    private static void writeHeader(RandomAccessFile out, byte[] digest) throws IOException {
        byte[] header =
                ByteBuffer.allocate(HEADER_BYTES - 4)
                        .putInt(MAGIC)
                        .putInt(VERSION)
                        .putInt(BUCKETS)
                        .put(digest)
                        .putLong(out.length())
                        .array();
        out.seek(0);
        out.write(header);
        out.writeInt(crc(header));
    }

    private static void validateHeader(RandomAccessFile in, byte[] expected) throws IOException {
        byte[] header = new byte[HEADER_BYTES - 4];
        in.readFully(header);
        if (in.readInt() != crc(header)) {
            throw new IOException("Invalid index header checksum.");
        }
        ByteBuffer fields = ByteBuffer.wrap(header);
        byte[] digest = new byte[32];
        if (fields.getInt() != MAGIC || fields.getInt() != VERSION || fields.getInt() != BUCKETS) {
            throw new IOException("Unknown index format.");
        }
        fields.get(digest);
        if (!Arrays.equals(digest, expected)
                || fields.getLong() != in.length()
                || in.length() < DATA_START) {
            throw new IOException("Index identity or length mismatch.");
        }
    }

    private static int bucket(byte[] key) {
        int hash = Arrays.hashCode(key);
        return (hash ^ (hash >>> 16)) & (BUCKETS - 1);
    }

    private static long head(RandomAccessFile file, int bucket) throws IOException {
        file.seek(HEADER_BYTES + (long) bucket * SLOT_BYTES);
        long offset = file.readLong();
        int checksum = file.readInt();
        // Empty slots are also checksummed; zeroing a populated slot must not create a miss.
        if (checksum != slotCrc(bucket, offset) || (offset != 0 && offset < DATA_START)) {
            throw new IOException("Invalid bucket slot.");
        }
        return offset;
    }

    private static int slotCrc(int bucket, long offset) {
        return crc(ByteBuffer.allocate(12).putInt(bucket).putLong(offset).array());
    }

    private static int crc(byte[]... parts) {
        CRC32 crc = new CRC32();
        for (byte[] part : parts) {
            crc.update(part);
        }
        return (int) crc.getValue();
    }

    private static byte[] find(RandomAccessFile file, byte[] key) throws IOException {
        int bucket = bucket(key);
        long cursor = head(file, bucket);
        long upper = file.length();
        int links = 0;
        while (cursor != 0) {
            if (++links > MAX_CHAIN || cursor < DATA_START || cursor > upper - 20) {
                throw new IOException("Invalid or excessively long hash chain.");
            }
            file.seek(cursor);
            byte[] rowHeader = new byte[16];
            file.readFully(rowHeader);
            ByteBuffer fields = ByteBuffer.wrap(rowHeader);
            long next = fields.getLong();
            int keySize = fields.getInt();
            int valueSize = fields.getInt();
            if (keySize < 0
                    || valueSize < 0
                    || keySize > MAX_FIELD_BYTES
                    || valueSize > MAX_FIELD_BYTES
                    || 20L + keySize + valueSize > upper - cursor
                    || (next != 0 && (next < DATA_START || next >= cursor))) {
                throw new IOException("Invalid indexed row bounds.");
            }
            byte[] storedKey = new byte[keySize];
            byte[] value = new byte[valueSize];
            file.readFully(storedKey);
            file.readFully(value);
            if (file.readInt() != crc(rowHeader, storedKey, value) || bucket(storedKey) != bucket) {
                throw new IOException("Invalid indexed row checksum.");
            }
            if (Arrays.equals(storedKey, key)) {
                return value;
            }
            upper = cursor;
            cursor = next;
        }
        return null;
    }

    private static final class Builder {
        private final RandomAccessFile file;
        private final long limit;
        private boolean rejected;

        private Builder(RandomAccessFile file, long limit) throws IOException {
            this.file = file;
            this.limit = limit;
            file.setLength(DATA_START);
            ByteBuffer slots = ByteBuffer.allocate(BUCKETS * SLOT_BYTES);
            for (int i = 0; i < BUCKETS; i++) {
                slots.putLong(0).putInt(slotCrc(i, 0));
            }
            file.seek(HEADER_BYTES);
            file.write(slots.array());
        }

        private boolean add(byte[] key, byte[] value) throws IOException {
            long offset = file.length();
            if (rejected
                    || key.length > MAX_FIELD_BYTES
                    || value.length > MAX_FIELD_BYTES
                    || 20L + key.length + value.length > limit - offset
                    || find(file, key) != null) {
                rejected = true;
                return false;
            }
            int bucket = bucket(key);
            long next = head(file, bucket);
            byte[] header =
                    ByteBuffer.allocate(16)
                            .putLong(next)
                            .putInt(key.length)
                            .putInt(value.length)
                            .array();
            file.seek(offset);
            file.write(header);
            file.write(key);
            file.write(value);
            file.writeInt(crc(header, key, value));
            file.seek(HEADER_BYTES + (long) bucket * SLOT_BYTES);
            file.writeLong(offset);
            file.writeInt(slotCrc(bucket, offset));
            return true;
        }
    }
}
