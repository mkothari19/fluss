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

import org.apache.fluss.lake.iceberg.lookup.PersistentSnapshotPartitionIndex.Loader;
import org.apache.fluss.lake.iceberg.lookup.PersistentSnapshotPartitionIndex.Result;
import org.apache.fluss.lake.iceberg.lookup.PersistentSnapshotPartitionIndex.Scope;

import io.github.fluss_contrib.rocksdb.BlockBasedTableConfig;
import io.github.fluss_contrib.rocksdb.BloomFilter;
import io.github.fluss_contrib.rocksdb.CompressionType;
import io.github.fluss_contrib.rocksdb.FlushOptions;
import io.github.fluss_contrib.rocksdb.LRUCache;
import io.github.fluss_contrib.rocksdb.Options;
import io.github.fluss_contrib.rocksdb.ReadOptions;
import io.github.fluss_contrib.rocksdb.RocksDB;
import io.github.fluss_contrib.rocksdb.RocksDBException;
import io.github.fluss_contrib.rocksdb.Statistics;
import io.github.fluss_contrib.rocksdb.TickerType;
import io.github.fluss_contrib.rocksdb.WriteOptions;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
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
import java.util.stream.Stream;

/**
 * Optional persistent historical index backed by Fluss's existing RocksDB JNI.
 *
 * <p>One immutable RocksDB generation per partition/snapshot/encoding scope. The build accepts
 * unsorted rows; RocksDB sorts and flushes them to SSTs with whole-key Bloom filters. Published
 * generations are read-only; replacement-only snapshot ancestry is supplied by the same Iceberg
 * lookuper as for the hash engine.
 */
public final class RocksDbSnapshotPartitionIndex implements HistoricalPartitionIndex {
    public static final String CACHE_BYTES_PROPERTY =
            "fluss.iceberg.historical.partition-index.rocksdb.block-cache-bytes";
    public static final String BLOOM_BITS_PROPERTY =
            "fluss.iceberg.historical.partition-index.rocksdb.bloom-bits-per-key";

    private static final long WRITE_BUFFER_BYTES = 4L * 1024 * 1024;
    private static final long MIN_BUILD_BYTES = 8L * 1024 * 1024;
    private static final int MAX_GENERATIONS = 128;
    private static final int MAX_OPEN_GENERATIONS = 4;
    private static final int MAX_FILE_ENTRIES = 4096;
    private static final int MAX_FIELD_BYTES = 16 * 1024 * 1024;
    private static final String PREFIX = "fluss-sst-";
    private static final String READY = "FLUSS-READY";
    private static final int MARKER_MAGIC = 0x46535231;
    private static final byte[] META_KEY = {0};
    private static final Result BYPASS = new Result(false, null);

    private final Path directory;
    private final long blockCacheBytes;
    private final double bloomBits;
    private final ReentrantLock lock = new ReentrantLock();
    // Mutations hold the build mutex and an exclusive reader lease; published
    // RocksDB handles are shared by workers taking a read lease.
    private final ReentrantReadWriteLock readerLifecycle = new ReentrantReadWriteLock(true);
    private final Map<Path, OpenDb> readers = new HashMap<>();
    private final Map<String, Boolean> rejected = new LinkedHashMap<>();
    private final AtomicLong busyBypasses = new AtomicLong();
    private final AtomicLong warmReads = new AtomicLong();
    private final AtomicInteger activeWarmReads = new AtomicInteger();
    private final AtomicInteger peakWarmReads = new AtomicInteger();

    private LRUCache blockCache;
    private BloomFilter bloomFilter;
    private Statistics statistics;
    private FileChannel lockChannel;
    private FileLock directoryLock;
    private volatile long maxBytes;
    private volatile long expiryMillis;
    private volatile boolean closed;
    private volatile boolean dirty = true;
    private long builds;
    private final AtomicLong hits = new AtomicLong();
    private final AtomicLong negativeHits = new AtomicLong();
    private final AtomicLong compactionReuses = new AtomicLong();
    private long evictions;
    private long invalidGenerations;
    private long fallbacks;
    private long failedAttempts;

    /** Creates a persistent RocksDB index with bounded native cache resources. */
    public RocksDbSnapshotPartitionIndex(
            Path directory,
            long maxBytes,
            Duration expiration,
            long blockCacheBytes,
            double bloomBits) {
        if (blockCacheBytes <= 0
                || !Double.isFinite(bloomBits)
                || bloomBits < 0
                || bloomBits > 30) {
            throw new IllegalArgumentException("Invalid RocksDB block-cache or Bloom settings.");
        }
        this.directory = directory;
        this.blockCacheBytes = blockCacheBytes;
        this.bloomBits = bloomBits;
        reconfigure(maxBytes, expiration);
    }

    /** The same directory setting as hash mode, but use a separate volume/path for each run. */
    public static RocksDbSnapshotPartitionIndex fromSystemProperties(
            long maxBytes, Duration expiration) {
        String configured =
                System.getProperties()
                        .getProperty(PersistentSnapshotPartitionIndex.DIRECTORY_PROPERTY, "")
                        .trim();
        Path path = configured.isEmpty() ? null : Paths.get(configured);
        if (path != null && !path.isAbsolute()) {
            throw new IllegalArgumentException("Persistent index directory must be absolute.");
        }
        return new RocksDbSnapshotPartitionIndex(
                path,
                maxBytes,
                expiration,
                Long.parseLong(
                        System.getProperties().getProperty(CACHE_BYTES_PROPERTY, "33554432")),
                Double.parseDouble(System.getProperties().getProperty(BLOOM_BITS_PROPERTY, "10")));
    }

    @Override
    public boolean enabled() {
        return directory != null;
    }

    @Override
    public Result lookupOrBuild(
            Scope scope, List<Long> snapshots, byte[] key, Runnable guard, Loader loader)
            throws Exception {
        if (!enabled() || snapshots.isEmpty()) {
            return BYPASS;
        }
        Result warm = lookupOpenGeneration(scope, snapshots, key);
        if (warm != null) {
            return warm;
        }
        if (!lock.tryLock()) {
            busyBypasses.incrementAndGet();
            return BYPASS;
        }
        try {
            if (closed || maxBytes / 2 < MIN_BUILD_BYTES || key.length > MAX_FIELD_BYTES) {
                return bypass();
            }
            openDirectory(guard);
            if (dirty) {
                trim(maxBytes, MAX_GENERATIONS);
                dirty = false;
            }
            for (int i = 0; i < snapshots.size(); i++) {
                byte[] digest = scope.digest(snapshots.get(i));
                Path path = generation(digest);
                if (!Files.isDirectory(path)) {
                    continue;
                }
                if (expired(path)) {
                    remove(path);
                    continue;
                }
                try {
                    byte[] value = reader(path, digest).get(rowKey(key));
                    touch(path);
                    if (value == null) {
                        negativeHits.incrementAndGet();
                    } else {
                        hits.incrementAndGet();
                    }
                    if (i > 0) {
                        compactionReuses.incrementAndGet();
                    }
                    return new Result(true, value);
                } catch (IOException | RocksDBException invalid) {
                    invalidGenerations++;
                    remove(path);
                }
            }
            byte[] digest = scope.digest(snapshots.get(0));
            Path target = generation(digest);
            String id = target.getFileName().toString();
            if (rejected.containsKey(id)) {
                return bypass();
            }
            guard.run();
            long limit = maxBytes / 2;
            trim(maxBytes - limit, MAX_GENERATIONS - 1);
            Path temp = Files.createTempDirectory(directory, PREFIX + "build-");
            try {
                // A marker lives in a reserved key namespace. The rows are prefixed with 1.
                try (Options options = options(true);
                        RocksDB db = RocksDB.open(options, temp.toString());
                        WriteOptions write = new WriteOptions().setDisableWAL(true);
                        ReadOptions read = new ReadOptions().setVerifyChecksums(true);
                        FlushOptions flush = new FlushOptions().setWaitForFlush(true)) {
                    Builder builder = new Builder(db, write, read, temp, limit);
                    if (!loader.load(builder::add) || builder.rejected) {
                        rememberRejected(id);
                        return bypass();
                    }
                    db.put(write, META_KEY, digest);
                    db.flush(flush);
                }
                // Whole-generation seal covers the immutable SSTs and manifest metadata.
                writeSeal(temp, digest);
                if (treeSize(temp) > limit) {
                    rememberRejected(id);
                    return bypass();
                }
                Files.move(temp, target, StandardCopyOption.ATOMIC_MOVE);
                builds++;
                try {
                    byte[] value = reader(target, digest).get(rowKey(key));
                    touch(target);
                    return new Result(true, value);
                } catch (IOException | RocksDBException invalid) {
                    remove(target);
                    throw invalid;
                }
            } finally {
                deleteTree(temp);
            }
        } catch (LinkageError e) {
            failedAttempts++;
            throw new IOException("RocksDB JNI is unavailable to historical index.", e);
        } catch (Exception e) {
            failedAttempts++;
            throw e;
        } finally {
            lock.unlock();
        }
    }

    // No global build lock on the hot path. A lease prevents JNI close/eviction while
    // this request is in RocksDB.get. Null means no usable open reader, not a key miss.
    private Result lookupOpenGeneration(Scope scope, List<Long> snapshots, byte[] key) {
        try {
            if (!readerLifecycle.readLock().tryLock(0, TimeUnit.NANOSECONDS)) {
                return null;
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return null;
        }
        try {
            if (closed || dirty || maxBytes / 2 < MIN_BUILD_BYTES || key.length > MAX_FIELD_BYTES) {
                return null;
            }
            for (int i = 0; i < snapshots.size(); i++) {
                Path path = generation(scope.digest(snapshots.get(i)));
                OpenDb db = readers.get(path);
                if (db == null || expired(path)) {
                    continue;
                }
                try {
                    byte[] value;
                    int active = activeWarmReads.incrementAndGet();
                    peakWarmReads.accumulateAndGet(active, Math::max);
                    try {
                        value = db.get(rowKey(key));
                    } finally {
                        activeWarmReads.decrementAndGet();
                    }
                    touch(path);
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
                } catch (RocksDBException invalid) {
                    // The mutation path will recheck and retire the bad generation.
                    // If it is busy, the caller scans Iceberg instead.
                    return null;
                }
            }
            return null;
        } finally {
            readerLifecycle.readLock().unlock();
        }
    }

    @Override
    public void reconfigure(long maxBytes, Duration expiration) {
        if (maxBytes <= 0 || expiration.isZero() || expiration.isNegative()) {
            throw new IllegalArgumentException("Invalid persistent index resource limits.");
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
            return "engine=rocksdb, builds="
                    + builds
                    + ", hits="
                    + hits.get()
                    + ", negativeHits="
                    + negativeHits.get()
                    + ", compactionReuses="
                    + compactionReuses.get()
                    + ", capacityEvictions="
                    + evictions
                    + ", invalidGenerations="
                    + invalidGenerations
                    + ", fallbacks="
                    + fallbacks
                    + ", failedAttempts="
                    + failedAttempts
                    + ", warmReads="
                    + warmReads.get()
                    + ", peakConcurrentWarmReads="
                    + peakWarmReads.get()
                    + ", busyBypasses="
                    + busyBypasses.get()
                    + ", bloomBitsPerKey="
                    + bloomBits
                    + ", bloomUseful="
                    + ticker("BLOOM_FILTER_USEFUL")
                    + ", bloomFullPositive="
                    + ticker("BLOOM_FILTER_FULL_POSITIVE")
                    + ", bloomFullTruePositive="
                    + ticker("BLOOM_FILTER_FULL_TRUE_POSITIVE")
                    + ", blockCacheHit="
                    + ticker("BLOCK_CACHE_HIT")
                    + ", blockCacheMiss="
                    + ticker("BLOCK_CACHE_MISS")
                    + ", blockCacheUsageBytes="
                    + (blockCache == null ? 0 : blockCache.getUsage());
        } finally {
            lock.unlock();
        }
    }

    /** A missing native ticker is reported as unavailable (-1), never as a measured zero. */
    public long ticker(String name) {
        lock.lock();
        try {
            if (statistics == null) {
                return -1;
            }
            try {
                return statistics.getTickerCount(TickerType.valueOf(name));
            } catch (IllegalArgumentException unavailable) {
                return -1;
            }
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void close() throws IOException {
        lock.lock();
        try {
            closed = true;
            closeReaders();
            closeNative();
            try {
                if (directoryLock != null) {
                    directoryLock.release();
                    directoryLock = null;
                }
            } finally {
                if (lockChannel != null) {
                    lockChannel.close();
                    lockChannel = null;
                }
            }
        } finally {
            lock.unlock();
        }
    }

    private void openDirectory(Runnable guard) throws IOException {
        if (directoryLock != null) {
            return;
        }
        guard.run();
        Files.createDirectories(directory);
        // Same ownership lock as hash engine. Do not mix their persisted generations.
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
            try (DirectoryStream<Path> hashes =
                    Files.newDirectoryStream(directory, "fluss-pk-*.idx")) {
                if (hashes.iterator().hasNext()) {
                    throw new IOException("Choose a separate directory for the RocksDB engine.");
                }
            }
            try (DirectoryStream<Path> builds =
                    Files.newDirectoryStream(directory, PREFIX + "build-*")) {
                for (Path path : builds) {
                    deleteTree(path);
                }
            }
            RocksDB.loadLibrary();
            blockCache = new LRUCache(blockCacheBytes);
            bloomFilter = bloomBits > 0 ? new BloomFilter(bloomBits) : null;
            statistics = new Statistics();
            lockChannel = channel;
            directoryLock = acquired;
        } catch (IOException | RuntimeException | LinkageError e) {
            closeNative();
            channel.close();
            throw e;
        }
    }

    private Options options(boolean writing) {
        BlockBasedTableConfig tableConfig =
                new BlockBasedTableConfig()
                        .setWholeKeyFiltering(bloomFilter != null)
                        .setBlockCache(blockCache)
                        .setCacheIndexAndFilterBlocks(true)
                        .setCacheIndexAndFilterBlocksWithHighPriority(true);
        if (bloomFilter != null) {
            tableConfig.setFilterPolicy(bloomFilter);
        }
        return new Options()
                .setCreateIfMissing(writing)
                .setMaxOpenFiles(32)
                .setKeepLogFileNum(2)
                .setMaxLogFileSize(1024 * 1024)
                .setWriteBufferSize(WRITE_BUFFER_BYTES)
                .setMaxWriteBufferNumber(2)
                .setDisableAutoCompactions(!writing)
                .setCompressionType(CompressionType.LZ4_COMPRESSION)
                .setStatistics(statistics)
                .setTableFormatConfig(tableConfig);
    }

    // Only called while holding the global build/mutation lock.
    private OpenDb reader(Path path, byte[] digest) throws IOException, RocksDBException {
        readerLifecycle.readLock().lock();
        try {
            OpenDb cached = readers.get(path);
            if (cached != null) {
                return cached;
            }
        } finally {
            readerLifecycle.readLock().unlock();
        }
        // Validation and open happen outside the exclusive lease, so current readers keep running.
        validateSeal(path, digest);
        Options options = options(false);
        RocksDB db = null;
        OpenDb opened = null;
        try {
            db = RocksDB.openReadOnly(options, path.toString());
            opened = new OpenDb(options, db);
            if (!Arrays.equals(opened.get(META_KEY), digest)) {
                throw new IOException("RocksDB index identity mismatch.");
            }
            readerLifecycle.writeLock().lock();
            try {
                while (readers.size() >= MAX_OPEN_GENERATIONS) {
                    Path oldest =
                            readers.keySet().stream()
                                    .min(Comparator.comparingLong(this::modified))
                                    .get();
                    readers.remove(oldest).close();
                }
                readers.put(path, opened);
                return opened;
            } finally {
                readerLifecycle.writeLock().unlock();
            }
        } catch (IOException | RocksDBException | RuntimeException e) {
            if (opened != null) {
                opened.close();
            } else {
                if (db != null) {
                    db.close();
                }
                options.close();
            }
            throw e;
        }
    }

    private void closeReaders() {
        readerLifecycle.writeLock().lock();
        try {
            for (OpenDb db : readers.values()) {
                db.close();
            }
            readers.clear();
        } finally {
            readerLifecycle.writeLock().unlock();
        }
    }

    private void closeNative() {
        if (statistics != null) {
            statistics.close();
            statistics = null;
        }
        if (bloomFilter != null) {
            bloomFilter.close();
            bloomFilter = null;
        }
        if (blockCache != null) {
            blockCache.close();
            blockCache = null;
        }
    }

    private void trim(long targetBytes, int targetCount) throws IOException {
        List<Path> existing = new ArrayList<>();
        long total = 0;
        try (DirectoryStream<Path> dirs = Files.newDirectoryStream(directory, PREFIX + "*.db")) {
            for (Path path : dirs) {
                if (!path.getFileName().toString().matches("fluss-sst-[0-9a-f]{64}\\.db")) {
                    continue;
                }
                if (expired(path)) {
                    remove(path);
                } else {
                    existing.add(path);
                    total = Math.addExact(total, treeSize(path));
                }
            }
        }
        Map<Path, Long> timestamps = new HashMap<>();
        for (Path path : existing) {
            timestamps.put(path, modified(path));
        }
        existing.sort(Comparator.comparingLong(timestamps::get));
        int count = existing.size();
        for (Path path : existing) {
            if (total <= targetBytes && count <= targetCount) {
                break;
            }
            long size = treeSize(path);
            remove(path);
            total -= size;
            count--;
            evictions++;
        }
    }

    private void remove(Path path) throws IOException {
        readerLifecycle.writeLock().lock();
        try {
            OpenDb opened = readers.remove(path);
            if (opened != null) {
                opened.close();
            }
        } finally {
            readerLifecycle.writeLock().unlock();
        }
        // No new reader can open a retired generation while the mutation lock is held.
        deleteTree(path);
    }

    private boolean expired(Path path) {
        return System.currentTimeMillis() - modified(path) >= expiryMillis;
    }

    private long modified(Path path) {
        try {
            return Files.getLastModifiedTime(path.resolve(READY)).toMillis();
        } catch (IOException e) {
            return 0;
        }
    }

    private void touch(Path path) {
        try {
            Files.setLastModifiedTime(
                    path.resolve(READY), FileTime.fromMillis(System.currentTimeMillis()));
        } catch (IOException ignored) {
            // Touch affects only eviction bookkeeping.
        }
    }

    private void rememberRejected(String id) {
        if (rejected.size() >= 256) {
            rejected.remove(rejected.keySet().iterator().next());
        }
        rejected.put(id, true);
    }

    private Result bypass() {
        fallbacks++;
        return BYPASS;
    }

    private Path generation(byte[] digest) {
        StringBuilder name = new StringBuilder(PREFIX);
        for (byte b : digest) {
            name.append(Character.forDigit((b >>> 4) & 15, 16));
            name.append(Character.forDigit(b & 15, 16));
        }
        return directory.resolve(name + ".db");
    }

    private static byte[] rowKey(byte[] key) {
        byte[] prefixed = new byte[key.length + 1];
        prefixed[0] = 1;
        System.arraycopy(key, 0, prefixed, 1, key.length);
        return prefixed;
    }

    private static long treeSize(Path path) throws IOException {
        if (!Files.exists(path)) {
            return 0;
        }
        long size = 0;
        try (Stream<Path> stream = Files.walk(path)) {
            for (Path file : stream.filter(Files::isRegularFile).toArray(Path[]::new)) {
                size = Math.addExact(size, Files.size(file));
            }
        }
        return size;
    }

    private static void deleteTree(Path path) throws IOException {
        if (!Files.exists(path)) {
            return;
        }
        try (Stream<Path> stream = Files.walk(path)) {
            for (Path file : stream.sorted(Comparator.reverseOrder()).toArray(Path[]::new)) {
                Files.deleteIfExists(file);
            }
        }
    }

    private static List<Path> sealedFiles(Path path) throws IOException {
        List<Path> files = new ArrayList<>();
        boolean hasSst = false;
        boolean hasCurrent = false;
        boolean hasManifest = false;
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(path)) {
            for (Path file : entries) {
                String name = file.getFileName().toString();
                if (name.endsWith(".sst")
                        || name.equals("CURRENT")
                        || name.startsWith("MANIFEST-")) {
                    if (!Files.isRegularFile(file)) {
                        throw new IOException("Invalid RocksDB immutable file.");
                    }
                    files.add(file);
                    hasSst |= name.endsWith(".sst");
                    hasCurrent |= name.equals("CURRENT");
                    hasManifest |= name.startsWith("MANIFEST-");
                }
            }
        }
        if (!hasSst || !hasCurrent || !hasManifest || files.size() > MAX_FILE_ENTRIES) {
            throw new IOException("Incomplete RocksDB SST generation.");
        }
        files.sort(Comparator.comparing(p -> p.getFileName().toString()));
        return files;
    }

    private static byte[] sha256(Path file) throws IOException {
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        try (InputStream in = new BufferedInputStream(Files.newInputStream(file))) {
            byte[] buffer = new byte[64 * 1024];
            int count;
            while ((count = in.read(buffer)) != -1) {
                digest.update(buffer, 0, count);
            }
        }
        return digest.digest();
    }

    private static void writeSeal(Path path, byte[] scope) throws IOException {
        List<Path> files = sealedFiles(path);
        try (FileChannel channel =
                        FileChannel.open(
                                path.resolve(READY),
                                StandardOpenOption.CREATE_NEW,
                                StandardOpenOption.WRITE);
                DataOutputStream out = new DataOutputStream(Channels.newOutputStream(channel))) {
            out.writeInt(MARKER_MAGIC);
            out.write(scope);
            out.writeInt(files.size());
            for (Path file : files) {
                out.writeUTF(file.getFileName().toString());
                out.writeLong(Files.size(file));
                out.write(sha256(file));
            }
            out.flush();
            channel.force(true);
        }
    }

    private static void validateSeal(Path path, byte[] expected) throws IOException {
        List<Path> files = sealedFiles(path);
        try (DataInputStream in =
                new DataInputStream(
                        new BufferedInputStream(Files.newInputStream(path.resolve(READY))))) {
            byte[] scope = new byte[32];
            if (in.readInt() != MARKER_MAGIC) {
                throw new IOException("Unknown RocksDB index seal version.");
            }
            in.readFully(scope);
            if (!Arrays.equals(scope, expected) || in.readInt() != files.size()) {
                throw new IOException("RocksDB index seal identity mismatch.");
            }
            // Validate once per reader open, not for each point lookup.
            for (Path file : files) {
                if (!file.getFileName().toString().equals(in.readUTF())
                        || in.readLong() != Files.size(file)) {
                    throw new IOException("RocksDB index file list or size mismatch.");
                }
                byte[] digest = new byte[32];
                in.readFully(digest);
                if (!Arrays.equals(digest, sha256(file))) {
                    throw new IOException("RocksDB index file checksum mismatch.");
                }
            }
            if (in.read() != -1) {
                throw new IOException("Unexpected RocksDB index seal contents.");
            }
        }
    }

    private static final class OpenDb implements AutoCloseable {
        private final Options options;
        private final RocksDB db;

        private OpenDb(Options options, RocksDB db) {
            this.options = options;
            this.db = db;
        }

        private byte[] get(byte[] key) throws RocksDBException {
            // ReadOptions are request-local; no mutable JNI options are shared.
            try (ReadOptions read = new ReadOptions().setVerifyChecksums(true)) {
                return db.get(read, key);
            }
        }

        @Override
        public void close() {
            db.close();
            options.close();
        }
    }

    private static final class Builder {
        private final RocksDB db;
        private final WriteOptions write;
        private final ReadOptions read;
        private final Path directory;
        private final long limit;
        private long estimatedBytes;
        private long rows;
        private boolean rejected;

        private Builder(
                RocksDB db, WriteOptions write, ReadOptions read, Path directory, long limit) {
            this.db = db;
            this.write = write;
            this.read = read;
            this.directory = directory;
            this.limit = limit;
        }

        private boolean add(byte[] key, byte[] value) throws IOException {
            long weight = 128L + key.length + value.length;
            if (rejected
                    || key.length > MAX_FIELD_BYTES
                    || value.length > MAX_FIELD_BYTES
                    || weight > limit - estimatedBytes) {
                rejected = true;
                return false;
            }
            try {
                byte[] prefixed = rowKey(key);
                if (db.get(read, prefixed) != null) {
                    rejected = true;
                    return false;
                }
                db.put(write, prefixed, value);
                estimatedBytes += weight;
                rows++;
                if (rows % 4096 == 0 && treeSize(directory) > limit) {
                    rejected = true;
                    return false;
                }
                return true;
            } catch (RocksDBException e) {
                throw new IOException("Historical RocksDB index build failed.", e);
            }
        }
    }
}
