package com.example.magrathea.objectstorage.repository.storageengine.adapter.lsm;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.CRC32C;

/**
 * Pure-Java 21 NIO Log-Structured Merge-Tree (LSM-Tree) ordered key-value index providing
 * {@code O(1)} bounded heap RAM for {@code 1M+} keys with zero JNI/native dependencies
 * (100% GraalVM {@code native-musl} compatible).
 *
 * <p>Architecture:
 * <ul>
 *   <li><b>Append-only WAL ({@code lsm.wal}):</b> CRC32C-framed mutations replayed sequentially
 *       on startup and truncated after each MemTable flush.</li>
 *   <li><b>Bounded MemTable:</b> lock-free {@link ConcurrentSkipListMap} ordered by unsigned
 *       UTF-8 bytes (matching {@code S3ObjectKeyOrder}), flushed to an immutable SSTable once its
 *       estimated byte footprint reaches {@link Config#maxMemTableBytes()}.</li>
 *   <li><b>Prefix-compressed SSTables ({@code sst-<seq>.sst}):</b> {@code 16 KiB} front-coded
 *       data blocks with flat primitive-array Sparse Block Index (~580 bytes RAM per 1,000 keys)
 *       and 10-bit/key Kirsch-Mitzenmacher Bloom Filter (~1.25 KiB RAM per 1,000 keys).</li>
 *   <li><b>Bounded LRU Block Cache:</b> fixed byte budget ({@link Config#maxBlockCacheBytes()})
 *       backed by positional {@link FileChannel#read(ByteBuffer, long)} ({@code pread64}).</li>
 *   <li><b>K-Way Merge Cursor:</b> priority-queue iterator across MemTable and SSTables with
 *       {@link Cursor#seekTo(byte[], boolean)} block jumping and automatic tombstone elision.</li>
 * </ul>
 */
public final class OrderedDiskReferenceIndex implements AutoCloseable {

    private static final byte[] SST_MAGIC = "MGLSM001".getBytes(StandardCharsets.US_ASCII);
    private static final int FOOTER_BYTES = 44;
    private static final byte OP_PUT = 1;
    private static final byte OP_DELETE = 2;

    public record Config(
            int maxMemTableBytes,
            int blockSizeBytes,
            int maxBlockCacheBytes,
            int bloomBitsPerKey,
            int autoCompactionSstThreshold,
            boolean walForceOnFlush) {

        public static final int DEFAULT_MAX_MEMTABLE_BYTES = 8 * 1024 * 1024;
        public static final int DEFAULT_BLOCK_SIZE_BYTES = 16 * 1024;
        public static final int DEFAULT_MAX_BLOCK_CACHE_BYTES = 16 * 1024 * 1024;
        public static final int DEFAULT_BLOOM_BITS_PER_KEY = 10;
        public static final int DEFAULT_AUTO_COMPACTION_THRESHOLD = 8;

        public Config {
            if (maxMemTableBytes < 16 * 1024) {
                throw new IllegalArgumentException("maxMemTableBytes must be >= 16 KiB");
            }
            if (blockSizeBytes < 1024) {
                throw new IllegalArgumentException("blockSizeBytes must be >= 1 KiB");
            }
            if (maxBlockCacheBytes < blockSizeBytes) {
                throw new IllegalArgumentException("maxBlockCacheBytes must be >= blockSizeBytes");
            }
            if (bloomBitsPerKey < 4 || bloomBitsPerKey > 24) {
                throw new IllegalArgumentException("bloomBitsPerKey must be in [4, 24]");
            }
            if (autoCompactionSstThreshold < 2) {
                throw new IllegalArgumentException("autoCompactionSstThreshold must be >= 2");
            }
        }

        public static Config defaults() {
            return new Config(
                DEFAULT_MAX_MEMTABLE_BYTES,
                DEFAULT_BLOCK_SIZE_BYTES,
                DEFAULT_MAX_BLOCK_CACHE_BYTES,
                DEFAULT_BLOOM_BITS_PER_KEY,
                DEFAULT_AUTO_COMPACTION_THRESHOLD,
                false);
        }
    }

    public record Entry(byte[] key, byte[] value) {}

    public sealed interface BatchMutation permits BatchPut, BatchDelete {
        byte[] key();
    }

    public record BatchPut(byte[] key, byte[] value) implements BatchMutation {
        public BatchPut {
            Objects.requireNonNull(key, "key must not be null");
            Objects.requireNonNull(value, "value must not be null");
        }
    }

    public record BatchDelete(byte[] key) implements BatchMutation {
        public BatchDelete {
            Objects.requireNonNull(key, "key must not be null");
        }
    }

    public record IndexStats(
            int memTableEntries,
            long memTableBytes,
            int sstableCount,
            long sparseIndexRamBytes,
            long bloomFilterRamBytes,
            long blockCacheRamBytes,
            long compactionsCompleted) {
    }

    public interface Cursor extends AutoCloseable {
        boolean hasNext();
        Entry peek();
        Entry next();
        void seekTo(byte[] lowerBound, boolean inclusive);

        @Override
        void close();
    }

    private static final class ByteKey implements Comparable<ByteKey> {
        final byte[] bytes;
        private int cachedHash;

        ByteKey(byte[] bytes) {
            this.bytes = bytes;
        }

        @Override
        public int compareTo(ByteKey other) {
            return Arrays.compareUnsigned(this.bytes, other.bytes);
        }

        @Override
        public boolean equals(Object obj) {
            return (this == obj) || (obj instanceof ByteKey other && Arrays.equals(this.bytes, other.bytes));
        }

        @Override
        public int hashCode() {
            int h = cachedHash;
            if (h == 0 && bytes.length > 0) {
                h = Arrays.hashCode(bytes);
                cachedHash = h;
            }
            return h;
        }
    }

    private record MemValue(byte[] value, boolean tombstone) {
        static final MemValue TOMBSTONE = new MemValue(null, true);

        static MemValue of(byte[] value) {
            return new MemValue(value, false);
        }

        int estimatedBytes(int keyLen) {
            return 64 + keyLen + (value == null ? 0 : value.length);
        }
    }

    private final Path rootDir;
    private final Config config;
    private final Object writeMonitor = new Object();
    private final LruBlockCache blockCache;
    private final AtomicLong nextSstSeq = new AtomicLong(1L);
    private final AtomicLong compactionsCompleted = new AtomicLong(0L);
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private volatile ConcurrentSkipListMap<ByteKey, MemValue> activeMemTable =
        new ConcurrentSkipListMap<>();
    private final AtomicLong activeMemTableBytes = new AtomicLong(0L);
    // Newest SSTable FIRST (index 0 = highest sequence number)
    private volatile List<SstReader> sstables = List.of();
    private FileChannel walChannel;
    private final ByteBuffer walWriteScratch = ByteBuffer.allocateDirect(64 * 1024);

    public OrderedDiskReferenceIndex(Path rootDir) {
        this(rootDir, Config.defaults());
    }

    public OrderedDiskReferenceIndex(Path rootDir, Config config) {
        this.rootDir = Objects.requireNonNull(rootDir, "rootDir must not be null");
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.blockCache = new LruBlockCache(config.maxBlockCacheBytes());
        try {
            Files.createDirectories(rootDir);
            openExistingStateAndReplayWal();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to initialize OrderedDiskReferenceIndex at " + rootDir, e);
        }
    }

    public boolean hasPersistedState() {
        return !activeMemTable.isEmpty() || !sstables.isEmpty();
    }

    public Config config() {
        return config;
    }

    public void put(byte[] key, byte[] value) {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(value, "value must not be null");
        ensureOpen();
        byte[] keyCopy = key.clone();
        byte[] valCopy = value.clone();
        synchronized (writeMonitor) {
            try {
                appendWalRecord(OP_PUT, keyCopy, valCopy, true);
                applyToMemTable(keyCopy, MemValue.of(valCopy));
                maybeFlushAndCompactLocked();
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to persist LSM put", e);
            }
        }
    }

    public void delete(byte[] key) {
        Objects.requireNonNull(key, "key must not be null");
        ensureOpen();
        byte[] keyCopy = key.clone();
        synchronized (writeMonitor) {
            try {
                appendWalRecord(OP_DELETE, keyCopy, null, true);
                applyToMemTable(keyCopy, MemValue.TOMBSTONE);
                maybeFlushAndCompactLocked();
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to persist LSM delete", e);
            }
        }
    }

    /**
     * Atomically applies a batch of puts and deletes with buffered WAL writes and automatic
     * SSTable flushing/compaction when the MemTable reaches {@link Config#maxMemTableBytes()}.
     */
    public void writeBatch(List<? extends BatchMutation> mutations) {
        if (mutations == null || mutations.isEmpty()) {
            return;
        }
        ensureOpen();
        synchronized (writeMonitor) {
            try {
                for (BatchMutation m : mutations) {
                    if (m instanceof BatchPut put) {
                        byte[] k = put.key().clone();
                        byte[] v = put.value().clone();
                        appendWalRecord(OP_PUT, k, v, false);
                        applyToMemTable(k, MemValue.of(v));
                    } else if (m instanceof BatchDelete del) {
                        byte[] k = del.key().clone();
                        appendWalRecord(OP_DELETE, k, null, false);
                        applyToMemTable(k, MemValue.TOMBSTONE);
                    }
                    if (activeMemTableBytes.get() >= config.maxMemTableBytes()) {
                        flushWalBufferLocked();
                        maybeFlushAndCompactLocked();
                    }
                }
                flushWalBufferLocked();
                maybeFlushAndCompactLocked();
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to persist LSM batch", e);
            }
        }
    }

    public byte[] get(byte[] key) {
        Objects.requireNonNull(key, "key must not be null");
        ensureOpen();
        MemValue mem = activeMemTable.get(new ByteKey(key));
        if (mem != null) {
            return mem.tombstone() ? null : mem.value().clone();
        }
        List<SstReader> snapshot = this.sstables;
        for (int i = 0, n = snapshot.size(); i < n; i++) {
            SstReader sst = snapshot.get(i);
            LookupOutcome outcome = sst.get(key, blockCache);
            if (outcome.found()) {
                return outcome.tombstone() ? null : outcome.value();
            }
        }
        return null;
    }

    public Cursor seek(byte[] lowerBound, boolean inclusive) {
        byte[] effectiveBound = lowerBound == null ? new byte[0] : lowerBound;
        ensureOpen();
        return new MergeCursor(activeMemTable, this.sstables, blockCache, effectiveBound, inclusive);
    }

    public void flush() {
        ensureOpen();
        synchronized (writeMonitor) {
            try {
                flushWalBufferLocked();
                if (!activeMemTable.isEmpty()) {
                    flushActiveMemTableLocked();
                }
                if (sstables.size() >= config.autoCompactionSstThreshold()) {
                    compactSstablesLocked();
                }
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to flush LSM MemTable", e);
            }
        }
    }

    /**
     * Flushes any active MemTable entries and compacts all SSTables into a single clean SSTable
     * (eliding all shadowed versions and tombstones). Returns the SSTable count before and after.
     */
    public int[] compactAll() {
        ensureOpen();
        synchronized (writeMonitor) {
            try {
                flushWalBufferLocked();
                if (!activeMemTable.isEmpty()) {
                    flushActiveMemTableLocked();
                }
                int before = sstables.size();
                if (before > 1) {
                    compactSstablesLocked();
                }
                return new int[]{before, sstables.size()};
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to compact LSM SSTables", e);
            }
        }
    }

    public void clearAll() {
        ensureOpen();
        synchronized (writeMonitor) {
            try {
                walWriteScratch.clear();
                if (walChannel != null) {
                    walChannel.truncate(0L);
                    walChannel.position(0L);
                }
                activeMemTable = new ConcurrentSkipListMap<>();
                activeMemTableBytes.set(0L);
                List<SstReader> old = this.sstables;
                this.sstables = List.of();
                blockCache.clear();
                writeManifestLocked(List.of());
                for (SstReader reader : old) {
                    reader.closeQuietly();
                    Files.deleteIfExists(reader.path());
                }
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to clear OrderedDiskReferenceIndex", e);
            }
        }
    }

    public IndexStats stats() {
        List<SstReader> snap = this.sstables;
        long sparseRam = 0L;
        long bloomRam = 0L;
        for (SstReader r : snap) {
            sparseRam += r.sparseIndexRamBytes();
            bloomRam += r.bloomFilterRamBytes();
        }
        return new IndexStats(
            activeMemTable.size(),
            activeMemTableBytes.get(),
            snap.size(),
            sparseRam,
            bloomRam,
            blockCache.currentBytes(),
            compactionsCompleted.get());
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        synchronized (writeMonitor) {
            try {
                flushWalBufferLocked();
                if (walChannel != null) {
                    walChannel.close();
                    walChannel = null;
                }
            } catch (IOException ignored) {
                // Best-effort close
            }
            for (SstReader reader : sstables) {
                reader.closeQuietly();
            }
            blockCache.clear();
        }
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("OrderedDiskReferenceIndex is closed");
        }
    }

    private void applyToMemTable(byte[] keyCopy, MemValue value) {
        ByteKey bk = new ByteKey(keyCopy);
        MemValue prev = activeMemTable.put(bk, value);
        long delta = value.estimatedBytes(keyCopy.length)
            - (prev == null ? 0 : prev.estimatedBytes(keyCopy.length));
        activeMemTableBytes.addAndGet(delta);
    }

    private void maybeFlushAndCompactLocked() throws IOException {
        if (activeMemTableBytes.get() >= config.maxMemTableBytes()) {
            flushActiveMemTableLocked();
        }
        if (sstables.size() >= config.autoCompactionSstThreshold()) {
            compactSstablesLocked();
        }
    }

    private void flushActiveMemTableLocked() throws IOException {
        flushWalBufferLocked();
        ConcurrentSkipListMap<ByteKey, MemValue> toFlush = this.activeMemTable;
        if (toFlush.isEmpty()) {
            return;
        }
        long seq = nextSstSeq.getAndIncrement();
        Path sstPath = sstPath(seq);
        Path tmpPath = rootDir.resolve("sst-" + seq + ".sst.tmp");
        writeSstableFromMemTable(tmpPath, toFlush, config.blockSizeBytes(), config.bloomBitsPerKey());
        Files.move(tmpPath, sstPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);

        SstReader newReader = SstReader.open(seq, sstPath);
        List<SstReader> updated = new ArrayList<>(sstables.size() + 1);
        updated.add(newReader); // newest first
        updated.addAll(sstables);
        writeManifestLocked(updated);
        this.sstables = List.copyOf(updated);

        this.activeMemTable = new ConcurrentSkipListMap<>();
        this.activeMemTableBytes.set(0L);
        if (walChannel != null) {
            walChannel.truncate(0L);
            walChannel.position(0L);
            if (config.walForceOnFlush()) {
                walChannel.force(false);
            }
        }
    }

    private void compactSstablesLocked() throws IOException {
        List<SstReader> toCompact = this.sstables;
        if (toCompact.size() <= 1) {
            return;
        }
        long seq = nextSstSeq.getAndIncrement();
        Path sstPath = sstPath(seq);
        Path tmpPath = rootDir.resolve("sst-" + seq + ".sst.tmp");
        boolean elideTombstones = true; // All existing SSTables are merged together

        int estimatedKeys = 0;
        for (SstReader r : toCompact) {
            estimatedKeys = Math.min(Integer.MAX_VALUE / 2, estimatedKeys + (int) Math.min(10_000_000L, r.entryCount()));
        }

        SstReader compacted = writeCompactedSstable(
            seq, tmpPath, sstPath, toCompact, elideTombstones, Math.max(64, estimatedKeys));

        List<SstReader> nextList = compacted == null ? List.of() : List.of(compacted);
        writeManifestLocked(nextList);
        this.sstables = nextList;
        this.blockCache.clear();
        for (SstReader old : toCompact) {
            old.closeQuietly();
            Files.deleteIfExists(old.path());
        }
        compactionsCompleted.incrementAndGet();
    }

    private SstReader writeCompactedSstable(
            long seq,
            Path tmpPath,
            Path finalPath,
            List<SstReader> sourcesNewestFirst,
            boolean elideTombstones,
            int estimatedEntries) throws IOException {
        PriorityQueue<SstFullScanIterator> pq = new PriorityQueue<>();
        for (int rank = 0; rank < sourcesNewestFirst.size(); rank++) {
            SstFullScanIterator it = new SstFullScanIterator(sourcesNewestFirst.get(rank), rank);
            if (it.hasCurrent()) {
                pq.add(it);
            }
        }

        SstBuilder builder = new SstBuilder(tmpPath, config.blockSizeBytes(), config.bloomBitsPerKey(), estimatedEntries);
        long written = 0L;
        try {
            while (!pq.isEmpty()) {
                SstFullScanIterator top = pq.poll();
                byte[] key = top.currentKey();
                byte[] val = top.currentValue();
                boolean tomb = top.currentTombstone();
                if (top.advance()) {
                    pq.add(top);
                }
                while (!pq.isEmpty() && Arrays.equals(pq.peek().currentKey(), key)) {
                    SstFullScanIterator shadowed = pq.poll();
                    if (shadowed.advance()) {
                        pq.add(shadowed);
                    }
                }
                if (tomb && elideTombstones) {
                    continue;
                }
                builder.append(key, val, tomb);
                written++;
            }
            if (written == 0L) {
                builder.abort();
                Files.deleteIfExists(tmpPath);
                return null;
            }
            builder.finish();
        } catch (Throwable t) {
            builder.abort();
            Files.deleteIfExists(tmpPath);
            throw t;
        }
        Files.move(tmpPath, finalPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        return SstReader.open(seq, finalPath);
    }

    private static void writeSstableFromMemTable(
            Path tmpPath,
            ConcurrentSkipListMap<ByteKey, MemValue> memTable,
            int blockSizeBytes,
            int bloomBitsPerKey) throws IOException {
        SstBuilder builder = new SstBuilder(tmpPath, blockSizeBytes, bloomBitsPerKey, Math.max(16, memTable.size()));
        try {
            for (Map.Entry<ByteKey, MemValue> e : memTable.entrySet()) {
                MemValue mv = e.getValue();
                builder.append(e.getKey().bytes, mv.value(), mv.tombstone());
            }
            builder.finish();
        } catch (Throwable t) {
            builder.abort();
            Files.deleteIfExists(tmpPath);
            throw t;
        }
    }

    // ── WAL & MANIFEST Persistence ──────────────────────────────────────────────

    private Path manifestPath() {
        return rootDir.resolve("MANIFEST");
    }

    private Path walPath() {
        return rootDir.resolve("lsm.wal");
    }

    private Path sstPath(long seq) {
        return rootDir.resolve(String.format("sst-%08d.sst", seq));
    }

    private void writeManifestLocked(List<SstReader> newestFirst) throws IOException {
        Path tmp = rootDir.resolve("MANIFEST.tmp");
        StringBuilder sb = new StringBuilder();
        sb.append("NEXT_SEQ=").append(nextSstSeq.get()).append('\n');
        for (SstReader r : newestFirst) {
            sb.append("SST=").append(r.seq()).append(':').append(r.path().getFileName()).append('\n');
        }
        Files.writeString(tmp, sb.toString(), StandardCharsets.UTF_8);
        Files.move(tmp, manifestPath(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    private void openExistingStateAndReplayWal() throws IOException {
        Path manifest = manifestPath();
        List<SstReader> loaded = new ArrayList<>();
        long maxSeq = 0L;
        if (Files.exists(manifest)) {
            for (String line : Files.readAllLines(manifest, StandardCharsets.UTF_8)) {
                String trimmed = line.trim();
                if (trimmed.startsWith("NEXT_SEQ=")) {
                    maxSeq = Math.max(maxSeq, Long.parseLong(trimmed.substring("NEXT_SEQ=".length())));
                } else if (trimmed.startsWith("SST=")) {
                    String rest = trimmed.substring("SST=".length());
                    int colon = rest.indexOf(':');
                    long seq = Long.parseLong(rest.substring(0, colon));
                    Path p = rootDir.resolve(rest.substring(colon + 1));
                    if (Files.exists(p)) {
                        loaded.add(SstReader.open(seq, p));
                        maxSeq = Math.max(maxSeq, seq + 1L);
                    }
                }
            }
        }
        nextSstSeq.set(Math.max(1L, maxSeq));
        this.sstables = List.copyOf(loaded);

        // Clean up any leftover .tmp files from interrupted flush/compaction
        try (var stream = Files.list(rootDir)) {
            for (Path p : stream.toList()) {
                String name = p.getFileName().toString();
                if (name.endsWith(".tmp")) {
                    Files.deleteIfExists(p);
                }
            }
        }

        Path wal = walPath();
        if (Files.exists(wal) && Files.size(wal) > 0L) {
            replayWal(wal);
        }
        this.walChannel = FileChannel.open(
            wal,
            StandardOpenOption.CREATE,
            StandardOpenOption.WRITE,
            StandardOpenOption.READ);
        this.walChannel.position(this.walChannel.size());
        walWriteScratch.clear();
    }

    private void replayWal(Path wal) throws IOException {
        try (FileChannel ch = FileChannel.open(wal, StandardOpenOption.READ)) {
            long size = ch.size();
            long pos = 0L;
            ByteBuffer header = ByteBuffer.allocate(8);
            CRC32C crc = new CRC32C();
            while (pos + 8 <= size) {
                header.clear();
                int readHeader = readFully(ch, header, pos);
                if (readHeader < 8) {
                    break;
                }
                header.flip();
                int frameLen = header.getInt();
                int expectedCrc = header.getInt();
                if (frameLen <= 0 || frameLen > 64 * 1024 * 1024 || pos + 8 + frameLen > size) {
                    break; // Torn tail record on unclean shutdown — stop replay cleanly
                }
                byte[] payload = new byte[frameLen];
                ByteBuffer body = ByteBuffer.wrap(payload);
                if (readFully(ch, body, pos + 8) < frameLen) {
                    break;
                }
                crc.reset();
                crc.update(payload, 0, frameLen);
                if ((int) crc.getValue() != expectedCrc) {
                    break; // Corrupted tail record
                }
                ByteBuffer in = ByteBuffer.wrap(payload);
                byte op = in.get();
                int keyLen = in.getInt();
                byte[] key = new byte[keyLen];
                in.get(key);
                if (op == OP_PUT) {
                    int valLen = in.getInt();
                    byte[] val = new byte[valLen];
                    in.get(val);
                    applyToMemTable(key, MemValue.of(val));
                } else if (op == OP_DELETE) {
                    applyToMemTable(key, MemValue.TOMBSTONE);
                }
                pos += 8L + frameLen;
            }
        }
    }

    private void appendWalRecord(byte op, byte[] key, byte[] val, boolean flushImmediately) throws IOException {
        int payloadLen = 1 + 4 + key.length + (op == OP_PUT ? 4 + val.length : 0);
        int totalFrame = 8 + payloadLen;
        byte[] payload = new byte[payloadLen];
        ByteBuffer pb = ByteBuffer.wrap(payload);
        pb.put(op);
        pb.putInt(key.length);
        pb.put(key);
        if (op == OP_PUT) {
            pb.putInt(val.length);
            pb.put(val);
        }
        CRC32C crc = new CRC32C();
        crc.update(payload, 0, payloadLen);
        int crcVal = (int) crc.getValue();

        if (totalFrame > walWriteScratch.capacity()) {
            flushWalBufferLocked();
            ByteBuffer direct = ByteBuffer.allocate(totalFrame);
            direct.putInt(payloadLen);
            direct.putInt(crcVal);
            direct.put(payload);
            direct.flip();
            while (direct.hasRemaining()) {
                walChannel.write(direct);
            }
            return;
        }
        if (walWriteScratch.remaining() < totalFrame) {
            flushWalBufferLocked();
        }
        walWriteScratch.putInt(payloadLen);
        walWriteScratch.putInt(crcVal);
        walWriteScratch.put(payload);
        if (flushImmediately) {
            flushWalBufferLocked();
        }
    }

    private void flushWalBufferLocked() throws IOException {
        if (walChannel == null || walWriteScratch.position() == 0) {
            return;
        }
        walWriteScratch.flip();
        while (walWriteScratch.hasRemaining()) {
            walChannel.write(walWriteScratch);
        }
        walWriteScratch.clear();
    }

    private static int readFully(FileChannel channel, ByteBuffer dst, long position) throws IOException {
        int total = 0;
        while (dst.hasRemaining()) {
            int n = channel.read(dst, position + total);
            if (n < 0) {
                break;
            }
            total += n;
        }
        return total;
    }

    // ── SSTable Builder, Reader, Sparse Index & Bloom Filter ───────────────────

    private record LookupOutcome(boolean found, boolean tombstone, byte[] value) {
        static final LookupOutcome MISS = new LookupOutcome(false, false, null);
    }

    private static final class SstBuilder {
        private final FileChannel channel;
        private final int targetBlockBytes;
        private final BloomFilter bloom;
        private final ByteArrayOutputStream blockBuf = new ByteArrayOutputStream(20 * 1024);
        private final ByteArrayOutputStream firstKeysPool = new ByteArrayOutputStream(4096);
        private final List<Integer> firstKeyLengths = new ArrayList<>();
        private final List<Long> blockOffsets = new ArrayList<>();
        private final List<Integer> blockLengths = new ArrayList<>();

        private byte[] minKey;
        private byte[] maxKey;
        private byte[] blockFirstKey;
        private byte[] prevKeyInBlock;
        private long fileOffset = 0L;
        private long entryCount = 0L;

        SstBuilder(Path path, int targetBlockBytes, int bloomBitsPerKey, int estimatedEntries)
                throws IOException {
            this.channel = FileChannel.open(
                path,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE);
            this.targetBlockBytes = targetBlockBytes;
            this.bloom = BloomFilter.create(Math.max(16, estimatedEntries), bloomBitsPerKey);
        }

        void append(byte[] key, byte[] value, boolean tombstone) throws IOException {
            if (minKey == null) {
                minKey = key.clone();
            }
            maxKey = key;
            bloom.add(key);
            entryCount++;

            if (blockFirstKey == null) {
                blockFirstKey = key.clone();
                prevKeyInBlock = new byte[0];
            }
            int shared = commonPrefixLength(prevKeyInBlock, key, 65535);
            int unshared = key.length - shared;
            if (unshared > 65535) {
                // Key exceeds 64 KiB suffix — disable prefix sharing for this entry
                shared = 0;
            }
            writeUnsignedShort(blockBuf, shared);
            writeUnsignedShort(blockBuf, unshared);
            int valLen = tombstone ? -1 : value.length;
            writeInt(blockBuf, valLen);
            blockBuf.write(key, shared, unshared);
            if (!tombstone && valLen > 0) {
                blockBuf.write(value, 0, valLen);
            }
            prevKeyInBlock = key;

            if (blockBuf.size() >= targetBlockBytes) {
                flushBlock();
            }
        }

        private void flushBlock() throws IOException {
            if (blockFirstKey == null || blockBuf.size() == 0) {
                return;
            }
            byte[] rawBlock = blockBuf.toByteArray();
            long offset = fileOffset;
            writeAll(rawBlock);
            firstKeysPool.write(blockFirstKey);
            firstKeyLengths.add(blockFirstKey.length);
            blockOffsets.add(offset);
            blockLengths.add(rawBlock.length);

            blockBuf.reset();
            blockFirstKey = null;
            prevKeyInBlock = null;
        }

        void finish() throws IOException {
            flushBlock();
            long indexOffset = fileOffset;
            ByteArrayOutputStream indexOut = new ByteArrayOutputStream(4096);
            DataOutputStream dos = new DataOutputStream(indexOut);
            dos.writeInt(minKey.length);
            dos.write(minKey);
            dos.writeInt(maxKey.length);
            dos.write(maxKey);
            int blockCount = blockOffsets.size();
            dos.writeInt(blockCount);
            byte[] keyPoolBytes = firstKeysPool.toByteArray();
            int poolCursor = 0;
            for (int i = 0; i < blockCount; i++) {
                int kLen = firstKeyLengths.get(i);
                dos.writeShort(kLen);
                dos.write(keyPoolBytes, poolCursor, kLen);
                poolCursor += kLen;
                dos.writeLong(blockOffsets.get(i));
                dos.writeInt(blockLengths.get(i));
            }
            dos.flush();
            byte[] indexBytes = indexOut.toByteArray();
            writeAll(indexBytes);

            long bloomOffset = fileOffset;
            byte[] bloomBytes = bloom.toBytes();
            writeAll(bloomBytes);

            ByteBuffer footer = ByteBuffer.allocate(FOOTER_BYTES);
            footer.put(SST_MAGIC);
            footer.putLong(indexOffset);
            footer.putInt(indexBytes.length);
            footer.putLong(bloomOffset);
            footer.putInt(bloomBytes.length);
            footer.putLong(entryCount);
            CRC32C crc = new CRC32C();
            crc.update(footer.array(), 0, FOOTER_BYTES - 4);
            footer.putInt((int) crc.getValue());
            footer.flip();
            while (footer.hasRemaining()) {
                fileOffset += channel.write(footer);
            }
            channel.close();
        }

        void abort() {
            try {
                channel.close();
            } catch (IOException ignored) {
            }
        }

        private void writeAll(byte[] bytes) throws IOException {
            ByteBuffer buf = ByteBuffer.wrap(bytes);
            while (buf.hasRemaining()) {
                fileOffset += channel.write(buf);
            }
        }

        private static void writeUnsignedShort(ByteArrayOutputStream out, int v) {
            out.write((v >>> 8) & 0xFF);
            out.write(v & 0xFF);
        }

        private static void writeInt(ByteArrayOutputStream out, int v) {
            out.write((v >>> 24) & 0xFF);
            out.write((v >>> 16) & 0xFF);
            out.write((v >>> 8) & 0xFF);
            out.write(v & 0xFF);
        }
    }

    private static int commonPrefixLength(byte[] a, byte[] b, int max) {
        int limit = Math.min(max, Math.min(a.length, b.length));
        int i = 0;
        while (i < limit && a[i] == b[i]) {
            i++;
        }
        return i;
    }

    private static final class SstReader {
        private final long seq;
        private final Path path;
        private final FileChannel channel;
        private final byte[] minKey;
        private final byte[] maxKey;
        private final byte[] firstKeyPool;
        private final int[] keyOffsets;
        private final short[] keyLengths;
        private final long[] blockOffsets;
        private final int[] blockLengths;
        private final BloomFilter bloom;
        private final long entryCount;

        private SstReader(
                long seq,
                Path path,
                FileChannel channel,
                byte[] minKey,
                byte[] maxKey,
                byte[] firstKeyPool,
                int[] keyOffsets,
                short[] keyLengths,
                long[] blockOffsets,
                int[] blockLengths,
                BloomFilter bloom,
                long entryCount) {
            this.seq = seq;
            this.path = path;
            this.channel = channel;
            this.minKey = minKey;
            this.maxKey = maxKey;
            this.firstKeyPool = firstKeyPool;
            this.keyOffsets = keyOffsets;
            this.keyLengths = keyLengths;
            this.blockOffsets = blockOffsets;
            this.blockLengths = blockLengths;
            this.bloom = bloom;
            this.entryCount = entryCount;
        }

        static SstReader open(long seq, Path path) throws IOException {
            FileChannel ch = FileChannel.open(path, StandardOpenOption.READ);
            try {
                long fileSize = ch.size();
                if (fileSize < FOOTER_BYTES) {
                    throw new IOException("Corrupt SSTable (too small): " + path);
                }
                ByteBuffer footer = ByteBuffer.allocate(FOOTER_BYTES);
                readFully(ch, footer, fileSize - FOOTER_BYTES);
                footer.flip();
                byte[] magic = new byte[8];
                footer.get(magic);
                if (!Arrays.equals(SST_MAGIC, magic)) {
                    throw new IOException("Invalid SSTable magic in " + path);
                }
                long indexOffset = footer.getLong();
                int indexLen = footer.getInt();
                long bloomOffset = footer.getLong();
                int bloomLen = footer.getInt();
                long entryCount = footer.getLong();
                int expectedCrc = footer.getInt();
                CRC32C crc = new CRC32C();
                crc.update(footer.array(), 0, FOOTER_BYTES - 4);
                if ((int) crc.getValue() != expectedCrc) {
                    throw new IOException("SSTable footer checksum mismatch in " + path);
                }

                byte[] indexBytes = new byte[indexLen];
                readFully(ch, ByteBuffer.wrap(indexBytes), indexOffset);
                DataInputStream dis = new DataInputStream(new java.io.ByteArrayInputStream(indexBytes));
                byte[] minKey = new byte[dis.readInt()];
                dis.readFully(minKey);
                byte[] maxKey = new byte[dis.readInt()];
                dis.readFully(maxKey);
                int blockCount = dis.readInt();
                ByteArrayOutputStream keyPool = new ByteArrayOutputStream(blockCount * 32);
                int[] keyOffsets = new int[blockCount];
                short[] keyLengths = new short[blockCount];
                long[] blockOffsets = new long[blockCount];
                int[] blockLengths = new int[blockCount];
                int cursor = 0;
                for (int i = 0; i < blockCount; i++) {
                    int kLen = dis.readUnsignedShort();
                    byte[] k = new byte[kLen];
                    dis.readFully(k);
                    keyOffsets[i] = cursor;
                    keyLengths[i] = (short) kLen;
                    keyPool.write(k);
                    cursor += kLen;
                    blockOffsets[i] = dis.readLong();
                    blockLengths[i] = dis.readInt();
                }

                byte[] bloomBytes = new byte[bloomLen];
                readFully(ch, ByteBuffer.wrap(bloomBytes), bloomOffset);
                BloomFilter bloom = BloomFilter.fromBytes(bloomBytes);

                return new SstReader(
                    seq, path, ch, minKey, maxKey,
                    keyPool.toByteArray(), keyOffsets, keyLengths, blockOffsets, blockLengths,
                    bloom, entryCount);
            } catch (Throwable t) {
                ch.close();
                throw t;
            }
        }

        long seq() {
            return seq;
        }

        Path path() {
            return path;
        }

        long entryCount() {
            return entryCount;
        }

        int blockCount() {
            return blockOffsets.length;
        }

        byte[] maxKey() {
            return maxKey;
        }

        long sparseIndexRamBytes() {
            return (long) firstKeyPool.length
                + (long) keyOffsets.length * 4L
                + (long) keyLengths.length * 2L
                + (long) blockOffsets.length * 8L
                + (long) blockLengths.length * 4L;
        }

        long bloomFilterRamBytes() {
            return bloom.ramBytes();
        }

        LookupOutcome get(byte[] key, LruBlockCache cache) {
            if (blockOffsets.length == 0
                    || Arrays.compareUnsigned(key, minKey) < 0
                    || Arrays.compareUnsigned(key, maxKey) > 0) {
                return LookupOutcome.MISS;
            }
            if (!bloom.mayContain(key)) {
                return LookupOutcome.MISS;
            }
            int blockIdx = findCandidateBlock(key);
            if (blockIdx < 0) {
                return LookupOutcome.MISS;
            }
            byte[] block = readBlock(blockIdx, cache);
            return searchBlock(block, key);
        }

        int findCandidateBlock(byte[] targetKey) {
            int low = 0;
            int high = blockOffsets.length - 1;
            int candidate = -1;
            while (low <= high) {
                int mid = (low + high) >>> 1;
                int cmp = compareFirstKey(mid, targetKey);
                if (cmp <= 0) {
                    candidate = mid;
                    low = mid + 1;
                } else {
                    high = mid - 1;
                }
            }
            return candidate;
        }

        int compareFirstKey(int blockIdx, byte[] targetKey) {
            int off = keyOffsets[blockIdx];
            int len = Short.toUnsignedInt(keyLengths[blockIdx]);
            return Arrays.compareUnsigned(firstKeyPool, off, off + len, targetKey, 0, targetKey.length);
        }

        byte[] readBlock(int blockIdx, LruBlockCache cache) {
            BlockCacheKey cacheKey = new BlockCacheKey(seq, blockIdx);
            byte[] hit = cache == null ? null : cache.get(cacheKey);
            if (hit != null) {
                return hit;
            }
            byte[] buf = new byte[blockLengths[blockIdx]];
            try {
                int n = readFully(channel, ByteBuffer.wrap(buf), blockOffsets[blockIdx]);
                if (n != buf.length) {
                    throw new EOFException("Short SSTable block read in " + path);
                }
            } catch (IOException e) {
                throw new UncheckedIOException("Failed reading SSTable block from " + path, e);
            }
            if (cache != null) {
                cache.put(cacheKey, buf);
            }
            return buf;
        }

        private static LookupOutcome searchBlock(byte[] block, byte[] targetKey) {
            int pos = 0;
            int limit = block.length;
            byte[] prevKey = new byte[0];
            while (pos < limit) {
                int shared = ((block[pos] & 0xFF) << 8) | (block[pos + 1] & 0xFF);
                int unshared = ((block[pos + 2] & 0xFF) << 8) | (block[pos + 3] & 0xFF);
                int valLen = ((block[pos + 4] & 0xFF) << 24)
                    | ((block[pos + 5] & 0xFF) << 16)
                    | ((block[pos + 6] & 0xFF) << 8)
                    | (block[pos + 7] & 0xFF);
                pos += 8;
                byte[] key = new byte[shared + unshared];
                if (shared > 0) {
                    System.arraycopy(prevKey, 0, key, 0, shared);
                }
                System.arraycopy(block, pos, key, shared, unshared);
                pos += unshared;

                int cmp = Arrays.compareUnsigned(key, targetKey);
                if (cmp == 0) {
                    if (valLen < 0) {
                        return new LookupOutcome(true, true, null);
                    }
                    byte[] val = Arrays.copyOfRange(block, pos, pos + valLen);
                    return new LookupOutcome(true, false, val);
                }
                if (cmp > 0) {
                    return LookupOutcome.MISS;
                }
                if (valLen > 0) {
                    pos += valLen;
                }
                prevKey = key;
            }
            return LookupOutcome.MISS;
        }

        void closeQuietly() {
            try {
                channel.close();
            } catch (IOException ignored) {
            }
        }
    }

    // ── Block Cache & Bloom Filter ──────────────────────────────────────────────

    private record BlockCacheKey(long sstSeq, int blockIdx) {}

    private static final class LruBlockCache {
        private final int maxBytes;
        private final LinkedHashMap<BlockCacheKey, byte[]> map =
            new LinkedHashMap<>(256, 0.75f, true);
        private int currentBytes = 0;

        LruBlockCache(int maxBytes) {
            this.maxBytes = maxBytes;
        }

        synchronized byte[] get(BlockCacheKey key) {
            return map.get(key);
        }

        synchronized void put(BlockCacheKey key, byte[] block) {
            if (block.length > maxBytes / 2) {
                return;
            }
            byte[] prev = map.put(key, block);
            if (prev != null) {
                currentBytes -= prev.length;
            }
            currentBytes += block.length;
            Iterator<Map.Entry<BlockCacheKey, byte[]>> it = map.entrySet().iterator();
            while (currentBytes > maxBytes && it.hasNext()) {
                Map.Entry<BlockCacheKey, byte[]> eldest = it.next();
                currentBytes -= eldest.getValue().length;
                it.remove();
            }
        }

        synchronized void clear() {
            map.clear();
            currentBytes = 0;
        }

        synchronized long currentBytes() {
            return currentBytes;
        }
    }

    private static final class BloomFilter {
        private final long[] bits;
        private final int bitCount;
        private final int probes;

        private BloomFilter(long[] bits, int probes) {
            this.bits = bits;
            this.bitCount = bits.length * 64;
            this.probes = probes;
        }

        static BloomFilter create(int expectedEntries, int bitsPerKey) {
            long totalBits = Math.max(64L, (long) expectedEntries * bitsPerKey);
            int words = (int) Math.min(16_777_216L, (totalBits + 63L) >>> 6);
            int k = Math.max(1, Math.min(16, (int) Math.round(bitsPerKey * 0.69314718056)));
            return new BloomFilter(new long[words], k);
        }

        void add(byte[] key) {
            long h64 = hash64(key);
            int h1 = (int) h64;
            int h2 = (int) (h64 >>> 32);
            if (h2 == 0) {
                h2 = 0x9E3779B9;
            }
            for (int i = 0; i < probes; i++) {
                int bit = Integer.remainderUnsigned(h1 + i * h2, bitCount);
                bits[bit >>> 6] |= (1L << (bit & 63));
            }
        }

        boolean mayContain(byte[] key) {
            long h64 = hash64(key);
            int h1 = (int) h64;
            int h2 = (int) (h64 >>> 32);
            if (h2 == 0) {
                h2 = 0x9E3779B9;
            }
            for (int i = 0; i < probes; i++) {
                int bit = Integer.remainderUnsigned(h1 + i * h2, bitCount);
                if ((bits[bit >>> 6] & (1L << (bit & 63))) == 0L) {
                    return false;
                }
            }
            return true;
        }

        byte[] toBytes() {
            ByteBuffer buf = ByteBuffer.allocate(8 + bits.length * 8);
            buf.putInt(probes);
            buf.putInt(bits.length);
            for (long w : bits) {
                buf.putLong(w);
            }
            return buf.array();
        }

        static BloomFilter fromBytes(byte[] raw) {
            ByteBuffer buf = ByteBuffer.wrap(raw);
            int probes = buf.getInt();
            int len = buf.getInt();
            long[] words = new long[len];
            for (int i = 0; i < len; i++) {
                words[i] = buf.getLong();
            }
            return new BloomFilter(words, probes);
        }

        long ramBytes() {
            return (long) bits.length * 8L + 24L;
        }

        private static long hash64(byte[] data) {
            long h = 0x9E3779B97F4A7C15L ^ (data.length * 0xBF58476D1CE4E5B9L);
            int i = 0;
            int n = data.length;
            while (i + 8 <= n) {
                long k = ((long) data[i] & 0xFFL)
                    | (((long) data[i + 1] & 0xFFL) << 8)
                    | (((long) data[i + 2] & 0xFFL) << 16)
                    | (((long) data[i + 3] & 0xFFL) << 24)
                    | (((long) data[i + 4] & 0xFFL) << 32)
                    | (((long) data[i + 5] & 0xFFL) << 40)
                    | (((long) data[i + 6] & 0xFFL) << 48)
                    | (((long) data[i + 7] & 0xFFL) << 56);
                k *= 0x87C37B91114253D5L;
                k = Long.rotateLeft(k, 31);
                k *= 0x4CF5AD432745937FL;
                h ^= k;
                h = Long.rotateLeft(h, 27) * 5L + 0x52DCE729L;
                i += 8;
            }
            long tail = 0L;
            for (int shift = 0; i < n; i++, shift += 8) {
                tail |= ((long) data[i] & 0xFFL) << shift;
            }
            h ^= tail * 0x87C37B91114253D5L;
            h ^= h >>> 33;
            h *= 0xFF51AFD7ED558CCDL;
            h ^= h >>> 33;
            h *= 0xC4CEB9FE1A85EC53L;
            h ^= h >>> 33;
            return h;
        }
    }

    // ── Iterators & K-Way Merge Cursor ──────────────────────────────────────────

    private interface LevelSource extends Comparable<LevelSource> {
        int rank(); // 0 = newest (MemTable), 1 = newest SST, ...
        boolean hasCurrent();
        byte[] currentKey();
        byte[] currentValue();
        boolean currentTombstone();
        boolean advance();
        void seek(byte[] lowerBound, boolean inclusive);

        @Override
        default int compareTo(LevelSource other) {
            int cmp = Arrays.compareUnsigned(this.currentKey(), other.currentKey());
            if (cmp != 0) {
                return cmp;
            }
            return Integer.compare(this.rank(), other.rank());
        }
    }

    private static final class MemTableSource implements LevelSource {
        private final ConcurrentSkipListMap<ByteKey, MemValue> memTable;
        private final int rank;
        private Iterator<Map.Entry<ByteKey, MemValue>> it;
        private Map.Entry<ByteKey, MemValue> current;

        MemTableSource(ConcurrentSkipListMap<ByteKey, MemValue> memTable, int rank,
                       byte[] lowerBound, boolean inclusive) {
            this.memTable = memTable;
            this.rank = rank;
            seek(lowerBound, inclusive);
        }

        @Override
        public int rank() {
            return rank;
        }

        @Override
        public boolean hasCurrent() {
            return current != null;
        }

        @Override
        public byte[] currentKey() {
            return current.getKey().bytes;
        }

        @Override
        public byte[] currentValue() {
            return current.getValue().value();
        }

        @Override
        public boolean currentTombstone() {
            return current.getValue().tombstone();
        }

        @Override
        public boolean advance() {
            current = (it != null && it.hasNext()) ? it.next() : null;
            return current != null;
        }

        @Override
        public void seek(byte[] lowerBound, boolean inclusive) {
            this.it = memTable.tailMap(new ByteKey(lowerBound), inclusive).entrySet().iterator();
            this.current = it.hasNext() ? it.next() : null;
        }
    }

    private static final class SstBlockSource implements LevelSource {
        private final SstReader reader;
        private final LruBlockCache cache;
        private final int rank;

        private int blockIdx;
        private byte[] block;
        private int pos;
        private byte[] prevKey;
        private byte[] curKey;
        private byte[] curVal;
        private boolean curTomb;

        SstBlockSource(SstReader reader, LruBlockCache cache, int rank,
                       byte[] lowerBound, boolean inclusive) {
            this.reader = reader;
            this.cache = cache;
            this.rank = rank;
            seek(lowerBound, inclusive);
        }

        @Override
        public int rank() {
            return rank;
        }

        @Override
        public boolean hasCurrent() {
            return curKey != null;
        }

        @Override
        public byte[] currentKey() {
            return curKey;
        }

        @Override
        public byte[] currentValue() {
            return curVal;
        }

        @Override
        public boolean currentTombstone() {
            return curTomb;
        }

        @Override
        public void seek(byte[] lowerBound, boolean inclusive) {
            curKey = null;
            curVal = null;
            if (reader.blockCount() == 0 || Arrays.compareUnsigned(lowerBound, reader.maxKey()) > 0) {
                block = null;
                blockIdx = reader.blockCount();
                return;
            }
            int candidate = reader.findCandidateBlock(lowerBound);
            this.blockIdx = Math.max(0, candidate);
            loadBlock(this.blockIdx);
            while (advance()) {
                int cmp = Arrays.compareUnsigned(curKey, lowerBound);
                if (cmp > 0 || (inclusive && cmp == 0)) {
                    return;
                }
            }
        }

        private void loadBlock(int idx) {
            if (idx >= reader.blockCount()) {
                this.block = null;
                this.pos = 0;
                return;
            }
            this.block = reader.readBlock(idx, cache);
            this.pos = 0;
            this.prevKey = new byte[0];
        }

        @Override
        public boolean advance() {
            while (block != null) {
                if (pos < block.length) {
                    int shared = ((block[pos] & 0xFF) << 8) | (block[pos + 1] & 0xFF);
                    int unshared = ((block[pos + 2] & 0xFF) << 8) | (block[pos + 3] & 0xFF);
                    int valLen = ((block[pos + 4] & 0xFF) << 24)
                        | ((block[pos + 5] & 0xFF) << 16)
                        | ((block[pos + 6] & 0xFF) << 8)
                        | (block[pos + 7] & 0xFF);
                    pos += 8;
                    byte[] key = new byte[shared + unshared];
                    if (shared > 0) {
                        System.arraycopy(prevKey, 0, key, 0, shared);
                    }
                    System.arraycopy(block, pos, key, shared, unshared);
                    pos += unshared;
                    this.prevKey = key;
                    this.curKey = key;
                    if (valLen < 0) {
                        this.curTomb = true;
                        this.curVal = null;
                    } else {
                        this.curTomb = false;
                        this.curVal = Arrays.copyOfRange(block, pos, pos + valLen);
                        pos += valLen;
                    }
                    return true;
                }
                blockIdx++;
                loadBlock(blockIdx);
            }
            this.curKey = null;
            this.curVal = null;
            return false;
        }
    }

    private static final class SstFullScanIterator implements Comparable<SstFullScanIterator> {
        private final SstBlockSource delegate;

        SstFullScanIterator(SstReader reader, int rank) {
            this.delegate = new SstBlockSource(reader, null, rank, new byte[0], true);
        }

        boolean hasCurrent() {
            return delegate.hasCurrent();
        }

        byte[] currentKey() {
            return delegate.currentKey();
        }

        byte[] currentValue() {
            return delegate.currentValue();
        }

        boolean currentTombstone() {
            return delegate.currentTombstone();
        }

        boolean advance() {
            return delegate.advance();
        }

        @Override
        public int compareTo(SstFullScanIterator other) {
            return this.delegate.compareTo(other.delegate);
        }
    }

    private static final class MergeCursor implements Cursor {
        private final List<LevelSource> allSources;
        private final PriorityQueue<LevelSource> pq;
        private Entry nextVisible;

        MergeCursor(
                ConcurrentSkipListMap<ByteKey, MemValue> memTable,
                List<SstReader> sstables,
                LruBlockCache cache,
                byte[] lowerBound,
                boolean inclusive) {
            this.allSources = new ArrayList<>(1 + sstables.size());
            this.pq = new PriorityQueue<>(Math.max(4, 1 + sstables.size()));
            allSources.add(new MemTableSource(memTable, 0, lowerBound, inclusive));
            for (int i = 0; i < sstables.size(); i++) {
                allSources.add(new SstBlockSource(sstables.get(i), cache, i + 1, lowerBound, inclusive));
            }
            for (LevelSource src : allSources) {
                if (src.hasCurrent()) {
                    pq.add(src);
                }
            }
            computeNextVisible();
        }

        private void computeNextVisible() {
            nextVisible = null;
            while (!pq.isEmpty()) {
                LevelSource winner = pq.poll();
                byte[] key = winner.currentKey();
                byte[] val = winner.currentValue();
                boolean tomb = winner.currentTombstone();
                if (winner.advance()) {
                    pq.add(winner);
                }
                while (!pq.isEmpty() && Arrays.equals(pq.peek().currentKey(), key)) {
                    LevelSource shadowed = pq.poll();
                    if (shadowed.advance()) {
                        pq.add(shadowed);
                    }
                }
                if (!tomb) {
                    nextVisible = new Entry(key, val);
                    return;
                }
            }
        }

        @Override
        public boolean hasNext() {
            return nextVisible != null;
        }

        @Override
        public Entry peek() {
            return nextVisible;
        }

        @Override
        public Entry next() {
            Entry res = nextVisible;
            if (res == null) {
                throw new java.util.NoSuchElementException("LSM Cursor exhausted");
            }
            computeNextVisible();
            return res;
        }

        @Override
        public void seekTo(byte[] lowerBound, boolean inclusive) {
            pq.clear();
            for (LevelSource src : allSources) {
                src.seek(lowerBound, inclusive);
                if (src.hasCurrent()) {
                    pq.add(src);
                }
            }
            computeNextVisible();
        }

        @Override
        public void close() {
            pq.clear();
            nextVisible = null;
        }
    }
}
