package com.example.magrathea.s3api.security;

import reactor.core.publisher.Mono;
import reactor.core.publisher.MonoSink;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousFileChannel;
import java.nio.channels.CompletionHandler;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

public final class FileS3SecurityAuditSink
        implements S3SecurityAuditSink, S3SecurityAuditCommitSource {

    static final int WRITER_QUEUE_CAPACITY = 1024;
    private static final int MAX_GROUP_COMMIT_BATCH = 256;
    private static final byte[] LINE_SEPARATOR_BYTES =
        System.lineSeparator().getBytes(StandardCharsets.UTF_8);
    private static final String GENESIS_HASH = S3SecurityAuditCommitSource.GENESIS_SHA256;
    private static final ThreadLocal<MessageDigest> THREAD_LOCAL_SHA256 =
        ThreadLocal.withInitial(() -> {
            try {
                return MessageDigest.getInstance("SHA-256");
            } catch (Exception e) {
                throw new IllegalStateException("SHA-256 unavailable", e);
            }
        });

    private final Path file;
    private final AsynchronousFileChannel channel;
    private final int queueCapacity;
    private final Object writerMonitor = new Object();
    private final ArrayDeque<AuditAppend> queuedAppends = new ArrayDeque<>();
    private final UUID sourceSession = UUID.randomUUID();
    private final AtomicReference<AuditCommitSnapshot> committedSnapshot =
            new AtomicReference<>();
    private volatile String lastWriterThreadName = "";
    private AuditAppend activeAppend;
    private String lastHash;
    private long appendPosition;
    private long contentGeneration;
    private boolean closed;

    public FileS3SecurityAuditSink(Path file) {
        this(file, WRITER_QUEUE_CAPACITY,
            FileS3SecurityAuditSink::openAsynchronousAuditChannel);
    }

    public FileS3SecurityAuditSink(
            Path file, ExecutorService asyncFileExecutor) {
        this(file, WRITER_QUEUE_CAPACITY,
            path -> openAsynchronousAuditChannel(path, asyncFileExecutor));
    }

    FileS3SecurityAuditSink(
            Path file,
            int queueCapacity,
            AuditChannelFactory channelFactory) {
        this.file = java.util.Objects.requireNonNull(file, "file must not be null");
        if (queueCapacity < 1) {
            throw new IllegalArgumentException("audit queue capacity must be positive");
        }
        this.queueCapacity = queueCapacity;
        java.util.Objects.requireNonNull(
            channelFactory, "channelFactory must not be null");
        try {
            Path parent = file.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            lastHash = readLastHash();
            channel = channelFactory.open(file);
            appendPosition = channel.size();
            publishCommittedSnapshot();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to initialize audit file " + file, e);
        }
    }

    @Override
    public void record(AuditEvent event) {
        recordAsync(event).block();
    }

    @Override
    public Mono<Void> recordAsync(AuditEvent event) {
        java.util.Objects.requireNonNull(event, "event must not be null");
        return Mono.<Void>create(sink -> enqueue(new AuditAppend(event, sink)));
    }

    private void enqueue(AuditAppend append) {
        boolean start;
        synchronized (writerMonitor) {
            if (closed) {
                append.sink().error(new RejectedExecutionException(
                    "audit append queue is closed"));
                return;
            }
            if (activeAppend == null) {
                activeAppend = append;
                start = true;
            } else if (queuedAppends.size() >= queueCapacity) {
                append.sink().error(new RejectedExecutionException(
                    "audit append queue is saturated"));
                return;
            } else {
                queuedAppends.addLast(append);
                start = false;
            }
        }
        if (start) {
            startAppend(append);
        }
    }

    private void startAppend(AuditAppend append) {
        try {
            synchronized (writerMonitor) {
                if (activeAppend != append || append.terminal().get()) {
                    return;
                }
                String serializedFields = serializeFields(append.event());
                String nextHash = chainHash(lastHash, serializedFields);
                if (queuedAppends.isEmpty()) {
                    String line = serializedFields + "\t" + nextHash
                        + System.lineSeparator();
                    append.prepare(
                        ByteBuffer.wrap(line.getBytes(StandardCharsets.UTF_8)),
                        appendPosition,
                        nextHash,
                        List.of());
                } else {
                    List<AuditAppend> followers = new ArrayList<>(
                        Math.min(queuedAppends.size(), MAX_GROUP_COMMIT_BATCH - 1));
                    StringBuilder batchLines = new StringBuilder(
                        (followers.size() + 2) * 192);
                    batchLines.append(serializedFields).append('\t')
                        .append(nextHash).append(System.lineSeparator());
                    String runningHash = nextHash;
                    while (followers.size() < MAX_GROUP_COMMIT_BATCH - 1
                            && !queuedAppends.isEmpty()) {
                        AuditAppend follower = queuedAppends.pollFirst();
                        if (follower == null) {
                            break;
                        }
                        String followerFields = serializeFields(follower.event());
                        runningHash = chainHash(runningHash, followerFields);
                        batchLines.append(followerFields).append('\t')
                            .append(runningHash).append(System.lineSeparator());
                        followers.add(follower);
                    }
                    append.prepare(
                        ByteBuffer.wrap(
                            batchLines.toString().getBytes(StandardCharsets.UTF_8)),
                        appendPosition,
                        runningHash,
                        followers);
                }
            }
            writeNext(append);
        } catch (RuntimeException failure) {
            failAppend(append, failure);
        }
    }

    private void writeNext(AuditAppend append) {
        try {
            channel.write(
                append.bytes(), append.position(), append, APPEND_COMPLETION);
        } catch (RuntimeException failure) {
            failAppend(append, failure);
        }
    }

    private void completeAppend(AuditAppend append) {
        if (!append.terminal().compareAndSet(false, true)) {
            return;
        }
        List<AuditAppend> followers = append.followers();
        AuditAppend next;
        synchronized (writerMonitor) {
            if (activeAppend != append) {
                return;
            }
            appendPosition = append.position();
            lastHash = append.nextHash();
            publishCommittedSnapshot();
            lastWriterThreadName = Thread.currentThread().getName();
            activeAppend = queuedAppends.pollFirst();
            next = activeAppend;
        }
        append.sink().success();
        for (int i = 0; i < followers.size(); i++) {
            AuditAppend follower = followers.get(i);
            if (follower.terminal().compareAndSet(false, true)) {
                follower.sink().success();
            }
        }
        if (next != null) {
            startAppend(next);
        }
    }

    private void failAppend(AuditAppend append, Throwable failure) {
        if (!append.terminal().compareAndSet(false, true)) {
            return;
        }
        List<AuditAppend> followers = append.followers();
        Throwable reported = failure;
        AuditAppend next;
        synchronized (writerMonitor) {
            if (activeAppend != append) {
                return;
            }
            try {
                channel.truncate(appendPosition);
            } catch (IOException | RuntimeException truncateFailure) {
                failure.addSuppressed(truncateFailure);
                reported = failure;
            }
            activeAppend = queuedAppends.pollFirst();
            next = activeAppend;
        }
        append.sink().error(reported);
        for (int i = 0; i < followers.size(); i++) {
            AuditAppend follower = followers.get(i);
            if (follower.terminal().compareAndSet(false, true)) {
                follower.sink().error(reported);
            }
        }
        if (next != null) {
            startAppend(next);
        }
    }

    @Override
    public List<AuditEvent> events() {
        synchronized (writerMonitor) {
            requireIdle("read audit events");
            if (!Files.exists(file)) {
                return List.of();
            }
            try {
                List<AuditEvent> events = new ArrayList<>();
                for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                    if (!line.isBlank()) {
                        events.add(deserialize(line));
                    }
                }
                return List.copyOf(events);
            } catch (IOException e) {
                throw new UncheckedIOException(
                    "Failed to read S3 security audit events", e);
            }
        }
    }

    public boolean verifyIntegrity() {
        synchronized (writerMonitor) {
            requireIdle("verify audit integrity");
            if (!Files.exists(file)) {
                return true;
            }
            try {
                String previousHash = GENESIS_HASH;
                for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                    if (line.isBlank()) {
                        continue;
                    }
                    String[] parts = line.split("\t", -1);
                    if (parts.length == 10) {
                        previousHash = chainHash(previousHash, line);
                        continue;
                    }
                    if (parts.length != 11) {
                        return false;
                    }
                    String fields = String.join(
                        "\t", java.util.Arrays.copyOf(parts, 10));
                    String expected = chainHash(previousHash, fields);
                    if (!MessageDigest.isEqual(
                            expected.getBytes(StandardCharsets.UTF_8),
                            parts[10].getBytes(StandardCharsets.UTF_8))) {
                        return false;
                    }
                    previousHash = parts[10];
                }
                return true;
            } catch (IOException | RuntimeException e) {
                return false;
            }
        }
    }

    @Override
    public void clear() {
        synchronized (writerMonitor) {
            requireIdle("clear audit events");
            try {
                channel.truncate(0);
                appendPosition = 0;
                lastHash = GENESIS_HASH;
                contentGeneration = Math.incrementExact(contentGeneration);
                publishCommittedSnapshot();
            } catch (IOException e) {
                throw new UncheckedIOException(
                    "Failed to clear S3 security audit events", e);
            }
        }
    }

    public Path file() {
        return file;
    }

    /** Lock-free committed-prefix evidence; this method never acquires the append monitor. */
    @Override
    public AuditCommitSnapshot committedSnapshot() {
        return committedSnapshot.get();
    }

    String lastWriterThreadName() {
        return lastWriterThreadName;
    }

    int queuedAppendCount() {
        synchronized (writerMonitor) {
            return queuedAppends.size();
        }
    }

    @Override
    public void close() {
        List<AuditAppend> rejected;
        synchronized (writerMonitor) {
            if (closed) {
                return;
            }
            closed = true;
            rejected = List.copyOf(queuedAppends);
            queuedAppends.clear();
        }
        RejectedExecutionException closing = new RejectedExecutionException(
            "audit append queue closed before completion");
        rejected.forEach(append -> append.sink().error(closing));
        try {
            channel.close();
        } catch (IOException e) {
            throw new UncheckedIOException(
                "Failed to close S3 security audit file " + file, e);
        }
    }

    private void requireIdle(String operation) {
        synchronized (writerMonitor) {
            if (activeAppend != null || !queuedAppends.isEmpty()) {
                throw new IllegalStateException(
                    "Cannot " + operation + " while audit appends are active");
            }
        }
    }

    private void publishCommittedSnapshot() {
        committedSnapshot.set(new AuditCommitSnapshot(
                file,
                sourceSession,
                contentGeneration,
                appendPosition,
                lastHash));
    }

    private String readLastHash() throws IOException {
        if (!Files.exists(file)) {
            return GENESIS_HASH;
        }
        String previousHash = GENESIS_HASH;
        for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
            if (line.isBlank()) {
                continue;
            }
            String[] parts = line.split("\t", -1);
            if (parts.length == 11) {
                previousHash = parts[10];
            } else if (parts.length == 10) {
                previousHash = chainHash(previousHash, line);
            }
        }
        return previousHash;
    }

    private static AsynchronousFileChannel openAsynchronousAuditChannel(Path path)
            throws IOException {
        return AsynchronousFileChannel.open(
            path, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
    }

    private static AsynchronousFileChannel openAsynchronousAuditChannel(
            Path path, ExecutorService asyncFileExecutor) throws IOException {
        return AsynchronousFileChannel.open(
            path, Set.of(StandardOpenOption.CREATE, StandardOpenOption.WRITE),
            java.util.Objects.requireNonNull(
                asyncFileExecutor, "asyncFileExecutor must not be null"));
    }

    private static String serializeFields(AuditEvent event) {
        return String.join("\t",
            encode(event.timestamp().toString()),
            encode(event.requestId()),
            encode(event.principal()),
            encode(event.action()),
            encode(event.bucket()),
            encode(event.key()),
            encode(event.decision()),
            encode(event.reason()),
            Integer.toString(event.responseStatus()),
            encode(event.encryptionMode())
        );
    }

    private static AuditEvent deserialize(String line) {
        String[] parts = line.split("\t", -1);
        if (parts.length != 10 && parts.length != 11) {
            throw new IllegalStateException("Malformed audit event line: " + line);
        }
        return new AuditEvent(
            Instant.parse(decode(parts[0])),
            decode(parts[1]),
            decode(parts[2]),
            decode(parts[3]),
            decode(parts[4]),
            decode(parts[5]),
            decode(parts[6]),
            decode(parts[7]),
            Integer.parseInt(parts[8]),
            decode(parts[9])
        );
    }

    private static String chainHash(String previousHash, String serializedFields) {
        MessageDigest digest = THREAD_LOCAL_SHA256.get();
        digest.reset();
        digest.update(previousHash.getBytes(StandardCharsets.UTF_8));
        digest.update((byte) '\n');
        digest.update(serializedFields.getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(digest.digest());
    }

    private static String encode(String value) {
        if (value == null) {
            return "";
        }
        return java.util.Base64.getEncoder().encodeToString(
            value.getBytes(StandardCharsets.UTF_8));
    }

    private static String decode(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        return new String(
            java.util.Base64.getDecoder().decode(value), StandardCharsets.UTF_8);
    }

    @FunctionalInterface
    interface AuditChannelFactory {
        AsynchronousFileChannel open(Path path) throws IOException;
    }

    private static final CompletionHandler<Integer, AuditAppend> APPEND_COMPLETION =
        new CompletionHandler<>() {
            @Override
            public void completed(Integer written, AuditAppend append) {
                if (written == null || written < 0) {
                    append.owner().failAppend(append, new IOException(
                        "Asynchronous audit append ended before byte completion"));
                    return;
                }
                append.advance(written);
                if (append.bytes().hasRemaining()) {
                    append.owner().writeNext(append);
                } else {
                    append.owner().completeAppend(append);
                }
            }

            @Override
            public void failed(Throwable failure, AuditAppend append) {
                append.owner().failAppend(append, failure);
            }
        };

    private final class AuditAppend {
        private final AuditEvent event;
        private final MonoSink<Void> sink;
        private final AtomicBoolean terminal = new AtomicBoolean();
        private ByteBuffer bytes;
        private long position;
        private String nextHash;
        private List<AuditAppend> followers = List.of();

        private AuditAppend(AuditEvent event, MonoSink<Void> sink) {
            this.event = event;
            this.sink = sink;
        }

        private FileS3SecurityAuditSink owner() {
            return FileS3SecurityAuditSink.this;
        }

        private AuditEvent event() {
            return event;
        }

        private MonoSink<Void> sink() {
            return sink;
        }

        private AtomicBoolean terminal() {
            return terminal;
        }

        private void prepare(
                ByteBuffer bytes,
                long position,
                String nextHash,
                List<AuditAppend> followers) {
            this.bytes = bytes;
            this.position = position;
            this.nextHash = nextHash;
            this.followers = followers == null || followers.isEmpty()
                ? List.of() : List.copyOf(followers);
        }

        private ByteBuffer bytes() {
            return bytes;
        }

        private long position() {
            return position;
        }

        private String nextHash() {
            return nextHash;
        }

        private List<AuditAppend> followers() {
            return followers;
        }

        private void advance(int written) {
            position += written;
        }
    }
}
