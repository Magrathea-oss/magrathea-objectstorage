package com.example.magrathea.s3api.security;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import reactor.test.StepVerifier;

import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousFileChannel;
import java.nio.channels.CompletionHandler;
import java.nio.channels.FileLock;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntConsumer;

import static org.assertj.core.api.Assertions.assertThat;

class FileS3SecurityAuditSinkAsyncTest {

    @TempDir
    Path tempDir;

    @Test
    void providerOwnedAsynchronousAppendsPreserveExactHashChainOrder()
            throws Exception {
        String caller = Thread.currentThread().getName();
        try (FileS3SecurityAuditSink sink = new FileS3SecurityAuditSink(
                tempDir.resolve("ordered-audit.tsv"))) {
            List<CompletableFuture<Void>> appends = new ArrayList<>();
            for (int index = 0; index < 64; index++) {
                appends.add(sink.recordAsync(event(index)).toFuture());
            }
            CompletableFuture.allOf(appends.toArray(CompletableFuture[]::new))
                .get(10, TimeUnit.SECONDS);

            assertThat(sink.events()).hasSize(64);
            assertThat(sink.verifyIntegrity()).isTrue();
            assertThat(sink.lastWriterThreadName()).isNotEqualTo(caller);
            assertThat(sink.lastWriterThreadName())
                .doesNotStartWith("s3-audit-writer");
        }
    }

    @Test
    void committedPrefixSnapshotMovesOnlyAfterExactAppendCompletion() throws Exception {
        ControlledAuditChannel channel = new ControlledAuditChannel();
        Path file = tempDir.resolve("committed-prefix-audit.tsv");
        try (FileS3SecurityAuditSink sink = new FileS3SecurityAuditSink(
                file, 2, ignored -> channel)) {
            var empty = sink.committedSnapshot();
            assertThat(empty.file()).isEqualTo(file.toAbsolutePath().normalize());
            assertThat(empty.committedBytes()).isZero();
            assertThat(empty.committedTailSha256())
                    .isEqualTo(S3SecurityAuditCommitSource.GENESIS_SHA256);

            CompletableFuture<Void> append = sink.recordAsync(event(1)).toFuture();
            channel.awaitWriteStarted();
            assertThat(sink.committedSnapshot()).isEqualTo(empty);

            channel.completeCurrentWrite(5);
            channel.awaitWriteStarted();
            assertThat(sink.committedSnapshot()).isEqualTo(empty);

            channel.completeCurrentWrite();
            append.get(5, TimeUnit.SECONDS);
            var committed = sink.committedSnapshot();
            assertThat(committed.sourceSession()).isEqualTo(empty.sourceSession());
            assertThat(committed.contentGeneration()).isZero();
            assertThat(committed.committedBytes()).isEqualTo(channel.size());
            assertThat(committed.committedBytes()).isPositive();
            assertThat(committed.committedTailSha256())
                    .isNotEqualTo(S3SecurityAuditCommitSource.GENESIS_SHA256);

            sink.clear();
            var cleared = sink.committedSnapshot();
            assertThat(cleared.sourceSession()).isEqualTo(empty.sourceSession());
            assertThat(cleared.contentGeneration()).isEqualTo(1);
            assertThat(cleared.committedBytes()).isZero();
            assertThat(cleared.committedTailSha256())
                    .isEqualTo(S3SecurityAuditCommitSource.GENESIS_SHA256);
        }
    }

    @Test
    void finiteReactiveQueueRejectsWithoutApplicationExecutor() throws Exception {
        ControlledAuditChannel channel = new ControlledAuditChannel();
        try (FileS3SecurityAuditSink sink = new FileS3SecurityAuditSink(
                tempDir.resolve("controlled-audit.tsv"), 1, ignored -> channel)) {
            CompletableFuture<Void> active = sink.recordAsync(event(1)).toFuture();
            channel.awaitWriteStarted();
            CompletableFuture<Void> queued = sink.recordAsync(event(2)).toFuture();
            assertThat(sink.queuedAppendCount()).isEqualTo(1);

            StepVerifier.create(sink.recordAsync(event(3)))
                .expectErrorSatisfies(error -> {
                    assertThat(error).isInstanceOf(RejectedExecutionException.class);
                    assertThat(error.getMessage()).contains("queue is saturated");
                })
                .verify();

            channel.completeCurrentWrite();
            channel.awaitWriteStarted();
            channel.completeCurrentWrite();
            CompletableFuture.allOf(active, queued).get(5, TimeUnit.SECONDS);
            assertThat(sink.queuedAppendCount()).isZero();
        }
    }

    @Test
    void cancelledSubscriberDoesNotBreakAnAdmittedHashChain() throws Exception {
        ControlledAuditChannel channel = new ControlledAuditChannel();
        try (FileS3SecurityAuditSink sink = new FileS3SecurityAuditSink(
                tempDir.resolve("cancelled-audit.tsv"), 2, ignored -> channel)) {
            CompletableFuture<Void> cancelled = sink.recordAsync(event(4)).toFuture();
            channel.awaitWriteStarted();
            cancelled.cancel(true);
            CompletableFuture<Void> successor = sink.recordAsync(event(5)).toFuture();

            channel.completeCurrentWrite();
            channel.awaitWriteStarted();
            assertThat(channel.positions().getLast()).isPositive();
            channel.completeCurrentWrite();

            successor.get(5, TimeUnit.SECONDS);
            assertThat(cancelled.isCancelled()).isTrue();
            assertThat(sink.queuedAppendCount()).isZero();
        }
    }

    @Test
    void partialProviderWritesReuseOneBufferUntilExactCompletion() throws Exception {
        ControlledAuditChannel channel = new ControlledAuditChannel();
        try (FileS3SecurityAuditSink sink = new FileS3SecurityAuditSink(
                tempDir.resolve("partial-audit.tsv"), 2, ignored -> channel)) {
            CompletableFuture<Void> append = sink.recordAsync(event(7)).toFuture();
            channel.awaitWriteStarted();
            channel.completeCurrentWrite(5);
            channel.awaitWriteStarted();
            channel.completeCurrentWrite(9);
            channel.awaitWriteStarted();
            channel.completeCurrentWrite();

            append.get(5, TimeUnit.SECONDS);
            assertThat(channel.positions()).containsExactly(0L, 5L, 14L);
            assertThat(channel.buffers()).allMatch(
                buffer -> buffer == channel.buffers().getFirst());
        }
    }

    private static S3SecurityAuditSink.AuditEvent event(int index) {
        return new S3SecurityAuditSink.AuditEvent(
            Instant.parse("2026-08-10T12:00:00Z").plusSeconds(index),
            "request-" + index,
            "principal",
            "s3:PutObject",
            "audit-bucket",
            "objects/" + index,
            "allow",
            "policy",
            200,
            null);
    }

    private static final class ControlledAuditChannel
            extends AsynchronousFileChannel {

        private final AtomicBoolean open = new AtomicBoolean(true);
        private final AtomicReference<IntConsumer> completion = new AtomicReference<>();
        private final AtomicReference<Runnable> failure = new AtomicReference<>();
        private final AtomicReference<CountDownLatch> writeStarted =
            new AtomicReference<>(new CountDownLatch(1));
        private final List<ByteBuffer> buffers = new ArrayList<>();
        private final List<Long> positions = new ArrayList<>();
        private long size;

        @Override
        public <A> void write(
                ByteBuffer source,
                long position,
                A attachment,
                CompletionHandler<Integer, ? super A> handler) {
            if (!open.get()) {
                handler.failed(new java.nio.channels.AsynchronousCloseException(), attachment);
                return;
            }
            buffers.add(source);
            positions.add(position);
            completion.set(written -> {
                source.position(source.position() + written);
                size = Math.max(size, position + written);
                handler.completed(written, attachment);
            });
            failure.set(() -> handler.failed(
                new java.nio.channels.AsynchronousCloseException(), attachment));
            writeStarted.get().countDown();
        }

        void awaitWriteStarted() throws InterruptedException {
            CountDownLatch started = writeStarted.get();
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
        }

        void completeCurrentWrite() {
            IntConsumer pending = completion.get();
            assertThat(pending).isNotNull();
            completeCurrentWrite(buffers.getLast().remaining());
        }

        void completeCurrentWrite(int written) {
            IntConsumer pending = completion.getAndSet(null);
            assertThat(pending).isNotNull();
            assertThat(written).isBetween(0, buffers.getLast().remaining());
            failure.set(null);
            writeStarted.set(new CountDownLatch(1));
            pending.accept(written);
        }

        List<ByteBuffer> buffers() {
            return List.copyOf(buffers);
        }

        List<Long> positions() {
            return List.copyOf(positions);
        }

        @Override
        public long size() {
            return size;
        }

        @Override
        public AsynchronousFileChannel truncate(long newSize) {
            size = newSize;
            return this;
        }

        @Override
        public void close() {
            if (open.compareAndSet(true, false)) {
                Runnable pending = failure.getAndSet(null);
                completion.set(null);
                if (pending != null) {
                    pending.run();
                }
            }
        }

        @Override
        public boolean isOpen() {
            return open.get();
        }

        @Override
        public void force(boolean metadata) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <A> void lock(
                long position,
                long size,
                boolean shared,
                A attachment,
                CompletionHandler<FileLock, ? super A> handler) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Future<FileLock> lock(long position, long size, boolean shared) {
            throw new UnsupportedOperationException();
        }

        @Override
        public FileLock tryLock(long position, long size, boolean shared) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <A> void read(
                ByteBuffer destination,
                long position,
                A attachment,
                CompletionHandler<Integer, ? super A> handler) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Future<Integer> read(ByteBuffer destination, long position) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Future<Integer> write(ByteBuffer source, long position) {
            throw new UnsupportedOperationException();
        }
    }
}
