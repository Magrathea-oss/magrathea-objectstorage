package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import com.example.magrathea.storageengine.domain.valueobject.VersionId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.AsynchronousFileChannel;
import java.nio.channels.CompletionHandler;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntConsumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Focused asynchronous byte, cancellation, lease, and finite-executor evidence for REQ-PERF-035. */
class S3ObjectManifestReferenceStoreReactiveIoTest {

    @TempDir
    Path temporaryRoot;

    @Test
    void asynchronousReferenceWriterReusesOneBufferAcrossPartialCompletions() {
        ControlledAsynchronousFileChannel channel = new ControlledAsynchronousFileChannel();
        try (S3ObjectManifestReferenceStore store = controlledStore(channel)) {
            byte[] content = "deterministic-latest-reference".getBytes(java.nio.charset.StandardCharsets.UTF_8);

            StepVerifier.create(store.writeTemporaryReference(
                    temporaryRoot.resolve("partial-reference.tmp"), content))
                .then(channel::awaitWriteStarted)
                .then(() -> channel.completeWrite(4))
                .then(() -> channel.completeWrite(7))
                .then(() -> channel.completeWrite(content.length - 11))
                .expectNext((long) content.length)
                .verifyComplete();

            assertEquals(List.of(0L, 4L, 11L), channel.writePositions());
            for (ByteBuffer buffer : channel.writeBuffers()) {
                assertSame(channel.writeBuffers().getFirst(), buffer);
            }
            assertFalse(channel.isOpen());
        }
    }

    @Test
    void cancellationClosesReferenceChannelAndCleansUnpublishedTemporaryFile() {
        ControlledAsynchronousFileChannel channel = new ControlledAsynchronousFileChannel();
        try (S3ObjectManifestReferenceStore store = controlledStore(channel)) {
            StepVerifier.create(store.commitLatest("reactive-reference-bucket", "cancel/object.bin",
                    ignored -> java.util.Optional.of(reference("cancel/object.bin", 1))))
                .then(channel::awaitWriteStarted)
                .thenCancel()
                .verify();

            awaitNoTemporaryReference();
            assertFalse(channel.isOpen());
            assertTrue(store.find(
                "reactive-reference-bucket", "cancel/object.bin").block().isEmpty());
        }
    }

    @Test
    void asynchronousErrorClosesReferenceChannelAndCleansUnpublishedTemporaryFile() {
        ControlledAsynchronousFileChannel channel = new ControlledAsynchronousFileChannel();
        try (S3ObjectManifestReferenceStore store = controlledStore(channel)) {
            StepVerifier.create(store.commitLatest("reactive-reference-bucket", "error/object.bin",
                    ignored -> java.util.Optional.of(reference("error/object.bin", 2))))
                .then(channel::awaitWriteStarted)
                .then(channel::failWrite)
                .expectErrorSatisfies(error -> {
                    assertInstanceOf(UncheckedIOException.class, error);
                    assertInstanceOf(AsynchronousCloseException.class, error.getCause());
                })
                .verify();

            awaitNoTemporaryReference();
            assertFalse(channel.isOpen());
            assertTrue(store.find(
                "reactive-reference-bucket", "error/object.bin").block().isEmpty());
        }
    }

    @Test
    void restartReconstructsCurrentReferenceAndCommittedSizeFromPublishedFile() {
        Path root = temporaryRoot.resolve("restart-references");
        S3ObjectManifestReferenceStore.Reference expected = reference("restart/object.bin", 3);
        try (S3ObjectManifestReferenceStore writer = new S3ObjectManifestReferenceStore(root)) {
            StepVerifier.create(writer.commitLatest(
                    expected.bucket(), expected.key(), ignored -> java.util.Optional.of(expected)))
                .verifyComplete();
        }

        try (S3ObjectManifestReferenceStore restarted = new S3ObjectManifestReferenceStore(root)) {
            assertEquals(java.util.Optional.of(expected),
                restarted.find(expected.bucket(), expected.key()).block());
            assertEquals(expected.size(),
                restarted.committedSize(expected.bucket(), expected.key()));
        }
    }

    @Test
    void finiteNamespaceExecutorRejectsInsteadOfSpillingWork() throws Exception {
        BoundedReferenceIoExecutor executor = new BoundedReferenceIoExecutor(1, 1);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try {
            CompletableFuture<Integer> active = executor.submit(() -> {
                started.countDown();
                release.await(5, TimeUnit.SECONDS);
                return 1;
            }).toFuture();
            assertTrue(started.await(5, TimeUnit.SECONDS));
            CompletableFuture<Integer> queued = executor.submit(() -> 2).toFuture();

            StepVerifier.create(executor.submit(() -> 3))
                .expectErrorSatisfies(error -> {
                    assertInstanceOf(RejectedExecutionException.class, error);
                    assertTrue(error.getMessage().contains("queue is saturated"));
                })
                .verify();

            queued.cancel(true);
            release.countDown();
            assertEquals(1, active.get(5, TimeUnit.SECONDS));
            await(() -> executor.queuedTasks() == 0,
                "cancelled queued reference work must be removed");
        } finally {
            release.countDown();
            executor.close();
        }
        assertTrue(executor.isShutdown());
    }

    @Test
    void reactiveLeaseIsBoundedAndCancellationReleasesEveryRegistration() {
        BoundedReactiveStripedLease leases = new BoundedReactiveStripedLease(1, 2);
        CompletableFuture<String> active = leases.withLease(
            "same-key", () -> Mono.<String>never()).toFuture();
        CompletableFuture<String> waiting = leases.withLease(
            "same-key", () -> Mono.<String>never()).toFuture();
        assertEquals(2, leases.registrations("same-key"));

        StepVerifier.create(leases.withLease("same-key", () -> Mono.just("overflow")))
            .expectErrorSatisfies(error -> {
                assertInstanceOf(RejectedExecutionException.class, error);
                assertTrue(error.getMessage().contains("lease stripe is saturated"));
            })
            .verify();

        active.cancel(true);
        waiting.cancel(true);
        await(() -> leases.registrations("same-key") == 0,
            "cancelled reactive leases must release their registrations");
    }

    @Test
    void cancelledWaitingLeaseCannotBypassItsActivePredecessor() throws Exception {
        BoundedReactiveStripedLease leases = new BoundedReactiveStripedLease(1, 4);
        Sinks.One<String> releaseActive = Sinks.one();
        CompletableFuture<String> active = leases.withLease(
            "same-key", releaseActive::asMono).toFuture();
        CompletableFuture<String> cancelledWaiter = leases.withLease(
            "same-key", () -> Mono.just("cancelled")).toFuture();
        cancelledWaiter.cancel(true);
        CompletableFuture<String> successor = leases.withLease(
            "same-key", () -> Mono.just("successor")).toFuture();

        assertFalse(successor.isDone(),
            "a cancelled waiter must preserve its active predecessor dependency");
        releaseActive.tryEmitValue("active");

        assertEquals("active", active.get(5, TimeUnit.SECONDS));
        assertEquals("successor", successor.get(5, TimeUnit.SECONDS));
        await(() -> leases.registrations("same-key") == 0,
            "completed lease chain must release every registration");
    }

    private S3ObjectManifestReferenceStore controlledStore(
            ControlledAsynchronousFileChannel channel) {
        Path root = temporaryRoot.resolve("controlled-references");
        BoundedReferenceIoExecutor executor = new BoundedReferenceIoExecutor(1, 8);
        return new S3ObjectManifestReferenceStore(
            root,
            S3ObjectManifestReferenceStore.ReferencePublication.atomicVisibility(),
            (path, ignored) -> {
                try {
                    Files.createFile(path);
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
                return channel;
            },
            new BoundedReactiveStripedLease(1, 8),
            executor);
    }

    private S3ObjectManifestReferenceStore.Reference reference(String key, int token) {
        return new S3ObjectManifestReferenceStore.Reference(
            "reactive-reference-bucket",
            key,
            "STANDARD",
            "\"etag-" + token + "\"",
            Map.of("token", Integer.toString(token)),
            Map.of(),
            1024L + token,
            ManifestId.generate(),
            VersionId.of("version-" + token),
            ZonedDateTime.of(2026, 8, 10, 12, 0, token, 0, ZoneOffset.UTC));
    }

    private void awaitNoTemporaryReference() {
        await(() -> {
            try (Stream<Path> paths = Files.walk(temporaryRoot)) {
                return paths.noneMatch(path -> path.getFileName().toString().contains(".tmp."));
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }, "unpublished latest-reference temporary file must be cleaned");
    }

    private static void await(java.util.function.BooleanSupplier condition, String message) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertTrue(condition.getAsBoolean(), message);
    }

    private static final class ControlledAsynchronousFileChannel
            extends AsynchronousFileChannel {

        private final AtomicBoolean open = new AtomicBoolean(true);
        private final CountDownLatch writeStarted = new CountDownLatch(1);
        private final AtomicReference<IntConsumer> pendingCompletion = new AtomicReference<>();
        private final AtomicReference<Runnable> pendingFailure = new AtomicReference<>();
        private final List<ByteBuffer> writeBuffers = new ArrayList<>();
        private final List<Long> writePositions = new ArrayList<>();

        @Override
        public <A> void write(
                ByteBuffer source,
                long position,
                A attachment,
                CompletionHandler<Integer, ? super A> handler) {
            if (!open.get()) {
                handler.failed(new AsynchronousCloseException(), attachment);
                return;
            }
            writeBuffers.add(source);
            writePositions.add(position);
            pendingCompletion.set(written -> {
                assertTrue(written >= 0 && written <= source.remaining());
                source.position(source.position() + written);
                handler.completed(written, attachment);
            });
            pendingFailure.set(() -> handler.failed(
                new AsynchronousCloseException(), attachment));
            writeStarted.countDown();
        }

        void awaitWriteStarted() {
            try {
                assertTrue(writeStarted.await(5, TimeUnit.SECONDS));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(
                    "Interrupted while awaiting controlled reference write", interrupted);
            }
        }

        void completeWrite(int written) {
            IntConsumer completion = pendingCompletion.getAndSet(null);
            pendingFailure.set(null);
            assertNotNull(completion);
            completion.accept(written);
        }

        void failWrite() {
            pendingCompletion.set(null);
            Runnable failure = pendingFailure.getAndSet(null);
            assertNotNull(failure);
            failure.run();
        }

        List<ByteBuffer> writeBuffers() {
            return List.copyOf(writeBuffers);
        }

        List<Long> writePositions() {
            return List.copyOf(writePositions);
        }

        @Override
        public void close() {
            if (open.compareAndSet(true, false)) {
                pendingCompletion.set(null);
                Runnable failure = pendingFailure.getAndSet(null);
                if (failure != null) {
                    failure.run();
                }
            }
        }

        @Override
        public boolean isOpen() {
            return open.get();
        }

        @Override
        public long size() {
            throw new UnsupportedOperationException();
        }

        @Override
        public AsynchronousFileChannel truncate(long size) {
            throw new UnsupportedOperationException();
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
