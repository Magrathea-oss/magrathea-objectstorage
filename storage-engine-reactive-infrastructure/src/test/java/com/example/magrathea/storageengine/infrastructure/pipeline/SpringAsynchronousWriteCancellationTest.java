package com.example.magrathea.storageengine.infrastructure.pipeline;

import io.netty.buffer.PooledByteBufAllocator;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.NettyDataBufferFactory;
import org.springframework.core.io.buffer.PooledDataBuffer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.AsynchronousFileChannel;
import java.nio.channels.CompletionHandler;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/** Focused asynchronous channel and pooled-buffer lifecycle evidence for REQ-PERF-032/033. */
class SpringAsynchronousWriteCancellationTest {

    private static final NettyDataBufferFactory BUFFER_FACTORY =
            new NettyDataBufferFactory(PooledByteBufAllocator.DEFAULT);

    @Test
    void cancellationClosesChannelAndReleasesTheInFlightPooledBuffer() {
        ControlledAsynchronousFileChannel channel = new ControlledAsynchronousFileChannel();
        DataBuffer buffer = pooledBuffer("cancel while asynchronous write is in flight");

        StepVerifier.create(composedWrite(channel, buffer))
                .then(channel::awaitWriteStarted)
                .thenCancel()
                .verify();

        assertThat(channel.isOpen()).isFalse();
        assertThat(((PooledDataBuffer) buffer).isAllocated()).isFalse();
    }

    @Test
    void asynchronousWriteFailureClosesChannelAndReleasesThePooledBuffer() {
        ControlledAsynchronousFileChannel channel = new ControlledAsynchronousFileChannel();
        DataBuffer buffer = pooledBuffer("fail while asynchronous write is in flight");

        StepVerifier.create(composedWrite(channel, buffer))
                .then(channel::awaitWriteStarted)
                .then(channel::failWrite)
                .expectError(AsynchronousCloseException.class)
                .verify();

        assertThat(channel.isOpen()).isFalse();
        assertThat(((PooledDataBuffer) buffer).isAllocated()).isFalse();
    }

    @Test
    void persistedVerificationCancellationClosesItsInFlightReadChannel() {
        ControlledAsynchronousFileChannel channel = new ControlledAsynchronousFileChannel();

        StepVerifier.create(FileSystemStorePort.readTemporaryChecksum(() -> channel))
                .then(channel::awaitReadStarted)
                .thenCancel()
                .verify();

        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void persistedVerificationFailureClosesItsReadChannel() {
        ControlledAsynchronousFileChannel channel = new ControlledAsynchronousFileChannel();

        StepVerifier.create(FileSystemStorePort.readTemporaryChecksum(() -> channel))
                .then(channel::awaitReadStarted)
                .then(channel::failRead)
                .expectError(AsynchronousCloseException.class)
                .verify();

        assertThat(channel.isOpen()).isFalse();
    }

    private Mono<Void> composedWrite(
            ControlledAsynchronousFileChannel channel, DataBuffer buffer) {
        return Flux.using(
                    () -> channel,
                    ownedChannel -> DataBufferUtils.write(Flux.just(buffer), ownedChannel)
                            .doOnNext(DataBufferUtils::release)
                            .doOnDiscard(DataBuffer.class, DataBufferUtils::release),
                    ControlledAsynchronousFileChannel::close)
                .then();
    }

    private DataBuffer pooledBuffer(String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        DataBuffer buffer = BUFFER_FACTORY.allocateBuffer(bytes.length);
        buffer.write(bytes);
        return buffer;
    }

    private static final class ControlledAsynchronousFileChannel
            extends AsynchronousFileChannel {

        private final AtomicBoolean open = new AtomicBoolean(true);
        private final CountDownLatch writeStarted = new CountDownLatch(1);
        private final CountDownLatch readStarted = new CountDownLatch(1);
        private final AtomicReference<Runnable> pendingWriteFailure = new AtomicReference<>();
        private final AtomicReference<Runnable> pendingReadFailure = new AtomicReference<>();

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
            pendingWriteFailure.set(() -> handler.failed(
                    new AsynchronousCloseException(), attachment));
            writeStarted.countDown();
        }

        void awaitWriteStarted() {
            await(writeStarted, "write");
        }

        private static void await(CountDownLatch started, String operation) {
            try {
                assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(
                        "Interrupted while awaiting controlled " + operation, interrupted);
            }
        }

        void failWrite() {
            fail(pendingWriteFailure);
        }

        void awaitReadStarted() {
            await(readStarted, "read");
        }

        void failRead() {
            fail(pendingReadFailure);
        }

        private void fail(AtomicReference<Runnable> pendingFailure) {
            Runnable failure = pendingFailure.getAndSet(null);
            assertThat(failure).isNotNull();
            failure.run();
        }

        @Override
        public void close() {
            if (open.compareAndSet(true, false)) {
                runIfPending(pendingWriteFailure);
                runIfPending(pendingReadFailure);
            }
        }

        private static void runIfPending(AtomicReference<Runnable> pendingFailure) {
            Runnable failure = pendingFailure.getAndSet(null);
            if (failure != null) {
                failure.run();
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
            if (!open.get()) {
                handler.failed(new AsynchronousCloseException(), attachment);
                return;
            }
            pendingReadFailure.set(() -> handler.failed(
                    new AsynchronousCloseException(), attachment));
            readStarted.countDown();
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
