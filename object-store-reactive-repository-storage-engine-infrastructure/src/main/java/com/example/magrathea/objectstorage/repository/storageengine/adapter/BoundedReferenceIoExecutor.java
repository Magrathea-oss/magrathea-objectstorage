package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import reactor.core.Exceptions;
import reactor.core.publisher.Mono;

import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Finite lifecycle-owned executor for the JDK filesystem namespace calls that have no
 * asynchronous API. It also backs latest-reference {@code AsynchronousFileChannel} callbacks,
 * so request work never spills onto Reactor's global bounded-elastic scheduler.
 */
final class BoundedReferenceIoExecutor implements AutoCloseable {

    static final int DEFAULT_THREADS = 4;
    static final int DEFAULT_QUEUE_CAPACITY = 256;

    private final ThreadPoolExecutor executor;
    private final AtomicBoolean closed = new AtomicBoolean();

    BoundedReferenceIoExecutor() {
        this(DEFAULT_THREADS, DEFAULT_QUEUE_CAPACITY);
    }

    BoundedReferenceIoExecutor(int threads, int queueCapacity) {
        if (threads <= 0) {
            throw new IllegalArgumentException("reference I/O threads must be positive");
        }
        if (queueCapacity <= 0) {
            throw new IllegalArgumentException("reference I/O queue capacity must be positive");
        }
        executor = new ThreadPoolExecutor(
            threads,
            threads,
            30,
            TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(queueCapacity),
            new ReferenceIoThreadFactory(),
            new ThreadPoolExecutor.AbortPolicy());
        executor.allowCoreThreadTimeOut(true);
    }

    ExecutorService asynchronousChannelExecutor() {
        return executor;
    }

    <T> Mono<T> submit(Callable<T> operation) {
        Objects.requireNonNull(operation, "operation must not be null");
        return Mono.create(sink -> {
            if (closed.get()) {
                sink.error(new RejectedExecutionException(
                    "latest-reference I/O executor is closed"));
                return;
            }

            AtomicBoolean cancelled = new AtomicBoolean();
            AtomicReference<Future<?>> submitted = new AtomicReference<>();
            sink.onCancel(() -> {
                cancelled.set(true);
                Future<?> future = submitted.get();
                if (future != null) {
                    future.cancel(true);
                    if (future instanceof Runnable queued) {
                        executor.remove(queued);
                    }
                }
            });

            try {
                Future<?> future = executor.submit(() -> {
                    if (cancelled.get()) {
                        return;
                    }
                    try {
                        sink.success(operation.call());
                    } catch (Throwable failure) {
                        Exceptions.throwIfFatal(failure);
                        sink.error(failure);
                    }
                });
                submitted.set(future);
                if (cancelled.get()) {
                    future.cancel(true);
                    if (future instanceof Runnable queued) {
                        executor.remove(queued);
                    }
                }
            } catch (RejectedExecutionException saturated) {
                sink.error(new RejectedExecutionException(
                    "latest-reference I/O queue is saturated", saturated));
            }
        });
    }

    Mono<Void> run(CheckedRunnable operation) {
        Objects.requireNonNull(operation, "operation must not be null");
        return submit(() -> {
            operation.run();
            return Boolean.TRUE;
        }).then();
    }

    int queuedTasks() {
        return executor.getQueue().size();
    }

    int activeTasks() {
        return executor.getActiveCount();
    }

    boolean isShutdown() {
        return executor.isShutdown();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
                executor.awaitTermination(5, TimeUnit.SECONDS);
            }
        } catch (InterruptedException interrupted) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    @FunctionalInterface
    interface CheckedRunnable {
        void run() throws Exception;
    }

    private static final class ReferenceIoThreadFactory implements ThreadFactory {
        private final AtomicInteger sequence = new AtomicInteger();

        @Override
        public Thread newThread(Runnable task) {
            Thread thread = new Thread(task,
                "s3-reference-io-" + sequence.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        }
    }
}
