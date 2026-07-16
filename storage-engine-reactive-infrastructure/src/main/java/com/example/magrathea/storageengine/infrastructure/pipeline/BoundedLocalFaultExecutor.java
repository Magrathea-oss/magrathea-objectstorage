package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.fault.application.FaultInjectionException;

import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** One adapter-owned blocking worker with an exact queue capacity of four. */
public final class BoundedLocalFaultExecutor implements AutoCloseable {
    public static final int QUEUE_CAPACITY = 4;

    private final ThreadPoolExecutor executor;
    private final AtomicReference<String> lastWorkerThread = new AtomicReference<>();

    public BoundedLocalFaultExecutor() {
        executor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(QUEUE_CAPACITY),
                Thread.ofPlatform().name("local-fault-worker-", 0).factory(),
                new ThreadPoolExecutor.AbortPolicy());
    }

    public CompletableFuture<Void> submit(CheckedTask task) {
        java.util.Objects.requireNonNull(task, "task");
        CompletableFuture<Void> result = new CompletableFuture<>();
        Runnable work = () -> {
            if (result.isCancelled()) return;
            lastWorkerThread.set(Thread.currentThread().getName());
            try {
                task.run();
                result.complete(null);
            } catch (Throwable failure) {
                result.completeExceptionally(failure);
            }
        };
        try {
            executor.execute(work);
        } catch (RejectedExecutionException saturated) {
            throw new FaultInjectionException(FaultInjectionException.Code.EXECUTION_SATURATED,
                    "EXECUTION_SATURATED", saturated);
        }
        result.whenComplete((ignored, failure) -> {
            if (result.isCancelled()) {
                executor.remove(work);
                executor.purge();
            }
        });
        return result;
    }

    public int queuedTaskCount() { return executor.getQueue().size(); }
    public int activeTaskCount() { return executor.getActiveCount(); }
    public String lastWorkerThread() { return lastWorkerThread.get(); }
    public boolean closed() { return executor.isShutdown(); }

    @Override
    public void close() {
        List<Runnable> abandoned = executor.shutdownNow();
        abandoned.clear();
        executor.purge();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("local fault worker did not terminate");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while closing local fault worker", interrupted);
        }
    }

    @FunctionalInterface
    public interface CheckedTask { void run() throws Exception; }
}
