package com.example.magrathea.storageengine.infrastructure.filesystem.config;

import com.example.magrathea.storageengine.application.port.FilesystemAsyncIoPressure;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Finite filesystem AIO provider with lock-free operational pressure counters. */
public final class BoundedFilesystemAsyncIoExecutor
        extends ThreadPoolExecutor implements FilesystemAsyncIoPressure {

    private final AtomicInteger outstanding = new AtomicInteger();
    private final AtomicInteger active = new AtomicInteger();

    public BoundedFilesystemAsyncIoExecutor(
            int threads,
            BlockingQueue<Runnable> queue,
            ThreadFactory threadFactory,
            RejectedExecutionHandler rejectionHandler) {
        super(threads, threads, 0L, TimeUnit.MILLISECONDS,
                queue, threadFactory, rejectionHandler);
        prestartAllCoreThreads();
    }

    @Override
    public void execute(Runnable command) {
        TrackedTask tracked = new TrackedTask(command);
        outstanding.incrementAndGet();
        try {
            super.execute(tracked);
        } catch (RuntimeException rejected) {
            outstanding.decrementAndGet();
            throw rejected;
        }
    }

    @Override
    public int activeTasks() {
        return Math.max(0, active.get());
    }

    @Override
    public int queuedTasks() {
        return Math.max(0, outstanding.get() - active.get());
    }

    @Override
    public List<Runnable> shutdownNow() {
        List<Runnable> queued = super.shutdownNow();
        outstanding.addAndGet(-queued.size());
        List<Runnable> unwrapped = new ArrayList<>(queued.size());
        for (Runnable task : queued) {
            unwrapped.add(task instanceof TrackedTask tracked
                    ? tracked.delegate : task);
        }
        return List.copyOf(unwrapped);
    }

    private final class TrackedTask implements Runnable {
        private final Runnable delegate;

        private TrackedTask(Runnable delegate) {
            this.delegate = java.util.Objects.requireNonNull(
                    delegate, "filesystem AIO task");
        }

        @Override
        public void run() {
            active.incrementAndGet();
            try {
                delegate.run();
            } finally {
                active.decrementAndGet();
                outstanding.decrementAndGet();
            }
        }
    }
}
