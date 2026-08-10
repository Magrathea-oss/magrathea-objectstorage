package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.storageengine.domain.valueobject.ManifestId;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

/**
 * Finite lifecycle-owned background retirement for obsolete local manifest generations.
 *
 * <p>The latest-reference index is durable authority. Queue rejection therefore never requires
 * an unbounded process fallback: a bounded retry scan rediscovers unreferenced manifests, and a
 * process restart performs the same reconciliation before serving requests.</p>
 */
final class FileSystemArtifactRetirementService implements AutoCloseable {

    static final int DEFAULT_THREADS = 4;
    static final int DEFAULT_QUEUE_CAPACITY = 256;
    static final int DEFAULT_RECONCILE_BATCH = 64;
    private static final long RETRY_DELAY_MILLIS = 250;

    private final S3ObjectManifestReferenceStore references;
    private final FileSystemArtifactGarbageCollector collector;
    private final ManifestAccessFence accessFence;
    private final int reconcileBatch;
    private final BooleanSupplier orphanScanAllowed;
    private final boolean enabled;
    private final ThreadPoolExecutor worker;
    private final ScheduledThreadPoolExecutor retryScheduler;
    private final AtomicBoolean retryScheduled = new AtomicBoolean();
    private final AtomicBoolean scanRequired = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicLong submitted = new AtomicLong();
    private final AtomicLong completed = new AtomicLong();
    private final AtomicLong deferredReaders = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();
    private final AtomicLong retained = new AtomicLong();

    FileSystemArtifactRetirementService(
            S3ObjectManifestReferenceStore references,
            FileSystemArtifactGarbageCollector collector,
            ManifestAccessFence accessFence,
            int queueCapacity) {
        this(references, collector, accessFence, DEFAULT_THREADS, queueCapacity, () -> true);
    }

    FileSystemArtifactRetirementService(
            S3ObjectManifestReferenceStore references,
            FileSystemArtifactGarbageCollector collector,
            ManifestAccessFence accessFence,
            int queueCapacity,
            BooleanSupplier orphanScanAllowed) {
        this(references, collector, accessFence, DEFAULT_THREADS, queueCapacity,
            orphanScanAllowed);
    }

    FileSystemArtifactRetirementService(
            S3ObjectManifestReferenceStore references,
            FileSystemArtifactGarbageCollector collector,
            ManifestAccessFence accessFence,
            int retirementThreads,
            int queueCapacity,
            BooleanSupplier orphanScanAllowed) {
        this(references, collector, accessFence, retirementThreads,
            queueCapacity, orphanScanAllowed, true);
    }

    static FileSystemArtifactRetirementService disabled(
            S3ObjectManifestReferenceStore references,
            FileSystemArtifactGarbageCollector collector,
            ManifestAccessFence accessFence,
            BooleanSupplier orphanScanAllowed) {
        return new FileSystemArtifactRetirementService(
            references, collector, accessFence, 0, 0, orphanScanAllowed, false);
    }

    private FileSystemArtifactRetirementService(
            S3ObjectManifestReferenceStore references,
            FileSystemArtifactGarbageCollector collector,
            ManifestAccessFence accessFence,
            int retirementThreads,
            int queueCapacity,
            BooleanSupplier orphanScanAllowed,
            boolean enabled) {
        if (enabled && retirementThreads <= 0) {
            throw new IllegalArgumentException("retirement thread count must be positive");
        }
        if (enabled && queueCapacity <= 0) {
            throw new IllegalArgumentException("retirement queue capacity must be positive");
        }
        this.references = java.util.Objects.requireNonNull(references, "references must not be null");
        this.collector = java.util.Objects.requireNonNull(collector, "collector must not be null");
        this.accessFence = java.util.Objects.requireNonNull(accessFence, "accessFence must not be null");
        this.orphanScanAllowed = java.util.Objects.requireNonNull(
            orphanScanAllowed, "orphanScanAllowed must not be null");
        this.enabled = enabled;
        this.reconcileBatch = enabled
            ? Math.min(queueCapacity, DEFAULT_RECONCILE_BATCH) : 0;
        if (!enabled) {
            this.worker = null;
            this.retryScheduler = null;
            return;
        }
        this.worker = new ThreadPoolExecutor(
            retirementThreads, retirementThreads, 30, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(queueCapacity),
            namedThreads("storage-artifact-retirer-"),
            new ThreadPoolExecutor.AbortPolicy());
        this.worker.allowCoreThreadTimeOut(true);
        this.retryScheduler = new ScheduledThreadPoolExecutor(
            1, namedThreads("storage-artifact-retirement-retry-"));
        this.retryScheduler.setRemoveOnCancelPolicy(true);
        this.retryScheduler.setKeepAliveTime(30, TimeUnit.SECONDS);
        this.retryScheduler.allowCoreThreadTimeOut(true);
    }

    void retire(ManifestId manifestId) {
        retire(manifestId.value());
    }

    void retire(UUID manifestId) {
        if (!enabled) {
            submitted.incrementAndGet();
            retained.incrementAndGet();
            return;
        }
        if (closed.get()) {
            scanRequired.set(true);
            return;
        }
        submitted.incrementAndGet();
        try {
            worker.execute(() -> retireSafely(manifestId));
        } catch (RejectedExecutionException saturated) {
            rejected.incrementAndGet();
            requestReconciliation();
        }
    }

    private void retireSafely(UUID manifestId) {
        try {
            if (references.isManifestLive(manifestId)) {
                return;
            }
            if (!accessFence.beginRetirement(manifestId)) {
                deferredReaders.incrementAndGet();
                requestReconciliation();
                return;
            }
            try {
                // Close the lookup-to-fence race. A generation that became latest again is never
                // physically touched; the retiring flag only makes concurrent stale readers retry.
                if (references.isManifestLive(manifestId)) {
                    return;
                }
                collector.reclaim(manifestId, Set.of());
                completed.incrementAndGet();
            } finally {
                accessFence.finishRetirement(manifestId);
            }
        } catch (RuntimeException failure) {
            failures.incrementAndGet();
            requestReconciliation();
        }
    }

    private void requestReconciliation() {
        if (!enabled || closed.get()) {
            return;
        }
        scanRequired.set(true);
        if (retryScheduled.compareAndSet(false, true)) {
            retryScheduler.schedule(this::submitReconciliation,
                RETRY_DELAY_MILLIS, TimeUnit.MILLISECONDS);
        }
    }

    private void submitReconciliation() {
        retryScheduled.set(false);
        if (!enabled || closed.get() || !scanRequired.get()) {
            return;
        }
        try {
            worker.execute(this::reconcileOneBatch);
        } catch (RejectedExecutionException saturated) {
            rejected.incrementAndGet();
            requestReconciliation();
        }
    }

    private void reconcileOneBatch() {
        if (!enabled || closed.get()) {
            return;
        }
        if (!orphanScanAllowed.getAsBoolean()) {
            requestReconciliation();
            return;
        }
        scanRequired.set(false);
        Set<UUID> live = references.liveManifestIdsSnapshot();
        List<UUID> orphans;
        try {
            orphans = collector.orphanManifestIds(live, reconcileBatch);
        } catch (RuntimeException failure) {
            failures.incrementAndGet();
            requestReconciliation();
            return;
        }
        for (UUID orphan : orphans) {
            retireSafely(orphan);
        }
        if (orphans.size() == reconcileBatch) {
            requestReconciliation();
        }
    }

    boolean awaitQuiescence(Duration timeout) throws InterruptedException {
        if (!enabled) {
            return true;
        }
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (worker.getActiveCount() == 0 && worker.getQueue().isEmpty()
                    && !retryScheduled.get() && !scanRequired.get()
                    && collector.pendingMarkerCount() == 0
                    && collector.orphanManifestIds(
                        references.liveManifestIdsSnapshot(), 1).isEmpty()) {
                return true;
            }
            Thread.sleep(20);
        }
        return false;
    }

    RetirementStatus status() {
        if (!enabled) {
            return new RetirementStatus(false, 0, 0, submitted.get(),
                completed.get(), deferredReaders.get(), rejected.get(), failures.get(),
                retained.get(), false);
        }
        return new RetirementStatus(true, worker.getQueue().size(), worker.getActiveCount(),
            submitted.get(), completed.get(), deferredReaders.get(), rejected.get(),
            failures.get(), retained.get(), scanRequired.get() || retryScheduled.get());
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true) || !enabled) {
            return;
        }
        retryScheduler.shutdownNow();
        worker.shutdown();
        try {
            if (!worker.awaitTermination(30, TimeUnit.SECONDS)) {
                worker.shutdownNow();
                worker.awaitTermination(5, TimeUnit.SECONDS);
            }
        } catch (InterruptedException interrupted) {
            worker.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private static ThreadFactory namedThreads(String prefix) {
        AtomicInteger sequence = new AtomicInteger();
        return task -> {
            Thread thread = new Thread(task, prefix + sequence.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    record RetirementStatus(
        boolean enabled,
        int queued,
        int active,
        long submitted,
        long completed,
        long deferredReaders,
        long rejected,
        long failures,
        long retained,
        boolean reconciliationPending) {
    }
}
