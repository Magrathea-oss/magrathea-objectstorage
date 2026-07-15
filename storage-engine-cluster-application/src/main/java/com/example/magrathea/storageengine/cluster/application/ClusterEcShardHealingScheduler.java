package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/** One-worker bounded periodic current-reference EC shard monitor and repair dispatcher. */
public final class ClusterEcShardHealingScheduler implements AutoCloseable {
    private final NodeIdentity localNode;
    private final ClusterControlPlanePort controlPlane;
    private final ClusterEcShardMonitor monitor;
    private final ClusterEcShardRepairWorker worker;
    private final Duration interval;
    private final int pageSize;
    private final ScheduledExecutorService executor;
    private final AtomicBoolean scanActive = new AtomicBoolean();
    private final AtomicLong overlapSkips = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();
    private volatile ReferencePageQuery.Cursor cursor;

    public ClusterEcShardHealingScheduler(
            NodeIdentity localNode, ClusterControlPlanePort controlPlane,
            ClusterEcShardMonitor monitor, ClusterEcShardRepairWorker worker,
            Duration interval, int pageSize) {
        this.localNode = Objects.requireNonNull(localNode, "localNode");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        this.monitor = Objects.requireNonNull(monitor, "monitor");
        this.worker = Objects.requireNonNull(worker, "worker");
        if (interval == null || interval.isZero() || interval.isNegative()) {
            throw new IllegalArgumentException("EC healing interval must be positive");
        }
        new ReferencePageQuery(null, pageSize);
        this.interval = interval;
        this.pageSize = pageSize;
        this.executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "cluster-ec-shard-healing");
            thread.setDaemon(true);
            return thread;
        });
    }

    public void start() {
        executor.scheduleWithFixedDelay(this::tick, interval.toMillis(), interval.toMillis(),
                TimeUnit.MILLISECONDS);
    }

    public Mono<Void> scanOnce() {
        ReferencePageQuery.Cursor pageCursor = cursor;
        return controlPlane.currentReferences(new ReferencePageQuery(pageCursor, pageSize))
                .flatMap(page -> {
                    cursor = page.terminal() ? null : page.nextExclusiveCursor();
                    return Flux.fromIterable(page.references())
                            .filter(ObjectReferenceGeneration::erasureCoded)
                            .concatMap(reference -> Flux.fromIterable(reference.ecShards())
                                    .filter(shard -> shard.location().equals(localNode))
                                    .concatMap(shard -> monitor.inspect(reference, shard.shardIndex())
                                            .flatMap(inspection -> inspection.job() == null
                                                    ? Mono.empty()
                                                    : worker.claimAndRepair(inspection.job().jobId()))))
                            .then();
                });
    }

    private void tick() {
        if (!scanActive.compareAndSet(false, true)) {
            overlapSkips.incrementAndGet();
            return;
        }
        scanOnce().doOnError(ignored -> failures.incrementAndGet())
                .onErrorResume(ignored -> Mono.empty())
                .doFinally(ignored -> scanActive.set(false)).subscribe();
    }

    public Status status() {
        return new Status(scanActive.get(), overlapSkips.get(), failures.get(), pageSize,
                cursor == null ? null : cursor.namespaceKey());
    }

    @Override public void close() { executor.shutdownNow(); }

    public record Status(boolean scanActive, long overlapSkips, long failures,
                         int pageSize, String cursor) { }
}
