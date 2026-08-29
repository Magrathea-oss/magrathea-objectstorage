package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/** Timer-free bounded current-reference EC shard monitor and repair task. */
public final class ClusterEcShardHealingTask implements AutoCloseable {
    private final NodeIdentity localNode;
    private final ClusterControlPlanePort controlPlane;
    private final ClusterEcShardMonitor monitor;
    private final ClusterEcShardRepairWorker worker;
    private final int pageSize;
    private final AtomicBoolean scanActive = new AtomicBoolean();
    private final AtomicLong overlapSkips = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();
    private volatile ReferencePageQuery.Cursor cursor;
    private volatile boolean closed;

    public ClusterEcShardHealingTask(
            NodeIdentity localNode,
            ClusterControlPlanePort controlPlane,
            ClusterEcShardMonitor monitor,
            ClusterEcShardRepairWorker worker,
            int pageSize) {
        this.localNode = Objects.requireNonNull(localNode, "localNode");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        this.monitor = Objects.requireNonNull(monitor, "monitor");
        this.worker = Objects.requireNonNull(worker, "worker");
        new ReferencePageQuery(null, pageSize);
        this.pageSize = pageSize;
    }

    /** Test convenience; production supplies the coordinator-owned maintenance scheduler. */
    public Mono<Void> runCycle() {
        return runCycle(Schedulers.immediate());
    }

    public Mono<Void> runCycle(Scheduler maintenanceScheduler) {
        Objects.requireNonNull(maintenanceScheduler, "maintenanceScheduler");
        return Mono.<Void>defer(() -> {
            if (closed) {
                return Mono.error(new IllegalStateException("EC healing task is closed"));
            }
            if (!scanActive.compareAndSet(false, true)) {
                overlapSkips.incrementAndGet();
                return Mono.empty();
            }
            ReferencePageQuery.Cursor pageCursor = cursor;
            return controlPlane.currentReferences(
                            new ReferencePageQuery(pageCursor, pageSize))
                    .flatMap(page -> Flux.fromIterable(page.references())
                            .filter(ObjectReferenceGeneration::erasureCoded)
                            .concatMap(reference -> Flux.fromIterable(reference.ecShards())
                                    .filter(shard -> shard.location().equals(localNode))
                                    .concatMap(shard -> monitor.inspect(
                                                    reference,
                                                    shard.shardIndex(),
                                                    maintenanceScheduler)
                                            .flatMap(inspection -> inspection.job() == null
                                                    ? Mono.<RepairJob>empty()
                                                    : worker.claimAndRepair(
                                                            inspection.job().jobId(),
                                                            maintenanceScheduler)), 1), 1)
                            .then()
                            .doOnSuccess(ignored -> cursor = page.terminal()
                                    ? null : page.nextExclusiveCursor()))
                    .doOnError(ignored -> failures.incrementAndGet())
                    .doFinally(ignored -> scanActive.set(false));
        });
    }

    public Status status() {
        return new Status(scanActive.get(), overlapSkips.get(), failures.get(), pageSize,
                cursor == null ? null : cursor.namespaceKey(), closed);
    }

    @Override public void close() { closed = true; }

    public record Status(
            boolean scanActive,
            long overlapSkips,
            long failures,
            int pageSize,
            String cursor,
            boolean closed) {
    }
}
