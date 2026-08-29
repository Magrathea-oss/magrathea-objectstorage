package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.time.Clock;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/** Timer-free bounded dispatcher over consensus-owned whole-replica repair jobs. */
public final class ClusterRepairDispatchTask implements AutoCloseable {
    private static final int MAXIMUM_JOBS_PER_SCAN = 16;

    private final NodeIdentity localNode;
    private final ClusterControlPlanePort controlPlane;
    private final ClusterRepairWorker worker;
    private final Clock clock;
    private final AtomicBoolean scanning = new AtomicBoolean();
    private final AtomicLong scansStarted = new AtomicLong();
    private final AtomicLong scansCompleted = new AtomicLong();
    private final AtomicLong scansCancelled = new AtomicLong();
    private final AtomicLong scanFailures = new AtomicLong();
    private final AtomicReference<String> lastFailureStage = new AtomicReference<>("NONE");
    private volatile boolean closed;

    public ClusterRepairDispatchTask(
            NodeIdentity localNode,
            ClusterControlPlanePort controlPlane,
            ClusterRepairWorker worker,
            Clock clock) {
        this.localNode = Objects.requireNonNull(localNode, "localNode");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        this.worker = Objects.requireNonNull(worker, "worker");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** Test convenience; production supplies the coordinator-owned maintenance scheduler. */
    public Mono<Void> runCycle() {
        return runCycle(Schedulers.immediate());
    }

    public Mono<Void> runCycle(Scheduler maintenanceScheduler) {
        Objects.requireNonNull(maintenanceScheduler, "maintenanceScheduler");
        return Mono.defer(() -> {
            if (closed) {
                return Mono.error(new IllegalStateException("repair dispatch task is closed"));
            }
            if (!scanning.compareAndSet(false, true)) return Mono.empty();
            scansStarted.incrementAndGet();
            RepairJobQuery query = new RepairJobQuery(
                    Set.of(RepairState.READY, RepairState.RETRY_WAIT, RepairState.CLAIMED),
                    clock.instant());
            return controlPlane.repairJobs(query)
                    .filter(job -> job.specification().target().equals(localNode))
                    .take(MAXIMUM_JOBS_PER_SCAN)
                    .concatMap(job -> worker.claimAndRepair(
                                    job.jobId(), maintenanceScheduler)
                            .doOnNext(result -> {
                                if (result.state() == RepairState.RETRY_WAIT) {
                                    recordFailure("WORKER");
                                }
                            })
                            .onErrorResume(failure -> {
                                recordFailure("WORKER");
                                return Mono.empty();
                            }), 1)
                    .then()
                    .doOnSuccess(ignored -> scansCompleted.incrementAndGet())
                    .doOnError(failure -> recordFailure("CONTROL_PLANE"))
                    .doOnCancel(scansCancelled::incrementAndGet)
                    .doFinally(ignored -> scanning.set(false));
        });
    }

    private void recordFailure(String stage) {
        scanFailures.incrementAndGet();
        lastFailureStage.set(stage);
    }

    public Status status() {
        return new Status(scansStarted.get(), scansCompleted.get(), scansCancelled.get(),
                scanFailures.get(), scanning.get(), closed, lastFailureStage.get());
    }

    @Override
    public void close() {
        closed = true;
    }

    public record Status(
            long scansStarted,
            long scansCompleted,
            long scansCancelled,
            long scanFailures,
            boolean active,
            boolean closed,
            String lastFailureStage) {
    }
}
