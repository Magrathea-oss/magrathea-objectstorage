package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.time.Clock;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/** Timer-free bounded target-local dispatcher over consensus-owned cleanup jobs. */
public final class ClusterEcCleanupTask implements AutoCloseable {
    private final NodeIdentity localNode;
    private final ClusterControlPlanePort controlPlane;
    private final ClusterEcCleanupWorker worker;
    private final Clock clock;
    private final int representationVersion;
    private final AtomicBoolean scanActive = new AtomicBoolean();
    private final AtomicLong scans = new AtomicLong();
    private final AtomicLong overlapSkips = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();
    private volatile boolean closed;

    public ClusterEcCleanupTask(
            NodeIdentity localNode,
            ClusterControlPlanePort controlPlane,
            ClusterEcCleanupWorker worker,
            Clock clock) {
        this(localNode, controlPlane, worker, clock,
                EcArtifactRetirement.FIXED_REPRESENTATION_VERSION);
    }

    public ClusterEcCleanupTask(
            NodeIdentity localNode,
            ClusterControlPlanePort controlPlane,
            ClusterEcCleanupWorker worker,
            Clock clock,
            int representationVersion) {
        this.localNode = Objects.requireNonNull(localNode, "localNode");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        this.worker = Objects.requireNonNull(worker, "worker");
        this.clock = Objects.requireNonNull(clock, "clock");
        if (representationVersion != EcArtifactRetirement.FIXED_REPRESENTATION_VERSION
                && representationVersion
                != EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION) {
            throw new IllegalArgumentException(
                    "unsupported cleanup representation version "
                            + representationVersion);
        }
        this.representationVersion = representationVersion;
    }

    public Mono<Void> runCycle() {
        return runCycle(Schedulers.immediate());
    }

    public Mono<Void> runCycle(Scheduler maintenanceScheduler) {
        Objects.requireNonNull(maintenanceScheduler, "maintenanceScheduler");
        return Mono.defer(() -> {
            if (closed) {
                return Mono.error(new IllegalStateException("EC cleanup task is closed"));
            }
            if (!scanActive.compareAndSet(false, true)) {
                overlapSkips.incrementAndGet();
                return Mono.empty();
            }
            scans.incrementAndGet();
            EcCleanupJobQuery query = new EcCleanupJobQuery(localNode,
                    Set.of(EcCleanupState.READY, EcCleanupState.CLAIMED,
                            EcCleanupState.DELETION_AUTHORIZED),
                    clock.instant(), 16, representationVersion);
            return controlPlane.ecCleanupJobs(query)
                    .concatMap(job -> worker.execute(job, maintenanceScheduler), 1)
                    .then()
                    .doOnError(ignored -> failures.incrementAndGet())
                    .doFinally(ignored -> scanActive.set(false));
        });
    }

    public Status status() {
        return new Status(scanActive.get(), scans.get(), overlapSkips.get(),
                failures.get(), closed);
    }

    @Override public void close() { closed = true; }

    public record Status(
            boolean scanActive,
            long scans,
            long overlapSkips,
            long failures,
            boolean closed) {
    }
}
