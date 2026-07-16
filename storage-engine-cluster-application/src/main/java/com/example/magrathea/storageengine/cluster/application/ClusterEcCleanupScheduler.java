package com.example.magrathea.storageengine.cluster.application;

import reactor.core.Disposable;
import reactor.core.publisher.Flux;

import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/** Bounded target-local dispatcher over consensus-owned cleanup jobs. */
public final class ClusterEcCleanupScheduler implements AutoCloseable {
    private final NodeIdentity localNode;
    private final ClusterControlPlanePort controlPlane;
    private final ClusterEcCleanupWorker worker;
    private final Clock clock;
    private final Duration interval;
    private final int representationVersion;
    private final AtomicBoolean running = new AtomicBoolean();
    private final AtomicBoolean scanActive = new AtomicBoolean();
    private final AtomicLong scans = new AtomicLong();
    private final AtomicLong overlapSkips = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();
    private volatile Disposable loop;

    public ClusterEcCleanupScheduler(
            NodeIdentity localNode,
            ClusterControlPlanePort controlPlane,
            ClusterEcCleanupWorker worker,
            Clock clock,
            Duration interval) {
        this(localNode, controlPlane, worker, clock, interval,
                EcArtifactRetirement.FIXED_REPRESENTATION_VERSION);
    }

    /** Creates an explicitly version-isolated target-local scheduler. */
    public ClusterEcCleanupScheduler(
            NodeIdentity localNode,
            ClusterControlPlanePort controlPlane,
            ClusterEcCleanupWorker worker,
            Clock clock,
            Duration interval,
            int representationVersion) {
        this.localNode = Objects.requireNonNull(localNode, "localNode");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        this.worker = Objects.requireNonNull(worker, "worker");
        this.clock = Objects.requireNonNull(clock, "clock");
        if (interval == null || interval.isZero() || interval.isNegative()) {
            throw new IllegalArgumentException("cleanup scan interval must be positive");
        }
        if (representationVersion != EcArtifactRetirement.FIXED_REPRESENTATION_VERSION
                && representationVersion
                != EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION) {
            throw new IllegalArgumentException(
                    "unsupported cleanup representation version "
                            + representationVersion);
        }
        this.interval = interval;
        this.representationVersion = representationVersion;
    }

    public synchronized void start() {
        if (!running.compareAndSet(false, true)) return;
        loop = Flux.interval(Duration.ZERO, interval).concatMap(ignored -> scan())
                .onErrorContinue((failure, ignored) -> failures.incrementAndGet())
                .subscribe();
    }

    public reactor.core.publisher.Mono<Void> scan() {
        if (!scanActive.compareAndSet(false, true)) {
            overlapSkips.incrementAndGet();
            return reactor.core.publisher.Mono.empty();
        }
        scans.incrementAndGet();
        EcCleanupJobQuery query = new EcCleanupJobQuery(localNode,
                Set.of(EcCleanupState.READY, EcCleanupState.CLAIMED,
                        EcCleanupState.DELETION_AUTHORIZED), clock.instant(), 16,
                representationVersion);
        return controlPlane.ecCleanupJobs(query).concatMap(worker::execute)
                .then().doOnError(ignored -> failures.incrementAndGet())
                .onErrorResume(ignored -> reactor.core.publisher.Mono.empty())
                .doFinally(ignored -> scanActive.set(false));
    }

    public Status status() {
        return new Status(running.get(), scanActive.get(), scans.get(),
                overlapSkips.get(), failures.get());
    }

    @Override public synchronized void close() {
        running.set(false);
        if (loop != null) loop.dispose();
        loop = null;
    }

    public record Status(boolean running, boolean scanActive, long scans,
                         long overlapSkips, long failures) { }
}
