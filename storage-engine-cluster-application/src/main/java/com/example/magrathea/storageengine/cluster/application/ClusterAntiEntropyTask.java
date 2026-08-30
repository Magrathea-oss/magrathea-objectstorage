package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

/**
 * Timer-free bounded discovery of damaged current replica obligations.
 * The system-health coordinator owns cadence, subscription, blocking isolation, and cancellation.
 */
public final class ClusterAntiEntropyTask implements AutoCloseable {
    private final NodeIdentity localNode;
    private final ClusterControlPlanePort controlPlane;
    private final LocalArtifactPort localArtifacts;
    private final ClusterRepairCoordinator repairCoordinator;
    private final int pageSize;
    private final LongSupplier repairFailures;
    private final boolean fixedN3Obligations;
    private final MembershipSnapshot discoveryMembership;
    private final ClusterArtifactProbePort artifactProbes;
    private final Duration probeDeadline;
    private final ClusterDiscoveryCheckpoint discoveryCheckpoint;
    private final AtomicReference<ReferencePageQuery.Cursor> cursor = new AtomicReference<>();
    private final AtomicBoolean active = new AtomicBoolean();
    private final AtomicBoolean targetActive = new AtomicBoolean();
    private final AtomicBoolean retryPending = new AtomicBoolean();
    private final AtomicLong cycles = new AtomicLong();
    private final AtomicLong completedCycles = new AtomicLong();
    private final AtomicLong pages = new AtomicLong();
    private final AtomicLong records = new AtomicLong();
    private final AtomicLong exactTargets = new AtomicLong();
    private final AtomicLong missingTargets = new AtomicLong();
    private final AtomicLong corruptTargets = new AtomicLong();
    private final AtomicLong ensures = new AtomicLong();
    private final AtomicLong queryFailures = new AtomicLong();
    private final AtomicLong probeFailures = new AtomicLong();
    private final AtomicLong ensureFailures = new AtomicLong();
    private final AtomicLong retries = new AtomicLong();
    private final AtomicLong cursorResets = new AtomicLong();
    private final AtomicLong staleReferences = new AtomicLong();
    private final AtomicLong staleLeaseFences = new AtomicLong();
    private final AtomicLong deduplications = new AtomicLong();
    private final AtomicLong overlaps = new AtomicLong();
    private final AtomicReference<FailureStage> lastFailure =
            new AtomicReference<>(FailureStage.NONE);
    private final Sinks.Empty<Void> shutdown = Sinks.empty();
    private volatile boolean closed;

    public ClusterAntiEntropyTask(
            NodeIdentity localNode,
            ClusterControlPlanePort controlPlane,
            LocalArtifactPort localArtifacts,
            ClusterRepairCoordinator repairCoordinator,
            int pageSize) {
        this(localNode, controlPlane, localArtifacts, repairCoordinator,
                pageSize, () -> 0, false, null, null, null,
                ClusterDiscoveryCheckpoint.none());
    }

    public ClusterAntiEntropyTask(
            NodeIdentity localNode,
            ClusterControlPlanePort controlPlane,
            LocalArtifactPort localArtifacts,
            ClusterRepairCoordinator repairCoordinator,
            int pageSize,
            LongSupplier repairFailures,
            boolean fixedN3Obligations) {
        this(localNode, controlPlane, localArtifacts, repairCoordinator,
                pageSize, repairFailures, fixedN3Obligations,
                null, null, null, ClusterDiscoveryCheckpoint.none());
    }

    /** Production leader-scoped discovery across every target named by current authority. */
    public ClusterAntiEntropyTask(
            NodeIdentity localNode,
            ClusterControlPlanePort controlPlane,
            LocalArtifactPort localArtifacts,
            ClusterRepairCoordinator repairCoordinator,
            int pageSize,
            LongSupplier repairFailures,
            MembershipSnapshot discoveryMembership,
            ClusterArtifactProbePort artifactProbes,
            Duration probeDeadline) {
        this(localNode, controlPlane, localArtifacts, repairCoordinator,
                pageSize, repairFailures, discoveryMembership, artifactProbes,
                probeDeadline, ClusterDiscoveryCheckpoint.none());
    }

    public ClusterAntiEntropyTask(
            NodeIdentity localNode,
            ClusterControlPlanePort controlPlane,
            LocalArtifactPort localArtifacts,
            ClusterRepairCoordinator repairCoordinator,
            int pageSize,
            LongSupplier repairFailures,
            MembershipSnapshot discoveryMembership,
            ClusterArtifactProbePort artifactProbes,
            Duration probeDeadline,
            ClusterDiscoveryCheckpoint discoveryCheckpoint) {
        this(localNode, controlPlane, localArtifacts, repairCoordinator,
                pageSize, repairFailures, true,
                Objects.requireNonNull(discoveryMembership, "discoveryMembership"),
                Objects.requireNonNull(artifactProbes, "artifactProbes"),
                positive(probeDeadline, "probeDeadline"),
                Objects.requireNonNull(discoveryCheckpoint, "discoveryCheckpoint"));
    }

    private ClusterAntiEntropyTask(
            NodeIdentity localNode,
            ClusterControlPlanePort controlPlane,
            LocalArtifactPort localArtifacts,
            ClusterRepairCoordinator repairCoordinator,
            int pageSize,
            LongSupplier repairFailures,
            boolean fixedN3Obligations,
            MembershipSnapshot discoveryMembership,
            ClusterArtifactProbePort artifactProbes,
            Duration probeDeadline,
            ClusterDiscoveryCheckpoint discoveryCheckpoint) {
        this.localNode = Objects.requireNonNull(localNode, "localNode");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        this.localArtifacts = Objects.requireNonNull(localArtifacts, "localArtifacts");
        this.repairCoordinator = Objects.requireNonNull(
                repairCoordinator, "repairCoordinator");
        new ReferencePageQuery(null, pageSize);
        this.pageSize = pageSize;
        this.repairFailures = Objects.requireNonNull(repairFailures, "repairFailures");
        this.fixedN3Obligations = fixedN3Obligations;
        this.discoveryMembership = discoveryMembership;
        this.artifactProbes = artifactProbes;
        this.probeDeadline = probeDeadline;
        this.discoveryCheckpoint = Objects.requireNonNull(
                discoveryCheckpoint, "discoveryCheckpoint");
    }

    /** Test convenience; production supplies the coordinator-owned maintenance scheduler. */
    public Mono<Void> runCycle() {
        return runCycle(Schedulers.immediate());
    }

    /** Executes one bounded reference page without creating a timer or subscription. */
    public Mono<Void> runCycle(Scheduler maintenanceScheduler) {
        return runCycle(maintenanceScheduler, null);
    }

    /** Executes one bounded page under an optional consensus discovery fence. */
    public Mono<Void> runCycle(
            Scheduler maintenanceScheduler,
            MaintenanceCycleFence maintenanceFence) {
        Objects.requireNonNull(maintenanceScheduler, "maintenanceScheduler");
        return Mono.<Void>defer(() -> {
            if (closed) {
                return Mono.error(new IllegalStateException("anti-entropy task is closed"));
            }
            if (!active.compareAndSet(false, true)) {
                overlaps.incrementAndGet();
                return Mono.empty();
            }
            cycles.incrementAndGet();
            if (retryPending.getAndSet(false)) retries.incrementAndGet();
            ReferencePageQuery query = new ReferencePageQuery(cursor.get(), pageSize);
            return controlPlane.currentReferences(query)
                    .doOnError(failure -> recordFailure(FailureStage.QUERY))
                    .flatMap(page -> {
                        pages.incrementAndGet();
                        return Flux.fromIterable(page.references())
                                .concatMap(reference -> inspectReference(
                                        reference, maintenanceScheduler,
                                        maintenanceFence), 1)
                                .then(Mono.fromRunnable(() -> completePage(page)))
                                .then();
                    })
                    .doOnSuccess(ignored -> completedCycles.incrementAndGet())
                    .doOnError(ignored -> retryPending.set(true))
                    .takeUntilOther(shutdown.asMono())
                    .doFinally(this::finishCycle);
        });
    }

    private Mono<Void> inspectReference(
            ObjectReferenceGeneration reference,
            Scheduler maintenanceScheduler,
            MaintenanceCycleFence maintenanceFence) {
        if (reference.erasureCoded()) return Mono.empty();
        if (discoveryMembership != null) {
            List<NodeIdentity> targets = reference.replicas().stream()
                    .sorted(Comparator.comparing(NodeIdentity::toString))
                    .toList();
            return Flux.fromIterable(targets)
                    .concatMap(target -> inspectTarget(
                            reference, target, maintenanceScheduler,
                            maintenanceFence), 1)
                    .then();
        }
        if (!fixedN3Obligations
                && !reference.replicas().contains(localNode)) {
            return Mono.empty();
        }
        return inspectTarget(reference, localNode, maintenanceScheduler,
                maintenanceFence);
    }

    private Mono<Void> inspectTarget(
            ObjectReferenceGeneration reference,
            NodeIdentity target,
            Scheduler maintenanceScheduler,
            MaintenanceCycleFence maintenanceFence) {
        return Mono.defer(() -> {
            if (!targetActive.compareAndSet(false, true)) {
                overlaps.incrementAndGet();
                return Mono.error(new IllegalStateException(
                        "anti-entropy target processing overlapped"));
            }
            records.incrementAndGet();
            Mono<LocalArtifactPort.ArtifactProbe> probe = target.equals(localNode)
                    ? Mono.fromCallable(() -> localArtifacts.probePublished(
                                    reference.artifactId(), reference.length(),
                                    reference.sha256()))
                            .subscribeOn(maintenanceScheduler)
                    : Mono.defer(() -> Mono.fromCompletionStage(
                            artifactProbes.probe(
                                    discoveryMembership.member(target),
                                    reference.artifactId(), reference.length(),
                                    reference.sha256(), probeDeadline)));
            return probe
                    .doOnError(failure -> recordFailure(FailureStage.PROBE))
                    .flatMap(result -> switch (result.status()) {
                        case EXACT -> {
                            exactTargets.incrementAndGet();
                            yield Mono.empty();
                        }
                        case MISSING -> {
                            missingTargets.incrementAndGet();
                            yield checkpointThenEnsure(reference, target,
                                    "calendar discovery found missing named target",
                                    maintenanceFence);
                        }
                        case INVALID -> {
                            corruptTargets.incrementAndGet();
                            yield checkpointThenEnsure(reference, target,
                                    "calendar discovery found invalid named target",
                                    maintenanceFence);
                        }
                    })
                    .doOnEach(signal -> {
                        if (signal.isOnComplete() || signal.isOnError()) {
                            targetActive.set(false);
                        }
                    })
                    .doFinally(ignored -> targetActive.set(false));
        });
    }

    private Mono<Void> checkpointThenEnsure(
            ObjectReferenceGeneration reference,
            NodeIdentity target,
            String reason,
            MaintenanceCycleFence maintenanceFence) {
        Mono<Void> checkpoint = maintenanceFence == null
                ? Mono.empty()
                : discoveryCheckpoint.afterDamagedTarget(
                        maintenanceFence, reference, target);
        return checkpoint.then(Mono.defer(() -> ensure(
                reference, target, reason, maintenanceFence)));
    }

    private Mono<Void> ensure(
            ObjectReferenceGeneration reference,
            NodeIdentity target,
            String reason,
            MaintenanceCycleFence maintenanceFence) {
        ensures.incrementAndGet();
        return repairCoordinator.ensureDetailed(
                        reference, target, reason, maintenanceFence)
                .doOnNext(outcome -> {
                    if (outcome.deduplicated()) deduplications.incrementAndGet();
                })
                .doOnError(failure -> {
                    recordFailure(FailureStage.ENSURE);
                    if (failure instanceof ClusterRepairCoordinator.RepairEnsureRejected rejected) {
                        if (rejected.code()
                                == RepairCommandResult.Code.INVALID_REFERENCE) {
                            staleReferences.incrementAndGet();
                        }
                        if (rejected.code()
                                == RepairCommandResult.Code.STALE_CYCLE_LEASE) {
                            staleLeaseFences.incrementAndGet();
                        }
                    }
                })
                .then();
    }

    private static Duration positive(Duration value, String field) {
        if (value == null || value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(field + " must be positive");
        }
        return value;
    }

    private void completePage(ReferencePage page) {
        if (page.terminal()) {
            cursor.set(null);
            cursorResets.incrementAndGet();
        } else {
            cursor.set(page.nextExclusiveCursor());
        }
    }

    private void recordFailure(FailureStage stage) {
        switch (stage) {
            case QUERY -> queryFailures.incrementAndGet();
            case PROBE -> probeFailures.incrementAndGet();
            case ENSURE -> ensureFailures.incrementAndGet();
            case NONE -> { }
        }
        lastFailure.set(stage);
    }

    private synchronized void finishCycle(SignalType signal) {
        targetActive.set(false);
        active.set(false);
    }

    public Status status() {
        return new Status(cycles.get(), completedCycles.get(), pages.get(), records.get(),
                exactTargets.get(), missingTargets.get(), corruptTargets.get(), ensures.get(),
                queryFailures.get(), probeFailures.get(), ensureFailures.get(),
                repairFailures.getAsLong(), retries.get(), cursorResets.get(),
                staleReferences.get(), staleLeaseFences.get(), deduplications.get(),
                overlaps.get(), active.get(),
                targetActive.get(), closed, lastFailure.get());
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        closed = true;
        shutdown.tryEmitEmpty();
        active.set(false);
        targetActive.set(false);
        cursor.set(null);
    }

    public enum FailureStage { NONE, QUERY, PROBE, ENSURE }

    public record Status(
            long cycles,
            long completedCycles,
            long pages,
            long records,
            long exactTargets,
            long missingTargets,
            long corruptTargets,
            long ensures,
            long queryFailures,
            long probeFailures,
            long ensureFailures,
            long repairFailures,
            long retries,
            long cursorResets,
            long staleReferences,
            long staleLeaseFences,
            long deduplications,
            long overlaps,
            boolean activePage,
            boolean activeTarget,
            boolean closed,
            FailureStage lastFailure) {
    }
}
