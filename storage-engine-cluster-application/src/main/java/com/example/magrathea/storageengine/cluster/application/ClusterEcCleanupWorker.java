package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/** Target-local executor that deletes only after permanent consensus retirement. */
public final class ClusterEcCleanupWorker {
    private final NodeIdentity localNode;
    private final String processSession;
    private final ClusterControlPlanePort controlPlane;
    private final LocalArtifactPort artifacts;
    private final EcCleanupExecutionGate executionGate;
    private final EcCleanupMetrics metrics;
    private final Clock clock;
    private final Duration claimDuration;
    private final int representationVersion;

    public ClusterEcCleanupWorker(
            NodeIdentity localNode,
            String processSession,
            ClusterControlPlanePort controlPlane,
            LocalArtifactPort artifacts,
            EcCleanupExecutionGate executionGate,
            EcCleanupMetrics metrics,
            Clock clock,
            Duration claimDuration) {
        this(localNode, processSession, controlPlane, artifacts, executionGate,
                metrics, clock, claimDuration,
                EcArtifactRetirement.FIXED_REPRESENTATION_VERSION);
    }

    /** Creates an explicitly version-isolated cleanup worker. */
    public ClusterEcCleanupWorker(
            NodeIdentity localNode,
            String processSession,
            ClusterControlPlanePort controlPlane,
            LocalArtifactPort artifacts,
            EcCleanupExecutionGate executionGate,
            EcCleanupMetrics metrics,
            Clock clock,
            Duration claimDuration,
            int representationVersion) {
        this.localNode = Objects.requireNonNull(localNode, "localNode");
        if (processSession == null || processSession.isBlank()) {
            throw new IllegalArgumentException("process session is required");
        }
        this.processSession = processSession;
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        this.artifacts = Objects.requireNonNull(artifacts, "artifacts");
        this.executionGate = Objects.requireNonNull(executionGate, "executionGate");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        this.clock = Objects.requireNonNull(clock, "clock");
        if (claimDuration == null || claimDuration.isZero() || claimDuration.isNegative()) {
            throw new IllegalArgumentException("claim duration must be positive");
        }
        if (representationVersion != EcArtifactRetirement.FIXED_REPRESENTATION_VERSION
                && representationVersion
                != EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION) {
            throw new IllegalArgumentException(
                    "unsupported cleanup representation version "
                            + representationVersion);
        }
        if (representationVersion
                == EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION
                && claimDuration.compareTo(Duration.ofSeconds(30)) > 0) {
            throw new IllegalArgumentException(
                    "version-2 claim duration must be at most 30 seconds");
        }
        this.claimDuration = claimDuration;
        this.representationVersion = representationVersion;
    }

    public Mono<EcCleanupJob> retire(EcArtifactRetirement retirement) {
        Instant now = clock.instant();
        return controlPlane.retireEcArtifact(new EcCleanupCommands.Retire(
                        command("retire", retirement.retirementId(), 0), retirement, now))
                .doOnNext(ignored -> metrics.retirement())
                .doOnError(ignored -> metrics.failure());
    }

    public Mono<EcCleanupJob> execute(EcCleanupJob observed) {
        return execute(observed, Schedulers.boundedElastic());
    }

    public Mono<EcCleanupJob> execute(
            EcCleanupJob observed, Scheduler maintenanceScheduler) {
        Objects.requireNonNull(observed, "observed");
        Objects.requireNonNull(maintenanceScheduler, "maintenanceScheduler");
        if (!observed.target().equals(localNode)) {
            return Mono.error(new IllegalArgumentException(
                    "cleanup target differs from local node"));
        }
        if (observed.retirement().representationVersion() != representationVersion) {
            return Mono.error(new IllegalArgumentException(
                    "cleanup job representation differs from worker mode"));
        }
        return switch (observed.state()) {
            case READY, CLAIMED -> claimAndAuthorize(
                    observed, maintenanceScheduler).flatMap(job ->
                    job.state() == EcCleanupState.BLOCKED
                            ? Mono.just(job)
                            : deleteAuthorized(job, maintenanceScheduler));
            case DELETION_AUTHORIZED -> deleteAuthorized(
                    observed, maintenanceScheduler);
            case SUCCEEDED, BLOCKED -> Mono.just(observed);
        };
    }

    private Mono<EcCleanupJob> claimAndAuthorize(
            EcCleanupJob observed, Scheduler maintenanceScheduler) {
        Instant now = clock.instant();
        EcCleanupCommands.Claim claim = new EcCleanupCommands.Claim(
                command("claim", observed.jobId(), observed.claimGeneration() + 1),
                observed.jobId(), localNode, processSession, now,
                now.plus(claimDuration), observed.claimGeneration() + 1,
                representationVersion);
        return controlPlane.claimEcCleanup(claim)
                .doOnNext(ignored -> metrics.claim())
                .flatMap(claimed -> Mono.fromCallable(() -> probe(claimed))
                        .subscribeOn(maintenanceScheduler)
                        .flatMap(probe -> probe.status()
                                == LocalArtifactPort.ArtifactProbe.Status.INVALID
                                ? blockClaimedConflict(claimed)
                                : authorize(claimed, probe.status())));
    }

    private Mono<EcCleanupJob> authorize(
            EcCleanupJob claimed, LocalArtifactPort.ArtifactProbe.Status probeStatus) {
        String token = EcCleanupCommands.canonicalDeletionToken(
                claimed.jobId(), claimed.claimGeneration(), representationVersion);
        EcCleanupCommands.AuthorizeDeletion authorize =
                new EcCleanupCommands.AuthorizeDeletion(
                        command("authorize", claimed.jobId(), claimed.claimGeneration()),
                        claimed.jobId(), claimed.claimGeneration(), localNode,
                        processSession, clock.instant(), token,
                        representationVersion == EcArtifactRetirement
                                .PARAMETERIZED_REPRESENTATION_VERSION
                                ? probeStatus : null,
                        representationVersion);
        return controlPlane.authorizeEcCleanup(authorize)
                .doOnNext(ignored -> metrics.authorization());
    }

    private LocalArtifactPort.ArtifactProbe probe(EcCleanupJob job) throws IOException {
        EcShardReference retired = job.retirement().retiredShard();
        return artifacts.probePublished(retired.artifactId(), retired.storedLength(),
                retired.sha256());
    }

    private Mono<EcCleanupJob> blockClaimedConflict(EcCleanupJob claimed) {
        metrics.blocked();
        return controlPlane.blockEcCleanup(new EcCleanupCommands.Block(
                command("block", claimed.jobId(), claimed.claimGeneration()),
                claimed.jobId(), claimed.claimGeneration(), localNode, processSession,
                clock.instant(), "retired artifact conflicts with committed identity",
                representationVersion));
    }

    private Mono<EcCleanupJob> deleteAuthorized(
            EcCleanupJob authorized, Scheduler maintenanceScheduler) {
        if (authorized.state() != EcCleanupState.DELETION_AUTHORIZED) {
            return Mono.error(new IllegalStateException(
                    "cleanup deletion is not consensus-authorized"));
        }
        return executionGate.await(
                        EcCleanupExecutionGate.Checkpoint.DELETION_AUTHORIZED_BEFORE_DELETE,
                        authorized)
                .then(Mono.fromCallable(() -> delete(authorized))
                        .subscribeOn(maintenanceScheduler))
                .flatMap(result -> executionGate.await(
                                EcCleanupExecutionGate.Checkpoint.DELETE_DURABLE_BEFORE_COMPLETION,
                                authorized)
                        .then(controlPlane.completeEcCleanup(
                                new EcCleanupCommands.Complete(
                                        command("complete", authorized.jobId(),
                                                authorized.claimGeneration()),
                                        authorized.jobId(), authorized.deletionToken(),
                                        clock.instant(), result.alreadyMissing()
                                                ? "retired artifact already absent"
                                                : "exact retired artifact durably deleted",
                                        representationVersion))))
                .doOnNext(ignored -> metrics.completion())
                .onErrorMap(TransferException.class, failure ->
                        new ControlPlaneException(ControlPlaneException.Code.ARTIFACT_CONFLICT,
                                "authorized retired artifact conflicts with committed identity",
                                failure))
                .doOnError(ignored -> metrics.failure());
    }

    private LocalArtifactPort.CleanupDeleteResult delete(EcCleanupJob job)
            throws IOException {
        EcShardReference retired = job.retirement().retiredShard();
        LocalArtifactPort.CleanupDeleteResult result = artifacts.deleteRetired(
                retired.artifactId(), retired.storedLength(), retired.sha256(),
                new LocalArtifactPort.CleanupDeletionToken(job.jobId(),
                        job.claimGeneration(), job.deletionToken(),
                        representationVersion));
        if (result.alreadyMissing()) metrics.missing(); else metrics.delete();
        if (!result.parentDirectorySyncConfirmed()) {
            throw new IOException(
                    "retired artifact unlink succeeded but parent-directory sync was not confirmed");
        }
        return result;
    }

    private String command(
            String action, EcArtifactRetirementId jobId, long generation) {
        return action + "-" + jobId.value() + "-" + generation + "-" + processSession;
    }
}
