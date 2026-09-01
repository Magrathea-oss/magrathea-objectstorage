package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/** Timer-free application service for one consensus-fenced discovery page. */
public final class ClusterDiscoveryLeaseCoordinator {
    private final NodeIdentity localNode;
    private final String processSession;
    private final ClusterControlPlanePort controlPlane;
    private final Clock clock;
    private final MaintenanceTimeProofSource timeProofSource;
    private final AtomicLong expiredRecoveryRequired = new AtomicLong();
    private final AtomicLong expiredRecoveries = new AtomicLong();
    private final AtomicLong expiredRecoveryFailures = new AtomicLong();

    public ClusterDiscoveryLeaseCoordinator(
            NodeIdentity localNode,
            String processSession,
            ClusterControlPlanePort controlPlane,
            Clock clock) {
        this(localNode, processSession, controlPlane, clock,
                challenge -> Mono.just(MaintenanceTimeProof.unsigned(challenge)));
    }

    public ClusterDiscoveryLeaseCoordinator(
            NodeIdentity localNode,
            String processSession,
            ClusterControlPlanePort controlPlane,
            Clock clock,
            MaintenanceTimeProofSource timeProofSource) {
        this.localNode = Objects.requireNonNull(localNode, "localNode");
        this.processSession = requireText(processSession, "process session");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.timeProofSource = Objects.requireNonNull(
                timeProofSource, "timeProofSource");
    }

    public Mono<LeaseHandle> acquire(
            String taskId,
            Instant cycleDue,
            Instant deadline,
            long leaderTerm) {
        Instant now = clock.instant();
        String acquireCommandId = commandId("acquire");
        MaintenanceTimeChallenge challenge = new MaintenanceTimeChallenge(
                MaintenanceTimeChallenge.Action.ACQUIRE,
                acquireCommandId, taskId, cycleDue, localNode,
                processSession, leaderTerm, 0, deadline);
        return timeProofSource.prove(challenge)
                .map(proof -> new MaintenanceCycleCommands.Acquire(
                        acquireCommandId, taskId, cycleDue, localNode,
                        processSession, leaderTerm, now, deadline, proof))
                .flatMap(controlPlane::acquireMaintenanceCycle)
                .flatMap(result -> result.code()
                                == MaintenanceCycleCommandResult.Code
                                        .EXPIRED_RECOVERY_REQUIRED
                        ? recoverExpired(
                                result, taskId, cycleDue, deadline, leaderTerm)
                        : Mono.just(result))
                .flatMap(result -> activeHandle(
                        result, cycleDue, leaderTerm));
    }

    private Mono<MaintenanceCycleCommandResult> recoverExpired(
            MaintenanceCycleCommandResult acquisition,
            String taskId,
            Instant cycleDue,
            Instant deadline,
            long leaderTerm) {
        MaintenanceCycleLease expired = acquisition.lease();
        if (expired == null) {
            return Mono.just(acquisition);
        }
        expiredRecoveryRequired.incrementAndGet();
        String recoveryCommandId = commandId("recover-expired");
        MaintenanceTimeChallenge challenge = new MaintenanceTimeChallenge(
                MaintenanceTimeChallenge.Action.RECOVER_EXPIRED,
                recoveryCommandId, taskId, cycleDue, localNode,
                processSession, leaderTerm, expired.fencingToken(), deadline);
        Instant now = clock.instant();
        return timeProofSource.prove(challenge)
                .map(proof -> new MaintenanceCycleCommands.RecoverExpired(
                        recoveryCommandId, taskId, cycleDue,
                        localNode, processSession, leaderTerm,
                        expired.fencingToken(), now, deadline, proof))
                .flatMap(controlPlane::recoverExpiredMaintenanceCycle)
                .doOnNext(result -> {
                    if (result.accepted()) {
                        expiredRecoveries.incrementAndGet();
                    } else {
                        expiredRecoveryFailures.incrementAndGet();
                    }
                })
                .doOnError(ignored -> expiredRecoveryFailures.incrementAndGet());
    }

    private Mono<LeaseHandle> activeHandle(
            MaintenanceCycleCommandResult result,
            Instant cycleDue,
            long leaderTerm) {
        if (!result.accepted()
                || result.lease() == null
                || result.lease().state()
                        != MaintenanceCycleLease.State.ACTIVE) {
            return Mono.error(new LeaseRejected(
                    result.code(), result.reason()));
        }
        MaintenanceCycleLease lease = result.lease();
        MaintenanceCycleFence fence = lease.fence();
        if (!fence.owner().equals(localNode)
                || !fence.processSession().equals(processSession)
                || fence.leaderTerm() != leaderTerm
                || !fence.cycleDue().equals(cycleDue)) {
            return Mono.error(new LeaseRejected(
                    MaintenanceCycleCommandResult.Code.STALE_FENCE,
                    "committed discovery lease differs from requested authority"));
        }
        return Mono.just(new LeaseHandle(
                fence, lease.deadline(), lease.acquisitionOutcome()));
    }

    public Status status() {
        return new Status(
                expiredRecoveryRequired.get(), expiredRecoveries.get(),
                expiredRecoveryFailures.get());
    }

    public Mono<MaintenanceCycleLease> complete(LeaseHandle handle) {
        Objects.requireNonNull(handle, "handle");
        MaintenanceCycleFence fence = handle.fence();
        MaintenanceCycleCommands.Complete command =
                new MaintenanceCycleCommands.Complete(
                        commandId("complete"), fence.taskId(), fence.cycleDue(),
                        fence.owner(), fence.processSession(), fence.leaderTerm(),
                        fence.fencingToken(), clock.instant());
        return controlPlane.completeMaintenanceCycle(command)
                .flatMap(result -> result.accepted() && result.lease() != null
                        ? Mono.just(result.lease())
                        : Mono.error(new LeaseRejected(
                                result.code(), result.reason())));
    }

    private static String commandId(String action) {
        return "maintenance-cycle-" + action + "-" + UUID.randomUUID();
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
        return value;
    }

    public record Status(
            long expiredRecoveryRequired,
            long expiredRecoveries,
            long expiredRecoveryFailures) { }

    public record LeaseHandle(
            MaintenanceCycleFence fence,
            Instant deadline,
            MaintenanceCycleLease.AcquisitionOutcome acquisitionOutcome) {
        public LeaseHandle {
            Objects.requireNonNull(fence, "fence");
            Objects.requireNonNull(deadline, "deadline");
            Objects.requireNonNull(acquisitionOutcome, "acquisitionOutcome");
        }
    }

    public static final class LeaseRejected extends IllegalStateException {
        private final MaintenanceCycleCommandResult.Code code;

        private LeaseRejected(
                MaintenanceCycleCommandResult.Code code, String reason) {
            super("maintenance cycle lease rejected: " + code + " " + reason);
            this.code = Objects.requireNonNull(code, "code");
        }

        public MaintenanceCycleCommandResult.Code code() {
            return code;
        }
    }
}
