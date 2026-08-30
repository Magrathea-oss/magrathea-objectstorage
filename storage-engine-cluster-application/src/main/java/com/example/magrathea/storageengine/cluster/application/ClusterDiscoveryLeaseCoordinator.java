package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** Timer-free application service for one consensus-fenced discovery page. */
public final class ClusterDiscoveryLeaseCoordinator {
    private final NodeIdentity localNode;
    private final String processSession;
    private final ClusterControlPlanePort controlPlane;
    private final Clock clock;

    public ClusterDiscoveryLeaseCoordinator(
            NodeIdentity localNode,
            String processSession,
            ClusterControlPlanePort controlPlane,
            Clock clock) {
        this.localNode = Objects.requireNonNull(localNode, "localNode");
        this.processSession = requireText(processSession, "process session");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    public Mono<LeaseHandle> acquire(
            String taskId,
            Instant cycleDue,
            Instant deadline,
            long leaderTerm) {
        Instant now = clock.instant();
        MaintenanceCycleCommands.Acquire command =
                new MaintenanceCycleCommands.Acquire(
                        commandId("acquire"), taskId, cycleDue, localNode,
                        processSession, leaderTerm, now, deadline);
        return controlPlane.acquireMaintenanceCycle(command)
                .flatMap(result -> {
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
                });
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
