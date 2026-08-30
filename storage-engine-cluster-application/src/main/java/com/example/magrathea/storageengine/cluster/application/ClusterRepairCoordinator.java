package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;

/**
 * Timer-free maintenance use case that durably ensures consensus-owned repair work.
 * S3 requests must not invoke this coordinator.
 */
public final class ClusterRepairCoordinator {
    private static final RepairRetryPolicy RETRY_POLICY = new RepairRetryPolicy(
            5, Duration.ofMillis(250), Duration.ofSeconds(2), Duration.ofSeconds(10));

    private final NodeIdentity localNode;
    private final ClusterControlPlanePort controlPlane;
    private final ClusterRepairMetrics metrics;
    private final Clock clock;

    public ClusterRepairCoordinator(NodeIdentity localNode, ClusterControlPlanePort controlPlane,
            ClusterRepairMetrics metrics, Clock clock) {
        this.localNode = Objects.requireNonNull(localNode, "localNode");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    public Mono<RepairJobId> ensure(ObjectReferenceGeneration reference, String reason) {
        return ensureDetailed(reference, reason).map(EnsureOutcome::jobId);
    }

    /** Preserves the committed ensure result for local-target discovery observability. */
    public Mono<EnsureOutcome> ensureDetailed(
            ObjectReferenceGeneration reference, String reason) {
        return ensureDetailed(reference, localNode, reason);
    }

    /** Ensures work for one target named by leader-scoped cluster discovery. */
    public Mono<EnsureOutcome> ensureDetailed(
            ObjectReferenceGeneration reference,
            NodeIdentity target,
            String reason) {
        return ensureDetailed(reference, target, reason, null);
    }

    /** Ensures work only while the supplied discovery term/token remains current. */
    public Mono<EnsureOutcome> ensureDetailed(
            ObjectReferenceGeneration reference,
            NodeIdentity target,
            String reason,
            MaintenanceCycleFence maintenanceFence) {
        Objects.requireNonNull(target, "repair target");
        if (reference.erasureCoded()) {
            return Mono.error(new UnsupportedOperationException(
                    "EC shard repair requires the later consensus-owned self-healing slice"));
        }
        RepairSpecification specification = new RepairSpecification(reference.bucket(),
                reference.objectKey(), reference.generation(), reference.artifactId(), target,
                reference.length(), reference.sha256(), reference.topologyEpoch(),
                reference.policyEpoch(), RETRY_POLICY);
        NodeIdentity sourceHint = reference.replicas().stream()
                .filter(identity -> !identity.equals(target)).findFirst().orElse(null);
        RepairCommands.Ensure command = new RepairCommands.Ensure(commandId("ensure"),
                specification, clock.instant(), sourceHint, maintenanceFence);
        return controlPlane.ensureRepair(command).flatMap(result -> {
            if (!result.accepted()) {
                return Mono.error(new RepairEnsureRejected(result.code(), result.reason()));
            }
            metrics.ensured();
            return controlPlane.repairJob(specification.jobId()).flatMap(job -> {
                if (job.state() != RepairState.SUCCEEDED && job.state() != RepairState.BLOCKED) {
                    return Mono.just(job);
                }
                RepairCommands.Reevaluate reevaluate = new RepairCommands.Reevaluate(
                        commandId("reevaluate"), specification.jobId(), clock.instant(), reason,
                        sourceHint);
                return controlPlane.reevaluateRepair(reevaluate)
                        .then(controlPlane.repairJob(specification.jobId()));
            }).map(job -> new EnsureOutcome(job.jobId(), result.code()));
        });
    }

    public ClusterRepairMetrics metrics() {
        return metrics;
    }

    private static String commandId(String action) {
        return "repair-" + action + "-" + UUID.randomUUID();
    }

    public record EnsureOutcome(RepairJobId jobId, RepairCommandResult.Code code) {
        public EnsureOutcome {
            Objects.requireNonNull(jobId, "jobId");
            Objects.requireNonNull(code, "code");
        }

        public boolean deduplicated() {
            return code == RepairCommandResult.Code.NO_CHANGE;
        }
    }

    public static final class RepairEnsureRejected extends IllegalStateException {
        private final RepairCommandResult.Code code;

        private RepairEnsureRejected(RepairCommandResult.Code code, String reason) {
            super("repair ensure rejected: " + code + " " + reason);
            this.code = Objects.requireNonNull(code, "code");
        }

        public RepairCommandResult.Code code() {
            return code;
        }
    }
}
