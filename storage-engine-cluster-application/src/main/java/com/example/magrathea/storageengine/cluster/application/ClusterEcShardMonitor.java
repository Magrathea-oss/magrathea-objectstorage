package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;

/** Process-local exact-shard detector that delegates canonical work ownership to consensus. */
public final class ClusterEcShardMonitor {
    private static final RepairRetryPolicy RETRY_POLICY = new RepairRetryPolicy(
            5, Duration.ofMillis(250), Duration.ofSeconds(2), Duration.ofSeconds(10));

    private final NodeIdentity localNode;
    private final ClusterControlPlanePort controlPlane;
    private final LocalArtifactPort localArtifacts;
    private final ClusterEcShardHealingMetrics metrics;
    private final Clock clock;

    public ClusterEcShardMonitor(
            NodeIdentity localNode,
            ClusterControlPlanePort controlPlane,
            LocalArtifactPort localArtifacts,
            ClusterEcShardHealingMetrics metrics,
            Clock clock) {
        this.localNode = Objects.requireNonNull(localNode, "localNode");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        this.localArtifacts = Objects.requireNonNull(localArtifacts, "localArtifacts");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    public Mono<Inspection> inspect(ObjectReferenceGeneration observed, int shardIndex) {
        return inspect(observed, shardIndex, Schedulers.boundedElastic());
    }

    public Mono<Inspection> inspect(
            ObjectReferenceGeneration observed,
            int shardIndex,
            Scheduler maintenanceScheduler) {
        Objects.requireNonNull(observed, "observed");
        Objects.requireNonNull(maintenanceScheduler, "maintenanceScheduler");
        if (!observed.erasureCoded()) {
            return Mono.error(new IllegalArgumentException(
                    "EC shard monitoring requires an authoritative EC reference"));
        }
        EcShardReference shard = observed.ecShards().stream()
                .filter(candidate -> candidate.shardIndex() == shardIndex)
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("committed shard is absent"));
        if (!shard.location().equals(localNode)) {
            return Mono.error(new IllegalArgumentException("monitor may inspect only its named local shard"));
        }
        metrics.scan();
        return exactCurrent(observed)
                .then(Mono.fromCallable(() -> localArtifacts.probePublished(
                                shard.artifactId(), shard.storedLength(), shard.sha256()))
                        .subscribeOn(maintenanceScheduler))
                .flatMap(probe -> exactCurrent(observed).then(Mono.defer(() -> {
                    if (probe.exact()) {
                        metrics.healthy();
                        return Mono.just(new Inspection(shard, probe.status(), null, false));
                    }
                    if (probe.status() == LocalArtifactPort.ArtifactProbe.Status.MISSING) {
                        metrics.unavailable();
                    } else {
                        metrics.corrupt();
                    }
                    return ensure(observed, shard).map(outcome -> new Inspection(
                            shard, probe.status(), outcome.job(), outcome.deduplicated()));
                })));
    }

    private Mono<EnsureOutcome> ensure(
            ObjectReferenceGeneration reference, EcShardReference shard) {
        EcShardRepairIdentity identity = EcShardRepairIdentity.from(shard);
        RepairSpecification specification = new RepairSpecification(
                reference.bucket(), reference.objectKey(), reference.generation(),
                identity.encodedTarget(), localNode, shard.storedLength(), shard.sha256(),
                reference.topologyEpoch(), reference.policyEpoch(), RETRY_POLICY);
        NodeIdentity sourceHint = reference.ecShards().stream()
                .filter(candidate -> !candidate.location().equals(localNode))
                .map(EcShardReference::location).findFirst().orElse(null);
        RepairCommands.Ensure ensure = new RepairCommands.Ensure(
                commandId("ensure"), specification, clock.instant(), sourceHint);
        return controlPlane.ensureRepair(ensure).flatMap(result -> {
            if (!result.accepted()) {
                return Mono.error(new IllegalStateException(
                        "EC shard repair ensure rejected: " + result.code() + ' ' + result.reason()));
            }
            metrics.ensure();
            if (result.code() == RepairCommandResult.Code.NO_CHANGE) metrics.deduplicated();
            return controlPlane.repairJob(specification.jobId()).flatMap(job -> {
                if (job.state() != RepairState.SUCCEEDED && job.state() != RepairState.BLOCKED) {
                    return Mono.just(job);
                }
                return controlPlane.reevaluateRepair(new RepairCommands.Reevaluate(
                                commandId("reevaluate"), job.jobId(), clock.instant(),
                                "current EC shard remains unhealthy", sourceHint))
                        .then(controlPlane.repairJob(job.jobId()));
            }).map(job -> new EnsureOutcome(job,
                    result.code() == RepairCommandResult.Code.NO_CHANGE));
        });
    }

    private Mono<ObjectReferenceGeneration> exactCurrent(ObjectReferenceGeneration expected) {
        return controlPlane.objectReference(expected.bucket(), expected.objectKey())
                .filter(expected::equals)
                .switchIfEmpty(Mono.error(new StaleEcReference()));
    }

    private static String commandId(String action) {
        return "ec-shard-repair-" + action + '-' + UUID.randomUUID();
    }

    public record Inspection(
            EcShardReference shard,
            LocalArtifactPort.ArtifactProbe.Status status,
            RepairJob job,
            boolean deduplicated) {
        public Inspection {
            Objects.requireNonNull(shard, "shard");
            Objects.requireNonNull(status, "status");
            if (status == LocalArtifactPort.ArtifactProbe.Status.EXACT && job != null) {
                throw new IllegalArgumentException("healthy shard cannot create repair work");
            }
        }
    }

    private record EnsureOutcome(RepairJob job, boolean deduplicated) { }

    public static final class StaleEcReference extends IllegalStateException { }
}
