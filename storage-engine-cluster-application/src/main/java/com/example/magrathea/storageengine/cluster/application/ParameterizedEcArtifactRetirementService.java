package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;

import java.util.Objects;

/**
 * REQ-CLUSTER-038 application boundary: inspect replicated current authority,
 * scan global reachability, then delegate one non-destructive retirement to consensus.
 */
public final class ParameterizedEcArtifactRetirementService {
    private final ClusterControlPlanePort control;

    public ParameterizedEcArtifactRetirementService(ClusterControlPlanePort control) {
        this.control = Objects.requireNonNull(control, "control");
    }

    /**
     * Validates complete replacement facts and global unreachability without reading
     * payload bytes, then delegates the same complete command to Ratis for independent
     * atomic validation.
     */
    public Mono<EcCleanupJob> retire(EcCleanupCommands.Retire command) {
        Objects.requireNonNull(command, "command");
        EcArtifactRetirement retirement = command.retirement();
        if (!retirement.parameterized()) {
            return Mono.error(new ControlPlaneException(
                    ControlPlaneException.Code.UNSUPPORTED_EC_GEOMETRY,
                    "parameterized retirement service accepts only representation version 2"));
        }
        return Mono.zip(control.objectReference(retirement.bucket(), retirement.objectKey()),
                        control.membership())
                .flatMap(authority -> {
                    ObjectReferenceGeneration current = authority.getT1();
                    MembershipSnapshot membership = authority.getT2();
                    validateCurrent(retirement, current, membership, command);
                    return globallyReachable(retirement, null).flatMap(reachable -> {
                        if (reachable) {
                            return Mono.error(new ControlPlaneException(
                                    ControlPlaneException.Code.REACHABLE_ARTIFACT,
                                    "artifact and retired location remain globally reachable"));
                        }
                        return control.retireEcArtifact(command);
                    });
                });
    }

    private Mono<Boolean> globallyReachable(
            EcArtifactRetirement retirement,
            ReferencePageQuery.Cursor cursor) {
        return control.currentReferences(new ReferencePageQuery(
                        cursor, ReferencePageQuery.MAXIMUM_LIMIT))
                .flatMap(page -> {
                    boolean reachable = page.references().stream().anyMatch(reference ->
                            reaches(reference, retirement.retiredShard()));
                    if (reachable || page.terminal()) {
                        return Mono.just(reachable);
                    }
                    return globallyReachable(retirement, page.nextExclusiveCursor());
                });
    }

    private static void validateCurrent(
            EcArtifactRetirement retirement,
            ObjectReferenceGeneration current,
            MembershipSnapshot membership,
            EcCleanupCommands.Retire command) {
        if (!current.equals(retirement.replacementReference())) {
            throw new ControlPlaneException(
                    ControlPlaneException.Code.STALE_GENERATION,
                    "complete observed replacement reference differs from current authority");
        }
        if (!membership.topologyEpoch().equals(retirement.topologyEpoch())) {
            throw new ControlPlaneException(
                    ControlPlaneException.Code.STALE_TOPOLOGY_EPOCH,
                    "topology epoch changed before retirement");
        }
        if (!membership.policyEpoch().equals(retirement.policyEpoch())) {
            throw new ControlPlaneException(
                    ControlPlaneException.Code.STALE_POLICY_EPOCH,
                    "policy epoch changed before retirement");
        }
        if (!membership.voterIdentities().equals(java.util.Set.copyOf(current.replicas()))) {
            throw new ControlPlaneException(
                    ControlPlaneException.Code.INVALID_ACKNOWLEDGEMENT,
                    "replacement membership differs from the fixed voters");
        }
        if (command.occurredAt().isBefore(current.metadata().createdAt()
                .plus(EcArtifactRetirement.MINIMUM_RETENTION))) {
            throw new ControlPlaneException(
                    ControlPlaneException.Code.RETENTION_NOT_ELAPSED,
                    "minimum retirement retention has not elapsed");
        }
    }

    private static boolean reaches(
            ObjectReferenceGeneration reference,
            EcShardReference retired) {
        if (reference.erasureCoded()) {
            return reference.ecShards().stream().anyMatch(shard ->
                    shard.artifactId().equals(retired.artifactId())
                            && shard.location().equals(retired.location()));
        }
        return reference.artifactId().equals(retired.artifactId())
                && reference.replicas().contains(retired.location());
    }
}
