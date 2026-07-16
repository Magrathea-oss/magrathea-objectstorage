package com.example.magrathea.storageengine.cluster.application;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** Immutable consensus proposal for one exact superseded EC shard location. */
public record EcArtifactRetirement(
        EcArtifactRetirementId retirementId,
        String bucket,
        String objectKey,
        long replacementGeneration,
        String replacementOperationId,
        EcShardReference retiredShard,
        String topologyEpoch,
        String policyEpoch,
        int representationVersion,
        ObjectReferenceGeneration replacementReference) {
    public static final Duration MINIMUM_RETENTION = Duration.ofMinutes(5);
    public static final int FIXED_REPRESENTATION_VERSION = 1;
    public static final int PARAMETERIZED_REPRESENTATION_VERSION = 2;

    public EcArtifactRetirement {
        Objects.requireNonNull(retirementId, "retirementId");
        requireText(bucket, "bucket");
        requireText(objectKey, "object key");
        if (replacementGeneration < 1) {
            throw new IllegalArgumentException("replacement generation must be positive");
        }
        requireText(replacementOperationId, "replacement operation ID");
        Objects.requireNonNull(retiredShard, "retiredShard");
        requireText(topologyEpoch, "topology epoch");
        requireText(policyEpoch, "policy epoch");
        if (representationVersion == FIXED_REPRESENTATION_VERSION) {
            if (!retiredShard.fixedEc42() || replacementReference != null) {
                throw new ControlPlaneException(
                        ControlPlaneException.Code.UNSUPPORTED_EC_GEOMETRY,
                        "fixed retirement representation accepts only EC_4_2");
            }
            EcArtifactRetirementId expected = EcArtifactRetirementId.canonical(
                    bucket, objectKey, replacementGeneration, retiredShard);
            if (!retirementId.equals(expected)) {
                throw new IllegalArgumentException("EC retirement ID is not canonical");
            }
        } else if (representationVersion == PARAMETERIZED_REPRESENTATION_VERSION) {
            validateParameterizedScope(bucket, objectKey, replacementGeneration,
                    replacementOperationId, retiredShard, topologyEpoch, policyEpoch,
                    replacementReference);
            EcArtifactRetirementId expected =
                    EcArtifactRetirementId.canonicalParameterized(
                            bucket, objectKey, replacementGeneration, retiredShard);
            if (!retirementId.equals(expected)) {
                throw new IllegalArgumentException(
                        "parameterized EC retirement ID is not canonical");
            }
        } else {
            throw new IllegalArgumentException(
                    "unsupported EC retirement representation version "
                            + representationVersion);
        }
    }

    /** Historical fixed EC 4+2 constructor; identity and codec bytes remain version 1. */
    public EcArtifactRetirement(
            EcArtifactRetirementId retirementId,
            String bucket,
            String objectKey,
            long replacementGeneration,
            String replacementOperationId,
            EcShardReference retiredShard,
            String topologyEpoch,
            String policyEpoch) {
        this(retirementId, bucket, objectKey, replacementGeneration,
                replacementOperationId, retiredShard, topologyEpoch, policyEpoch,
                FIXED_REPRESENTATION_VERSION, null);
    }

    /** Historical fixed EC 4+2 convenience constructor. */
    public EcArtifactRetirement(
            String bucket, String objectKey, long replacementGeneration,
            String replacementOperationId, EcShardReference retiredShard,
            String topologyEpoch, String policyEpoch) {
        this(EcArtifactRetirementId.canonical(bucket, objectKey,
                        replacementGeneration, retiredShard),
                bucket, objectKey, replacementGeneration, replacementOperationId,
                retiredShard, topologyEpoch, policyEpoch,
                FIXED_REPRESENTATION_VERSION, null);
    }

    /**
     * Creates the exact geometry-bearing non-destructive retirement from
     * REQ-CLUSTER-038. The complete replacement reference stays outside identity
     * V2 while remaining an immutable acceptance fact.
     */
    public static EcArtifactRetirement parameterized(
            ObjectReferenceGeneration replacementReference,
            EcShardReference retiredShard) {
        Objects.requireNonNull(replacementReference, "replacementReference");
        return new EcArtifactRetirement(
                EcArtifactRetirementId.canonicalParameterized(
                        replacementReference.bucket(), replacementReference.objectKey(),
                        replacementReference.generation(), retiredShard),
                replacementReference.bucket(), replacementReference.objectKey(),
                replacementReference.generation(), replacementReference.operationId(),
                retiredShard, replacementReference.topologyEpoch(),
                replacementReference.policyEpoch(),
                PARAMETERIZED_REPRESENTATION_VERSION, replacementReference);
    }

    public boolean fixed() {
        return representationVersion == FIXED_REPRESENTATION_VERSION;
    }

    public boolean parameterized() {
        return representationVersion == PARAMETERIZED_REPRESENTATION_VERSION;
    }

    public String namespaceKey() { return bucket + "\u0000" + objectKey; }

    private static void validateParameterizedScope(
            String bucket,
            String objectKey,
            long replacementGeneration,
            String replacementOperationId,
            EcShardReference retiredShard,
            String topologyEpoch,
            String policyEpoch,
            ObjectReferenceGeneration replacementReference) {
        Objects.requireNonNull(replacementReference, "replacementReference");
        if (!bucket.equals(replacementReference.bucket())
                || !objectKey.equals(replacementReference.objectKey())
                || replacementGeneration != replacementReference.generation()
                || !replacementOperationId.equals(replacementReference.operationId())
                || !topologyEpoch.equals(replacementReference.topologyEpoch())
                || !policyEpoch.equals(replacementReference.policyEpoch())) {
            throw new IllegalArgumentException(
                    "complete replacement reference contradicts retirement facts");
        }
        List<EcShardReference> shards = replacementReference.ecShards();
        List<NodeIdentity> voters = replacementReference.replicas();
        if (replacementReference.storageLayout()
                        != ClusterStorageLayout.EC_PARAMETERIZED
                || !replacementReference.ecGeometry().equals(ClusterEcGeometry.of(3, 4))
                || shards.size() != 7
                || voters.size() != 3
                || !voters.equals(voters.stream().sorted().toList())
                || retiredShard.dataShards() != 3 || retiredShard.parityShards() != 4
                || retiredShard.stripeIndex() != 0
                || retiredShard.parity()
                || (retiredShard.shardIndex() != 0
                        && retiredShard.shardIndex() != 1)) {
            throw new ControlPlaneException(
                    ControlPlaneException.Code.UNSUPPORTED_EC_GEOMETRY,
                    "retirement is bounded to one representative EC 3+4 stripe and swap pair");
        }
        Set<String> artifacts = new HashSet<>();
        for (int index = 0; index < shards.size(); index++) {
            EcShardReference shard = shards.get(index);
            NodeIdentity expectedTarget = switch (index) {
                case 0 -> voters.get(1);
                case 1 -> voters.get(0);
                default -> voters.get(index % voters.size());
            };
            if (shard.stripeIndex() != 0
                    || shard.shardIndex() != index
                    || shard.stripeLogicalLength() != replacementReference.length()
                    || !shard.location().equals(expectedTarget)
                    || !artifacts.add(shard.artifactId())) {
                throw new ControlPlaneException(
                        ControlPlaneException.Code.UNSUPPORTED_EC_GEOMETRY,
                        "retirement requires the exact one-stripe three-voter target placement");
            }
        }
        int retiredIndex = retiredShard.shardIndex();
        EcShardReference replacement = shards.get(retiredIndex);
        NodeIdentity expectedOld = voters.get(retiredIndex);
        NodeIdentity expectedReplacement = voters.get(1 - retiredIndex);
        if (!retiredShard.location().equals(expectedOld)
                || !replacement.location().equals(expectedReplacement)) {
            throw new ControlPlaneException(
                    ControlPlaneException.Code.UNSUPPORTED_EC_GEOMETRY,
                    "retirement pair is outside the bounded representative swap");
        }
        if (!ClusterEcRebalanceCoordinator.sameIdentityExceptLocation(
                retiredShard, replacement)) {
            throw new IllegalArgumentException(
                    "retired shard and current replacement differ beyond location");
        }
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
    }
}
