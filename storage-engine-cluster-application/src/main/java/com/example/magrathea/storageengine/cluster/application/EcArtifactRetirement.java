package com.example.magrathea.storageengine.cluster.application;

import java.time.Duration;
import java.util.Objects;

/** Immutable consensus proposal for one superseded fixed-EC shard location. */
public record EcArtifactRetirement(
        EcArtifactRetirementId retirementId,
        String bucket,
        String objectKey,
        long replacementGeneration,
        String replacementOperationId,
        EcShardReference retiredShard,
        String topologyEpoch,
        String policyEpoch) {
    public static final Duration MINIMUM_RETENTION = Duration.ofMinutes(5);

    public EcArtifactRetirement {
        Objects.requireNonNull(retirementId, "retirementId");
        requireText(bucket, "bucket");
        requireText(objectKey, "object key");
        if (replacementGeneration < 1) {
            throw new IllegalArgumentException("replacement generation must be positive");
        }
        requireText(replacementOperationId, "replacement operation ID");
        Objects.requireNonNull(retiredShard, "retiredShard");
        if (!retiredShard.fixedEc42()) {
            throw new ControlPlaneException(
                    ControlPlaneException.Code.UNSUPPORTED_EC_GEOMETRY,
                    "current retirement lifecycle accepts only EC_4_2");
        }
        requireText(topologyEpoch, "topology epoch");
        requireText(policyEpoch, "policy epoch");
        EcArtifactRetirementId expected = EcArtifactRetirementId.canonical(
                bucket, objectKey, replacementGeneration, retiredShard);
        if (!retirementId.equals(expected)) {
            throw new IllegalArgumentException("EC retirement ID is not canonical");
        }
    }

    public EcArtifactRetirement(
            String bucket, String objectKey, long replacementGeneration,
            String replacementOperationId, EcShardReference retiredShard,
            String topologyEpoch, String policyEpoch) {
        this(EcArtifactRetirementId.canonical(bucket, objectKey,
                        replacementGeneration, retiredShard),
                bucket, objectKey, replacementGeneration, replacementOperationId,
                retiredShard, topologyEpoch, policyEpoch);
    }

    public String namespaceKey() { return bucket + "\u0000" + objectKey; }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
    }
}
