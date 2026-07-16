package com.example.magrathea.storageengine.cluster.application;

import java.util.List;

/** Compare-and-publish input for one verified bounded EC placement transition. */
public record EcRebalanceProposal(
        String bucket,
        String objectKey,
        long priorGeneration,
        String operationId,
        long objectLength,
        String objectSha256,
        String topologyEpoch,
        String policyEpoch,
        ObjectReferenceGeneration observedReference,
        List<EcShardReference> targetShards,
        List<ReplicaAcknowledgement> acknowledgements,
        ClusterObjectMetadata metadata) {

    public EcRebalanceProposal {
        if (bucket == null || bucket.isBlank()) throw new IllegalArgumentException("bucket is required");
        if (objectKey == null || objectKey.isBlank()) throw new IllegalArgumentException("object key is required");
        if (priorGeneration < 1) throw new IllegalArgumentException("prior generation must be positive");
        if (operationId == null || operationId.isBlank()) throw new IllegalArgumentException("operation ID is required");
        if (objectLength < 1) throw new IllegalArgumentException("object length must be positive");
        if (objectSha256 == null || !objectSha256.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("lowercase object SHA-256 is required");
        }
        if (topologyEpoch == null || topologyEpoch.isBlank()) throw new IllegalArgumentException("topology epoch is required");
        if (policyEpoch == null || policyEpoch.isBlank()) throw new IllegalArgumentException("policy epoch is required");
        if (targetShards == null) throw new IllegalArgumentException("target shards are required");
        if (acknowledgements == null) throw new IllegalArgumentException("acknowledgements are required");
        targetShards = targetShards.stream().sorted().toList();
        acknowledgements = List.copyOf(acknowledgements);
        if (metadata == null) metadata = ClusterObjectMetadata.EMPTY;
    }

    /** Compatibility constructor retaining the historical fixed EC type-4 proposal shape. */
    public EcRebalanceProposal(
            String bucket,
            String objectKey,
            long priorGeneration,
            String operationId,
            long objectLength,
            String objectSha256,
            String topologyEpoch,
            String policyEpoch,
            List<EcShardReference> targetShards,
            List<ReplicaAcknowledgement> acknowledgements,
            ClusterObjectMetadata metadata) {
        this(bucket, objectKey, priorGeneration, operationId, objectLength, objectSha256,
                topologyEpoch, policyEpoch, null, targetShards, acknowledgements, metadata);
    }

    /** Complete observed shard facts carried by versioned parameterized rebalance. */
    public List<EcShardReference> observedShards() {
        return observedReference == null ? List.of() : observedReference.ecShards();
    }
}
