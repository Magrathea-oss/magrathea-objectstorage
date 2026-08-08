package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;

/** Consensus command facts for one logical S3 object deletion. */
public record ObjectDeleteProposal(
        String bucket,
        String objectKey,
        long priorGeneration,
        String operationId,
        Instant deletedAt) {

    public ObjectDeleteProposal {
        if (bucket == null || bucket.isBlank()) {
            throw new IllegalArgumentException("bucket is required");
        }
        if (objectKey == null || objectKey.isBlank()) {
            throw new IllegalArgumentException("object key is required");
        }
        if (priorGeneration < 1) {
            throw new IllegalArgumentException("prior generation must be positive");
        }
        if (operationId == null || operationId.isBlank()) {
            throw new IllegalArgumentException("operation ID is required");
        }
        if (deletedAt == null) {
            throw new IllegalArgumentException("deletion timestamp is required");
        }
    }

    public String namespaceKey() {
        return bucket + "\u0000" + objectKey;
    }
}
