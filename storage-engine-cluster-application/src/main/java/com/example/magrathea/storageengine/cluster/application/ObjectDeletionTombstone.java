package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;

/** Consensus-authoritative logical deletion; payload reclamation remains separately fenced. */
public record ObjectDeletionTombstone(
        String bucket,
        String objectKey,
        long generation,
        String operationId,
        String deletedArtifactId,
        long deletedLength,
        String deletedSha256,
        Instant deletedAt) {

    public ObjectDeletionTombstone {
        if (bucket == null || bucket.isBlank()) {
            throw new IllegalArgumentException("bucket is required");
        }
        if (objectKey == null || objectKey.isBlank()) {
            throw new IllegalArgumentException("object key is required");
        }
        if (generation < 2) {
            throw new IllegalArgumentException("deletion generation must follow an active generation");
        }
        if (operationId == null || operationId.isBlank()) {
            throw new IllegalArgumentException("operation ID is required");
        }
        if (deletedArtifactId == null || deletedArtifactId.isBlank()) {
            throw new IllegalArgumentException("deleted artifact ID is required");
        }
        if (deletedLength < 0) {
            throw new IllegalArgumentException("deleted length cannot be negative");
        }
        if (deletedSha256 == null || !deletedSha256.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("lowercase deleted SHA-256 is required");
        }
        if (deletedAt == null) {
            throw new IllegalArgumentException("deletion timestamp is required");
        }
    }

    public String namespaceKey() {
        return bucket + "\u0000" + objectKey;
    }
}
