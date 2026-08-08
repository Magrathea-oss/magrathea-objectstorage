package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;
import java.util.List;

/** Consensus-owned multipart session metadata; part payloads remain on the replica data path. */
public record ClusterMultipartUploadState(
        String aggregateId,
        String bucketId,
        String bucket,
        String objectKey,
        String uploadId,
        Instant initiated,
        List<ClusterMultipartPart> parts,
        boolean completed,
        boolean aborted,
        long revision) {

    public ClusterMultipartUploadState {
        requireText(aggregateId, "aggregate ID");
        requireText(bucketId, "bucket ID");
        requireText(bucket, "bucket");
        requireText(objectKey, "object key");
        requireText(uploadId, "upload ID");
        if (initiated == null) {
            throw new IllegalArgumentException("multipart initiated timestamp is required");
        }
        parts = parts == null ? List.of() : parts.stream().sorted().toList();
        if (parts.stream().map(ClusterMultipartPart::partNumber).distinct().count()
                != parts.size()) {
            throw new IllegalArgumentException("multipart part numbers must be unique");
        }
        if (completed && aborted) {
            throw new IllegalArgumentException("multipart upload cannot be completed and aborted");
        }
        if (revision < 1) {
            throw new IllegalArgumentException("multipart revision must be positive");
        }
    }

    public String namespaceKey() {
        return bucket + "\u0000" + objectKey;
    }

    public boolean active() {
        return !completed && !aborted;
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " is required");
        }
    }
}
