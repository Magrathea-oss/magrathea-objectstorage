package com.example.magrathea.storageengine.cluster.application;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Objects;

/** Multipart lifecycle metadata without the potentially large committed part collection. */
public record ClusterMultipartUploadSummary(
        String bucketId,
        String bucket,
        String objectKey,
        String uploadId,
        Instant initiated,
        Instant latestCommittedActivity,
        int partCount,
        boolean completed,
        boolean aborted,
        long revision) {
    public ClusterMultipartUploadSummary {
        requireText(bucketId, "bucket ID", 256);
        requireText(bucket, "bucket", 63);
        requireText(objectKey, "object key", 1_024);
        requireText(uploadId, "upload ID", 1_024);
        Objects.requireNonNull(initiated, "initiated");
        Objects.requireNonNull(latestCommittedActivity, "latestCommittedActivity");
        if (partCount < 0 || completed && aborted || revision < 1) {
            throw new IllegalArgumentException("multipart upload summary is invalid");
        }
    }

    public static ClusterMultipartUploadSummary from(ClusterMultipartUploadState state) {
        return new ClusterMultipartUploadSummary(
                state.bucketId(), state.bucket(), state.objectKey(), state.uploadId(),
                state.initiated(), state.latestCommittedActivity(), state.parts().size(),
                state.completed(), state.aborted(), state.revision());
    }

    public boolean active() {
        return !completed && !aborted;
    }

    private static void requireText(String value, String field, int maximumUtf8Bytes) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " is required");
        }
        if (value.getBytes(StandardCharsets.UTF_8).length > maximumUtf8Bytes) {
            throw new IllegalArgumentException(field + " exceeds its multipart metadata bound");
        }
    }
}
