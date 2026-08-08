package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;

/** S3-visible metadata for one quorum-durable multipart part. */
public record ClusterMultipartPart(
        int partNumber,
        String etag,
        long size,
        Instant lastModified) implements Comparable<ClusterMultipartPart> {

    public ClusterMultipartPart {
        if (partNumber < 1 || partNumber > 10_000) {
            throw new IllegalArgumentException("multipart part number must be between 1 and 10000");
        }
        if (etag == null || etag.isBlank()) {
            throw new IllegalArgumentException("multipart part ETag is required");
        }
        if (size < 0) {
            throw new IllegalArgumentException("multipart part size cannot be negative");
        }
        if (lastModified == null) {
            throw new IllegalArgumentException("multipart part timestamp is required");
        }
    }

    @Override
    public int compareTo(ClusterMultipartPart other) {
        return Integer.compare(partNumber, other.partNumber);
    }
}
