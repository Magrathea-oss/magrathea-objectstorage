package com.example.magrathea.storageengine.cluster.application;

import java.nio.charset.StandardCharsets;

/** Bounded, ordered query for consensus-owned multipart uploads. */
public record MultipartUploadPageQuery(String exclusiveAfter, int limit) {
    public static final int MAXIMUM_LIMIT = 64;
    public static final int MAXIMUM_ENCODED_BYTES = 65_536;

    public MultipartUploadPageQuery {
        if (exclusiveAfter != null && exclusiveAfter.isBlank()) {
            throw new IllegalArgumentException("multipart page cursor must not be blank");
        }
        if (exclusiveAfter != null
                && exclusiveAfter.getBytes(StandardCharsets.UTF_8).length > 1_024) {
            throw new IllegalArgumentException("multipart page cursor exceeds its bound");
        }
        if (limit < 1 || limit > MAXIMUM_LIMIT) {
            throw new IllegalArgumentException(
                    "multipart page limit must be between 1 and " + MAXIMUM_LIMIT);
        }
    }
}
