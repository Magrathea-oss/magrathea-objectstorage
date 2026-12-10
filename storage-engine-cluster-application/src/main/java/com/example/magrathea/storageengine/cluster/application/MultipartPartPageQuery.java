package com.example.magrathea.storageengine.cluster.application;

import java.nio.charset.StandardCharsets;

/** Bounded read-only query for one upload's committed part metadata. */
public record MultipartPartPageQuery(
        String uploadId, Integer exclusiveAfterPartNumber, int limit) {
    public static final int MAXIMUM_LIMIT = 64;
    public static final int MAXIMUM_ENCODED_BYTES = 65_536;

    public MultipartPartPageQuery {
        if (uploadId == null || uploadId.isBlank()) {
            throw new IllegalArgumentException("multipart part-page upload ID is required");
        }
        if (uploadId.getBytes(StandardCharsets.UTF_8).length > 1_024) {
            throw new IllegalArgumentException("multipart part-page upload ID exceeds its bound");
        }
        if (exclusiveAfterPartNumber != null
                && (exclusiveAfterPartNumber < 1 || exclusiveAfterPartNumber > 10_000)) {
            throw new IllegalArgumentException("multipart part-page cursor is invalid");
        }
        if (limit < 1 || limit > MAXIMUM_LIMIT) {
            throw new IllegalArgumentException(
                    "multipart part-page limit must be between 1 and " + MAXIMUM_LIMIT);
        }
    }
}
