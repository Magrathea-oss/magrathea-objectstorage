package com.example.magrathea.objectstore.reactive.repository.application;

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Secondary metadata search query over one bucket without full {@code ListObjectsV2} scanning
 * (Wave 2 {@code REQ-NEW-06}).
 */
public record S3ObjectMetadataSearchQuery(
        String bucket,
        Optional<String> keyPrefix,
        Optional<String> tagKey,
        Optional<String> tagValue,
        Optional<String> contentTypePrefix,
        Optional<String> storageClass,
        OptionalLong minSizeBytes,
        OptionalLong maxSizeBytes,
        OptionalLong modifiedAfterEpochMillis,
        OptionalLong modifiedBeforeEpochMillis,
        int limit) {

    public static final int DEFAULT_LIMIT = 100;
    public static final int MAX_LIMIT = 1000;

    public S3ObjectMetadataSearchQuery {
        Objects.requireNonNull(bucket, "bucket must not be null");
        if (bucket.isBlank()) {
            throw new IllegalArgumentException("bucket must not be blank");
        }
        keyPrefix = normalizeOptional(keyPrefix);
        tagKey = normalizeOptional(tagKey);
        tagValue = tagValue == null ? Optional.empty() : tagValue;
        contentTypePrefix = normalizeOptional(contentTypePrefix).map(s -> s.toLowerCase(java.util.Locale.ROOT));
        storageClass = normalizeOptional(storageClass);
        minSizeBytes = minSizeBytes == null ? OptionalLong.empty() : minSizeBytes;
        maxSizeBytes = maxSizeBytes == null ? OptionalLong.empty() : maxSizeBytes;
        modifiedAfterEpochMillis = modifiedAfterEpochMillis == null
            ? OptionalLong.empty() : modifiedAfterEpochMillis;
        modifiedBeforeEpochMillis = modifiedBeforeEpochMillis == null
            ? OptionalLong.empty() : modifiedBeforeEpochMillis;
        if (limit <= 0) {
            limit = DEFAULT_LIMIT;
        } else if (limit > MAX_LIMIT) {
            limit = MAX_LIMIT;
        }
    }

    private static Optional<String> normalizeOptional(Optional<String> input) {
        if (input == null || input.isEmpty()) {
            return Optional.empty();
        }
        String trimmed = input.get().trim();
        return trimmed.isEmpty() ? Optional.empty() : Optional.of(trimmed);
    }
}
