package com.example.magrathea.objectstore.reactive.repository.application;

import java.util.List;
import java.util.Objects;

/**
 * Bounded cursor-paginated query for {@code GET /{bucket}?versions} ({@code ListObjectVersions})
 * and background versioned lifecycle scans.
 */
public record S3ObjectVersionPageQuery(
        String bucket,
        String prefix,
        String keyMarker,
        String versionIdMarker,
        int maxKeys,
        List<String> excludedKeyPrefixes) {

    public S3ObjectVersionPageQuery {
        if (bucket == null || bucket.isBlank()) {
            throw new IllegalArgumentException("version listing bucket must not be blank");
        }
        Objects.requireNonNull(prefix, "version listing prefix must not be null");
        Objects.requireNonNull(keyMarker, "version listing keyMarker must not be null");
        versionIdMarker = versionIdMarker == null ? "" : versionIdMarker;
        if (!versionIdMarker.isEmpty() && keyMarker.isEmpty()) {
            throw new IllegalArgumentException(
                "A version-id marker cannot be specified without a key marker.");
        }
        if (maxKeys < 0 || maxKeys > 1_000) {
            throw new IllegalArgumentException("max-keys must be between 0 and 1000");
        }
        excludedKeyPrefixes = excludedKeyPrefixes == null
            ? List.of()
            : List.copyOf(excludedKeyPrefixes);
    }
}
