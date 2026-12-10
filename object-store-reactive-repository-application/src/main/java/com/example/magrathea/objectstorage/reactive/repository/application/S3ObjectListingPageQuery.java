package com.example.magrathea.objectstore.reactive.repository.application;

import java.util.List;

/** Internal repository query for one ordered S3 object-listing candidate page. */
public record S3ObjectListingPageQuery(
        String bucket,
        String prefix,
        String afterExclusive,
        int candidateLimit,
        List<String> excludedKeyPrefixes) {

    public S3ObjectListingPageQuery {
        if (bucket == null || bucket.isBlank()) {
            throw new IllegalArgumentException("listing bucket must not be blank");
        }
        java.util.Objects.requireNonNull(prefix, "listing prefix must not be null");
        java.util.Objects.requireNonNull(afterExclusive,
                "exclusive listing cursor must not be null");
        if (candidateLimit <= 0) {
            throw new IllegalArgumentException("listing candidate limit must be positive");
        }
        excludedKeyPrefixes = List.copyOf(excludedKeyPrefixes);
    }
}
