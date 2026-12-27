package com.example.magrathea.storageengine.cluster.application;

import java.util.Objects;

/**
 * Consensus commit outcome of a conditional/versioned object publication (ADR 0135).
 * {@code versionId} is {@code null} when the destination bucket is unversioned and the key has no
 * prior version history.
 */
public record ClusterVersionedPublishResult(
        ObjectReferenceGeneration reference,
        String versionId) {

    public ClusterVersionedPublishResult {
        Objects.requireNonNull(reference, "reference");
        if (versionId != null && versionId.isBlank()) {
            versionId = null;
        }
    }
}
