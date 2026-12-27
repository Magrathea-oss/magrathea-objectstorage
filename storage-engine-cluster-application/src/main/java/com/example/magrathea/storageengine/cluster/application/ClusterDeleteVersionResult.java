package com.example.magrathea.storageengine.cluster.application;

/**
 * Consensus commit outcome of creating a delete marker or permanently deleting one version (ADR 0135).
 */
public record ClusterDeleteVersionResult(
        String bucket,
        String objectKey,
        String versionId,
        boolean deleteMarker,
        String deleteMarkerVersionId) {

    public ClusterDeleteVersionResult {
        if (bucket == null || bucket.isBlank()) {
            throw new IllegalArgumentException("bucket is required");
        }
        if (objectKey == null || objectKey.isBlank()) {
            throw new IllegalArgumentException("objectKey is required");
        }
        if (versionId != null && versionId.isBlank()) {
            versionId = null;
        }
        if (deleteMarkerVersionId != null && deleteMarkerVersionId.isBlank()) {
            deleteMarkerVersionId = null;
        }
    }
}
