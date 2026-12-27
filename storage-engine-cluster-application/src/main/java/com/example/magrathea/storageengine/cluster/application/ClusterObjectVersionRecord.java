package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/**
 * Consensus-replicated S3 object version or delete-marker entry (ADR 0135).
 */
public record ClusterObjectVersionRecord(
        String bucket,
        String objectKey,
        String versionId,
        boolean deleteMarker,
        boolean latest,
        Instant lastModified,
        ObjectReferenceGeneration reference,
        Map<String, String> versionTags) {

    public ClusterObjectVersionRecord {
        if (bucket == null || bucket.isBlank()) {
            throw new IllegalArgumentException("bucket is required");
        }
        if (objectKey == null || objectKey.isBlank()) {
            throw new IllegalArgumentException("objectKey is required");
        }
        if (versionId == null || versionId.isBlank()) {
            throw new IllegalArgumentException("versionId is required");
        }
        Objects.requireNonNull(lastModified, "lastModified is required");
        if (!deleteMarker && reference == null) {
            throw new IllegalArgumentException("non-delete-marker version requires a reference");
        }
        if (deleteMarker && reference != null) {
            throw new IllegalArgumentException("delete-marker version cannot carry a reference");
        }
        versionTags = Map.copyOf(versionTags == null ? Map.of() : versionTags);
    }

    public ClusterObjectVersionRecord withLatest(boolean value) {
        return new ClusterObjectVersionRecord(
                bucket, objectKey, versionId, deleteMarker, value,
                lastModified, reference, versionTags);
    }

    public ClusterObjectVersionRecord withVersionTags(Map<String, String> tags) {
        ObjectReferenceGeneration updatedRef = reference == null
                ? null
                : new ObjectReferenceGeneration(
                        reference.bucket(),
                        reference.objectKey(),
                        reference.generation(),
                        reference.operationId(),
                        reference.artifactId(),
                        reference.length(),
                        reference.sha256(),
                        reference.topologyEpoch(),
                        reference.policyEpoch(),
                        reference.replicas(),
                        reference.metadata().withObjectTags(tags),
                        reference.storageLayout(),
                        reference.ecShards());
        return new ClusterObjectVersionRecord(
                bucket, objectKey, versionId, deleteMarker, latest,
                lastModified, updatedRef, tags);
    }

    public ClusterObjectVersionRecord withReference(ObjectReferenceGeneration updatedRef) {
        Objects.requireNonNull(updatedRef, "updatedRef");
        return new ClusterObjectVersionRecord(
                bucket, objectKey, versionId, false, latest,
                updatedRef.metadata().createdAt(),
                updatedRef,
                updatedRef.metadata().objectTags());
    }
}
