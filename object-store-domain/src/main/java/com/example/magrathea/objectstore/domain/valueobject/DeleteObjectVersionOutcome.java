package com.example.magrathea.objectstore.domain.valueobject;

import java.util.Objects;

/**
 * Pure domain outcome of an S3 versioned DeleteObject / DeleteObjects operation.
 *
 * <p>Covers both unversioned deletion on a versioned bucket (which inserts a delete marker)
 * and permanent deletion of a specific object version or delete marker.</p>
 */
public record DeleteObjectVersionOutcome(
    ObjectKey key,
    String versionId,
    boolean deleteMarker,
    String deleteMarkerVersionId
) {
    public DeleteObjectVersionOutcome {
        Objects.requireNonNull(key, "key must not be null");
    }

    /** Outcome when deleting without a versionId creates a new delete marker. */
    public static DeleteObjectVersionOutcome createdDeleteMarker(ObjectKey key, String deleteMarkerVersionId) {
        return new DeleteObjectVersionOutcome(key, null, true, deleteMarkerVersionId);
    }

    /** Outcome when deleting a specific versionId removes a delete marker. */
    public static DeleteObjectVersionOutcome removedDeleteMarker(ObjectKey key, String deleteMarkerVersionId) {
        return new DeleteObjectVersionOutcome(key, deleteMarkerVersionId, true, deleteMarkerVersionId);
    }

    /** Outcome when deleting a specific versionId removes a stored object version. */
    public static DeleteObjectVersionOutcome removedObjectVersion(ObjectKey key, String versionId) {
        return new DeleteObjectVersionOutcome(key, versionId, false, null);
    }

    /** Outcome when an unversioned object was removed without versioning active. */
    public static DeleteObjectVersionOutcome removedUnversioned(ObjectKey key) {
        return new DeleteObjectVersionOutcome(key, null, false, null);
    }
}
