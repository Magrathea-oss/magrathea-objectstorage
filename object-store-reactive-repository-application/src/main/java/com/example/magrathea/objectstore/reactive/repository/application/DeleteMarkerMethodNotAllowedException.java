package com.example.magrathea.objectstore.reactive.repository.application;

import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;

/**
 * Thrown when a version-targeted read or tagging operation targets a Delete Marker
 * (maps to HTTP 405 MethodNotAllowed with x-amz-delete-marker: true).
 */
public class DeleteMarkerMethodNotAllowedException extends RuntimeException {

    private final ObjectKey key;
    private final String versionId;

    public DeleteMarkerMethodNotAllowedException(ObjectKey key, String versionId) {
        super("The specified method is not allowed against a delete marker: "
            + key.bucket() + "/" + key.key() + "?versionId=" + versionId);
        this.key = key;
        this.versionId = versionId;
    }

    public ObjectKey key() {
        return key;
    }

    public String versionId() {
        return versionId;
    }
}
