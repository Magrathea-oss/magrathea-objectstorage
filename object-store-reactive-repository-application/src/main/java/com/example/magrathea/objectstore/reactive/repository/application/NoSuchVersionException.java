package com.example.magrathea.objectstore.reactive.repository.application;

import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;

/**
 * Thrown when an S3 versioned operation references a versionId that does not exist
 * for the target bucket and key (maps to HTTP 404 NoSuchVersion).
 */
public class NoSuchVersionException extends RuntimeException {

    private final ObjectKey key;
    private final String versionId;

    public NoSuchVersionException(ObjectKey key, String versionId) {
        super("The specified version does not exist: " + key.bucket() + "/" + key.key() + "?versionId=" + versionId);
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
