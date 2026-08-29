package com.example.magrathea.objectstore.reactive.repository.application;

/** Current authoritative object exists, but this request cannot read an available local representation. */
public final class StorageObjectUnavailableException extends RuntimeException {
    public StorageObjectUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
