package com.example.magrathea.objectstore.reactive.repository.application;

/**
 * Raised when a declared object checksum does not match the bytes consumed by a write.
 */
public final class ObjectChecksumMismatchException extends RuntimeException {

    public ObjectChecksumMismatchException(String algorithm) {
        super("The declared " + algorithm + " checksum does not match the uploaded object bytes");
    }
}
