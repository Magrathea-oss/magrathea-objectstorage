package com.example.magrathea.objectstore.reactive.repository.application;

/** Raised when a declared object checksum is not a valid encoding for its algorithm. */
public final class InvalidObjectChecksumException extends RuntimeException {

    public InvalidObjectChecksumException(String algorithm, Throwable cause) {
        super("The declared " + algorithm + " checksum is not valid Base64 or has the wrong length", cause);
    }
}
