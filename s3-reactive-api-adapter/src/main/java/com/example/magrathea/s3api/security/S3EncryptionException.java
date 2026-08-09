package com.example.magrathea.s3api.security;

/** Fail-closed local encryption-envelope validation failure. */
public final class S3EncryptionException extends RuntimeException {

    public S3EncryptionException(String message) {
        super(message);
    }

    public S3EncryptionException(String message, Throwable cause) {
        super(message, cause);
    }
}
