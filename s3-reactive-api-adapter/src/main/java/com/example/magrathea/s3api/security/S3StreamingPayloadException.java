package com.example.magrathea.s3api.security;

/** Fail-closed S3 error raised while incrementally authenticating a streaming body. */
public final class S3StreamingPayloadException extends RuntimeException {
    private final String errorCode;

    private S3StreamingPayloadException(String errorCode, String message, Throwable cause) {
        super(message, cause);
        this.errorCode = errorCode;
    }

    public String errorCode() {
        return errorCode;
    }

    static S3StreamingPayloadException invalid(String message) {
        return new S3StreamingPayloadException("InvalidRequest", message, null);
    }

    static S3StreamingPayloadException invalid(String message, Throwable cause) {
        return new S3StreamingPayloadException("InvalidRequest", message, cause);
    }

    static S3StreamingPayloadException badDigest(String message) {
        return new S3StreamingPayloadException("BadDigest", message, null);
    }

    static S3StreamingPayloadException payloadHashMismatch(String message) {
        return new S3StreamingPayloadException("XAmzContentSHA256Mismatch", message, null);
    }
}
