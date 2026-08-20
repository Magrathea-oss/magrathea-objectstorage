package com.example.magrathea.objectstore.reactive.repository.application;

/**
 * Thrown when a write request applies an S3 server-side-encryption (SSE_S3/SSE_KMS/SSE_C)
 * request together with a storage-policy CRYPT-enabled storage class (AES_GCM authenticated
 * encryption carrying a key reference).
 *
 * <p>ADR 0095 §5 requires this combination to fail as unsupported at the request boundary
 * until an explicit external requirement defines the semantics. It must never silently
 * compose double encryption nor substitute SSE for the policy CRYPT stage.</p>
 *
 * <p>This exception is the object-store-layer translation of the storage-engine
 * {@code UnsupportedTransformCompositionException}. The S3 HTTP adapter maps it to
 * HTTP 400 with an {@code InvalidArgument} error code.</p>
 */
public class UnsupportedTransformCompositionException extends RuntimeException {

    public UnsupportedTransformCompositionException(String message) {
        super(message);
    }

    public UnsupportedTransformCompositionException(String message, Throwable cause) {
        super(message, cause);
    }
}
