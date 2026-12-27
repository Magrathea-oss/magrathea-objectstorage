package com.example.magrathea.storageengine.application.port;

import com.example.magrathea.storageengine.domain.valueobject.Fingerprint;

import java.util.Objects;
import java.util.Optional;

/**
 * Self-describing per-window inverse metadata persisted in Schema-4 manifests when
 * {@code DEDUP} is composed with {@code COMPRESS}, {@code CRYPT}, and/or {@code ERASURE_CODING}
 * (e.g., {@code PARANOID_MODE} v2, ADR 0135 / REQ-TRANSFORM-008).
 */
public record DedupTransformWindowDescriptor(
        int windowOrdinal,
        Fingerprint plaintextFingerprint,
        long logicalLength,
        String workflowCompatibilityKey,
        int artifactStartOrdinal,
        int artifactCount,
        Optional<FramedCompressionDescriptor> compressionDescriptor,
        Optional<EncryptionDescriptor> encryptionDescriptor) {

    public DedupTransformWindowDescriptor {
        if (windowOrdinal < 0) {
            throw new IllegalArgumentException("windowOrdinal must be >= 0: " + windowOrdinal);
        }
        Objects.requireNonNull(plaintextFingerprint, "plaintextFingerprint must not be null");
        if (logicalLength < 0) {
            throw new IllegalArgumentException("logicalLength must be >= 0: " + logicalLength);
        }
        if (workflowCompatibilityKey == null || workflowCompatibilityKey.isBlank()) {
            throw new IllegalArgumentException("workflowCompatibilityKey must not be blank");
        }
        if (artifactStartOrdinal < 0) {
            throw new IllegalArgumentException("artifactStartOrdinal must be >= 0: " + artifactStartOrdinal);
        }
        if (artifactCount <= 0) {
            throw new IllegalArgumentException("artifactCount must be > 0: " + artifactCount);
        }
        Objects.requireNonNull(compressionDescriptor, "compressionDescriptor must not be null");
        Objects.requireNonNull(encryptionDescriptor, "encryptionDescriptor must not be null");
    }
}
