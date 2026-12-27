package com.example.magrathea.storageengine.application.port;

import com.example.magrathea.storageengine.domain.valueobject.Fingerprint;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactReferenceDescriptor;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Reusable transformed artifact set recorded in {@link ContentAddressIndex} for one deduplicated
 * logical window under an exact workflow compatibility key (ADR 0135 / REQ-TRANSFORM-008).
 */
public record DedupTransformedWindowRecipe(
        String workflowCompatibilityKey,
        Fingerprint plaintextFingerprint,
        long logicalLength,
        List<StorageArtifactReferenceDescriptor> artifacts,
        Optional<FramedCompressionDescriptor> compressionDescriptor,
        Optional<EncryptionDescriptor> encryptionDescriptor) {

    public DedupTransformedWindowRecipe {
        if (workflowCompatibilityKey == null || workflowCompatibilityKey.isBlank()) {
            throw new IllegalArgumentException("workflowCompatibilityKey must not be blank");
        }
        Objects.requireNonNull(plaintextFingerprint, "plaintextFingerprint must not be null");
        if (logicalLength < 0) {
            throw new IllegalArgumentException("logicalLength must be >= 0: " + logicalLength);
        }
        artifacts = List.copyOf(Objects.requireNonNull(artifacts, "artifacts must not be null"));
        if (artifacts.isEmpty()) {
            throw new IllegalArgumentException("artifacts must not be empty");
        }
        Objects.requireNonNull(compressionDescriptor, "compressionDescriptor must not be null");
        Objects.requireNonNull(encryptionDescriptor, "encryptionDescriptor must not be null");
    }
}
