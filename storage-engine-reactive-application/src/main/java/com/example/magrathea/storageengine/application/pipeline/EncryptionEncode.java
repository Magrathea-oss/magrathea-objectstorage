package com.example.magrathea.storageengine.application.pipeline;

import com.example.magrathea.storageengine.domain.valueobject.ContentHash;

/**
 * Decoded-side CRYPT (authenticated-encryption) evidence computed by the physical CRYPT step.
 *
 * <p>The store completes this with the encoded side (encoded length and encoded checksum
 * confirmed from the bytes it writes) to build the complete
 * {@link com.example.magrathea.storageengine.application.port.EncryptionDescriptor} recorded
 * in the committed manifest. Only the non-secret key identity/generation and algorithm/envelope
 * facts are carried; no key material is ever exposed.</p>
 */
public record EncryptionEncode(
        String keyId,
        int generation,
        String algorithm,
        int envelopeVersion,
        int tagSize,
        String framing,
        String binding,
        long frameDecodedLimit,
        long decodedLength,
        ContentHash decodedChecksum,
        int frameCount) {

    public EncryptionEncode {
        java.util.Objects.requireNonNull(keyId, "keyId must not be null");
        if (generation < 1) {
            throw new IllegalArgumentException("generation must be >= 1: " + generation);
        }
        java.util.Objects.requireNonNull(algorithm, "algorithm must not be null");
        if (envelopeVersion < 1) {
            throw new IllegalArgumentException(
                    "envelopeVersion must be >= 1: " + envelopeVersion);
        }
        if (tagSize != 128) {
            throw new IllegalArgumentException(
                    "tagSize must be 128 bits for the pinned AES-256-GCM tag: " + tagSize);
        }
        java.util.Objects.requireNonNull(framing, "framing must not be null");
        java.util.Objects.requireNonNull(binding, "binding must not be null");
        if (binding.isBlank()) {
            throw new IllegalArgumentException("binding must not be blank");
        }
        if (frameDecodedLimit <= 0) {
            throw new IllegalArgumentException(
                    "frameDecodedLimit must be positive: " + frameDecodedLimit);
        }
        if (decodedLength < 0) {
            throw new IllegalArgumentException(
                    "decodedLength must be >= 0: " + decodedLength);
        }
        if (frameCount < 1) {
            throw new IllegalArgumentException("frameCount must be >= 1: " + frameCount);
        }
        java.util.Objects.requireNonNull(decodedChecksum, "decodedChecksum must not be null");
    }
}
