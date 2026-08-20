package com.example.magrathea.storageengine.application.port;

import com.example.magrathea.storageengine.domain.valueobject.ContentHash;

/**
 * Application-layer value object recording one physical CRYPT (authenticated-encryption)
 * boundary result for the committed manifest (ADR 0095 §5, ADR 0060 security properties).
 *
 * <p>Carried from the CRYPT step to the storage trace so the orchestrator can record the
 * non-secret CRYPT boundary evidence in the committed manifest. The manifest records only
 * the non-secret key identity and generation, the algorithm, envelope version, tag size, and
 * framing; key material never enters the descriptor, the manifest, logs, metrics, test
 * packets, or filenames. Reads invert the CRYPT boundary from this committed record — never
 * from the current policy catalog — and decrypt with the named key generation only while the
 * key provider retains it as decrypt-capable.</p>
 *
 * <p>The {@code algorithm} is a wire-level label carried as a String here (e.g.
 * {@code "AES_GCM"}) rather than a pure-domain enum, following the {@code PolicyIdentity}
 * precedent: the manifest descriptor is an application-port DTO, not a pure-domain value
 * object.</p>
 */
public record EncryptionDescriptor(
        String keyId,
        int generation,
        String algorithm,
        int envelopeVersion,
        int tagSize,
        String framing,
        String binding,
        long frameDecodedLimit,
        long decodedLength,
        long encodedLength,
        ContentHash decodedChecksum,
        ContentHash encodedChecksum,
        int frameCount) {

    public EncryptionDescriptor {
        java.util.Objects.requireNonNull(keyId, "keyId must not be null");
        if (keyId.isBlank()) {
            throw new IllegalArgumentException("keyId must not be blank");
        }
        if (generation < 1) {
            throw new IllegalArgumentException("generation must be >= 1: " + generation);
        }
        java.util.Objects.requireNonNull(algorithm, "algorithm must not be null");
        if (algorithm.isBlank()) {
            throw new IllegalArgumentException("algorithm must not be blank");
        }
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
        if (encodedLength < 0) {
            throw new IllegalArgumentException(
                    "encodedLength must be >= 0: " + encodedLength);
        }
        if (frameCount < 1) {
            throw new IllegalArgumentException("frameCount must be >= 1: " + frameCount);
        }
        java.util.Objects.requireNonNull(decodedChecksum, "decodedChecksum must not be null");
        java.util.Objects.requireNonNull(encodedChecksum, "encodedChecksum must not be null");
    }
}
