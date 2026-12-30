package com.example.magrathea.identityaccess.domain;

import java.util.Objects;

/**
 * Hybrid Post-Quantum key-exchange transcript ({@code X25519MLKEM768} per IETF
 * {@code draft-ietf-tls-ecdhe-mlkem} &amp; NIST SP 800-227) combining classical {@code X25519}
 * ECDH with NIST FIPS 203 {@code ML-KEM-768} encapsulation via {@code HKDF-SHA384} for quantum-safe
 * WAN S3 replication and inter-node transport channels.
 */
public record HybridKemSessionAgreement(
        String algorithm,
        String initiatorX25519PublicB64,
        String mlKem768CiphertextB64,
        byte[] derivedSessionKey32,
        String transcriptSha384Hex) {

    public HybridKemSessionAgreement {
        Objects.requireNonNull(algorithm, "algorithm");
        Objects.requireNonNull(initiatorX25519PublicB64, "initiatorX25519PublicB64");
        Objects.requireNonNull(mlKem768CiphertextB64, "mlKem768CiphertextB64");
        if (derivedSessionKey32 == null || derivedSessionKey32.length != 32) {
            throw new IllegalArgumentException("derivedSessionKey32 must be 32 bytes");
        }
        Objects.requireNonNull(transcriptSha384Hex, "transcriptSha384Hex");
    }
}
