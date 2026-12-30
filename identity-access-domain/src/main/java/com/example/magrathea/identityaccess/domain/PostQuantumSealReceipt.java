package com.example.magrathea.identityaccess.domain;

import java.time.Instant;
import java.util.Objects;

/**
 * Quantum-safe cryptographic seal receipt combining classical {@code Ed25519}, NIST FIPS 204
 * lattice {@code ML-DSA-65}/{@code ML-DSA-87}, and optional NIST FIPS 205 stateless hash-based
 * {@code SLH-DSA-SHA2-128s} root anchoring over Audit Log checkpoints, WORM retention records,
 * cluster attestations, and Apache Iceberg snapshots.
 */
public record PostQuantumSealReceipt(
        String sealDomain,
        String subjectId,
        String payloadSha384Hex,
        String hybridSignatureAlgorithm,
        String classicalEd25519SigB64,
        String pqcMlDsaSigB64,
        String slhDsaAnchorSigB64,
        int keyGeneration,
        Instant sealedAt) {

    public PostQuantumSealReceipt {
        if (sealDomain == null || sealDomain.isBlank()) {
            throw new IllegalArgumentException("sealDomain is required");
        }
        if (subjectId == null || subjectId.isBlank()) {
            throw new IllegalArgumentException("subjectId is required");
        }
        if (payloadSha384Hex == null || payloadSha384Hex.length() != 96) {
            throw new IllegalArgumentException("payloadSha384Hex must be 96 hex chars (SHA-384)");
        }
        if (hybridSignatureAlgorithm == null || hybridSignatureAlgorithm.isBlank()) {
            throw new IllegalArgumentException("hybridSignatureAlgorithm is required");
        }
        if (classicalEd25519SigB64 == null || classicalEd25519SigB64.isBlank()) {
            throw new IllegalArgumentException("classicalEd25519SigB64 is required");
        }
        if (pqcMlDsaSigB64 == null || pqcMlDsaSigB64.isBlank()) {
            throw new IllegalArgumentException("pqcMlDsaSigB64 is required");
        }
        if (keyGeneration < 1) {
            throw new IllegalArgumentException("keyGeneration must be >= 1");
        }
        Objects.requireNonNull(sealedAt, "sealedAt");
    }

    public boolean hasSlhDsaAnchor() {
        return slhDsaAnchorSigB64 != null && !slhDsaAnchorSigB64.isBlank();
    }
}
