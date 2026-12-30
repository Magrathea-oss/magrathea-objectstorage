package com.example.magrathea.storageengine.domain.valueobject;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Optional;

public record StoragePolicy(
        StorageClassId id,
        Optional<DedupConfig> dedup,
        Optional<CompressionConfig> compression,
        Optional<EncryptionPolicy> encryption,
        Optional<ErasureCodingConfig> erasureCoding,
        ReplicationConfig replication,
        DurabilityProfile durabilityProfile) {

    public StoragePolicy(
            StorageClassId id,
            Optional<DedupConfig> dedup,
            Optional<CompressionConfig> compression,
            Optional<EncryptionPolicy> encryption,
            Optional<ErasureCodingConfig> erasureCoding,
            ReplicationConfig replication) {
        this(id, dedup, compression, encryption, erasureCoding, replication, DurabilityProfile.ASYNC_VERIFIED);
    }

    public StoragePolicy {
        java.util.Objects.requireNonNull(id, "id must not be null");
        java.util.Objects.requireNonNull(dedup, "dedup must not be null");
        java.util.Objects.requireNonNull(compression, "compression must not be null");
        java.util.Objects.requireNonNull(encryption, "encryption must not be null");
        java.util.Objects.requireNonNull(erasureCoding, "erasureCoding must not be null");
        java.util.Objects.requireNonNull(replication, "replication must not be null");
        durabilityProfile = durabilityProfile == null ? DurabilityProfile.ASYNC_VERIFIED : durabilityProfile;
        // Combination invariant: EC already provides redundancy through parity blocks.
        // Using both EC and replication factor > 1 simultaneously is an invalid combination
        // because it stacks two independent redundancy mechanisms without deterministic
        // placement semantics. Use either EC or replication > 1, not both.
        if (erasureCoding.isPresent() && replication.factor() > 1) {
            throw new IllegalArgumentException(
                    "Invalid policy combination: erasure coding and replication factor > 1 ("
                    + replication.factor() + ") cannot both be active. "
                    + "Use either erasure coding OR replication factor > 1, not both.");
        }
        // PARANOID_MODE invariant: PARANOID_MODE admits strictly Post-Quantum cryptography
        // (NIST FIPS 203 ML-KEM + FIPS 204 ML-DSA wrapping AES-256-GCM) and fails closed on
        // any classical or missing encryption configuration.
        if ("PARANOID_MODE".equalsIgnoreCase(id.value())) {
            if (encryption.isEmpty() || !encryption.get().algorithm().isPostQuantum()) {
                String found = encryption.map(e -> e.algorithm().name()).orElse("NONE");
                throw new IllegalArgumentException(
                        "Invalid PARANOID_MODE policy: PARANOID_MODE admits only post-quantum "
                        + "encryption algorithms (ML_KEM_768_AES_256_GCM, ML_KEM_1024_AES_256_GCM); "
                        + "rejected non-post-quantum mode '" + found + "'.");
            }
            if (encryption.get().defaultKeyReference().isEmpty()) {
                throw new IllegalArgumentException(
                        "Invalid PARANOID_MODE policy: post-quantum encryption requires a "
                        + "non-secret keyReference.");
            }
        }
    }

    /**
     * Creates a minimal policy with no dedup, no compression, no encryption,
     * no erasure coding, replication factor 1, and default {@link DurabilityProfile#ASYNC_VERIFIED}.
     * Useful for tests and simple single-node topologies.
     */
    public static StoragePolicy minimal(StorageClassId id) {
        return new StoragePolicy(
                id,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                ReplicationConfig.of(1),
                DurabilityProfile.ASYNC_VERIFIED);
    }

    public static StoragePolicy of(
            StorageClassId id,
            Optional<DedupConfig> dedup,
            Optional<CompressionConfig> compression,
            Optional<EncryptionPolicy> encryption,
            Optional<ErasureCodingConfig> erasureCoding,
            ReplicationConfig replication) {
        return new StoragePolicy(
                id, dedup, compression, encryption, erasureCoding, replication,
                DurabilityProfile.ASYNC_VERIFIED);
    }

    public static StoragePolicy of(
            StorageClassId id,
            Optional<DedupConfig> dedup,
            Optional<CompressionConfig> compression,
            Optional<EncryptionPolicy> encryption,
            Optional<ErasureCodingConfig> erasureCoding,
            ReplicationConfig replication,
            DurabilityProfile durabilityProfile) {
        return new StoragePolicy(
                id, dedup, compression, encryption, erasureCoding, replication, durabilityProfile);
    }

    /**
     * Canonical, storage-class-independent descriptor of every active stage and parameter of this
     * modular saving pipeline ({@code DEDUP -> COMPRESS -> CRYPT -> REDUNDANCY + DURABILITY}).
     */
    public String canonicalParameterDescriptor() {
        String dedupSpec = dedup
                .map(d -> d.scope().name() + ":" + d.algorithm().name() + ":" + d.chunkSize() + ":" + d.alignment().name())
                .orElse("NONE");
        String compressSpec = compression
                .map(c -> c.algorithm().name() + ":" + c.level())
                .orElse("NONE");
        String cryptSpec = encryption
                .map(e -> e.algorithm().name() + ":" + e.defaultKeyReference().map(KeyReference::keyId).orElse("-"))
                .orElse("NONE");
        String redundancySpec = erasureCoding
                .map(ec -> "EC:" + ec.dataBlocks() + "+" + ec.parityBlocks())
                .orElseGet(() -> "REPL:" + replication.factor());
        return "magrathea-pipeline-v1"
                + "|dedup=" + dedupSpec
                + "|compress=" + compressSpec
                + "|crypt=" + cryptSpec
                + "|redundancy=" + redundancySpec
                + "|durability=" + durabilityProfile.name();
    }

    /**
     * Deterministic {@code sha256:<64-hex>} fingerprint of all pipeline stage parameters.
     *
     * <p>Two distinct Storage Classes that share identical stage parameters yield the exact same
     * {@code parameterHash} and are interchangeable without re-transcoding payload artifacts.</p>
     */
    public String parameterHash() {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(canonicalParameterDescriptor().getBytes(StandardCharsets.UTF_8));
            return "sha256:" + HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 MessageDigest unavailable", e);
        }
    }

    /**
     * Returns {@code true} when {@code other} defines the exact same physical pipeline parameters
     * (even if bound to a different {@link StorageClassId}), making the two Storage Classes
     * interchangeable.
     */
    public boolean isParameterInterchangeableWith(StoragePolicy other) {
        if (other == null) {
            return false;
        }
        return this.parameterHash().equals(other.parameterHash());
    }
}
