package com.example.magrathea.storageengine.cluster.application;

import java.util.List;
import java.util.Objects;

/**
 * Finite fixed-cluster attestation set for one exact version-2 multipart
 * expiry challenge (ADR 0107). Reuses the frozen version-1 attestation shape:
 * one signature per fixed voter over the deterministic version-2 challenge
 * payload.
 */
public record MaintenanceTimeProofV2(
        MaintenanceTimeChallengeV2 challenge,
        List<MaintenanceTimeAttestation> attestations) {

    public static final int MAXIMUM_ATTESTATIONS = 3;

    public MaintenanceTimeProofV2 {
        Objects.requireNonNull(challenge, "challenge");
        attestations = List.copyOf(Objects.requireNonNull(
                attestations, "attestations"));
        if (attestations.size() > MAXIMUM_ATTESTATIONS) {
            throw new IllegalArgumentException(
                    "maintenance v2 time proof exceeds fixed A/B/C bound");
        }
    }

    /** Compatibility representation for pre-signed command decoding only. */
    public static MaintenanceTimeProofV2 unsigned(
            MaintenanceTimeChallengeV2 challenge) {
        return new MaintenanceTimeProofV2(challenge, List.of());
    }

    public boolean signed() {
        return !attestations.isEmpty();
    }
}
