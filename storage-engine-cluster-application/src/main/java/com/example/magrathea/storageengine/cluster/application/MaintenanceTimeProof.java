package com.example.magrathea.storageengine.cluster.application;

import java.util.List;
import java.util.Objects;

/** Finite fixed-cluster attestation set for one exact maintenance command challenge. */
public record MaintenanceTimeProof(
        MaintenanceTimeChallenge challenge,
        List<MaintenanceTimeAttestation> attestations) {
    public static final int MAXIMUM_ATTESTATIONS = 3;

    public MaintenanceTimeProof {
        Objects.requireNonNull(challenge, "challenge");
        attestations = List.copyOf(Objects.requireNonNull(
                attestations, "attestations"));
        if (attestations.size() > MAXIMUM_ATTESTATIONS) {
            throw new IllegalArgumentException(
                    "maintenance time proof exceeds fixed A/B/C bound");
        }
    }

    /** Compatibility representation for pre-signed command and snapshot decoding only. */
    public static MaintenanceTimeProof unsigned(
            MaintenanceTimeChallenge challenge) {
        return new MaintenanceTimeProof(challenge, List.of());
    }

    public boolean signed() {
        return !attestations.isEmpty();
    }
}
