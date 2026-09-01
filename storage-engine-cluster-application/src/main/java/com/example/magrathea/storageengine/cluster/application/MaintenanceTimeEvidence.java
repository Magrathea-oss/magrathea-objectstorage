package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/** Persisted payload-free summary of the time authority accepted for a maintenance lease. */
public record MaintenanceTimeEvidence(
        Mode mode,
        Instant authoritativeAt,
        List<NodeIdentity> signers,
        int presentedAttestations,
        long selectedSkewMillis) {

    public enum Mode {
        SIGNED_FIXED_VOTER_QUORUM,
        CALLER_LOCAL_LEGACY
    }

    public MaintenanceTimeEvidence {
        Objects.requireNonNull(mode, "mode");
        Objects.requireNonNull(authoritativeAt, "authoritativeAt");
        signers = List.copyOf(Objects.requireNonNull(signers, "signers"));
        if (!signers.equals(signers.stream().distinct().sorted().toList())) {
            throw new IllegalArgumentException(
                    "maintenance time signers must be distinct canonical voter identities");
        }
        if (presentedAttestations < signers.size()
                || presentedAttestations > MaintenanceTimeProof.MAXIMUM_ATTESTATIONS) {
            throw new IllegalArgumentException(
                    "presented maintenance time attestations are outside fixed bounds");
        }
        if (selectedSkewMillis < 0) {
            throw new IllegalArgumentException(
                    "selected maintenance time skew cannot be negative");
        }
        if (mode == Mode.SIGNED_FIXED_VOTER_QUORUM && signers.size() < 2) {
            throw new IllegalArgumentException(
                    "signed fixed-voter time requires a majority");
        }
        if (mode == Mode.CALLER_LOCAL_LEGACY
                && (!signers.isEmpty() || presentedAttestations != 0
                        || selectedSkewMillis != 0)) {
            throw new IllegalArgumentException(
                    "legacy caller-local time cannot claim signed evidence");
        }
    }

    public static MaintenanceTimeEvidence callerLocal(Instant occurredAt) {
        return new MaintenanceTimeEvidence(
                Mode.CALLER_LOCAL_LEGACY, occurredAt, List.of(), 0, 0);
    }
}
