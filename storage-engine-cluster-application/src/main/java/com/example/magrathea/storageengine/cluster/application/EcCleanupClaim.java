package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;
import java.util.Objects;

/** Time-bounded execution claim before irreversible deletion authorization. */
public record EcCleanupClaim(
        NodeIdentity owner,
        String processSession,
        long claimGeneration,
        Instant deadline) {
    public EcCleanupClaim {
        Objects.requireNonNull(owner, "owner");
        if (processSession == null || processSession.isBlank()) {
            throw new IllegalArgumentException("process session is required");
        }
        if (claimGeneration < 1) {
            throw new IllegalArgumentException("claim generation must be positive");
        }
        Objects.requireNonNull(deadline, "deadline");
    }
}
