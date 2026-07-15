package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;
import java.util.Objects;
import java.util.Set;

/** Bounded committed cleanup-job query used by target-local schedulers. */
public record EcCleanupJobQuery(
        NodeIdentity target,
        Set<EcCleanupState> states,
        Instant eligibleAt,
        int limit) {
    public EcCleanupJobQuery {
        Objects.requireNonNull(target, "target");
        states = Set.copyOf(states == null ? Set.of() : states);
        Objects.requireNonNull(eligibleAt, "eligibleAt");
        if (limit < 1 || limit > 16) {
            throw new IllegalArgumentException("cleanup query limit must be between 1 and 16");
        }
    }
}
