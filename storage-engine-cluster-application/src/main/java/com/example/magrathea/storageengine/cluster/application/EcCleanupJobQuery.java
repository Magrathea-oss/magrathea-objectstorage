package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;
import java.util.Objects;
import java.util.Set;

/** Bounded committed cleanup-job query used by target-local schedulers. */
public record EcCleanupJobQuery(
        NodeIdentity target,
        Set<EcCleanupState> states,
        Instant eligibleAt,
        int limit,
        int representationVersion) {
    public EcCleanupJobQuery {
        Objects.requireNonNull(target, "target");
        states = Set.copyOf(states == null ? Set.of() : states);
        Objects.requireNonNull(eligibleAt, "eligibleAt");
        if (limit < 1 || limit > 16) {
            throw new IllegalArgumentException("cleanup query limit must be between 1 and 16");
        }
        if (representationVersion != EcArtifactRetirement.FIXED_REPRESENTATION_VERSION
                && representationVersion
                != EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION) {
            throw new IllegalArgumentException(
                    "unsupported cleanup query representation version "
                            + representationVersion);
        }
        if (representationVersion
                == EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION
                && !Set.of(EcCleanupState.READY, EcCleanupState.CLAIMED,
                        EcCleanupState.DELETION_AUTHORIZED).containsAll(states)) {
            throw new IllegalArgumentException(
                    "version-2 cleanup query contains an ineligible state");
        }
    }

    /** Historical fixed cleanup query. */
    public EcCleanupJobQuery(NodeIdentity target, Set<EcCleanupState> states,
                             Instant eligibleAt, int limit) {
        this(target, states, eligibleAt, limit,
                EcArtifactRetirement.FIXED_REPRESENTATION_VERSION);
    }

    public static EcCleanupJobQuery parameterized(
            NodeIdentity target, Set<EcCleanupState> states,
            Instant eligibleAt, int limit) {
        return new EcCleanupJobQuery(target, states, eligibleAt, limit,
                EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION);
    }
}
