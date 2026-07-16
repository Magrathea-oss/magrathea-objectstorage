package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/** Immutable query view of one consensus-fenced EC cleanup job and tombstone. */
public record EcCleanupJob(
        EcArtifactRetirement retirement,
        EcCleanupState state,
        long attemptNumber,
        long claimGeneration,
        EcCleanupClaim claim,
        String deletionToken,
        String reason,
        Instant createdAt,
        Instant updatedAt,
        List<EcCleanupEvent> events) {
    public EcCleanupJob {
        Objects.requireNonNull(retirement, "retirement");
        Objects.requireNonNull(state, "state");
        if (attemptNumber < 0 || claimGeneration < 0) {
            throw new IllegalArgumentException("cleanup generations must not be negative");
        }
        if ((state == EcCleanupState.CLAIMED) != (claim != null)) {
            throw new IllegalArgumentException("only CLAIMED cleanup jobs carry a claim");
        }
        deletionToken = deletionToken == null ? "" : deletionToken;
        if ((state == EcCleanupState.DELETION_AUTHORIZED
                || state == EcCleanupState.SUCCEEDED) != !deletionToken.isBlank()) {
            throw new IllegalArgumentException(
                    "authorized and successful cleanup jobs require one deletion token");
        }
        if (!deletionToken.isBlank()
                && !EcCleanupCommands.canonicalDeletionToken(
                        retirement.retirementId(), claimGeneration,
                        retirement.representationVersion()).equals(deletionToken)) {
            throw new IllegalArgumentException(
                    "cleanup deletion token representation is invalid");
        }
        if (claim != null && (claim.claimGeneration() != claimGeneration
                || !claim.owner().equals(retirement.retiredShard().location()))) {
            throw new IllegalArgumentException("cleanup claim fence is inconsistent");
        }
        reason = reason == null ? "" : reason;
        Objects.requireNonNull(createdAt, "createdAt");
        Objects.requireNonNull(updatedAt, "updatedAt");
        events = List.copyOf(events);
        long priorGeneration = -1;
        for (int index = 0; index < events.size(); index++) {
            EcCleanupEvent event = Objects.requireNonNull(events.get(index),
                    "cleanup event");
            if (event.sequence() != index + 1L
                    || event.claimGeneration() < priorGeneration
                    || event.claimGeneration() > claimGeneration) {
                throw new IllegalArgumentException(
                        "cleanup event sequence or generation is invalid");
            }
            priorGeneration = event.claimGeneration();
        }
    }

    public EcArtifactRetirementId jobId() { return retirement.retirementId(); }
    public NodeIdentity target() { return retirement.retiredShard().location(); }
}
