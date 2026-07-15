package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;
import java.util.Objects;

/** Ordered payload-free audit event for one cleanup transition. */
public record EcCleanupEvent(
        long sequence,
        String commandId,
        String action,
        EcCleanupState from,
        EcCleanupState to,
        long claimGeneration,
        Instant occurredAt,
        String reason) {
    public EcCleanupEvent {
        if (sequence < 1) throw new IllegalArgumentException("event sequence must be positive");
        if (commandId == null || commandId.isBlank()) throw new IllegalArgumentException("command ID is required");
        if (action == null || action.isBlank()) throw new IllegalArgumentException("action is required");
        Objects.requireNonNull(to, "to");
        if (claimGeneration < 0) throw new IllegalArgumentException("claim generation must not be negative");
        Objects.requireNonNull(occurredAt, "occurredAt");
        reason = reason == null ? "" : reason;
    }
}
