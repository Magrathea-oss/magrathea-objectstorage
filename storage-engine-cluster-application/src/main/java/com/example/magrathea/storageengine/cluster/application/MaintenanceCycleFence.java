package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;
import java.util.Objects;

/** Immutable consensus fence carried by one cluster-discovery side effect. */
public record MaintenanceCycleFence(
        String taskId,
        Instant cycleDue,
        NodeIdentity owner,
        String processSession,
        long leaderTerm,
        long fencingToken) {

    public MaintenanceCycleFence {
        taskId = requireText(taskId, "task ID");
        Objects.requireNonNull(cycleDue, "cycleDue");
        Objects.requireNonNull(owner, "owner");
        processSession = requireText(processSession, "process session");
        if (leaderTerm < 1) {
            throw new IllegalArgumentException("leader term must be positive");
        }
        if (fencingToken < 1) {
            throw new IllegalArgumentException("fencing token must be positive");
        }
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
        return value;
    }
}
