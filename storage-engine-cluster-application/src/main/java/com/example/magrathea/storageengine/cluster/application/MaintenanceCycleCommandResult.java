package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;
import java.util.Objects;

/** Deterministic committed lease-command result retained for exact replay. */
public record MaintenanceCycleCommandResult(
        String commandId,
        String taskId,
        boolean accepted,
        Code code,
        MaintenanceCycleLease lease,
        Instant occurredAt,
        String reason) {

    public enum Code {
        APPLIED,
        NO_CHANGE,
        HELD_BY_CURRENT_TERM,
        EXPIRED_RECOVERY_REQUIRED,
        STALE_TERM,
        STALE_FENCE,
        INVALID_DEADLINE,
        UNTRUSTED_TIME,
        NOT_FOUND
    }

    public MaintenanceCycleCommandResult {
        commandId = requireText(commandId, "command ID");
        taskId = requireText(taskId, "task ID");
        Objects.requireNonNull(code, "code");
        Objects.requireNonNull(occurredAt, "occurredAt");
        reason = reason == null ? "" : reason;
        if (accepted && lease == null) {
            throw new IllegalArgumentException(
                    "accepted maintenance lease result requires a lease");
        }
        if (lease != null && !taskId.equals(lease.taskId())) {
            throw new IllegalArgumentException(
                    "maintenance lease result task differs from lease");
        }
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
        return value;
    }
}
