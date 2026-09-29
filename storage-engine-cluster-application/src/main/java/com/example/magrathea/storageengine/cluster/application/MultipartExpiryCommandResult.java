package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;
import java.util.Objects;

/** Deterministic committed multipart-expiry command result retained for exact replay. */
public record MultipartExpiryCommandResult(
        String commandId,
        String uploadId,
        boolean accepted,
        Code code,
        long revision,
        long fencingToken,
        MaintenanceTimeEvidence timeEvidence,
        Instant occurredAt,
        String reason) {

    public enum Code {
        APPLIED,
        NO_CHANGE,
        FENCED,
        STALE_GENERATION,
        STALE_TERM,
        INVALID_DEADLINE,
        NOT_EXPIRED,
        UNTRUSTED_TIME,
        NOT_FOUND,
        /** ADR 0107: no consensus-committed idle-age policy, V2 path disabled. */
        POLICY_ABSENT,
        /** ADR 0107: committed policy version or digest differs from the claim. */
        POLICY_MISMATCH,
        /** ADR 0107: recomputed committed activity is not strictly older than the cutoff. */
        NOT_IDLE,
        /** ADR 0107: upload is already completed; final object authority is unchanged. */
        COMPLETED,
        /** ADR 0107: live version-1 expiry command presented after activation. */
        UNSUPPORTED_VERSION
    }

    public MultipartExpiryCommandResult {
        commandId = requireText(commandId, "command ID");
        uploadId = requireText(uploadId, "upload ID");
        Objects.requireNonNull(code, "code");
        Objects.requireNonNull(occurredAt, "occurredAt");
        reason = reason == null ? "" : reason;
        if (fencingToken < 0) {
            throw new IllegalArgumentException("fencing token cannot be negative");
        }
        if (revision < 0) {
            throw new IllegalArgumentException("revision cannot be negative");
        }
        if (accepted && timeEvidence == null) {
            throw new IllegalArgumentException(
                    "accepted multipart expiry result requires time evidence");
        }
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
        return value;
    }
}
