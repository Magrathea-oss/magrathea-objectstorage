package com.example.magrathea.storageengine.cluster.application;

import java.util.Objects;

/**
 * Admin-only consensus command committing the cluster multipart expiry policy
 * (ADR 0107).
 *
 * <p>Committed through the existing control log and persisted in state machine
 * state. Committing a policy activates the version-2 expiry path; until a
 * policy is committed that path stays disabled. The command carries the full
 * policy identity, including its SHA-256 digest, so voters agree on exactly
 * one policy per version without re-deriving the digest.</p>
 */
public record MultipartExpiryPolicyCommit(
        String commandId,
        NodeIdentity owner,
        String processSession,
        long leaderTerm,
        MultipartExpiryPolicy policy) {

    public MultipartExpiryPolicyCommit {
        commandId = requireText(commandId, "command ID");
        Objects.requireNonNull(owner, "owner");
        processSession = requireText(processSession, "process session");
        if (leaderTerm < 1) {
            throw new IllegalArgumentException("leader term must be positive");
        }
        Objects.requireNonNull(policy, "policy");
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
        return value;
    }
}
