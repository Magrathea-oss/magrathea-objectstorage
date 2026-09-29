package com.example.magrathea.storageengine.cluster.application;

import java.util.Objects;

/**
 * Sanitized exact result of committing the consensus multipart expiry policy
 * (ADR 0107). Carries only the committed policy identity and the decision;
 * no private material occurs.
 */
public record MultipartExpiryPolicyCommitResult(
        String commandId,
        boolean applied,
        int policyVersion,
        long idleAgeSeconds,
        String reason) {

    public MultipartExpiryPolicyCommitResult {
        Objects.requireNonNull(commandId, "commandId");
        Objects.requireNonNull(reason, "reason");
        if (policyVersion < MultipartExpiryPolicy.FIRST_POLICY_VERSION) {
            throw new IllegalArgumentException(
                    "multipart expiry policy version must start at "
                            + MultipartExpiryPolicy.FIRST_POLICY_VERSION);
        }
        if (idleAgeSeconds < 1) {
            throw new IllegalArgumentException(
                    "multipart expiry idle age must be positive");
        }
    }
}
