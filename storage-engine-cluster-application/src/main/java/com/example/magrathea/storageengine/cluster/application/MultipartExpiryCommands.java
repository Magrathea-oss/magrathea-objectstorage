package com.example.magrathea.storageengine.cluster.application;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Objects;

/**
 * Deterministic command data for consensus-owned cluster multipart expiry.
 *
 * <p>An {@code Expire} claim binds one exact multipart upload, the signed fixed-voter
 * time majority that admits its deadline, and the upload's latest committed activity
 * observed by the proposing leader. The expected revision is the CAS fence: a foreground
 * UploadPart/Complete/Abort that bumps the committed revision makes a stale claim fail
 * closed, so cleanup never waits on foreground multipart mutation. No part data bytes
 * or private material ever occur in this command.</p>
 */
public final class MultipartExpiryCommands {
    public static final Duration MAXIMUM_EXPIRY_CLAIM_DURATION = Duration.ofMinutes(5);

    private MultipartExpiryCommands() { }

    public sealed interface Command permits Expire, ExpireV2 {
        String commandId();
        String uploadId();
        String taskId();
        Instant occurredAt();
        NodeIdentity owner();
        String processSession();
        long leaderTerm();
    }

    public record Expire(
            String commandId,
            String uploadId,
            String taskId,
            NodeIdentity owner,
            String processSession,
            long leaderTerm,
            Instant due,
            Instant deadline,
            long fencingToken,
            long expectedRevision,
            Instant latestActivity,
            MaintenanceTimeProof timeProof) implements Command {

        public Expire {
            requireHeader(commandId, uploadId, taskId, due);
            Objects.requireNonNull(owner, "owner");
            requireText(processSession, "process session");
            if (leaderTerm < 1) {
                throw new IllegalArgumentException(
                        "multipart expiry leader term must be positive");
            }
            if (fencingToken != 0) {
                throw new IllegalArgumentException(
                        "initial multipart expiry claim cannot cite a fencing token");
            }
            if (expectedRevision < 1) {
                throw new IllegalArgumentException(
                        "multipart expiry expected revision must be positive");
            }
            Objects.requireNonNull(latestActivity, "latestActivity");
            Objects.requireNonNull(deadline, "deadline");
            if (!deadline.isAfter(due)) {
                throw new IllegalArgumentException(
                        "multipart expiry deadline must follow its due identity");
            }
            if (deadline.isAfter(due.plus(MAXIMUM_EXPIRY_CLAIM_DURATION))) {
                throw new IllegalArgumentException(
                        "multipart expiry claim deadline exceeds finite bound");
            }
            Objects.requireNonNull(timeProof, "timeProof");
            MaintenanceTimeChallenge expected = new MaintenanceTimeChallenge(
                    MaintenanceTimeChallenge.Action.EXPIRE,
                    commandId, taskId, due, owner, processSession,
                    leaderTerm, fencingToken, deadline);
            if (!timeProof.challenge().equals(expected)) {
                throw new IllegalArgumentException(
                        "multipart expiry time proof differs from command facts");
            }
        }

        public MaintenanceTimeChallenge timeChallenge() {
            return new MaintenanceTimeChallenge(
                    MaintenanceTimeChallenge.Action.EXPIRE,
                    commandId, taskId, due, owner, processSession,
                    leaderTerm, fencingToken, deadline);
        }

        @Override
        public Instant occurredAt() {
            return due;
        }
    }

    /**
     * Version-2 expiry claim (ADR 0107). The proposer no longer supplies
     * activity: the state machine recomputes the latest committed activity at
     * apply time and applies the strict idle-age cutoff under the committed
     * policy identity. The frozen V1 {@link Expire} record and its encoding
     * remain defined solely for historical replay; a live V1 claim presented
     * after coordinated activation is rejected without mutation.
     */
    public record ExpireV2(
            String commandId,
            String uploadId,
            String taskId,
            NodeIdentity owner,
            String processSession,
            long leaderTerm,
            Instant due,
            Instant deadline,
            long fencingToken,
            long expectedRevision,
            int policyVersion,
            byte[] policyDigest,
            MaintenanceTimeProofV2 timeProof) implements Command {

        public ExpireV2 {
            requireHeader(commandId, uploadId, taskId, due);
            Objects.requireNonNull(owner, "owner");
            requireText(processSession, "process session");
            if (leaderTerm < 1) {
                throw new IllegalArgumentException(
                        "multipart expiry v2 leader term must be positive");
            }
            if (fencingToken != 0) {
                throw new IllegalArgumentException(
                        "multipart expiry v2 claim cannot cite a fencing token");
            }
            if (expectedRevision < 1) {
                throw new IllegalArgumentException(
                        "multipart expiry v2 expected revision must be positive");
            }
            Objects.requireNonNull(deadline, "deadline");
            if (!deadline.isAfter(due)) {
                throw new IllegalArgumentException(
                        "multipart expiry v2 deadline must follow its due identity");
            }
            if (deadline.isAfter(due.plus(MAXIMUM_EXPIRY_CLAIM_DURATION))) {
                throw new IllegalArgumentException(
                        "multipart expiry v2 claim deadline exceeds finite bound");
            }
            if (policyVersion < MultipartExpiryPolicy.FIRST_POLICY_VERSION) {
                throw new IllegalArgumentException(
                        "policy version must start at "
                                + MultipartExpiryPolicy.FIRST_POLICY_VERSION);
            }
            Objects.requireNonNull(policyDigest, "policyDigest");
            if (policyDigest.length != MultipartExpiryPolicy.DIGEST_LENGTH) {
                throw new IllegalArgumentException(
                        "policy digest must be a SHA-256 of "
                                + MultipartExpiryPolicy.DIGEST_LENGTH + " bytes");
            }
            policyDigest = Arrays.copyOf(policyDigest, MultipartExpiryPolicy.DIGEST_LENGTH);
            Objects.requireNonNull(timeProof, "timeProof");
            // Built from the constructor parameters, not from the instance
            // method: the compact constructor body runs before the record
            // fields are initialized.
            MaintenanceTimeChallengeV2 expected = new MaintenanceTimeChallengeV2(
                    commandId, taskId, uploadId, owner, processSession,
                    leaderTerm, fencingToken, due, deadline,
                    expectedRevision, policyVersion, policyDigest);
            if (!timeProof.challenge().equals(expected)) {
                throw new IllegalArgumentException(
                        "multipart expiry v2 time proof differs from command facts");
            }
        }

        public MaintenanceTimeChallengeV2 timeChallenge() {
            return new MaintenanceTimeChallengeV2(
                    commandId, taskId, uploadId, owner, processSession,
                    leaderTerm, fencingToken, due, deadline,
                    expectedRevision, policyVersion, policyDigest);
        }

        @Override
        public Instant occurredAt() {
            return due;
        }
    }

    private static void requireHeader(
            String commandId, String uploadId, String taskId, Instant occurredAt) {
        requireText(commandId, "command ID");
        requireText(uploadId, "upload ID");
        requireText(taskId, "task ID");
        Objects.requireNonNull(occurredAt, "occurredAt");
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
    }
}
