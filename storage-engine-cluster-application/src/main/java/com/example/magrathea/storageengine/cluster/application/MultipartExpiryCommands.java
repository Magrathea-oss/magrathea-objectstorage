package com.example.magrathea.storageengine.cluster.application;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * Deterministic command data for consensus-owned cluster multipart expiry.
 *
 * <p>An {@code Expire} claim binds one exact multipart upload, the signed fixed-voter
 * time majority that admits its deadline, and the upload's latest committed activity
 * observed by the proposing leader. The expected revision is the CAS fence: a foreground
 * UploadPart/Complete/Abort that bumps the committed revision makes a stale claim fail
 * closed, so cleanup never waits on foreground multipart mutation. No part payload bytes
 * or private material ever occur in this command.</p>
 */
public final class MultipartExpiryCommands {
    public static final Duration MAXIMUM_EXPIRY_CLAIM_DURATION = Duration.ofMinutes(5);

    private MultipartExpiryCommands() { }

    public sealed interface Command permits Expire {
        String commandId();
        String uploadId();
        String taskId();
        Instant occurredAt();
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
