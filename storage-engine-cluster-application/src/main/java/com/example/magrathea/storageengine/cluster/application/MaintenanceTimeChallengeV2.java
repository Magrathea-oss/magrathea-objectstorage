package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;
import java.util.Arrays;
import java.util.Objects;

/**
 * Version-2 signed time challenge for consensus cluster multipart expiry
 * (ADR 0107).
 *
 * <p>Extends the frozen version-1 challenge fields with the upload identity,
 * the expected revision fence, and the committed policy identity, so one
 * signed proof can never be replayed against a different upload or a
 * different idle-age policy. The canonical signed payload is the
 * deterministic protobuf serialization produced by the cluster protocol codec;
 * this transport-neutral record exposes only the signed facts. The version-1
 * challenge bytes remain frozen for historical verification.</p>
 */
public record MaintenanceTimeChallengeV2(
        String commandId,
        String taskId,
        String uploadId,
        NodeIdentity owner,
        String processSession,
        long leaderTerm,
        long fencingToken,
        Instant cycleDue,
        Instant deadline,
        long expectedRevision,
        int policyVersion,
        byte[] policyDigest) {

    public static final int VERSION = 2;
    private static final int MAX_TEXT_LENGTH = 256;

    public MaintenanceTimeChallengeV2 {
        commandId = requireText(commandId, "command ID");
        taskId = requireText(taskId, "task ID");
        uploadId = requireText(uploadId, "upload ID");
        Objects.requireNonNull(owner, "owner");
        processSession = requireText(processSession, "process session");
        if (leaderTerm < 1) {
            throw new IllegalArgumentException("leader term must be positive");
        }
        if (fencingToken != 0) {
            throw new IllegalArgumentException(
                    "multipart expiry v2 challenge cannot cite a fencing token");
        }
        Objects.requireNonNull(cycleDue, "cycleDue");
        Objects.requireNonNull(deadline, "deadline");
        if (!deadline.isAfter(cycleDue)) {
            throw new IllegalArgumentException(
                    "maintenance deadline must follow the due identity");
        }
        if (expectedRevision < 1) {
            throw new IllegalArgumentException(
                    "expected revision fence must be positive");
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
    }

    // Explicit value semantics: this JDK build generates record equals that
    // compares array components by reference, so the JLS-mandated deep
    // equality of the digest is implemented here.
    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof MaintenanceTimeChallengeV2 that)) {
            return false;
        }
        return leaderTerm == that.leaderTerm
                && fencingToken == that.fencingToken
                && expectedRevision == that.expectedRevision
                && policyVersion == that.policyVersion
                && commandId.equals(that.commandId)
                && taskId.equals(that.taskId)
                && uploadId.equals(that.uploadId)
                && owner.equals(that.owner)
                && processSession.equals(that.processSession)
                && cycleDue.equals(that.cycleDue)
                && deadline.equals(that.deadline)
                && Arrays.equals(policyDigest, that.policyDigest);
    }

    @Override
    public int hashCode() {
        return Objects.hash(commandId, taskId, uploadId, owner, processSession,
                leaderTerm, fencingToken, cycleDue, deadline, expectedRevision,
                policyVersion, Arrays.hashCode(policyDigest));
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank() || value.length() > MAX_TEXT_LENGTH) {
            throw new IllegalArgumentException(
                    name + " is required and must not exceed "
                            + MAX_TEXT_LENGTH + " characters");
        }
        return value;
    }
}
