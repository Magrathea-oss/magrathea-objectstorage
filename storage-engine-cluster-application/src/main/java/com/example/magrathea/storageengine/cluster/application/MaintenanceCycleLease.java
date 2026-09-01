package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;
import java.util.Objects;

/** Current consensus-owned authority for one cluster maintenance task. */
public record MaintenanceCycleLease(
        String taskId,
        Instant cycleDue,
        NodeIdentity owner,
        String processSession,
        long leaderTerm,
        long fencingToken,
        Instant acquiredAt,
        Instant deadline,
        State state,
        AcquisitionOutcome acquisitionOutcome,
        Instant updatedAt,
        Instant completedAt,
        MaintenanceTimeEvidence timeEvidence) {

    public enum State { ACTIVE, COMPLETED }

    public enum AcquisitionOutcome {
        INITIAL,
        NEXT_CYCLE,
        REPLACED_HIGHER_TERM,
        RECLAIMED_EXPIRED
    }

    public MaintenanceCycleLease(
            String taskId,
            Instant cycleDue,
            NodeIdentity owner,
            String processSession,
            long leaderTerm,
            long fencingToken,
            Instant acquiredAt,
            Instant deadline,
            State state,
            AcquisitionOutcome acquisitionOutcome,
            Instant updatedAt,
            Instant completedAt) {
        this(taskId, cycleDue, owner, processSession, leaderTerm, fencingToken,
                acquiredAt, deadline, state, acquisitionOutcome, updatedAt,
                completedAt, MaintenanceTimeEvidence.callerLocal(acquiredAt));
    }

    public MaintenanceCycleLease {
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
        Objects.requireNonNull(acquiredAt, "acquiredAt");
        Objects.requireNonNull(deadline, "deadline");
        if (!deadline.isAfter(acquiredAt)) {
            throw new IllegalArgumentException("lease deadline must follow acquisition");
        }
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(acquisitionOutcome, "acquisitionOutcome");
        Objects.requireNonNull(updatedAt, "updatedAt");
        Objects.requireNonNull(timeEvidence, "timeEvidence");
        if (!timeEvidence.authoritativeAt().equals(acquiredAt)) {
            throw new IllegalArgumentException(
                    "lease acquisition must equal its time-authority instant");
        }
        if (updatedAt.isBefore(acquiredAt)) {
            throw new IllegalArgumentException("lease update precedes acquisition");
        }
        if (state == State.ACTIVE && completedAt != null) {
            throw new IllegalArgumentException("active lease cannot have completion time");
        }
        if (state == State.COMPLETED) {
            Objects.requireNonNull(completedAt, "completedAt");
            if (completedAt.isBefore(acquiredAt) || !completedAt.equals(updatedAt)) {
                throw new IllegalArgumentException(
                        "completed lease requires matching monotonic update time");
            }
        }
    }

    public MaintenanceCycleFence fence() {
        return new MaintenanceCycleFence(taskId, cycleDue, owner, processSession,
                leaderTerm, fencingToken);
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
        return value;
    }
}
