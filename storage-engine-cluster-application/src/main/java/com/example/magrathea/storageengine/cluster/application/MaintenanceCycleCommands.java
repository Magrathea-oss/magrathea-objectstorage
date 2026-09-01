package com.example.magrathea.storageengine.cluster.application;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/** Deterministic command data for consensus-owned cluster maintenance leases. */
public final class MaintenanceCycleCommands {
    public static final Duration MAXIMUM_LEASE_DURATION = Duration.ofMinutes(5);

    private MaintenanceCycleCommands() { }

    public sealed interface Command permits Acquire, RecoverExpired, Complete {
        String commandId();
        String taskId();
        Instant occurredAt();
    }

    public record Acquire(
            String commandId,
            String taskId,
            Instant cycleDue,
            NodeIdentity owner,
            String processSession,
            long leaderTerm,
            Instant occurredAt,
            Instant deadline,
            MaintenanceTimeProof timeProof) implements Command {
        public Acquire(
                String commandId,
                String taskId,
                Instant cycleDue,
                NodeIdentity owner,
                String processSession,
                long leaderTerm,
                Instant occurredAt,
                Instant deadline) {
            this(commandId, taskId, cycleDue, owner, processSession,
                    leaderTerm, occurredAt, deadline,
                    MaintenanceTimeProof.unsigned(new MaintenanceTimeChallenge(
                            MaintenanceTimeChallenge.Action.ACQUIRE,
                            commandId, taskId, cycleDue, owner, processSession,
                            leaderTerm, 0, deadline)));
        }

        public Acquire {
            requireHeader(commandId, taskId, occurredAt);
            Objects.requireNonNull(cycleDue, "cycleDue");
            Objects.requireNonNull(owner, "owner");
            requireText(processSession, "process session");
            if (leaderTerm < 1) {
                throw new IllegalArgumentException("leader term must be positive");
            }
            Objects.requireNonNull(deadline, "deadline");
            if (cycleDue.isAfter(occurredAt)) {
                throw new IllegalArgumentException(
                        "maintenance cycle cannot be acquired before its due identity");
            }
            if (!deadline.isAfter(occurredAt)
                    || deadline.isAfter(occurredAt.plus(MAXIMUM_LEASE_DURATION))) {
                throw new IllegalArgumentException(
                        "maintenance lease deadline exceeds finite bound");
            }
            Objects.requireNonNull(timeProof, "timeProof");
            MaintenanceTimeChallenge expected = new MaintenanceTimeChallenge(
                    MaintenanceTimeChallenge.Action.ACQUIRE,
                    commandId, taskId, cycleDue, owner, processSession,
                    leaderTerm, 0, deadline);
            if (!timeProof.challenge().equals(expected)) {
                throw new IllegalArgumentException(
                        "maintenance acquire time proof differs from command facts");
            }
        }

        public MaintenanceTimeChallenge timeChallenge() {
            return new MaintenanceTimeChallenge(
                    MaintenanceTimeChallenge.Action.ACQUIRE,
                    commandId, taskId, cycleDue, owner, processSession,
                    leaderTerm, 0, deadline);
        }
    }

    /**
     * Explicitly replaces one exact expired lease for a later due identity.
     * Ordinary acquisition never performs this recovery implicitly.
     */
    public record RecoverExpired(
            String commandId,
            String taskId,
            Instant cycleDue,
            NodeIdentity owner,
            String processSession,
            long leaderTerm,
            long expiredFencingToken,
            Instant occurredAt,
            Instant deadline,
            MaintenanceTimeProof timeProof) implements Command {
        public RecoverExpired(
                String commandId,
                String taskId,
                Instant cycleDue,
                NodeIdentity owner,
                String processSession,
                long leaderTerm,
                long expiredFencingToken,
                Instant occurredAt,
                Instant deadline) {
            this(commandId, taskId, cycleDue, owner, processSession,
                    leaderTerm, expiredFencingToken, occurredAt, deadline,
                    MaintenanceTimeProof.unsigned(new MaintenanceTimeChallenge(
                            MaintenanceTimeChallenge.Action.RECOVER_EXPIRED,
                            commandId, taskId, cycleDue, owner, processSession,
                            leaderTerm, expiredFencingToken, deadline)));
        }

        public RecoverExpired {
            requireHeader(commandId, taskId, occurredAt);
            Objects.requireNonNull(cycleDue, "cycleDue");
            Objects.requireNonNull(owner, "owner");
            requireText(processSession, "process session");
            if (leaderTerm < 1) {
                throw new IllegalArgumentException("leader term must be positive");
            }
            if (expiredFencingToken < 1) {
                throw new IllegalArgumentException(
                        "expired fencing token must be positive");
            }
            Objects.requireNonNull(deadline, "deadline");
            if (cycleDue.isAfter(occurredAt)) {
                throw new IllegalArgumentException(
                        "recovery cannot precede its due identity");
            }
            if (!deadline.isAfter(occurredAt)
                    || deadline.isAfter(occurredAt.plus(MAXIMUM_LEASE_DURATION))) {
                throw new IllegalArgumentException(
                        "recovered maintenance lease deadline exceeds finite bound");
            }
            Objects.requireNonNull(timeProof, "timeProof");
            MaintenanceTimeChallenge expected = new MaintenanceTimeChallenge(
                    MaintenanceTimeChallenge.Action.RECOVER_EXPIRED,
                    commandId, taskId, cycleDue, owner, processSession,
                    leaderTerm, expiredFencingToken, deadline);
            if (!timeProof.challenge().equals(expected)) {
                throw new IllegalArgumentException(
                        "maintenance recovery time proof differs from command facts");
            }
        }

        public MaintenanceTimeChallenge timeChallenge() {
            return new MaintenanceTimeChallenge(
                    MaintenanceTimeChallenge.Action.RECOVER_EXPIRED,
                    commandId, taskId, cycleDue, owner, processSession,
                    leaderTerm, expiredFencingToken, deadline);
        }
    }

    public record Complete(
            String commandId,
            String taskId,
            Instant cycleDue,
            NodeIdentity owner,
            String processSession,
            long leaderTerm,
            long fencingToken,
            Instant occurredAt) implements Command {
        public Complete {
            requireHeader(commandId, taskId, occurredAt);
            Objects.requireNonNull(cycleDue, "cycleDue");
            Objects.requireNonNull(owner, "owner");
            requireText(processSession, "process session");
            if (leaderTerm < 1) {
                throw new IllegalArgumentException("leader term must be positive");
            }
            if (fencingToken < 1) {
                throw new IllegalArgumentException("fencing token must be positive");
            }
        }

        public MaintenanceCycleFence fence() {
            return new MaintenanceCycleFence(taskId, cycleDue, owner,
                    processSession, leaderTerm, fencingToken);
        }
    }

    private static void requireHeader(
            String commandId, String taskId, Instant occurredAt) {
        requireText(commandId, "command ID");
        requireText(taskId, "task ID");
        Objects.requireNonNull(occurredAt, "occurredAt");
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
        return value;
    }
}
