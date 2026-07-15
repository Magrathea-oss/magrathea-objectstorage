package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;
import java.util.Objects;

/** Transport-neutral cleanup commands; timestamps and tokens are command data. */
public final class EcCleanupCommands {
    private EcCleanupCommands() { }

    public sealed interface Command permits Retire, Claim, AuthorizeDeletion, Complete, Block {
        String commandId();
        EcArtifactRetirementId jobId();
        Instant occurredAt();
    }

    public record Retire(
            String commandId,
            EcArtifactRetirement retirement,
            Instant occurredAt) implements Command {
        public Retire {
            requireCommand(commandId, occurredAt);
            Objects.requireNonNull(retirement, "retirement");
        }
        @Override public EcArtifactRetirementId jobId() {
            return retirement.retirementId();
        }
    }

    public record Claim(
            String commandId,
            EcArtifactRetirementId jobId,
            NodeIdentity owner,
            String processSession,
            Instant occurredAt,
            Instant deadline) implements Command {
        public Claim {
            requireCommand(commandId, occurredAt);
            Objects.requireNonNull(jobId, "jobId");
            Objects.requireNonNull(owner, "owner");
            requireText(processSession, "process session");
            Objects.requireNonNull(deadline, "deadline");
        }
    }

    public record AuthorizeDeletion(
            String commandId,
            EcArtifactRetirementId jobId,
            long claimGeneration,
            NodeIdentity owner,
            String processSession,
            Instant occurredAt,
            String deletionToken) implements Command {
        public AuthorizeDeletion {
            requireFence(commandId, jobId, claimGeneration, owner,
                    processSession, occurredAt);
            requireText(deletionToken, "deletion token");
        }
    }

    public record Complete(
            String commandId,
            EcArtifactRetirementId jobId,
            String deletionToken,
            Instant occurredAt,
            String reason) implements Command {
        public Complete {
            requireCommand(commandId, occurredAt);
            Objects.requireNonNull(jobId, "jobId");
            requireText(deletionToken, "deletion token");
            requireText(reason, "reason");
        }
    }

    public record Block(
            String commandId,
            EcArtifactRetirementId jobId,
            long claimGeneration,
            NodeIdentity owner,
            String processSession,
            Instant occurredAt,
            String reason) implements Command {
        public Block {
            requireFence(commandId, jobId, claimGeneration, owner,
                    processSession, occurredAt);
            requireText(reason, "reason");
        }
    }

    public static String canonicalDeletionToken(
            EcArtifactRetirementId jobId, long claimGeneration) {
        Objects.requireNonNull(jobId, "jobId");
        if (claimGeneration < 1) {
            throw new IllegalArgumentException("claim generation must be positive");
        }
        return jobId.value() + "-delete-" + claimGeneration;
    }

    private static void requireFence(
            String commandId, EcArtifactRetirementId jobId,
            long claimGeneration, NodeIdentity owner, String processSession,
            Instant occurredAt) {
        requireCommand(commandId, occurredAt);
        Objects.requireNonNull(jobId, "jobId");
        if (claimGeneration < 1) {
            throw new IllegalArgumentException("claim generation must be positive");
        }
        Objects.requireNonNull(owner, "owner");
        requireText(processSession, "process session");
    }

    private static void requireCommand(String commandId, Instant occurredAt) {
        requireText(commandId, "command ID");
        Objects.requireNonNull(occurredAt, "occurredAt");
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
    }
}
