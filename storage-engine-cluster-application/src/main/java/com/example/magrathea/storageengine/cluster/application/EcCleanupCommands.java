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
        int representationVersion();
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
        @Override public int representationVersion() {
            return retirement.representationVersion();
        }
    }

    public record Claim(
            String commandId,
            EcArtifactRetirementId jobId,
            NodeIdentity owner,
            String processSession,
            Instant occurredAt,
            Instant deadline,
            long claimGeneration,
            int representationVersion) implements Command {
        public Claim {
            requireCommand(commandId, occurredAt);
            Objects.requireNonNull(jobId, "jobId");
            Objects.requireNonNull(owner, "owner");
            requireText(processSession, "process session");
            Objects.requireNonNull(deadline, "deadline");
            requireRepresentationVersion(representationVersion);
            if (representationVersion
                    == EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION
                    && claimGeneration < 1) {
                throw new IllegalArgumentException(
                        "version-2 claim generation must be positive");
            }
        }

        /** Historical fixed cleanup command. */
        public Claim(String commandId, EcArtifactRetirementId jobId, NodeIdentity owner,
                     String processSession, Instant occurredAt, Instant deadline) {
            this(commandId, jobId, owner, processSession, occurredAt, deadline, 0,
                    EcArtifactRetirement.FIXED_REPRESENTATION_VERSION);
        }

        /** Compatibility constructor for an explicitly versioned first claim. */
        public Claim(String commandId, EcArtifactRetirementId jobId, NodeIdentity owner,
                     String processSession, Instant occurredAt, Instant deadline,
                     int representationVersion) {
            this(commandId, jobId, owner, processSession, occurredAt, deadline,
                    representationVersion == EcArtifactRetirement
                            .PARAMETERIZED_REPRESENTATION_VERSION ? 1 : 0,
                    representationVersion);
        }

        public static Claim parameterized(String commandId, EcArtifactRetirementId jobId,
                                          NodeIdentity owner, String processSession,
                                          Instant occurredAt, Instant deadline) {
            return parameterized(commandId, jobId, owner, processSession, occurredAt,
                    deadline, 1);
        }

        public static Claim parameterized(String commandId, EcArtifactRetirementId jobId,
                                          NodeIdentity owner, String processSession,
                                          Instant occurredAt, Instant deadline,
                                          long claimGeneration) {
            return new Claim(commandId, jobId, owner, processSession, occurredAt, deadline,
                    claimGeneration,
                    EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION);
        }
    }

    public record AuthorizeDeletion(
            String commandId,
            EcArtifactRetirementId jobId,
            long claimGeneration,
            NodeIdentity owner,
            String processSession,
            Instant occurredAt,
            String deletionToken,
            LocalArtifactPort.ArtifactProbe.Status probeStatus,
            int representationVersion) implements Command {
        public AuthorizeDeletion {
            requireFence(commandId, jobId, claimGeneration, owner,
                    processSession, occurredAt);
            requireRepresentationVersion(representationVersion);
            if (representationVersion
                    == EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION) {
                requireCanonicalToken(jobId, claimGeneration, deletionToken,
                        representationVersion);
                if (probeStatus != LocalArtifactPort.ArtifactProbe.Status.EXACT
                        && probeStatus != LocalArtifactPort.ArtifactProbe.Status.MISSING) {
                    throw new IllegalArgumentException(
                            "version-2 deletion authorization requires an exact or missing probe");
                }
            } else {
                requireText(deletionToken, "deletion token");
                if (probeStatus != null) {
                    throw new IllegalArgumentException(
                            "historical authorization has no probe classification field");
                }
            }
        }

        /** Historical fixed cleanup command. */
        public AuthorizeDeletion(String commandId, EcArtifactRetirementId jobId,
                                 long claimGeneration, NodeIdentity owner,
                                 String processSession, Instant occurredAt,
                                 String deletionToken) {
            this(commandId, jobId, claimGeneration, owner, processSession, occurredAt,
                    deletionToken, null,
                    EcArtifactRetirement.FIXED_REPRESENTATION_VERSION);
        }

        /** Compatibility constructor for an exact version-2 probe. */
        public AuthorizeDeletion(String commandId, EcArtifactRetirementId jobId,
                                 long claimGeneration, NodeIdentity owner,
                                 String processSession, Instant occurredAt,
                                 String deletionToken, int representationVersion) {
            this(commandId, jobId, claimGeneration, owner, processSession, occurredAt,
                    deletionToken, representationVersion == EcArtifactRetirement
                            .PARAMETERIZED_REPRESENTATION_VERSION
                            ? LocalArtifactPort.ArtifactProbe.Status.EXACT : null,
                    representationVersion);
        }

        public static AuthorizeDeletion parameterized(
                String commandId, EcArtifactRetirementId jobId, long claimGeneration,
                NodeIdentity owner, String processSession, Instant occurredAt,
                String deletionToken) {
            return parameterized(commandId, jobId, claimGeneration, owner,
                    processSession, occurredAt, deletionToken,
                    LocalArtifactPort.ArtifactProbe.Status.EXACT);
        }

        public static AuthorizeDeletion parameterized(
                String commandId, EcArtifactRetirementId jobId, long claimGeneration,
                NodeIdentity owner, String processSession, Instant occurredAt,
                String deletionToken, LocalArtifactPort.ArtifactProbe.Status probeStatus) {
            return new AuthorizeDeletion(commandId, jobId, claimGeneration, owner,
                    processSession, occurredAt, deletionToken, probeStatus,
                    EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION);
        }
    }

    public record Complete(
            String commandId,
            EcArtifactRetirementId jobId,
            String deletionToken,
            Instant occurredAt,
            String reason,
            int representationVersion) implements Command {
        public Complete {
            requireCommand(commandId, occurredAt);
            Objects.requireNonNull(jobId, "jobId");
            requireText(deletionToken, "deletion token");
            requireText(reason, "reason");
            requireRepresentationVersion(representationVersion);
            if (representationVersion
                    == EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION
                    && !deletionToken.startsWith(jobId.value() + "-delete-v2-")) {
                throw new IllegalArgumentException(
                        "cleanup deletion token representation does not match command");
            }
        }

        /** Historical fixed cleanup command. */
        public Complete(String commandId, EcArtifactRetirementId jobId,
                        String deletionToken, Instant occurredAt, String reason) {
            this(commandId, jobId, deletionToken, occurredAt, reason,
                    EcArtifactRetirement.FIXED_REPRESENTATION_VERSION);
        }

        public static Complete parameterized(String commandId,
                                              EcArtifactRetirementId jobId,
                                              String deletionToken,
                                              Instant occurredAt, String reason) {
            return new Complete(commandId, jobId, deletionToken, occurredAt, reason,
                    EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION);
        }
    }

    public record Block(
            String commandId,
            EcArtifactRetirementId jobId,
            long claimGeneration,
            NodeIdentity owner,
            String processSession,
            Instant occurredAt,
            String reason,
            int representationVersion) implements Command {
        public Block {
            requireFence(commandId, jobId, claimGeneration, owner,
                    processSession, occurredAt);
            requireText(reason, "reason");
            requireRepresentationVersion(representationVersion);
        }

        /** Historical fixed cleanup command. */
        public Block(String commandId, EcArtifactRetirementId jobId,
                     long claimGeneration, NodeIdentity owner, String processSession,
                     Instant occurredAt, String reason) {
            this(commandId, jobId, claimGeneration, owner, processSession, occurredAt,
                    reason, EcArtifactRetirement.FIXED_REPRESENTATION_VERSION);
        }

        public static Block parameterized(String commandId,
                                          EcArtifactRetirementId jobId,
                                          long claimGeneration, NodeIdentity owner,
                                          String processSession, Instant occurredAt,
                                          String reason) {
            return new Block(commandId, jobId, claimGeneration, owner, processSession,
                    occurredAt, reason,
                    EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION);
        }
    }

    public static String canonicalDeletionToken(
            EcArtifactRetirementId jobId, long claimGeneration) {
        return canonicalDeletionToken(jobId, claimGeneration,
                EcArtifactRetirement.FIXED_REPRESENTATION_VERSION);
    }

    public static String canonicalDeletionToken(
            EcArtifactRetirementId jobId, long claimGeneration,
            int representationVersion) {
        Objects.requireNonNull(jobId, "jobId");
        requireRepresentationVersion(representationVersion);
        if (claimGeneration < 1) {
            throw new IllegalArgumentException("claim generation must be positive");
        }
        String marker = representationVersion == 2 ? "-delete-v2-" : "-delete-";
        return jobId.value() + marker + claimGeneration;
    }

    private static void requireCanonicalToken(
            EcArtifactRetirementId jobId, long claimGeneration, String token,
            int representationVersion) {
        requireText(token, "deletion token");
        if (!canonicalDeletionToken(jobId, claimGeneration, representationVersion)
                .equals(token)) {
            throw new IllegalArgumentException("cleanup deletion token is not canonical");
        }
    }

    private static void requireRepresentationVersion(int representationVersion) {
        if (representationVersion != EcArtifactRetirement.FIXED_REPRESENTATION_VERSION
                && representationVersion
                != EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION) {
            throw new IllegalArgumentException(
                    "unsupported cleanup representation version "
                            + representationVersion);
        }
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
