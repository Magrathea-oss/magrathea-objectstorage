package com.example.magrathea.storageengine.cluster.application;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/** Immutable command-bound challenge signed by fixed voters for maintenance time authority. */
public record MaintenanceTimeChallenge(
        Action action,
        String commandId,
        String taskId,
        Instant cycleDue,
        NodeIdentity owner,
        String processSession,
        long leaderTerm,
        long fencingToken,
        Instant deadline) {
    public static final Duration MAXIMUM_SELECTED_SKEW = Duration.ofSeconds(1);
    private static final int CANONICAL_VERSION = 1;
    private static final int MAX_TEXT_LENGTH = 256;

    public enum Action { ACQUIRE, RECOVER_EXPIRED, EXPIRE }

    public MaintenanceTimeChallenge {
        Objects.requireNonNull(action, "action");
        commandId = requireText(commandId, "command ID");
        taskId = requireText(taskId, "task ID");
        Objects.requireNonNull(cycleDue, "cycleDue");
        Objects.requireNonNull(owner, "owner");
        processSession = requireText(processSession, "process session");
        if (leaderTerm < 1) {
            throw new IllegalArgumentException("leader term must be positive");
        }
        if (action == Action.ACQUIRE && fencingToken != 0) {
            throw new IllegalArgumentException(
                    "acquire time challenge cannot cite a fencing token");
        }
        if (action == Action.RECOVER_EXPIRED && fencingToken < 1) {
            throw new IllegalArgumentException(
                    "recovery time challenge requires the expired fencing token");
        }
        if (action == Action.EXPIRE && fencingToken != 0) {
            throw new IllegalArgumentException(
                    "multipart expiry time challenge cannot cite a fencing token");
        }
        Objects.requireNonNull(deadline, "deadline");
        if (!deadline.isAfter(cycleDue)) {
            throw new IllegalArgumentException(
                    "maintenance deadline must follow the due identity");
        }
    }

    /** Canonical versioned bytes covered by one signer's signature. */
    public byte[] canonicalPayload(NodeIdentity signer, Instant observedAt) {
        Objects.requireNonNull(signer, "signer");
        Objects.requireNonNull(observedAt, "observedAt");
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream(512);
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                out.writeInt(CANONICAL_VERSION);
                out.writeUTF(action.name());
                out.writeUTF(commandId);
                out.writeUTF(taskId);
                writeInstant(out, cycleDue);
                out.writeUTF(owner.toString());
                out.writeUTF(processSession);
                out.writeLong(leaderTerm);
                out.writeLong(fencingToken);
                writeInstant(out, deadline);
                out.writeUTF(signer.toString());
                writeInstant(out, observedAt);
            }
            return bytes.toByteArray();
        } catch (IOException impossible) {
            throw new UncheckedIOException(impossible);
        }
    }

    private static void writeInstant(DataOutputStream out, Instant value)
            throws IOException {
        out.writeLong(value.getEpochSecond());
        out.writeInt(value.getNano());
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
