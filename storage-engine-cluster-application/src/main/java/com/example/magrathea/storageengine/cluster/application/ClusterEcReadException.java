package com.example.magrathea.storageengine.cluster.application;

/** Fail-closed outcome for one bounded current-generation clustered EC read. */
public final class ClusterEcReadException extends RuntimeException {
    public enum Reason {
        INSUFFICIENT_SURVIVORS,
        CURRENT_REFERENCE_CHANGED,
        RECONSTRUCTION_FAILED
    }

    private final Reason reason;

    public ClusterEcReadException(Reason reason, String message) {
        super(message);
        this.reason = java.util.Objects.requireNonNull(reason, "reason");
    }

    public ClusterEcReadException(Reason reason, String message, Throwable cause) {
        super(message, cause);
        this.reason = java.util.Objects.requireNonNull(reason, "reason");
    }

    public Reason reason() { return reason; }
}
