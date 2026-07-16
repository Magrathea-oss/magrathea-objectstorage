package com.example.magrathea.storageengine.fault.application;

/** Closed fail-closed error for deterministic experiment configuration or execution. */
public final class FaultInjectionException extends RuntimeException {
    private final Code code;

    public FaultInjectionException(Code code, String message) {
        super(message);
        this.code = java.util.Objects.requireNonNull(code, "code");
    }

    public FaultInjectionException(Code code, String message, Throwable cause) {
        super(message, cause);
        this.code = java.util.Objects.requireNonNull(code, "code");
    }

    public Code code() {
        return code;
    }

    public enum Code {
        INVALID_PLAN,
        NON_CANONICAL_HASH,
        UNSUPPORTED_SCHEMA,
        UNSUPPORTED_ACTION,
        ACTIVATION_REJECTED,
        BUDGET_EXHAUSTED,
        EVENT_ID_CONFLICT,
        EVIDENCE_CONFLICT,
        EVIDENCE_CAPACITY_EXHAUSTED,
        EXECUTION_SATURATED,
        ACTION_FAILED,
        RESTORATION_FAILED,
        REJECTED_UNKNOWN_SCHEMA,
        REJECTED_UNKNOWN_ENUM,
        REJECTED_POINT_ACTION_COMBINATION,
        REJECTED_UNBOUNDED_SELECTOR,
        REJECTED_NUMERIC_OVERFLOW,
        REJECTED_INVALID_BUDGET,
        REJECTED_DUPLICATE_ID,
        REJECTED_NON_CANONICAL_HASH,
        REJECTED_PLAN_HASH_MISMATCH,
        REJECTED_EVENT_MISMATCH,
        REJECTED_TARGET_MISMATCH,
        REJECTED_PEER_IDENTITY,
        REJECTED_COORDINATE_MISMATCH,
        REJECTED_INVALID_BIT_MUTATION,
        REJECTED_OVERSIZE_FRAME,
        REJECTED_INVALID_RANGE,
        REQUIRED_EVIDENCE_UNAVAILABLE
    }
}
