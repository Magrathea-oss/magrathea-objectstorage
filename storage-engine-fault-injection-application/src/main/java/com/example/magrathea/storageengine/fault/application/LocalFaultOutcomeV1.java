package com.example.magrathea.storageengine.fault.application;

/** Closed, sanitized schema-1 action and pipeline outcome correlation. */
public record LocalFaultOutcomeV1(
        String decisionId,
        ActionOutcome actionOutcome,
        PipelineOutcome pipelineOutcome) {

    public LocalFaultOutcomeV1 {
        if (decisionId == null || decisionId.isBlank() || actionOutcome == null
                || pipelineOutcome == null) {
            throw new IllegalArgumentException("complete closed local fault outcome is required");
        }
    }

    public enum ActionOutcome { APPLIED, SKIPPED, FAILED }
    public enum PipelineOutcome {
        DETECTED, REJECTED, CANCELLED, FAILED, COMMITTED, NON_COMMITTED
    }
}
