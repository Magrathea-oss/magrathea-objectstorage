package com.example.magrathea.storageengine.fault.application;

/** Payload- and path-free action outcome reported by the owning adapter. */
public record FaultOutcome(String decisionId, FaultOutcomeCode code) {
    public FaultOutcome {
        if (decisionId == null || decisionId.isBlank()) {
            throw new IllegalArgumentException("decision ID is required");
        }
        if (code == null) throw new IllegalArgumentException("outcome code is required");
    }
}
