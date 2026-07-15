package com.example.magrathea.storageengine.fault.application;

/** Bounded redacted decision or outcome evidence; contains no payload, key, or path. */
public record FaultEvidence(
        int schemaVersion,
        String planId,
        String planHash,
        String ruleId,
        String decisionId,
        Phase phase,
        FaultDecision.Status decisionStatus,
        FaultOutcomeCode outcomeCode,
        FaultSemanticPoint semanticPoint,
        FaultAction action,
        String operationId,
        String targetIdentity,
        long stripeIndex,
        int shardIndex,
        long absoluteOffset,
        int fireOrdinal) implements Comparable<FaultEvidence> {

    public enum Phase {
        DECISION,
        OUTCOME
    }

    @Override
    public int compareTo(FaultEvidence other) {
        int decision = decisionId.compareTo(other.decisionId);
        return decision != 0 ? decision : phase.compareTo(other.phase);
    }
}
