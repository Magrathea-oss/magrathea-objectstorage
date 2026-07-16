package com.example.magrathea.storageengine.fault.application;

/** Closed schema-1 payload-free decision vocabulary. */
public sealed interface LocalFaultDecisionV1 permits LocalFaultDecisionV1.NoFault,
        LocalFaultDecisionV1.Skipped, LocalFaultDecisionV1.Fire {

    String decisionId();
    Status status();

    enum Status { NO_FAULT, SKIPPED, FIRED }
    enum SkipReason { COORDINATE_OUT_OF_RANGE }

    record NoFault(String decisionId) implements LocalFaultDecisionV1 {
        public NoFault {
            if (decisionId == null || decisionId.isBlank()) {
                throw new IllegalArgumentException("decision ID is required");
            }
        }
        @Override public Status status() { return Status.NO_FAULT; }
    }

    record Skipped(
            String decisionId, String planId, String planHash, String ruleId,
            LocalFaultActionV1 action, LocalFaultRepresentationV1 representation,
            long absoluteOffset, SkipReason reason) implements LocalFaultDecisionV1 {
        public Skipped {
            requireHash(decisionId);
            if (reason == null || action == null || representation == null) {
                throw new IllegalArgumentException("complete closed skip decision is required");
            }
        }
        @Override public Status status() { return Status.SKIPPED; }
    }

    record Fire(
            String decisionId, String planId, String planHash, String ruleId,
            LocalFaultActionV1 action, LocalFaultRepresentationV1 representation,
            String targetId, long occurrence, long absoluteOffset, int bitIndex,
            int xorMask, int maximumFireCount, int fireOrdinal) implements LocalFaultDecisionV1 {
        public Fire {
            requireHash(decisionId);
            if (action == null || representation == null || occurrence < 1
                    || maximumFireCount < 1 || maximumFireCount > 4
                    || fireOrdinal < 1 || fireOrdinal > maximumFireCount) {
                throw new IllegalArgumentException("complete bounded fire decision is required");
            }
        }
        @Override public Status status() { return Status.FIRED; }
    }

    private static void requireHash(String value) {
        if (value == null || !value.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("lowercase decision SHA-256 is required");
        }
    }
}
