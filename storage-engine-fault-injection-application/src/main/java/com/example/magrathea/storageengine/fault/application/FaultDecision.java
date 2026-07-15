package com.example.magrathea.storageengine.fault.application;

/** Deterministic payload-free plan evaluation result. */
public sealed interface FaultDecision permits FaultDecision.NoFault, FaultDecision.Fire {
    String decisionId();

    Status status();

    enum Status {
        NO_FAULT,
        FIRED
    }

    record NoFault(String decisionId) implements FaultDecision {
        public NoFault {
            if (decisionId == null || decisionId.isBlank()) {
                throw new IllegalArgumentException("decision ID is required");
            }
        }

        @Override
        public Status status() {
            return Status.NO_FAULT;
        }
    }

    record Fire(
            String decisionId,
            String planId,
            String planHash,
            String ruleId,
            FaultAction action,
            CommittedEcShardTarget target,
            long absoluteOffset,
            int xorMask,
            int fireOrdinal) implements FaultDecision {
        public Fire {
            if (decisionId == null || !decisionId.matches("[0-9a-f]{64}")) {
                throw new IllegalArgumentException("lowercase decision SHA-256 is required");
            }
            if (action == null || target == null || fireOrdinal != 1) {
                throw new IllegalArgumentException("complete single-fire decision is required");
            }
        }

        @Override
        public Status status() {
            return Status.FIRED;
        }
    }
}
