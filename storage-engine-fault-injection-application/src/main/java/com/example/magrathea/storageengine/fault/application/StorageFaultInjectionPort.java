package com.example.magrathea.storageengine.fault.application;

import java.util.List;

/** Transport-neutral deterministic fault decision and evidence application port. */
public interface StorageFaultInjectionPort {
    FaultDecision evaluate(FaultEvent event);

    void recordOutcome(FaultOutcome outcome);

    List<FaultEvidence> evidence();

    /** Additive schema-1 vocabulary; schema-2 implementations retain their exact API. */
    default LocalFaultDecisionV1 evaluate(LocalFaultEventV1 event) {
        throw new FaultInjectionException(FaultInjectionException.Code.UNSUPPORTED_SCHEMA,
                "schema-1 local events are not configured on this port");
    }

    /** Records one mandatory, closed schema-1 action/pipeline outcome. */
    default void recordOutcome(LocalFaultOutcomeV1 outcome) {
        throw new FaultInjectionException(FaultInjectionException.Code.UNSUPPORTED_SCHEMA,
                "schema-1 local outcomes are not configured on this port");
    }

    /** Canonically ordered schema-1 evidence, separate from unchanged schema-2 evidence. */
    default List<LocalFaultEvidenceV1> localEvidence() {
        return List.of();
    }

    default boolean active() {
        return true;
    }

    static StorageFaultInjectionPort disabled() {
        return Disabled.INSTANCE;
    }

    enum Disabled implements StorageFaultInjectionPort {
        INSTANCE;

        private static final FaultDecision NO_FAULT = new FaultDecision.NoFault("disabled");
        private static final LocalFaultDecisionV1 LOCAL_NO_FAULT =
                new LocalFaultDecisionV1.NoFault("disabled");

        @Override
        public FaultDecision evaluate(FaultEvent event) {
            return NO_FAULT;
        }

        @Override
        public void recordOutcome(FaultOutcome outcome) {
            // Disabled production composition has no recorder or counters.
        }

        @Override
        public LocalFaultDecisionV1 evaluate(LocalFaultEventV1 event) {
            return LOCAL_NO_FAULT;
        }

        @Override
        public void recordOutcome(LocalFaultOutcomeV1 outcome) {
            // Disabled production composition has no recorder or counters.
        }

        @Override
        public List<FaultEvidence> evidence() {
            return List.of();
        }

        @Override
        public boolean active() {
            return false;
        }
    }
}
