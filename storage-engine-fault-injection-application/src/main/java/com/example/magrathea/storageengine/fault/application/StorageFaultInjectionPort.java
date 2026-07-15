package com.example.magrathea.storageengine.fault.application;

import java.util.List;

/** Transport-neutral deterministic fault decision and evidence application port. */
public interface StorageFaultInjectionPort {
    FaultDecision evaluate(FaultEvent event);

    void recordOutcome(FaultOutcome outcome);

    List<FaultEvidence> evidence();

    default boolean active() {
        return true;
    }

    static StorageFaultInjectionPort disabled() {
        return Disabled.INSTANCE;
    }

    enum Disabled implements StorageFaultInjectionPort {
        INSTANCE;

        private static final FaultDecision NO_FAULT = new FaultDecision.NoFault("disabled");

        @Override
        public FaultDecision evaluate(FaultEvent event) {
            return NO_FAULT;
        }

        @Override
        public void recordOutcome(FaultOutcome outcome) {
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
