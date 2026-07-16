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

    /**
     * Finalizes exact schema-1 replica-frame rules that cannot be evaluated because their
     * coordinate is absent from a completed finite stream.
     */
    default List<LocalFaultDecisionV1> complete(LocalFaultStreamCompletionV1 completion) {
        throw new FaultInjectionException(FaultInjectionException.Code.UNSUPPORTED_SCHEMA,
                "schema-1 local stream completion is not configured on this port");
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

    /** Payload-free terminal facts for one completed finite schema-1 replica-frame stream. */
    record LocalFaultStreamCompletionV1(
            String eventId,
            String operationId,
            long retryAttempt,
            LocalFaultPointV1 semanticPoint,
            LocalFaultRepresentationV1 representation,
            String targetId,
            long completedOccurrences,
            long representationLength) {

        public LocalFaultStreamCompletionV1 {
            eventId = LocalFaultRuleV1.opaque(eventId, "event ID", 96);
            operationId = LocalFaultRuleV1.opaque(operationId, "operation ID", 96);
            targetId = LocalFaultRuleV1.opaque(targetId, "target ID", 96);
            if (retryAttempt < 1 || completedOccurrences < 0 || representationLength < 0) {
                throw new FaultInjectionException(
                        FaultInjectionException.Code.REJECTED_UNBOUNDED_SELECTOR,
                        "attempt, completed occurrences, and finite representation length are required");
            }
            if (semanticPoint
                    != LocalFaultPointV1.AFTER_REPLICA_FRAME_RECEIVE_BEFORE_SINK_VERIFICATION
                    || representation != LocalFaultRepresentationV1.REPLICA_FRAME_BYTES) {
                throw new FaultInjectionException(
                        FaultInjectionException.Code.REJECTED_POINT_ACTION_COMBINATION,
                        "stream completion is closed to schema-1 replica-frame evaluation");
            }
        }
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
        public List<LocalFaultDecisionV1> complete(LocalFaultStreamCompletionV1 completion) {
            return List.of();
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
