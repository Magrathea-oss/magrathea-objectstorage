package com.example.magrathea.storageengine.fault.application;

/** Immutable logical event evaluated without filesystem or payload data. */
public record FaultEvent(
        String eventId,
        String operationId,
        FaultSemanticPoint semanticPoint,
        CommittedEcShardTarget target) {

    public FaultEvent {
        eventId = CommittedEcShardTarget.opaque(eventId, "event ID", 96);
        operationId = CommittedEcShardTarget.opaque(operationId, "operation ID", 96);
        if (semanticPoint == null) {
            throw new FaultInjectionException(FaultInjectionException.Code.INVALID_PLAN,
                    "semantic point is required");
        }
        if (target == null) {
            throw new FaultInjectionException(FaultInjectionException.Code.INVALID_PLAN,
                    "committed shard target is required");
        }
    }

    public String canonicalForm() {
        return String.join("|", eventId, operationId, semanticPoint.name(),
                target.canonicalIdentity());
    }
}
