package com.example.magrathea.storageengine.fault.application;

/** Immutable payload-free schema-1 logical event. */
public record LocalFaultEventV1(
        String eventId,
        String operationId,
        long retryAttempt,
        long occurrence,
        LocalFaultPointV1 semanticPoint,
        LocalFaultRepresentationV1 representation,
        String targetId,
        long representationLength) {

    public LocalFaultEventV1 {
        eventId = LocalFaultRuleV1.opaque(eventId, "event ID", 96);
        operationId = LocalFaultRuleV1.opaque(operationId, "operation ID", 96);
        targetId = targetId == null ? "none"
                : LocalFaultRuleV1.opaque(targetId, "target ID", 96);
        if (retryAttempt < 1 || occurrence < 1 || representationLength < 0) {
            throw new FaultInjectionException(FaultInjectionException.Code.REJECTED_UNBOUNDED_SELECTOR,
                    "attempt, occurrence, and finite representation length are required");
        }
        if (semanticPoint == null || representation == null) {
            throw new FaultInjectionException(FaultInjectionException.Code.REJECTED_UNKNOWN_ENUM,
                    "closed semantic point and representation are required");
        }
    }

    public String canonicalForm() {
        return String.join("|", eventId, operationId, Long.toString(retryAttempt),
                Long.toString(occurrence), semanticPoint.name(), representation.name(),
                targetId, Long.toString(representationLength));
    }
}
