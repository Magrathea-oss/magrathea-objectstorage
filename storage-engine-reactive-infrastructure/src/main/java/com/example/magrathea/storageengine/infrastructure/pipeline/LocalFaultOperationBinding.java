package com.example.magrathea.storageengine.infrastructure.pipeline;

/**
 * Explicit opaque identity supplied by the experiment coordinator. No value is derived from
 * bucket, object key, HTTP header, payload, or filesystem path.
 */
public record LocalFaultOperationBinding(
        String operationId,
        long retryAttempt,
        String targetId,
        String sourceEventId,
        long sourceOccurrence,
        String temporaryEventId,
        long temporaryOccurrence) {

    public LocalFaultOperationBinding {
        operationId = opaque(operationId, "operationId");
        targetId = targetId == null ? "none" : opaque(targetId, "targetId");
        sourceEventId = opaque(sourceEventId, "sourceEventId");
        temporaryEventId = opaque(temporaryEventId, "temporaryEventId");
        if (retryAttempt < 1 || sourceOccurrence < 1 || temporaryOccurrence < 1) {
            throw new IllegalArgumentException("attempt and scoped occurrences must be one-based");
        }
    }

    private static String opaque(String value, String field) {
        if (value == null || !value.matches("[A-Za-z0-9._:-]{1,96}")) {
            throw new IllegalArgumentException(field + " must be an explicit opaque identifier");
        }
        return value;
    }
}
