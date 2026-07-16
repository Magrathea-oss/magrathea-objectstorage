package com.example.magrathea.storageengine.fault.application;

/** One exact schema-1 rule. Selectors are finite; no field has wildcard semantics. */
public record LocalFaultRuleV1(
        String ruleId,
        String operationId,
        LocalFaultPointV1 semanticPoint,
        LocalFaultRepresentationV1 representation,
        LocalFaultActionV1 action,
        String targetId,
        long occurrence,
        long absoluteOffset,
        int bitIndex,
        int xorMask,
        int maximumFireCount) implements Comparable<LocalFaultRuleV1> {

    public LocalFaultRuleV1 {
        ruleId = opaque(ruleId, "rule ID", 64);
        operationId = opaque(operationId, "operation ID", 96);
        targetId = targetId == null ? "none" : opaque(targetId, "target ID", 96);
        if (semanticPoint == null || representation == null || action == null) {
            throw invalid(FaultInjectionException.Code.REJECTED_UNKNOWN_ENUM,
                    "closed point, representation, and action are required");
        }
        if (occurrence < 1 || absoluteOffset < 0) {
            throw invalid(FaultInjectionException.Code.REJECTED_UNBOUNDED_SELECTOR,
                    "occurrence and absolute offset must be finite exact coordinates");
        }
        if (maximumFireCount < 1 || maximumFireCount > LocalFaultPlanV1.MAX_FIRES_PER_RULE) {
            throw invalid(FaultInjectionException.Code.REJECTED_INVALID_BUDGET,
                    "maximum fire count must be between 1 and 4");
        }
        boolean source = semanticPoint == LocalFaultPointV1.AFTER_SOURCE_CHECKSUM_BEFORE_PERSISTENCE
                && representation == LocalFaultRepresentationV1.LOGICAL_SOURCE_BYTES
                && action == LocalFaultActionV1.FLIP_SOURCE_BIT;
        boolean temporary = semanticPoint
                == LocalFaultPointV1.AFTER_TEMP_WRITE_BEFORE_PERSISTED_BYTE_VERIFICATION
                && representation == LocalFaultRepresentationV1.UNPUBLISHED_TEMP_BYTES
                && action == LocalFaultActionV1.CORRUPT_UNPUBLISHED_TEMP_BYTE;
        if (!source && !temporary) {
            throw invalid(FaultInjectionException.Code.REJECTED_POINT_ACTION_COMBINATION,
                    "schema 1 permits only its two exact local point/action combinations");
        }
        if (source && (bitIndex < 0 || bitIndex > 7 || xorMask != 0)) {
            throw invalid(FaultInjectionException.Code.REJECTED_POINT_ACTION_COMBINATION,
                    "source bit action requires bit index 0..7 and no XOR mask");
        }
        if (temporary && (bitIndex != -1 || xorMask < 1 || xorMask > 255)) {
            throw invalid(FaultInjectionException.Code.REJECTED_POINT_ACTION_COMBINATION,
                    "temporary-byte action requires non-zero one-byte XOR mask");
        }
    }

    public static LocalFaultRuleV1 sourceBit(
            String ruleId, String operationId, String targetId, long occurrence,
            long absoluteOffset, int bitIndex, int maximumFireCount) {
        return new LocalFaultRuleV1(ruleId, operationId,
                LocalFaultPointV1.AFTER_SOURCE_CHECKSUM_BEFORE_PERSISTENCE,
                LocalFaultRepresentationV1.LOGICAL_SOURCE_BYTES,
                LocalFaultActionV1.FLIP_SOURCE_BIT, targetId, occurrence,
                absoluteOffset, bitIndex, 0, maximumFireCount);
    }

    public static LocalFaultRuleV1 temporaryByte(
            String ruleId, String operationId, String targetId, long occurrence,
            long absoluteOffset, int xorMask, int maximumFireCount) {
        return new LocalFaultRuleV1(ruleId, operationId,
                LocalFaultPointV1.AFTER_TEMP_WRITE_BEFORE_PERSISTED_BYTE_VERIFICATION,
                LocalFaultRepresentationV1.UNPUBLISHED_TEMP_BYTES,
                LocalFaultActionV1.CORRUPT_UNPUBLISHED_TEMP_BYTE, targetId, occurrence,
                absoluteOffset, -1, xorMask, maximumFireCount);
    }

    public String canonicalForm() {
        return String.join("|", ruleId, operationId, semanticPoint.name(), representation.name(),
                action.name(), targetId, Long.toString(occurrence), Long.toString(absoluteOffset),
                Integer.toString(bitIndex), Integer.toString(xorMask),
                Integer.toString(maximumFireCount));
    }

    boolean matches(LocalFaultEventV1 event) {
        return operationId.equals(event.operationId()) && semanticPoint == event.semanticPoint()
                && representation == event.representation() && targetId.equals(event.targetId())
                && occurrence == event.occurrence();
    }

    @Override
    public int compareTo(LocalFaultRuleV1 other) {
        return ruleId.compareTo(other.ruleId);
    }

    static String opaque(String value, String field, int maximumLength) {
        if (value == null || value.length() > maximumLength
                || !value.matches("[A-Za-z0-9._:-]{1," + maximumLength + "}")) {
            throw invalid(FaultInjectionException.Code.INVALID_PLAN,
                    field + " must be a bounded opaque identifier");
        }
        return value;
    }

    private static FaultInjectionException invalid(
            FaultInjectionException.Code code, String message) {
        return new FaultInjectionException(code, message);
    }
}
