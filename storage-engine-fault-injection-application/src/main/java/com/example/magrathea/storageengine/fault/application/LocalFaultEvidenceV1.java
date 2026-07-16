package com.example.magrathea.storageengine.fault.application;

/** Canonical payload-, transport-, secret-, and path-free schema-1 evidence record. */
public record LocalFaultEvidenceV1(
        int schemaVersion,
        String planId,
        String planHash,
        String ruleId,
        String decisionId,
        Phase phase,
        LocalFaultDecisionV1.Status decisionStatus,
        LocalFaultDecisionV1.SkipReason skipReason,
        LocalFaultPointV1 semanticPoint,
        LocalFaultRepresentationV1 representation,
        LocalFaultActionV1 action,
        String operationId,
        String targetId,
        long retryAttempt,
        long occurrence,
        long absoluteOffset,
        int bitIndex,
        int xorMask,
        int maximumFireCount,
        int fireOrdinal,
        LocalFaultOutcomeV1.ActionOutcome actionOutcome,
        LocalFaultOutcomeV1.PipelineOutcome pipelineOutcome) implements Comparable<LocalFaultEvidenceV1> {

    public enum Phase { DECISION, OUTCOME }

    public LocalFaultEvidenceV1 {
        if (schemaVersion != LocalFaultPlanV1.SCHEMA_VERSION) {
            throw malformed("schema version must be exactly 1");
        }
        requireOpaque(planId, "planId", 64);
        requireHash(planHash, "planHash");
        requireOpaque(ruleId, "ruleId", 64);
        requireHash(decisionId, "decisionId");
        requireOpaque(operationId, "operationId", 96);
        requireOpaque(targetId, "targetId", 96);
        if (phase == null || decisionStatus == null || semanticPoint == null
                || representation == null || retryAttempt < 1 || occurrence < 1) {
            throw malformed("complete closed evidence identity and coordinates are required");
        }

        boolean source = semanticPoint
                == LocalFaultPointV1.AFTER_SOURCE_CHECKSUM_BEFORE_PERSISTENCE
                && representation == LocalFaultRepresentationV1.LOGICAL_SOURCE_BYTES;
        boolean temporary = semanticPoint
                == LocalFaultPointV1.AFTER_TEMP_WRITE_BEFORE_PERSISTED_BYTE_VERIFICATION
                && representation == LocalFaultRepresentationV1.UNPUBLISHED_TEMP_BYTES;
        boolean replica = semanticPoint
                == LocalFaultPointV1.AFTER_REPLICA_FRAME_RECEIVE_BEFORE_SINK_VERIFICATION
                && representation == LocalFaultRepresentationV1.REPLICA_FRAME_BYTES;
        if (!source && !temporary && !replica) {
            throw malformed("semantic point and representation contradict each other");
        }

        switch (decisionStatus) {
            case NO_FAULT -> {
                if (!"none".equals(ruleId) || skipReason != null || action != null
                        || absoluteOffset != -1 || bitIndex != -1 || xorMask != 0
                        || maximumFireCount != 0 || fireOrdinal != 0
                        || phase != Phase.DECISION || actionOutcome != null
                        || pipelineOutcome != null) {
                    throw malformed("NO_FAULT evidence contains rule, action, or outcome facts");
                }
            }
            case SKIPPED -> {
                requireRuleActionCoordinates(source, temporary, replica, ruleId, action,
                        occurrence, absoluteOffset, bitIndex, xorMask, maximumFireCount);
                if (skipReason != LocalFaultDecisionV1.SkipReason.COORDINATE_OUT_OF_RANGE
                        || fireOrdinal != 0) {
                    throw malformed("SKIPPED evidence requires its closed reason and no fire");
                }
                requirePhaseOutcome(phase, actionOutcome, pipelineOutcome, false);
            }
            case FIRED -> {
                requireRuleActionCoordinates(source, temporary, replica, ruleId, action,
                        occurrence, absoluteOffset, bitIndex, xorMask, maximumFireCount);
                if (skipReason != null || fireOrdinal < 1
                        || fireOrdinal > maximumFireCount) {
                    throw malformed("FIRED evidence cannot contain skipped or unbounded fire facts");
                }
                requirePhaseOutcome(phase, actionOutcome, pipelineOutcome, true);
            }
        }
    }

    private static void requireRuleActionCoordinates(
            boolean source,
            boolean temporary,
            boolean replica,
            String ruleId,
            LocalFaultActionV1 action,
            long occurrence,
            long absoluteOffset,
            int bitIndex,
            int xorMask,
            int maximumFireCount) {
        if ("none".equals(ruleId) || absoluteOffset < 0 || maximumFireCount < 1
                || maximumFireCount > LocalFaultPlanV1.MAX_FIRES_PER_RULE) {
            throw malformed("rule-backed evidence requires finite coordinates and fire budget");
        }
        boolean validSource = source && action == LocalFaultActionV1.FLIP_SOURCE_BIT
                && bitIndex >= 0 && bitIndex <= 7 && xorMask == 0;
        boolean validTemporary = temporary
                && action == LocalFaultActionV1.CORRUPT_UNPUBLISHED_TEMP_BYTE
                && bitIndex == -1 && xorMask >= 1 && xorMask <= 255;
        boolean validReplica = replica
                && action == LocalFaultActionV1.MUTATE_REPLICA_FRAME_BYTE
                && bitIndex >= 0 && bitIndex <= 7 && xorMask == (1 << bitIndex);
        if (validReplica) {
            try {
                LocalFaultRuleV1.inFrameOffset(occurrence, absoluteOffset);
            } catch (FaultInjectionException invalidCoordinate) {
                throw malformed("replica-frame coordinate is not within its selected frame");
            }
        }
        if (!validSource && !validTemporary && !validReplica) {
            throw malformed("action coordinates contradict point or representation");
        }
    }

    private static void requirePhaseOutcome(
            Phase phase,
            LocalFaultOutcomeV1.ActionOutcome actionOutcome,
            LocalFaultOutcomeV1.PipelineOutcome pipelineOutcome,
            boolean fired) {
        if (phase == Phase.DECISION) {
            if (actionOutcome != null || pipelineOutcome != null) {
                throw malformed("decision evidence cannot contain terminal outcomes");
            }
            return;
        }
        if (actionOutcome == null || pipelineOutcome == null) {
            throw malformed("outcome evidence requires closed action and pipeline outcomes");
        }
        if (fired && actionOutcome == LocalFaultOutcomeV1.ActionOutcome.SKIPPED) {
            throw malformed("FIRED evidence cannot claim a skipped action");
        }
        if (!fired && actionOutcome != LocalFaultOutcomeV1.ActionOutcome.SKIPPED) {
            throw malformed("SKIPPED evidence cannot claim an applied or failed action");
        }
        if (fired && pipelineOutcome == LocalFaultOutcomeV1.PipelineOutcome.COMMITTED) {
            throw malformed("a fired local corruption action cannot claim committed success");
        }
    }

    private static void requireOpaque(String value, String field, int maximumLength) {
        if (value == null || !value.matches("[A-Za-z0-9._:-]{1," + maximumLength + "}")) {
            throw malformed(field + " must be a bounded opaque identifier");
        }
    }

    private static void requireHash(String value, String field) {
        if (value == null || !value.matches("[0-9a-f]{64}")) {
            throw malformed(field + " must be lowercase SHA-256");
        }
    }

    private static IllegalArgumentException malformed(String message) {
        return new IllegalArgumentException("malformed canonical schema-1 evidence: " + message);
    }

    public String canonicalForm() {
        return String.join("|", Integer.toString(schemaVersion), planId, planHash, ruleId,
                decisionId, phase.name(), decisionStatus.name(), name(skipReason),
                semanticPoint.name(), representation.name(), name(action), operationId,
                targetId, Long.toString(retryAttempt), Long.toString(occurrence),
                Long.toString(absoluteOffset), Integer.toString(bitIndex),
                Integer.toString(xorMask), Integer.toString(maximumFireCount),
                Integer.toString(fireOrdinal), name(actionOutcome), name(pipelineOutcome));
    }

    private static String name(Enum<?> value) {
        return value == null ? "none" : value.name();
    }

    @Override
    public int compareTo(LocalFaultEvidenceV1 other) {
        int decision = decisionId.compareTo(other.decisionId);
        return decision != 0 ? decision : phase.compareTo(other.phase);
    }
}
