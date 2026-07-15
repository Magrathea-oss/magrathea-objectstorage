package com.example.magrathea.storageengine.fault.application;

/** One exact schema-2 rule with a single fire and target. */
public record FaultRule(
        String ruleId,
        String operationId,
        FaultSemanticPoint semanticPoint,
        FaultAction action,
        CommittedEcShardTarget target,
        long absoluteOffset,
        int xorMask,
        int maximumFireCount) implements Comparable<FaultRule> {

    public FaultRule {
        ruleId = CommittedEcShardTarget.opaque(ruleId, "rule ID", 64);
        operationId = CommittedEcShardTarget.opaque(operationId, "operation ID", 96);
        if (semanticPoint != FaultSemanticPoint.AFTER_EC_MANIFEST_COMMIT_BEFORE_SHARD_HEALTH_PROBE) {
            throw invalid("schema 2 supports only the committed-shard health-probe point");
        }
        if (action == null) throw invalid("fault action is required");
        if (target == null) throw invalid("committed shard target is required");
        if (maximumFireCount != 1) {
            throw invalid("committed-shard rules require maximum fire count 1");
        }
        if (action == FaultAction.MAKE_COMMITTED_EC_SHARD_UNAVAILABLE) {
            if (absoluteOffset != -1 || xorMask != 0) {
                throw invalid("unavailable action cannot declare byte mutation coordinates");
            }
        } else {
            if (absoluteOffset < 0 || absoluteOffset >= target.storedLength()) {
                throw invalid("corruption offset is outside committed shard length");
            }
            if (xorMask < 1 || xorMask > 255) {
                throw invalid("corruption XOR mask must be between 1 and 255");
            }
        }
    }

    public static FaultRule unavailable(
            String ruleId, String operationId, CommittedEcShardTarget target) {
        return new FaultRule(ruleId, operationId,
                FaultSemanticPoint.AFTER_EC_MANIFEST_COMMIT_BEFORE_SHARD_HEALTH_PROBE,
                FaultAction.MAKE_COMMITTED_EC_SHARD_UNAVAILABLE, target, -1, 0, 1);
    }

    public static FaultRule corrupt(
            String ruleId, String operationId, CommittedEcShardTarget target,
            long absoluteOffset, int xorMask) {
        return new FaultRule(ruleId, operationId,
                FaultSemanticPoint.AFTER_EC_MANIFEST_COMMIT_BEFORE_SHARD_HEALTH_PROBE,
                FaultAction.CORRUPT_COMMITTED_EC_SHARD_BYTE, target,
                absoluteOffset, xorMask, 1);
    }

    public String canonicalForm() {
        return String.join("|", ruleId, operationId, semanticPoint.name(), action.name(),
                target.canonicalIdentity(), Long.toString(absoluteOffset),
                Integer.toString(xorMask), Integer.toString(maximumFireCount));
    }

    @Override
    public int compareTo(FaultRule other) {
        return ruleId.compareTo(other.ruleId);
    }

    private static FaultInjectionException invalid(String message) {
        return new FaultInjectionException(FaultInjectionException.Code.INVALID_PLAN, message);
    }
}
