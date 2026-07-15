package com.example.magrathea.storageengine.fault.application;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;

/** Canonical immutable schema-2 plan for one fixed EC 4+2 stripe. */
public record FaultPlan(
        int schemaVersion,
        String planId,
        String canonicalHash,
        FaultBlastRadius blastRadius,
        boolean repairPublicationAllowed,
        int evaluationBudget,
        int evidenceBudget,
        List<FaultRule> rules) {

    public static final int SCHEMA_VERSION = 2;
    public static final int MAX_EVALUATIONS = 16;
    public static final int MAX_EVIDENCE = 32;

    public FaultPlan {
        if (schemaVersion != SCHEMA_VERSION) {
            throw new FaultInjectionException(FaultInjectionException.Code.UNSUPPORTED_SCHEMA,
                    "only committed-shard fault schema 2 is supported");
        }
        planId = CommittedEcShardTarget.opaque(planId, "plan ID", 64);
        if (blastRadius == null) throw invalid("blast radius is required");
        if (evaluationBudget < 1 || evaluationBudget > MAX_EVALUATIONS) {
            throw invalid("evaluation budget must be finite and between 1 and 16");
        }
        if (evidenceBudget < 1 || evidenceBudget > MAX_EVIDENCE
                || evidenceBudget < evaluationBudget * 2) {
            throw invalid("evidence budget must cover bounded decision and outcome evidence");
        }
        if (rules == null || rules.isEmpty()) throw invalid("at least one exact rule is required");
        rules = rules.stream().sorted().toList();
        validateRules(blastRadius, repairPublicationAllowed, rules);
        String computed = hash(canonicalForm(schemaVersion, planId, blastRadius,
                repairPublicationAllowed, evaluationBudget, evidenceBudget, rules));
        if (canonicalHash == null || !canonicalHash.equals(computed)) {
            throw new FaultInjectionException(FaultInjectionException.Code.NON_CANONICAL_HASH,
                    "declared plan hash does not match canonical schema-2 plan");
        }
    }

    public static FaultPlan create(
            String planId,
            FaultBlastRadius blastRadius,
            boolean repairPublicationAllowed,
            int evaluationBudget,
            int evidenceBudget,
            List<FaultRule> rules) {
        List<FaultRule> ordered = rules == null ? List.of() : rules.stream().sorted().toList();
        String hash = hash(canonicalForm(SCHEMA_VERSION, planId, blastRadius,
                repairPublicationAllowed, evaluationBudget, evidenceBudget, ordered));
        return new FaultPlan(SCHEMA_VERSION, planId, hash, blastRadius,
                repairPublicationAllowed, evaluationBudget, evidenceBudget, ordered);
    }

    public FaultRule ruleFor(FaultEvent event) {
        return rules.stream().filter(rule -> rule.operationId().equals(event.operationId())
                        && rule.semanticPoint() == event.semanticPoint()
                        && rule.target().equals(event.target()))
                .findFirst().orElse(null);
    }

    private static void validateRules(
            FaultBlastRadius blastRadius,
            boolean repairPublicationAllowed,
            List<FaultRule> rules) {
        Set<String> ruleIds = new HashSet<>();
        Set<CommittedEcShardTarget> targets = new HashSet<>();
        Set<Integer> shardIndexes = new HashSet<>();
        FaultRule first = rules.get(0);
        for (FaultRule rule : rules) {
            if (!ruleIds.add(rule.ruleId())) throw invalid("duplicate rule ID");
            if (!targets.add(rule.target()) || !shardIndexes.add(rule.target().shardIndex())) {
                throw invalid("duplicate committed shard target");
            }
            if (!rule.operationId().equals(first.operationId())
                    || !rule.target().referenceIdentity().equals(first.target().referenceIdentity())
                    || rule.target().referenceGeneration() != first.target().referenceGeneration()
                    || rule.target().stripeIndex() != first.target().stripeIndex()) {
                throw invalid("one plan must bind one operation, generation, and stripe");
            }
        }
        if (blastRadius == FaultBlastRadius.RECOVERABLE) {
            if (rules.size() > 2) {
                throw invalid("RECOVERABLE EC 4+2 plan may target at most two shards");
            }
        } else {
            if (rules.size() != 3 || repairPublicationAllowed) {
                throw invalid("EXPECT_BLOCKED requires exactly three shards and forbids repair publication");
            }
        }
    }

    private static String canonicalForm(
            int schemaVersion,
            String planId,
            FaultBlastRadius blastRadius,
            boolean repairPublicationAllowed,
            int evaluationBudget,
            int evidenceBudget,
            List<FaultRule> rules) {
        StringBuilder canonical = new StringBuilder()
                .append(schemaVersion).append('|').append(planId).append('|')
                .append(blastRadius == null ? "" : blastRadius.name()).append('|')
                .append(repairPublicationAllowed).append('|')
                .append(evaluationBudget).append('|').append(evidenceBudget);
        if (rules != null) {
            rules.stream().sorted().forEach(rule -> canonical.append('\n')
                    .append(rule.canonicalForm()));
        }
        return canonical.toString();
    }

    static String hash(String value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    private static FaultInjectionException invalid(String message) {
        return new FaultInjectionException(FaultInjectionException.Code.INVALID_PLAN, message);
    }
}
