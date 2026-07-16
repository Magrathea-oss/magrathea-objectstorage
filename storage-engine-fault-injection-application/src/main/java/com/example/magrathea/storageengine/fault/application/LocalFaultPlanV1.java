package com.example.magrathea.storageengine.fault.application;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;

/** Canonical immutable schema-1 local pipeline plan with concrete finite budgets. */
public record LocalFaultPlanV1(
        int schemaVersion,
        String planId,
        String canonicalHash,
        int operationBudget,
        int evaluationBudget,
        int evidenceBudget,
        List<LocalFaultRuleV1> rules) {

    public static final int SCHEMA_VERSION = 1;
    public static final int MAX_ACTIVE_PLANS = 1;
    public static final int MAX_RULES = 8;
    public static final int MAX_OPERATIONS = 16;
    public static final int MAX_EVALUATIONS = 64;
    public static final int MAX_EVIDENCE = 128;
    public static final int MAX_FIRES_PER_RULE = 4;

    public LocalFaultPlanV1 {
        if (schemaVersion != SCHEMA_VERSION) {
            throw new FaultInjectionException(FaultInjectionException.Code.REJECTED_UNKNOWN_SCHEMA,
                    "only local pipeline fault schema 1 is supported");
        }
        planId = LocalFaultRuleV1.opaque(planId, "plan ID", 64);
        if (operationBudget < 1 || operationBudget > MAX_OPERATIONS
                || evaluationBudget < 1 || evaluationBudget > MAX_EVALUATIONS
                || evidenceBudget < 1 || evidenceBudget > MAX_EVIDENCE) {
            throw new FaultInjectionException(FaultInjectionException.Code.REJECTED_INVALID_BUDGET,
                    "schema-1 budgets must be positive and within closed limits");
        }
        if (rules == null || rules.isEmpty() || rules.size() > MAX_RULES) {
            throw new FaultInjectionException(FaultInjectionException.Code.REJECTED_INVALID_BUDGET,
                    "schema-1 plan requires between one and eight rules");
        }
        rules = rules.stream().sorted().toList();
        Set<String> ruleIds = new HashSet<>();
        Set<String> coordinates = new HashSet<>();
        Set<String> operations = new HashSet<>();
        for (LocalFaultRuleV1 rule : rules) {
            if (!ruleIds.add(rule.ruleId()) || !coordinates.add(rule.canonicalForm())) {
                throw new FaultInjectionException(FaultInjectionException.Code.REJECTED_DUPLICATE_ID,
                        "duplicate rule identity or canonical coordinate");
            }
            operations.add(rule.operationId());
        }
        if (operations.size() > operationBudget) {
            throw new FaultInjectionException(FaultInjectionException.Code.REJECTED_INVALID_BUDGET,
                    "operation identities exceed the finite plan budget");
        }
        String computed = hash(canonicalForm(schemaVersion, planId, operationBudget,
                evaluationBudget, evidenceBudget, rules));
        if (canonicalHash == null || !canonicalHash.equals(computed)) {
            throw new FaultInjectionException(FaultInjectionException.Code.REJECTED_NON_CANONICAL_HASH,
                    "declared plan hash does not match canonical schema-1 UTF-8 bytes");
        }
    }

    public static LocalFaultPlanV1 create(
            String planId, int operationBudget, int evaluationBudget, int evidenceBudget,
            List<LocalFaultRuleV1> rules) {
        List<LocalFaultRuleV1> ordered = rules == null ? List.of()
                : rules.stream().sorted().toList();
        String canonical = canonicalForm(SCHEMA_VERSION, planId, operationBudget,
                evaluationBudget, evidenceBudget, ordered);
        return new LocalFaultPlanV1(SCHEMA_VERSION, planId, hash(canonical), operationBudget,
                evaluationBudget, evidenceBudget, ordered);
    }

    public byte[] canonicalBytes() {
        return canonicalForm(schemaVersion, planId, operationBudget, evaluationBudget,
                evidenceBudget, rules).getBytes(StandardCharsets.UTF_8);
    }

    LocalFaultRuleV1 ruleFor(LocalFaultEventV1 event) {
        return rules.stream().filter(rule -> rule.matches(event)).findFirst().orElse(null);
    }

    static String canonicalForm(
            int schemaVersion, String planId, int operationBudget, int evaluationBudget,
            int evidenceBudget, List<LocalFaultRuleV1> rules) {
        StringBuilder value = new StringBuilder().append(schemaVersion).append('|')
                .append(planId).append('|').append(operationBudget).append('|')
                .append(evaluationBudget).append('|').append(evidenceBudget);
        if (rules != null) {
            rules.stream().sorted().forEach(rule -> value.append('\n').append(rule.canonicalForm()));
        }
        return value.toString();
    }

    static String hash(String value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }
}
