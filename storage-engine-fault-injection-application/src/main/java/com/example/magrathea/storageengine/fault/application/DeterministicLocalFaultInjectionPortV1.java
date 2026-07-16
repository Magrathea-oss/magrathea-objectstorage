package com.example.magrathea.storageengine.fault.application;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Thread-safe schedule-independent schema-1 evaluator with mandatory bounded evidence. */
public final class DeterministicLocalFaultInjectionPortV1 implements StorageFaultInjectionPort {
    private final LocalFaultPlanV1 plan;
    private final RequiredEvidenceSink evidenceSink;
    private final Map<String, Evaluated> evaluatedByEvent = new HashMap<>();
    private final Map<String, Integer> firesByRule = new HashMap<>();
    private final Map<String, LocalFaultOutcomeV1> outcomesByDecision = new HashMap<>();
    private final Map<String, LocalFaultEvidenceV1> evidenceByKey = new LinkedHashMap<>();

    public DeterministicLocalFaultInjectionPortV1(LocalFaultPlanV1 plan) {
        this(plan, RequiredEvidenceSink.inMemory());
    }

    public DeterministicLocalFaultInjectionPortV1(
            LocalFaultPlanV1 plan, RequiredEvidenceSink evidenceSink) {
        this.plan = java.util.Objects.requireNonNull(plan, "plan");
        this.evidenceSink = java.util.Objects.requireNonNull(evidenceSink, "evidenceSink");
    }

    public LocalFaultPlanV1 localPlan() { return plan; }

    @Override
    public FaultDecision evaluate(FaultEvent event) {
        throw new FaultInjectionException(FaultInjectionException.Code.UNSUPPORTED_SCHEMA,
                "schema-2 events are not configured on this schema-1 port");
    }

    @Override
    public void recordOutcome(FaultOutcome outcome) {
        throw new FaultInjectionException(FaultInjectionException.Code.UNSUPPORTED_SCHEMA,
                "schema-2 outcomes are not configured on this schema-1 port");
    }

    @Override
    public List<FaultEvidence> evidence() { return List.of(); }

    @Override
    public synchronized LocalFaultDecisionV1 evaluate(LocalFaultEventV1 event) {
        java.util.Objects.requireNonNull(event, "event");
        Evaluated prior = evaluatedByEvent.get(event.eventId());
        if (prior != null) {
            if (!prior.event().equals(event)) {
                throw new FaultInjectionException(FaultInjectionException.Code.EVENT_ID_CONFLICT,
                        "REJECTED_EVENT_ID_CONFLICT");
            }
            return prior.decision();
        }
        if (evaluatedByEvent.size() >= plan.evaluationBudget()) {
            throw new FaultInjectionException(FaultInjectionException.Code.BUDGET_EXHAUSTED,
                    "schema-1 evaluation budget exhausted");
        }
        long operationCount = evaluatedByEvent.values().stream()
                .map(value -> value.event().operationId()).distinct().count();
        boolean operationSeen = evaluatedByEvent.values().stream()
                .anyMatch(value -> value.event().operationId().equals(event.operationId()));
        if (!operationSeen && operationCount >= plan.operationBudget()) {
            throw new FaultInjectionException(FaultInjectionException.Code.BUDGET_EXHAUSTED,
                    "schema-1 operation budget exhausted");
        }

        LocalFaultRuleV1 rule = plan.ruleFor(event);
        String decisionId = LocalFaultPlanV1.hash(plan.canonicalHash() + '|'
                + (rule == null ? "NO_RULE" : rule.ruleId()) + '|' + event.canonicalForm());
        LocalFaultDecisionV1 decision;
        if (rule == null) {
            decision = new LocalFaultDecisionV1.NoFault(decisionId);
        } else if (rule.absoluteOffset() >= event.representationLength()) {
            decision = new LocalFaultDecisionV1.Skipped(decisionId, plan.planId(),
                    plan.canonicalHash(), rule.ruleId(), rule.action(), rule.representation(),
                    rule.absoluteOffset(), LocalFaultDecisionV1.SkipReason.COORDINATE_OUT_OF_RANGE);
        } else {
            int fires = firesByRule.getOrDefault(rule.ruleId(), 0);
            if (fires >= rule.maximumFireCount()) {
                throw new FaultInjectionException(FaultInjectionException.Code.BUDGET_EXHAUSTED,
                        "schema-1 rule fire budget exhausted");
            }
            decision = new LocalFaultDecisionV1.Fire(decisionId, plan.planId(),
                    plan.canonicalHash(), rule.ruleId(), rule.action(), rule.representation(),
                    rule.targetId(), rule.occurrence(), rule.absoluteOffset(), rule.bitIndex(),
                    rule.xorMask(), rule.maximumFireCount(), fires + 1);
        }

        LocalFaultEvidenceV1 evidence = decisionEvidence(event, rule, decision);
        appendRequired(evidence);
        evaluatedByEvent.put(event.eventId(), new Evaluated(event, decision));
        if (decision instanceof LocalFaultDecisionV1.Fire) {
            firesByRule.merge(rule.ruleId(), 1, Integer::sum);
        }
        return decision;
    }

    @Override
    public synchronized void recordOutcome(LocalFaultOutcomeV1 outcome) {
        java.util.Objects.requireNonNull(outcome, "outcome");
        Evaluated evaluated = evaluatedByEvent.values().stream()
                .filter(value -> value.decision().decisionId().equals(outcome.decisionId()))
                .findFirst().orElseThrow(() -> new FaultInjectionException(
                        FaultInjectionException.Code.EVIDENCE_CONFLICT,
                        "outcome does not reference an evaluated schema-1 decision"));
        LocalFaultOutcomeV1 prior = outcomesByDecision.get(outcome.decisionId());
        if (prior != null) {
            if (!prior.equals(outcome)) {
                throw new FaultInjectionException(FaultInjectionException.Code.EVIDENCE_CONFLICT,
                        "one decision cannot have conflicting local outcomes");
            }
            return;
        }
        LocalFaultRuleV1 rule = plan.ruleFor(evaluated.event());
        appendRequired(outcomeEvidence(evaluated.event(), rule, evaluated.decision(), outcome));
        outcomesByDecision.put(outcome.decisionId(), outcome);
    }

    @Override
    public synchronized List<LocalFaultEvidenceV1> localEvidence() {
        return evidenceByKey.values().stream().sorted().toList();
    }

    public synchronized int localEvaluationCount() { return evaluatedByEvent.size(); }
    public synchronized int localFireCount(String ruleId) {
        return firesByRule.getOrDefault(ruleId, 0);
    }

    private void appendRequired(LocalFaultEvidenceV1 evidence) {
        String key = evidence.decisionId() + '|' + evidence.phase();
        LocalFaultEvidenceV1 prior = evidenceByKey.get(key);
        if (prior != null) {
            if (!prior.equals(evidence)) {
                throw new FaultInjectionException(FaultInjectionException.Code.EVIDENCE_CONFLICT,
                        "canonical evidence key has conflicting content");
            }
            return;
        }
        if (evidenceByKey.size() >= plan.evidenceBudget()) {
            throw unavailable(null);
        }
        try {
            evidenceSink.append(evidence);
        } catch (RuntimeException failure) {
            throw unavailable(failure);
        }
        evidenceByKey.put(key, evidence);
    }

    private static FaultInjectionException unavailable(Throwable cause) {
        String message = "REQUIRED_EVIDENCE_UNAVAILABLE";
        return cause == null
                ? new FaultInjectionException(FaultInjectionException.Code.REQUIRED_EVIDENCE_UNAVAILABLE,
                        message)
                : new FaultInjectionException(FaultInjectionException.Code.REQUIRED_EVIDENCE_UNAVAILABLE,
                        message, cause);
    }

    private LocalFaultEvidenceV1 decisionEvidence(
            LocalFaultEventV1 event, LocalFaultRuleV1 rule, LocalFaultDecisionV1 decision) {
        return evidence(event, rule, decision, LocalFaultEvidenceV1.Phase.DECISION, null);
    }

    private LocalFaultEvidenceV1 outcomeEvidence(
            LocalFaultEventV1 event, LocalFaultRuleV1 rule, LocalFaultDecisionV1 decision,
            LocalFaultOutcomeV1 outcome) {
        return evidence(event, rule, decision, LocalFaultEvidenceV1.Phase.OUTCOME, outcome);
    }

    private LocalFaultEvidenceV1 evidence(
            LocalFaultEventV1 event, LocalFaultRuleV1 rule, LocalFaultDecisionV1 decision,
            LocalFaultEvidenceV1.Phase phase, LocalFaultOutcomeV1 outcome) {
        LocalFaultDecisionV1.Fire fire = decision instanceof LocalFaultDecisionV1.Fire value
                ? value : null;
        LocalFaultDecisionV1.Skipped skipped = decision instanceof LocalFaultDecisionV1.Skipped value
                ? value : null;
        return new LocalFaultEvidenceV1(LocalFaultPlanV1.SCHEMA_VERSION, plan.planId(),
                plan.canonicalHash(), rule == null ? "none" : rule.ruleId(),
                decision.decisionId(), phase, decision.status(),
                skipped == null ? null : skipped.reason(), event.semanticPoint(),
                event.representation(), rule == null ? null : rule.action(), event.operationId(),
                event.targetId(), event.retryAttempt(), event.occurrence(),
                rule == null ? -1 : rule.absoluteOffset(), rule == null ? -1 : rule.bitIndex(),
                rule == null ? 0 : rule.xorMask(), rule == null ? 0 : rule.maximumFireCount(),
                fire == null ? 0 : fire.fireOrdinal(),
                outcome == null ? null : outcome.actionOutcome(),
                outcome == null ? null : outcome.pipelineOutcome());
    }

    @FunctionalInterface
    public interface RequiredEvidenceSink {
        void append(LocalFaultEvidenceV1 evidence);
        static RequiredEvidenceSink inMemory() { return evidence -> { }; }
    }

    private record Evaluated(LocalFaultEventV1 event, LocalFaultDecisionV1 decision) { }
}
