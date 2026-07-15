package com.example.magrathea.storageengine.fault.application;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Thread-safe schedule-independent schema-2 plan evaluator with bounded evidence. */
public final class DeterministicStorageFaultInjectionPort implements StorageFaultInjectionPort {
    private final FaultPlan plan;
    private final Map<String, Evaluated> evaluatedByEvent = new HashMap<>();
    private final Map<String, Integer> firesByRule = new HashMap<>();
    private final Map<String, FaultOutcome> outcomesByDecision = new HashMap<>();
    private final Map<String, FaultEvidence> evidenceByKey = new LinkedHashMap<>();

    DeterministicStorageFaultInjectionPort(FaultPlan plan) {
        this.plan = java.util.Objects.requireNonNull(plan, "plan");
    }

    public FaultPlan plan() {
        return plan;
    }

    @Override
    public synchronized FaultDecision evaluate(FaultEvent event) {
        java.util.Objects.requireNonNull(event, "event");
        Evaluated previous = evaluatedByEvent.get(event.eventId());
        if (previous != null) {
            if (!previous.event().equals(event)) {
                throw new FaultInjectionException(FaultInjectionException.Code.EVENT_ID_CONFLICT,
                        "one event ID cannot identify different logical coordinates");
            }
            return previous.decision();
        }
        if (evaluatedByEvent.size() >= plan.evaluationBudget()) {
            throw new FaultInjectionException(FaultInjectionException.Code.BUDGET_EXHAUSTED,
                    "fault evaluation budget exhausted");
        }

        FaultRule rule = plan.ruleFor(event);
        FaultDecision decision;
        if (rule == null) {
            String decisionId = FaultPlan.hash(plan.canonicalHash() + "|NO_RULE|"
                    + event.canonicalForm());
            decision = new FaultDecision.NoFault(decisionId);
            addEvidence(decisionEvidence(event, null, decision));
        } else {
            int fires = firesByRule.getOrDefault(rule.ruleId(), 0);
            if (fires >= rule.maximumFireCount()) {
                throw new FaultInjectionException(FaultInjectionException.Code.BUDGET_EXHAUSTED,
                        "fault rule fire budget exhausted");
            }
            String decisionId = FaultPlan.hash(plan.canonicalHash() + '|' + rule.ruleId()
                    + '|' + event.canonicalForm());
            decision = new FaultDecision.Fire(decisionId, plan.planId(), plan.canonicalHash(),
                    rule.ruleId(), rule.action(), rule.target(), rule.absoluteOffset(),
                    rule.xorMask(), fires + 1);
            firesByRule.put(rule.ruleId(), fires + 1);
            addEvidence(decisionEvidence(event, rule, decision));
        }
        evaluatedByEvent.put(event.eventId(), new Evaluated(event, decision));
        return decision;
    }

    @Override
    public synchronized void recordOutcome(FaultOutcome outcome) {
        java.util.Objects.requireNonNull(outcome, "outcome");
        Evaluated evaluated = evaluatedByEvent.values().stream()
                .filter(candidate -> candidate.decision().decisionId().equals(outcome.decisionId()))
                .findFirst().orElseThrow(() -> new FaultInjectionException(
                        FaultInjectionException.Code.EVIDENCE_CONFLICT,
                        "outcome does not reference an evaluated decision"));
        FaultOutcome prior = outcomesByDecision.get(outcome.decisionId());
        if (prior != null) {
            if (!prior.equals(outcome)) {
                throw new FaultInjectionException(FaultInjectionException.Code.EVIDENCE_CONFLICT,
                        "one decision cannot have conflicting outcomes");
            }
            return;
        }
        FaultRule rule = plan.ruleFor(evaluated.event());
        addEvidence(outcomeEvidence(evaluated.event(), rule, evaluated.decision(), outcome));
        outcomesByDecision.put(outcome.decisionId(), outcome);
    }

    @Override
    public synchronized List<FaultEvidence> evidence() {
        return evidenceByKey.values().stream().sorted().toList();
    }

    public synchronized int evaluationCount() {
        return evaluatedByEvent.size();
    }

    public synchronized int fireCount(String ruleId) {
        return firesByRule.getOrDefault(ruleId, 0);
    }

    private void addEvidence(FaultEvidence evidence) {
        String key = evidence.decisionId() + '|' + evidence.phase();
        FaultEvidence prior = evidenceByKey.get(key);
        if (prior != null && !prior.equals(evidence)) {
            throw new FaultInjectionException(FaultInjectionException.Code.EVIDENCE_CONFLICT,
                    "deterministic evidence key has conflicting content");
        }
        if (prior == null && evidenceByKey.size() >= plan.evidenceBudget()) {
            throw new FaultInjectionException(
                    FaultInjectionException.Code.EVIDENCE_CAPACITY_EXHAUSTED,
                    "fault evidence budget exhausted");
        }
        evidenceByKey.putIfAbsent(key, evidence);
    }

    private FaultEvidence decisionEvidence(
            FaultEvent event, FaultRule rule, FaultDecision decision) {
        return evidence(event, rule, decision, FaultEvidence.Phase.DECISION, null);
    }

    private FaultEvidence outcomeEvidence(
            FaultEvent event, FaultRule rule, FaultDecision decision, FaultOutcome outcome) {
        return evidence(event, rule, decision, FaultEvidence.Phase.OUTCOME, outcome.code());
    }

    private FaultEvidence evidence(
            FaultEvent event,
            FaultRule rule,
            FaultDecision decision,
            FaultEvidence.Phase phase,
            FaultOutcomeCode outcomeCode) {
        FaultDecision.Fire fire = decision instanceof FaultDecision.Fire value ? value : null;
        return new FaultEvidence(FaultPlan.SCHEMA_VERSION, plan.planId(),
                plan.canonicalHash(), rule == null ? "none" : rule.ruleId(),
                decision.decisionId(), phase, decision.status(), outcomeCode,
                event.semanticPoint(), rule == null ? null : rule.action(), event.operationId(),
                FaultPlan.hash(event.target().canonicalIdentity()), event.target().stripeIndex(),
                event.target().shardIndex(), rule == null ? -1 : rule.absoluteOffset(),
                fire == null ? 0 : fire.fireOrdinal());
    }

    private record Evaluated(FaultEvent event, FaultDecision decision) { }
}
