# Workflow State Reconstruction

Operational reconstruction of the lost `bdd-java` session state after session reset.
This is **not** a requirements source of truth: shared Gherkin features and ADRs remain
authoritative. Do not commit this directory without explicit authorization.

## Machine-readable state

See [workflow-state.json](workflow-state.json) for exact baseline IDs/SHAs, phase
statuses, evidence hashes, model routes, pending tasks, blockers and constraints.

## Verified at reconstruction time (HEAD `586d94dc`)

| Item | SHA-256 | Status |
|---|---|---|
| `docs/adr/0105-...` | `187766d2…` | unchanged |
| `bootstrap-application/pom.xml` (base → current) | `711aa2c6…` → `cbe59680…` | +20 lines, opt-in isolated-fixture profile |
| POM binary patch | `2c1f0d1d…` | computed from `586d94dc` |
| ARC42 ch.2 constraints (current) | `fd31559c…` | +1 line, Testing Constraints note |
| Historical fixture root (64 files) | `b7ce67db…` | unchanged before/after |
| HA evidence tree (23 files) | `97ef3d74…` | unchanged before/after |
| Isolated run `20260912-192044-972` report | `f44d2cf9…` | 1 executed scenario passing |
| Isolated run `20260912-192224-252` report | `3e45f016…` | 1 executed scenario passing |

## Baselines

1. **CLUSTER-051-IDLE-SAFETY-001** (`d88f064b…`) — production young-upload expiry
   correction. DOMAIN ADMITTED, EARLY BLOCKED (protocol encoding/activation undecided).
   No production code changed.
2. **CLUSTER-057-BASELINE-ISOLATION-001** (`a271fca2…`) — fixture isolation
   prerequisite. DOMAIN/EARLY/PRODUCER/LATE admitted; independent review
   REVIEW_REQUIRED (only the formal provenance binding is missing; data verified).
3. **CLUSTER-051-PROTOCOL-DECISION-001** (`e9b4686c…`) — documentation-only ADR0107
   decision. DOMAIN ADMITTED; ADR not yet written.

## Re-activation steps (user commands)

```text
/multi-agent activate bdd-java
/multi-agent model inherit bdd-java-scaffolder   # gemma transport failed 3/3 pre-tool
```

Then execute pending tasks one at a time (see JSON): T1 provenance attestation
(1 tool), T2 independent review (1 call), T3 ADR0107 draft (bounded), T4 onward
only after user decision on the activation/operational choice.

## Task size policy (user mandate)

- One deliverable per delegation; 1-2 files; 3-5 tool calls stated up front.
- Reuse already-verified hashes; never rebuild to re-prove unchanged evidence.
- Stop and checkpoint on the first gate or model failure; no full-task relaunch.
- Provenance, ADR, Gherkin, implementation and acceptance are separate tasks.
