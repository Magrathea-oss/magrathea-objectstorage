# ADR 0047 — Bounded independent control-voter and replica-data lifecycle resilience

## Status

Accepted

- Decision date: 2026-07-16
- Evidence checked: 2026-07-17
- Requirement: `REQ-CLUSTER-041` (`@implemented-and-validated` for this exact bounded internal `Ability`)
- Evidence scope: current local working tree

Acceptance is limited to the fixed A/B/C lifecycle and publication-authority cases in this ADR. It does not accept the broad partition matrix in `REQ-CLUSTER-018`, complete EP-10, or complete the broader healing and cleanup scope in `REQ-CLUSTER-017`.

## Context

ADRs 0027 and 0028 establish the fixed A/B/C baseline: three Apache Ratis control voters, direct grpc-java replica transfer, stable UUID identities, UUID-bound mutual TLS, real filesystem persistence, `N=3`, `W=2`, no degraded writes, and payload exclusion from Ratis. ADR 0030 and `REQ-CLUSTER-040` separately validate deterministic bounded mutation inside an available replica-data server.

A co-located node has two distinct authorities. Its control voter contributes to Ratis quorum and consensus publication; its replica-data server accepts and durably acknowledges immutable payload artifacts. Stopping a complete node cannot prove that either role remains usable while the other is unavailable.

The existing production components already provide the required separation: real fixed-three-voter Ratis, `FileLocalArtifactStore`, grpc-java UUID-bound mTLS, `ClusterWriteCoordinator`, acknowledgement validation, compare-and-publish, and committed-state query. No production code change was required. The independent role handles and publication barrier are acceptance-harness orchestration over those components; they are not production authority, a membership mechanism, or a public fault API.

## Decision

### Fixed topology and independent role lifecycle

Retain exactly fixed members A, B, and C, with one stable UUID naming each co-located voter and replica-data role. The validation harness may stop and restart either role independently while preserving:

- fixed A/B/C control membership;
- stable UUIDs and UUID-bound certificates;
- control, object, temporary, identity, and runtime roots;
- configured role addresses;
- topology epoch `topology-1` and policy epoch `policy-1`;
- whole-object `N=3/W=2` with no degraded write or fallback target; and
- the exclusion of payload bytes from Ratis commands, logs, results, events, snapshots, counters, and lifecycle evidence.

Closing a data role does not remove or stop its voter. Closing a voter does not stop its data role. A role transition grants no acknowledgement, retry, membership, epoch, or publication authority.

### Publication authority

Only distinct, current-epoch, exact durable acknowledgements count toward `W=2`. A live voter cannot substitute for a missing data acknowledgement. Exact copied bytes and acknowledgements do not make an object authoritative; only a consensus-committed reference does.

The accepted behavior is:

| Case | Data outcome | Control/publication outcome |
|---|---|---|
| Normal A/B/C operation | A, B, and C provide three exact durable acknowledgements. | One reference generation commits and reads back. |
| B data unavailable | A and C provide exactly `W=2`; B provides no acknowledgement or artifact. | A/B/C control membership remains intact and one reference naming A and C commits and reads back. |
| B and C data unavailable | Only A provides one acknowledgement. | Preparation refuses below `W=2` before reference-command construction, Ratis proposal, or submission; no reference, generation, fallback, or success is created. |
| Exact A/B/C copies, then B and C voters stopped | Three complete artifacts exist, but only A remains as a control voter. | The publication barrier removes quorum before proposal. No command, submission, commit, reference, generation, or success is created; copied bytes remain non-authoritative. After B/C same-root voter restart, the committed-state query proves absence. |

The publication barrier is deterministic test orchestration at the production coordinator boundary. It observes completed transfers and accepted acknowledgements before reference construction, then performs the selected control-role action. It does not construct a reference, propose to Ratis, infer state from an exception, or provide an alternate commit path.

If submission might occur in a future case, its result remains uncertain until committed state is queried after quorum restoration. This accepted slice instead proves the required control-loss absence with a pre-submission barrier and same-root restart query.

### Bounds, retry, and preservation

Every role transition, readiness wait, replica RPC, barrier wait, committed-state query, and teardown has a five-second deadline. Replica payload frames remain bounded to 65,536 bytes, and an operation retries no more than once. Payload-free counters distinguish lifecycle transitions, active roles, transfers, acknowledgements, below-`W=2` refusals, reference commands, proposals, submissions, uncertain submissions, commits, queries, retained non-authoritative artifacts, and leaked resources.

After restoring the selected roles, one exact retry reuses the same operation and artifact identities. Existing exact artifacts and acknowledgements are replayed or deduplicated, and compare-and-publish creates at most one generation. Stable UUIDs, membership, epochs, roots, addresses, and bounded counters remain unchanged. Role restart alone creates no data or publication authority.

The ordinary all-available path and ADR 0030/`REQ-CLUSTER-040` behavior remain unchanged. Lifecycle controls are used only by validation and expose no S3, Admin, public gRPC, storage-engine object, membership, or generic network-fault API.

## Consequences

- Data durability and consensus publication authority are independently testable in the fixed topology.
- Healthy control quorum cannot manufacture a missing `W=2` data threshold, and complete replica bytes cannot manufacture a committed reference.
- Below-threshold refusal is observably pre-submission; the control-loss case proves authoritative absence through restored-quorum same-root query rather than timeout inference.
- Complete unreferenced artifacts may remain as safe, non-authoritative bytes. This slice grants no broad orphan discovery or reclamation authority.
- Existing production lifecycles suffice; the additional complexity is confined to deterministic acceptance orchestration and observation.
- `REQ-CLUSTER-041` is implemented and validated only for these fixed-role cases.
- `REQ-CLUSTER-018` remains `@not-implemented` for asymmetric packet-level directions, delay or reorder, stale leaders or split brain, duplicate live identity, repeated coordinator changes, two-node availability, dynamic membership, scale, and readiness.
- EP-10 and `REQ-CLUSTER-017` remain partial. No generalized partition tolerance or distributed production-readiness claim follows.

## Alternatives Considered

### Extend ADR 0030 with lifecycle actions

Not selected. ADR 0030 governs deterministic bounded replica-frame mutation. Role lifecycle and publication authority are separate concerns, and ADR 0030 remains unchanged.

### Stop complete nodes

Not selected for this decision. Complete-node stop conflates control-voter and replica-data availability and cannot prove the required split-role cases.

### Add production lifecycle or fault authority

Not selected. Existing independent component lifecycles are sufficient. Harness role controls and the publication barrier orchestrate semantic validation only and must not become a production, membership, S3, Admin, or alternate publication API.

### Build a packet-partition engine

Not selected. Directional loss, delay, reorder, stale leaders, split brain, duplicate identity, and arbitrary connectivity belong to the unimplemented broad `REQ-CLUSTER-018` scope.

### Degrade to `W=1`, select a fallback, or treat copied bytes as published

Not selected. Each would bypass the established `N=3/W=2` durability or consensus-publication boundary.

### Infer no commit from failure or timeout

Not selected. The accepted no-commit case is stopped before proposal and is verified by authoritative same-root restart query. Any possibly submitted future case must be reconciled by committed-state query.

## Evidence

Evidence checked on 2026-07-17 establishes the following for `REQ-CLUSTER-041`:

- The six source scenarios in `s3-reactive-api-adapter/src/test/features/specs/phase-ep10-three-node-cluster-mechanisms.feature` execute 107 expanded steps and pass with no failures. The focused Surefire artifact is `cluster-control-ratis-infrastructure/target/surefire-reports/TEST-com.example.magrathea.cluster.control.ratis.reqcluster041.ReqCluster041SplitRoleLifecycleCucumberTest.xml`; it records six selected scenarios from the shared feature.
- Semantic execution uses real fixed A/B/C Apache Ratis, three `FileLocalArtifactStore` instances, grpc-java replica servers and clients with UUID-bound mTLS, `ClusterWriteCoordinator`, and the publication barrier. It is not an in-memory or status-only substitute.
- Normal operation accepts three acknowledgements and commits one generation. With B data stopped, A+C satisfy exact `W=2` and publish while A/B/C control membership remains intact. With B+C data stopped, only A acknowledges and publication refuses before any reference construction, Ratis proposal, or submission.
- After exact A/B/C copies, stopping B/C voters leaves A without quorum before proposal. No committed reference is created, the copied artifacts remain non-authoritative, and restarting B/C voters from their same Ratis roots permits a committed-state query that proves absence.
- One exact retry after role restoration produces at most one generation and preserves operation/artifact identity, UUIDs, membership, topology and policy epochs, addresses, roots, acknowledgements, and bounded counters.
- The full `cluster-control-ratis-infrastructure` module result passes 1,557 tests. Focused `REQ-CLUSTER-040`, `REQ-CLUSTER-027`, `REQ-CLUSTER-023`, and `REQ-CLUSTER-024` validation plus coordination and data regressions also pass.
- The checked inventory records 556 sources and 91 runtime dependencies plus 2 test-only dependencies.
- No production code change was needed because the established components already have independent lifecycles. The added controls are test orchestration and observation, not production authority.
- The exact configured local 21-runner EP-10 focused selector through `REQ-CLUSTER-041` passed as one Maven command in 11:11 with `BUILD SUCCESS`. Complete output is recorded at `target/ci-ep10/req-cluster-008-015-021-041-focused-mechanisms-local.log`. No remote GitHub Actions result exists for this selector, and this ADR does not claim that remote CI is green.

This evidence is bounded to `REQ-CLUSTER-041`. It does not upgrade broad `REQ-CLUSTER-018`, `REQ-CLUSTER-017`, EP-10, scale, readiness, or production availability.

## Related Requirements

- `REQ-CLUSTER-041` — implemented and validated for the exact fixed A/B/C split-role lifecycle scope in this ADR.
- `REQ-CLUSTER-040` — implemented-and-validated deterministic replica-frame fault scope; preserved and not broadened.
- `REQ-CLUSTER-018` — remains `@not-implemented` for the broad partition and fault matrix.
- `REQ-CLUSTER-017` — remains `@partial`; this decision does not complete broad healing, rebalance, orphan cleanup, or lifecycle coverage.

## Related ADRs

- ADR 0027 — Authoritative cluster control plane and direct quorum data path.
- ADR 0028 — First three-node cluster implementation baseline.
- ADR 0030 — Deterministic storage-pipeline fault injection; unchanged and not broadened by this decision.
