# ADR 0053 — Bounded total Ratis target-ingress isolation and no-split-brain recovery

## Status

Accepted

- Decision date: 2026-07-19
- Evidence checked: 2026-07-19
- Architectural content: Implementation-informed
- Requirement: `REQ-CLUSTER-047` (`@implemented-and-validated` for this exact bounded internal `Ability`)
- Source baseline commit: `83c5227a3923873ac5b930a508dc51f06e2784e0`
- Evidence scope: current local working tree and focused `REQ-CLUSTER-047` semantic artifacts

Acceptance is limited to the exact test-only total-target-isolation sequence validated by 6 source scenarios / 6 selected executions / 133 passing expanded steps. Three actual continuously running Apache Ratis `RaftServer` voters are isolated behind target-ingress proxies; finite complete correlated samples after old A steps down observe zero leader-ready voters and never more than one. This is finite sampled no-broad-split-brain evidence, not proof about unsampled instants, arbitrary partitions, production availability, or generalized split-brain tolerance. Broad `REQ-CLUSTER-018` remains `@not-implemented`; `REQ-CLUSTER-017` and EP-10 remain `@partial`. Production and C4 remain unchanged.

The exact configured current-tree selector contains 27 unique runners, including `ReqCluster047TotalIsolationCucumberTest`, and passed locally under a user-confirmed systemd sleep inhibitor with `BUILD SUCCESS` after 16:27. All 27 unique expected Surefire runner reports are present with zero failures and zero errors at `target/ci-ep10/req-cluster-008-015-021-047-focused-mechanisms-local.log`. This combined gate corroborates bounded regression compatibility but does not broaden `REQ-CLUSTER-047` beyond its focused semantic evidence. No remote result exists, and remote CI is not claimed green.

## Context

[ADR 0027](0027-authoritative-cluster-control-plane-and-direct-quorum-data-path.md) establishes consensus-committed reference authority, quorum publication, and payload exclusion from Ratis. [ADR 0028](0028-first-three-node-cluster-implementation-baseline.md) establishes fixed A/B/C, stable UUID identities, UUID-bound mutual TLS, and separate Ratis control and grpc-java replica-data paths. [ADR 0051](0051-bounded-test-only-tls-transparent-ratis-peer-routing-target-ingress-tcp-proxies.md) accepts the test-only proxy-addressed cluster of three real `RaftServer` voters and its target-wide TLS-transparent opaque peer-ingress controls. [ADR 0052](0052-bounded-network-induced-ratis-leader-transition-and-stale-old-leader-fencing.md) reuses that harness for one bounded transition while A target ingress remains reachable by B or C.

This decision addresses a different topology. Stable leader A is first established with A, B, and C running and every target ingress in `FORWARD`. The harness then changes the A, B, and C target ingresses to target-wide `DISCARD` and closes every existing peer connection. Each voter can still run, change term, and become a candidate, but no voter can receive peer traffic from another voter and therefore no voter can reach the required two-voter (`W=2`) majority.

This is **total target-ingress isolation**. It does not create two connected components and does not apply a source-specific source-to-target filter. It isolates all three advertised peer targets independently while retaining the three running voter processes and direct client endpoints.

Within this ADR, “no-split-brain recovery” means only the following bounded oracle: after a finite election timeout, complete repeated samples observe zero leader-ready voters; no complete sample observes simultaneous leaders; and, after all routes are restored, ordinary Apache Ratis recovery converges to one sole leader. It is not a broad claim about arbitrary split brain, long partitions, production availability, or every instant between finite samples.

## Decision

### Reuse only the accepted test harness and routing seam

`REQ-CLUSTER-047` uses the accepted ADR 0051/0052 test-source harness. It instantiates three real Apache Ratis `RaftServer` voters with the production `ClusterControlStateMachine`, codec, fixed group ID, stable A/B/C peer UUIDs, UUID-bound mTLS, identity persistence, snapshots, and filesystem semantics.

The reused address boundary remains:

| Concern | A | B | C | Routing |
|---|---:|---:|---:|---|
| Peer target proxy | `30801` | `30802` | `30803` | The only fault-controlled routes |
| Direct Ratis server backend | `19801` | `19802` | `19803` | Direct behind the matching target proxy |
| Direct Ratis client | `19701` | `19702` | `19703` | Direct and independently pinnable |
| Direct Ratis admin | `19601` | `19602` | `19603` | Direct; not fault-controlled |
| Replica data | `19901` | `19902` | `19903` | Direct; not fault-controlled |
| Filesystem roots | Per-voter test roots | Per-voter test roots | Per-voter test roots | Direct; never proxied |

Only peer target proxies `30801/30802/30803` may be controlled. Client, admin, server-backend, replica-data, and filesystem routes remain direct. Exactly three voters remain running. No voter stop, membership operation, TLS identity change, production source change, API change, startup change, configuration change, or C4 boundary follows.

The proxies remain TLS-transparent and protocol-opaque. They may forward or discard arbitrary TCP stream chunks, but must not terminate TLS, present identity, decrypt traffic, parse or classify TLS, HTTP/2, gRPC, protobuf, Apache Ratis, Raft, heartbeat, vote, append, snapshot, request, response, command, or payload content. Proxy state and counters have no leader, term, majority, append, apply, commit, reference, or client-outcome authority.

### Establish stable A before activating total isolation

The validated sequence begins only after a fail-closed baseline oracle establishes:

- A, B, and C are all running;
- all three target ingresses are `FORWARD`;
- every existing target-proxy binding points to its exact direct backend;
- A is the sole stable leader at a recorded baseline term; and
- no publication for the selected operation identity exists.

Exact A/B/C payload copies and exact durable acknowledgements may be prepared before isolation. They remain non-authoritative because no object-reference generation has yet committed.

### Activate total target-ingress discard and close existing connections

One operation-bound control transition changes the A, B, and C target ingresses to `DISCARD`. Activation is complete only when all three exact route controls report `DISCARD` and every peer connection accepted before or during the transition has been closed on both sides. Closing the existing connections is mandatory so an already-established peer stream cannot bypass the new route state.

The transition must fail closed if a target, proxy, backend, direction, experiment, attempt, or connection binding is missing, stale, duplicate, or conflicting. The bounded isolation observation cannot begin from a mixed `FORWARD`/`DISCARD` topology. New peer connections accepted during total isolation must remain subject to target-wide discard and cannot carry opaque bytes to any real server backend.

This control is target-wide for each advertised A, B, or C peer target. It is not a source-specific pair filter, IP-packet filter, firewall, or two-component partition. With all three target ingresses discarding, every voter can communicate only with itself for election and replication purposes; no voter can reach the two-voter (`W=2`) majority.

### Permit one uncertain local append but no apply, commit, reference, or success

Immediately after all three target ingresses report `DISCARD` and the existing peer connections are closed, but before waiting for old A to step down, submit one and only one publication attempt pinned to A's direct client endpoint. The attempt uses the exact prepared operation, artifact, acknowledgement set, and expected generation through the actual Apache Ratis client and ordinary production command/state-machine path. It may reach A while A still considers itself leader and may append locally before or during term and candidate evolution. Its client result must be non-success and belongs to the same closed actual-Ratis outcome categories defined below.

A local append is uncertain and non-authoritative. During an explicit stable one-second committed-state observation within the bounded total-isolation window:

- no command may reach a two-voter majority or commit;
- the selected publication command must not apply at A, B, or C;
- no client may receive success;
- each `ClusterControlStateMachine` must remain without the selected object-reference generation; and
- the exact A/B/C payload copies and acknowledgements must remain non-authoritative.

A timeout, `NotLeader`, `quorum-unavailable`, local log position, candidate term, proxy byte count, or absence in one voter's state cannot prove permanent failure or authoritative absence. Restoration may allow an uncertain local append to replicate and commit later.

### Require a bounded zero-leader observation without freezing terms

After activation, wait at least one explicitly configured finite election-timeout bound before evaluating the no-majority state. Old leader A must have stepped down through ordinary Apache Ratis behavior. A harness flag, elapsed time alone, proxy counters, or a synthesized role cannot substitute for observing A as nonleader.

Over a finite observation window, sample A, B, and C repeatedly at a fixed finite cadence. Each complete correlated sample must establish:

- all three voters are still running;
- zero voters are leader-ready;
- A is not leader;
- no two voters report leadership simultaneously; and
- no voter has observed support sufficient for a two-voter majority.

Terms may increase, candidates may change, votes may be retried, and individual voters may report different current terms while isolation continues. The oracle must not require a frozen term or a stable candidate. An incomplete, stale, unbound, late, or contradictory sample fails closed rather than being interpreted as zero leadership.

The observation is finite and sampled. It makes no request-success, latency, availability, stable-term, eventual-election, or production failover promise during total isolation.

### Exercise actual Apache Ratis outcomes at every direct client endpoint

After the bounded no-leader condition is established, issue exact leader-required requests independently pinned to direct client endpoints A `19701`, B `19702`, and C `19703`. These endpoint probes are not additional publication retries and must not use a direct state-machine shortcut, harness-synthesized result, proxy-derived result, or fallback to another peer.

Each request must exercise the actual Apache Ratis client/server path and produce non-success within its own finite deadline. The closed set of allowed recorded outcome categories is exactly:

1. `NotLeader without an authoritative suggested leader`;
2. `timeout`; or
3. `quorum-unavailable`.

For `NotLeader without an authoritative suggested leader`, an absent suggestion is allowed. A peer suggestion present in an actual Ratis result may be recorded only as non-authoritative because the complete cluster oracle has established no leader-ready voter; it must not be followed, upgraded to authority, or used to infer availability. One endpoint's result cannot establish the outcome, leader, term, or authority of another endpoint.

A success, synthetic success, unbounded wait, unclassified exception, fallback routing, authoritative leader suggestion, committed command, or outcome inferred solely from proxy state fails the bounded scenario. Evidence records the structured actual Ratis outcome type and exactly one allowed category, without free-form exception text or payload content.

### Restore, recover through ordinary Ratis, reconcile, and replay once

Restore A, B, and C target ingresses to `FORWARD` idempotently. Restoration must close discard-era connections, permit only newly bound forwarding connections, and leave all three target-to-backend bindings exact. Repeating restoration must create no vote, leader, request, acknowledgement, copy, command, commit, retry, generation, or publication authority.

Without forced leadership, synthetic election, voter restart, leadership transfer, or membership change, ordinary Apache Ratis recovery must converge within a finite deadline to exactly one sole leader in `{A, B, C}`. Every complete recovery sample must reject simultaneous leaders, and all three voters must remain running.

After sole-leader convergence, resolve the uncertain publication attempt from consensus-committed state before assigning meaning to its client outcome. Then replay exactly once with the same operation identity, artifact identity, acknowledgement identities, and expected generation. Whether restoration commits a pending local append or the replay performs the commit:

- at most one authoritative object-reference generation may exist;
- the authoritative result, if created, is generation 1;
- no payload may be recopied;
- no acknowledgement may be recreated or duplicated;
- no generation 2 may be created; and
- no duplicate command or publication authority may arise.

The committed-state result is authoritative; the earlier client result, local append, proxy observation, and leadership sample are not.

### Validated semantic scenarios

The implemented-and-validated internal `REQ-CLUSTER-047` Ability is bounded to these responsibilities:

1. **Stable forwarding baseline.** Three real voters run, all target ingresses forward, sole leader A is stable, direct-route boundaries are exact, and the selected operation has no committed reference.
2. **Total target-ingress activation.** A/B/C target ingresses all discard, all existing peer connections close, and no mixed route state or source-specific filter is accepted.
3. **Prepared-copy publication safety.** Immediately after total isolation, exact A/B/C copies and acknowledgements plus one publication attempt pinned to old A may leave an uncertain local append, but no command applies or commits, no client succeeds, and all selected state-machine references remain absent during the stable one-second committed-state observation.
4. **Bounded no-majority observation.** After the finite election timeout, old A has stepped down and repeated complete samples observe zero leader-ready voters, never simultaneous leaders, and all voters still running while terms and candidates may evolve.
5. **Actual pinned endpoint outcomes.** Exact A/B/C direct-client requests independently produce only `NotLeader without an authoritative suggested leader`, `timeout`, or `quorum-unavailable`; no synthetic result, fallback, inferred authority, success, or command commit is accepted.
6. **Ordinary sole-leader recovery.** Idempotent restoration of all three routes and fresh peer connections allow ordinary Ratis to converge to exactly one leader with all voters running and no simultaneous-leader sample.
7. **Committed-state reconciliation and exact replay.** Resolve the pending attempt from committed state, replay the exact same operation identity once, and obtain at most generation 1 with no payload recopy, duplicate acknowledgement, duplicate authority, or generation 2.
8. **Deterministic controls and scope.** Exact bindings, finite deadlines and capacities, payload-free evidence, complete restoration, deterministic teardown, and zero owned-resource leaks hold, while every explicit exclusion remains outside the claim.

Six executable source scenarios cover these responsibilities in 133 passing expanded steps.

### Deterministic controls, evidence, and resource ownership

Every control and observation must bind the exact experiment, scenario, voter, target, proxy listener, direct backend, accepted connection, direction, route state, baseline term, sample number, request, client attempt, operation identity, artifact identity, acknowledgement identity, expected generation, and deadline. Missed, duplicate, stale, incomplete, or conflicting coordinates fail closed without retargeting, fallback, inferred success, or inferred authority.

Every election wait, repeated sample, direct request, publication attempt, committed-state query, recovery observation, replay, convergence check, route transition, connection close, and teardown has an explicit finite deadline. Listeners, accepted sockets, both pump directions, buffers, queues, tasks, timers, clients, executors, observations, and retained records have finite capacities and one deterministic owner.

Evidence must remain payload-free. It may contain only bounded structured coordinates, route and resource counts, voter/term/sample facts, actual outcome categories, indexes, generations, and authority results needed by the oracle. It must not contain opaque byte excerpts, TLS plaintext, Ratis command content, object payloads, bucket or object keys, filesystem paths, headers, credentials, certificates, keys, secrets, or free-form exception text.

Teardown runs after success, failure, timeout, or cancellation. It restores all three target ingresses idempotently, closes both sides of every accepted connection and every listener, cancels bounded pumps/tasks/timers, closes clients and executors, releases all observations, and reports zero owned-resource leaks. Teardown and restoration grant no semantic authority.

### Explicit scope and exclusions

This decision is total target-ingress isolation of A, B, and C. It is not a two-component partition, source-specific partition, pair filter, voter stop, or production availability claim.

This decision does not implement, validate, or promise:

- long partitions, arbitrary partition duration, or behavior outside the finite observation and recovery deadlines;
- source-specific source-to-target pair filters, pair matrices, two-component partitions, IP-packet filtering, or firewall semantics;
- delayed, reordered, duplicated, or mutated bytes, packets, TLS records, Ratis messages, commands, requests, or responses;
- selective response loss or protocol/message-aware fault control;
- Byzantine behavior, malicious voters, forged outcomes, equivocation, or arbitrary state corruption;
- duplicate live identity, node-identity changes, TLS identity or trust changes, certificate rotation, or key changes;
- membership admission, replacement, promotion, demotion, removal, joint consensus, or topology expansion;
- voter lifecycle changes, process crash/restart, forced leadership, leadership transfer, or arbitrary repeated recovery cycles;
- scale, capacity, readiness, two-node availability, production failover, production activation, production chaos, or a production/Admin/S3/fault-control API;
- a broad split-brain claim, proof over unsampled instants, generalized partition tolerance, or completion of broad `REQ-CLUSTER-018`;
- completion of broad `REQ-CLUSTER-017` or EP-10.

No C4 change follows because the reused harness, proxies, controls, samplers, and outcome oracle remain test-source seams rather than stable production components, interfaces, trust boundaries, containers, or deployment units.

## Consequences

- The validated slice distinguishes total loss of every peer target ingress from ADR 0051's follower-ingress cases and ADR 0052's reachable-A two-voter election path.
- All three voters remain running, but each can receive only its own vote and therefore cannot reach the two-voter majority required for leader-ready authority or command commit.
- A bounded repeated-sample oracle can require old A to step down and can reject simultaneous leaders without requiring terms or candidates to stop evolving.
- Direct A/B/C client probes exercise actual Apache Ratis non-success rather than proxy-derived or synthesized outcomes, while granting no availability or leader-authority inference.
- Exact durable payload copies and acknowledgements remain non-authoritative during isolation; one local append can remain uncertain without applying or committing.
- Route restoration may cause the pending entry to commit, so committed-state reconciliation must precede one exact same-identity replay.
- Recovery may elect A, B, or C. Correctness depends on one sole leader and consensus-committed state, not a predetermined recovered leader.
- At-most-one generation and no-recopy replay preserve publication identity without claiming that the isolated client outcome proves commit or absence.
- Test complexity increases for coordinated three-target discard, mandatory connection closure, repeated correlated leadership sampling, actual endpoint outcome classification, uncertain-append reconciliation, finite restoration, and leak-free resource ownership.
- `REQ-CLUSTER-047` is implemented and validated only for this exact bounded internal Ability. Broad `REQ-CLUSTER-018` remains not implemented; `REQ-CLUSTER-017` and EP-10 remain partial.

## Alternatives Considered

### Keep A target ingress forward as in ADR 0052

Not selected. That topology permits B or C to obtain A's vote and form a two-voter majority. This decision requires total A/B/C target-ingress isolation and a bounded zero-leader observation.

### Build a two-component or source-specific partition

Not selected. ADR 0051's accepted controls are target-wide. Pair filters and two-component connectivity would introduce a different routing seam and broader partition semantics.

### Stop one or more voters

Not selected. Voter stop would conflate network reachability with lifecycle and would not preserve the required observation that A, B, and C all remain running.

### Freeze terms or force every voter into a chosen role

Not selected. Ordinary Ratis may advance terms and rotate candidates while no majority exists. The bounded oracle requires zero leader-ready voters without steering or freezing election behavior.

### Synthesize non-success or infer a leader from one endpoint

Not selected. Pinned A/B/C requests must traverse actual Apache Ratis client/server behavior. Proxy state, a harness exception, one `NotLeader` suggestion, or one timeout cannot establish cluster authority.

### Treat timeout or local append as proof that the publication failed

Not selected. A locally appended entry may commit after restoration. Consensus-committed state must resolve the uncertain attempt before exact same-operation replay.

### Discard routes without closing existing peer connections

Not selected. An established connection could continue carrying peer traffic and invalidate the total-isolation boundary. Activation and restoration both own explicit connection closure.

### Force a leader or transfer leadership after restoration

Not selected. Recovery must use ordinary Apache Ratis election and reconciliation. A forced result would not validate the bounded recovery boundary.

### Add long partitions, pair matrices, transport manipulation, identity changes, membership, or production controls

Not selected. Each would broaden authority, controls, risk, and evidence beyond this bounded slice and requires a separate requirement-first decision.

## Evidence

Evidence checked on 2026-07-19 establishes the following for `REQ-CLUSTER-047`:

1. **Implementation boundary.** Test-source `ReqCluster047TestFacade`, dedicated Cucumber runner/glue, the extended `ReqCluster045RatisCluster`, and the accepted opaque peer-ingress proxies exercise three actual continuously running `RaftServer` voters with the production `ClusterControlStateMachine`, codec, fixed group and UUID identities, UUID-bound mTLS, identity persistence, snapshots, and filesystem behavior. Production source is unchanged from baseline commit `83c5227a3923873ac5b930a508dc51f06e2784e0`.
2. **Focused semantic execution.** The user-confirmed focused result passes 6 source scenarios / 6 selected executions / 133 expanded steps. `cluster-control-ratis-infrastructure/target/cucumber-json/req-cluster-047-total-isolation.json` independently reconciles to 6 scenarios, 133 passing steps, and zero failed, skipped, undefined, ambiguous, or pending steps; `cluster-control-ratis-infrastructure/target/surefire-reports/com.example.magrathea.cluster.control.ratis.reqcluster047.ReqCluster047TotalIsolationCucumberTest.txt` records zero failures and zero errors.
3. **Total isolation and sampled leadership oracle.** With A, B, and C continuously running, every target ingress changes to `DISCARD` and existing peer connections close. Old A steps down through actual Ratis behavior. Complete correlated A/B/C samples repeated for at least three seconds then observe zero leader-ready voters and never more than one leader-ready voter in any complete sample.
4. **Actual isolated outcomes and non-authoritative prepared data.** Independently pinned requests to actual direct A/B/C Ratis client endpoints return only the bounded non-success categories `NotLeader` without a currently authoritative suggested leader, timeout, or quorum-unavailable. Exact prepared A/B/C artifacts and acknowledgement identities remain present, while the stable one-second committed-state observation records no applied command or object-reference generation. A local append and client outcome remain uncertain and non-authoritative.
5. **Ordinary recovery and exact retry.** Restoring all three target ingresses permits peer traffic without forcing leadership, restarting a voter, or changing membership. Ordinary Ratis recovers one sole leader. The coordinator resolves the uncertain attempt from consensus-committed state before one exact same-operation retry; reconciliation and retry yield at most generation 1 with no payload recopy, recreated acknowledgement, generation 2, or duplicate publication authority.
6. **Independent regression evidence.** `REQ-CLUSTER-046` and the applicable regressions pass independently. Their evidence preserves their own scopes and does not substitute for the focused `REQ-CLUSTER-047` result.
7. **Combined selector, remote status, and appendix.** The exact configured current-tree selector through `REQ-CLUSTER-047` passed locally under a user-confirmed systemd sleep inhibitor with `BUILD SUCCESS` in 16:27. It contains 27 unique runners, all present once in the log and represented by 27 unique expected Surefire runner reports with zero failures and zero errors at `target/ci-ep10/req-cluster-008-015-021-047-focused-mechanisms-local.log`. No remote result exists, and remote CI is not claimed green. The generated appendix is fresh at 661 scenarios from 34 feature files.

This evidence is finite and sampled. It establishes that no complete sample in the validated window observed a leader-ready voter or more than one leader-ready voter; it does not prove behavior at unsampled instants or validate arbitrary-duration partitions, source-specific pair filters, generalized partition tolerance, broad split-brain absence, production availability, broad `REQ-CLUSTER-018`, broad `REQ-CLUSTER-017` completion, or EP-10 completion.

## Related Requirements

- `REQ-CLUSTER-047` — implemented and validated for the exact bounded internal Ability covering total A/B/C target-ingress isolation, finite zero-leader sampling, actual pinned-client non-success, ordinary sole-leader recovery, committed-state reconciliation, and exact no-recopy retry.
- `REQ-CLUSTER-046` — remains implemented-and-validated only for ADR 0052's bounded A-to-B-or-C transition with A target ingress reachable; it passes independently and does not substitute for total-isolation evidence.
- `REQ-CLUSTER-045` — remains implemented-and-validated only for ADR 0051's bounded target-wide peer-ingress harness and stable-term loss cases; its accepted harness is reused, while its evidence retains its own scope.
- `REQ-CLUSTER-018` — remains `@not-implemented`; this bounded Ability does not implement or validate the broad partition and generalized fault matrix.
- `REQ-CLUSTER-017` — remains `@partial`; this decision does not complete broad healing, lifecycle, rebalance, cleanup, or repeated recovery behavior.

## Related ADRs

- [ADR 0027 — Authoritative cluster control plane and direct quorum data path](0027-authoritative-cluster-control-plane-and-direct-quorum-data-path.md).
- [ADR 0028 — First three-node cluster implementation baseline](0028-first-three-node-cluster-implementation-baseline.md).
- [ADR 0047 — Bounded independent control-voter and replica-data lifecycle resilience](0047-bounded-independent-control-voter-and-replica-data-lifecycle-resilience.md).
- [ADR 0050 — Bounded test-only TLS-transparent Ratis client-ingress TCP proxies](0050-bounded-test-only-tls-transparent-ratis-client-ingress-tcp-proxies.md).
- [ADR 0051 — Bounded test-only TLS-transparent Ratis peer-routing target-ingress TCP proxies](0051-bounded-test-only-tls-transparent-ratis-peer-routing-target-ingress-tcp-proxies.md).
- [ADR 0052 — Bounded network-induced Ratis leader transition and stale-old-leader fencing](0052-bounded-network-induced-ratis-leader-transition-and-stale-old-leader-fencing.md).

## Related Architecture

ARC42 chapters 2, 4, 5, 6, 8, 9, 10, 11, and 12 were re-read during the 2026-07-19 evidence check and are reconciled with this Accepted, implementation-informed ADR and the bounded `REQ-CLUSTER-047` evidence. They preserve the exact finite, sampled, test-only boundary and exclusions; chapter 11 retains the active risk that this evidence could be overread as broad split-brain tolerance or production availability.

- [ARC42 chapter 2 — Architecture Constraints](../arc42/src/02_architecture_constraints.adoc) — reflects the Accepted, implementation-informed evidence while retaining the exact A/B/C discard, connection-closure, sampled zero-leader, pinned-client, recovery, retry, and exclusion boundary.
- [ARC42 chapter 4 — Solution Strategy](../arc42/src/04_solution_strategy.adoc) — reflects the Accepted, implementation-informed evidence for the test-only three-real-voter total-isolation strategy.
- [ARC42 chapter 5 — Building Block View](../arc42/src/05_building_block_view.adoc) — reflects the Accepted, implementation-informed test-harness responsibilities and preserves the no-production/C4 boundary.
- [ARC42 chapter 6 — Runtime View](../arc42/src/06_runtime_view.adoc) — reflects the Accepted, implementation-informed evidence for the exact isolation, finite sampling, pinned outcomes, ordinary recovery, reconciliation, and retry sequence.
- [ARC42 chapter 8 — Cross-cutting Concepts](../arc42/src/08_concepts.adoc) — reflects the Accepted, implementation-informed evidence while retaining the bounded total-isolation, uncertain-append, deterministic-control, and payload-free-evidence concepts.
- [ARC42 chapter 9 — Architecture Decisions](../arc42/src/09_architecture_decisions.adoc) — indexes ADR 0053 as Accepted and implementation-informed for bounded `REQ-CLUSTER-047` evidence.
- [ARC42 chapter 10 — Quality Requirements](../arc42/src/10_quality_requirements.adoc) — reflects the Accepted, implementation-informed evidence in the bounded quality scenario and its finite metrics and limitations.
- [ARC42 chapter 11 — Technical Risks](../arc42/src/11_technical_risks.adoc) — reflects the Accepted, implementation-informed evidence while retaining the active overclaiming risk, the bounded semantic gate, and required human review for attempted scope upgrades.
- [ARC42 chapter 12 — Glossary](../arc42/src/12_glossary.adoc) — reflects the Accepted, implementation-informed evidence while retaining the bounded terminology and explicit non-claims.
