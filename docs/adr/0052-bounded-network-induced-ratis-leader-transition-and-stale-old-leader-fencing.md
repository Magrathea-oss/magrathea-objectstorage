# ADR 0052 — Bounded network-induced Ratis leader transition and stale-old-leader fencing

## Status

Accepted

- Decision date: 2026-07-19
- Evidence checked: 2026-07-19
- Architectural content: Implementation-informed
- Requirement: `REQ-CLUSTER-046` (`@implemented-and-validated` for this exact bounded internal `Ability`)
- Source baseline commit: `dbda50a52c2967149eff1d2994b1c2512e8f61f9`
- Evidence scope: current local working tree

Acceptance is limited to one bounded network-induced transition from established leader A to either B or C, an actual client-boundary rejection by old A, one publication through the new-leader+A majority, restoration, one bounded leadership transfer back to A, and idempotent replay. It is not split-brain evidence: the oracle requires exactly one converged leader and never permits two simultaneous leaders. Broad `REQ-CLUSTER-018` remains `@not-implemented`; `REQ-CLUSTER-017` and EP-10 remain `@partial`. No production or C4 change follows.

## Context

[ADR 0027](0027-authoritative-cluster-control-plane-and-direct-quorum-data-path.md) establishes one consensus-committed control authority, quorum publication, stale-writer fencing, and payload exclusion from Ratis. [ADR 0028](0028-first-three-node-cluster-implementation-baseline.md) establishes the fixed A/B/C topology, stable UUID identities, UUID-bound mutual TLS, and separate Ratis control and grpc-java replica-data paths. [ADR 0047](0047-bounded-independent-control-voter-and-replica-data-lifecycle-resilience.md) keeps voter and replica-data lifecycle authority separate. [ADR 0050](0050-bounded-test-only-tls-transparent-ratis-client-ingress-tcp-proxies.md) establishes actual Ratis `NotLeader` observation at a client boundary. [ADR 0051](0051-bounded-test-only-tls-transparent-ratis-peer-routing-target-ingress-tcp-proxies.md) accepts the test-only actual three-`RaftServer` harness and TLS-transparent opaque target-ingress proxies used by this decision.

ADR 0051 deliberately holds a stable term and excludes elections. This decision reuses its accepted harness and proxy topology for a separate bounded election slice. Exactly three real voters A, B, and C remain running. Leader A is established while all target-ingress proxies forward. B and C target ingress is then changed to `DISCARD`, so all source-to-B and source-to-C opaque peer streams are discarded. A can no longer deliver heartbeats or replication to either follower and therefore cannot retain majority-backed leadership indefinitely.

A target ingress remains `FORWARD`. B or C can campaign outbound through A's advertised target and obtain a two-voter majority consisting of itself and A. The elected result is intentionally nondeterministic between B and C; the deterministic oracle accepts either identity but requires one, and only one, converged leader in `{B, C}`, a term higher than A's initial stable term, all three voters still running, and majority support from the new leader and A.

This is a bounded network-induced leader transition followed by stale-old-leader fencing. It is not a split-brain experiment. No guarantee is made while the cluster is in its election or no-leader window, and no observation during that window may be interpreted as successful publication, authoritative absence, or simultaneous leadership.

## Decision

### Reuse the accepted actual-voter harness and opaque routing seam

Reuse ADR 0051's test-only same-package harness that instantiates three actual `RaftServer` instances with the production `ClusterControlStateMachine`, codec, fixed group ID, stable peer UUIDs, UUID-bound mTLS, snapshots, identity persistence, and filesystem semantics. Reuse its three finite TLS-transparent target-ingress proxies without changing their opacity or production boundaries.

The exact routing boundary is:

| Concern | A | B | C | Routing |
|---|---:|---:|---:|---|
| Peer target proxy | `30801` | `30802` | `30803` | Proxy to the matching direct server backend |
| Direct Ratis server backend | `19801` | `19802` | `19803` | Direct |
| Direct Ratis client | `19701` | `19702` | `19703` | Direct |
| Direct Ratis admin | `19601` | `19602` | `19603` | Direct |
| Replica data | `19901` | `19902` | `19903` | Direct |
| Filesystem roots | Per-voter test roots | Per-voter test roots | Per-voter test roots | Direct; never proxied |

The `308xx` listeners are the only fault-controlled routes. Client `197xx`, admin `196xx`, server backend `198xx`, replica-data `199xx`, and filesystem access remain direct throughout the experiment. Exactly three voters remain running; no voter lifecycle or membership operation is permitted.

No production source, constructor or helper visibility, startup path, configuration property, API, dependency, TLS identity, quorum rule, publication authority, replica-data path, or filesystem layout is changed. The reused harness, proxies, oracle, and controls remain test source and create no stable C4 component, container, interface, trust boundary, or deployment unit.

### Keep the proxies TLS-transparent and protocol-opaque

Each proxy continues to forward or discard arbitrary TCP stream chunks. It must not terminate TLS, present certificates, decrypt traffic, or participate in node identity. It must not parse, classify, inspect, or make decisions from TLS records, HTTP/2 frames, gRPC or protobuf messages, Ratis requests, heartbeats, vote requests, append entries, client commands, `NotLeader` results, terms, indexes, references, or payload content.

`DISCARD` on B and C means target-wide source-to-target discard: every source attempting to reach B's or C's advertised peer target loses opaque ingress. It is not source-specific pair filtering. Target-to-source responses are not selectively manipulated, and the proxies do not delay, reorder, duplicate, mutate, or interpret traffic.

Leadership, terms, votes, indexes, redirects, command outcomes, and committed references are observed outside the proxies through the actual Ratis client boundary and bounded harness state. Proxy counters may report only transport facts such as listener, connection, route-state, forwarded-byte, discarded-byte, restoration, and closure counts.

### Establish one bounded higher-term leader through A

Begin with all three target ingresses in `FORWARD`, exactly three running voters, and stable leader A. Record A's initial term before activating B and C target-ingress `DISCARD`.

With B and C unable to receive A's peer streams, A cannot deliver heartbeats or replication to a majority and eventually steps down. A's target ingress remains `FORWARD`, allowing B or C to campaign outbound through A. The bounded election oracle accepts either B or C but must establish all of the following before any publication assertion:

- exactly one converged leader exists and its identity is in `{B, C}`;
- A is no longer leader;
- all three configured voters remain running;
- the converged term is strictly higher than the recorded initial A term; and
- the new leader and A form the exact observed two-voter majority supporting that higher term.

The oracle fails closed on no leader at its deadline, A remaining leader, two reported leaders, a leader outside `{B, C}`, a stopped voter, an unchanged or lower term, absent new-leader+A majority support, or an unbound observation. It does not choose which of B or C must win and must not steer the result by parsing protocol content.

No availability, response, latency, or publication guarantee applies before this converged post-election state. Transient candidacy, transient no-leader periods, rejected requests, retries internal to Ratis, and uncommitted entries during the election window carry no authority in this decision.

### Require actual stale-old-leader fencing at the client boundary

After the single higher-term leader is established, send one exact request pinned to old A's direct `19701` client endpoint. The request must cross an actual Ratis client boundary and return an actual Ratis `NotLeader` result with the suggested current leader. The suggested leader must match the oracle's sole converged leader in `{B, C}`.

A harness-side boolean, proxy state, timeout, connection refusal, synthetic exception, inferred term, or direct state-machine shortcut cannot substitute for this result. The proxy cannot classify the request or response and cannot claim that a `NotLeader` result occurred. Old A's rejection demonstrates fencing only after convergence; it makes no claim about request behavior during the preceding election/no-leader window.

### Commit once through the new-leader+A majority

Prepare one exact operation and its exact already-durable replica acknowledgements without recopying payload data during the control-plane experiment. After old A returns the required `NotLeader` result, an ordinary direct Ratis client follows the suggested current leader through the direct `197xx` client endpoints.

The new leader commits the exact acknowledged reference once through the new-leader+A majority while B and C target ingress remains discarded. Success requires an authoritative committed reference at generation 1 and no second publication authority. A client reply, proxy counter, local append, term observation, or copied artifact is not authority without the majority-committed reference.

### Restore, converge, transfer back to A, and replay idempotently

Restore B and C target ingress to `FORWARD` idempotently. Restoration itself creates no vote, command, acknowledgement, copy, submission, commit, retry, or publication authority. Through ordinary Ratis reconciliation, require all three voters' relevant applied/commit indexes and the exact generation-1 reference to converge within a finite deadline.

After convergence, transfer leadership back to A through the ordinary bounded Ratis leadership-transfer mechanism. This is the second and final coordinator/leader change in the planned sequence. Require exactly one leader A after transfer and no simultaneous leader observation.

Replay the exact same operation through A, preserving operation identity, artifact identity, acknowledgement identity, and expected generation. The replay must resolve to generation 1, perform no filesystem or replica-data recopy, create no generation 2, and create no duplicate acknowledgement, command authority, or publication authority.

This sequence validates two bounded changes only: network-induced `A → {B|C}` and explicit transfer `{B|C} → A`. It does not establish arbitrary repeated changes, leadership churn, long-partition behavior, or production failover guarantees.

### Validated requirement scenarios

`REQ-CLUSTER-046` is an implemented-and-validated internal `Ability`. Its six executable scenarios collectively cover these semantic responsibilities:

1. **Forwarding baseline and stable A.** Exactly three real voters run; all `308xx` target ingresses forward to direct `198xx` backends; client `197xx`, admin `196xx`, replica-data `199xx`, and filesystem paths remain direct; A is the one stable leader at a recorded initial term.
2. **B+C target-ingress discard causes one bounded higher-term transition.** Target-wide source-to-B/C opaque streams are discarded while A ingress stays forward. A cannot deliver heartbeat or replication to a majority and steps down. The bounded oracle accepts B or C, requires exactly one converged leader, all voters running, a higher term, and new-leader+A majority support, while making no guarantee during the election/no-leader window.
3. **Old A returns an actual Ratis `NotLeader` result.** One exact request pinned to A's direct client endpoint returns the actual client-boundary result and suggests the oracle's current B-or-C leader; no proxy or synthetic harness result substitutes for Ratis behavior.
4. **The ordinary direct client commits once through the new leader.** Following the suggested leader commits the exact acknowledged reference as generation 1 through the new-leader+A majority, with no duplicate authority and no payload recopy.
5. **Restoration converges and the bounded second change returns leadership to A.** Idempotent B/C ingress restoration converges voter indexes and the exact reference; ordinary bounded leadership transfer returns sole leadership to A.
6. **Exact replay after transfer is idempotent.** Replaying the exact same operation through A returns generation 1, performs no recopy, creates no generation 2, and creates no duplicate acknowledgement, command, or publication authority.
7. **Deterministic controls, finite ownership, and scope boundary.** Exact experiment, voter, target, endpoint, direction, operation, attempt, term, and deadline bindings; bounded listeners, sockets, pumps, queues, tasks, clients, executors, and observations; idempotent transitions; fail-closed conflicts; payload-free counters; complete restoration; zero owned-resource leaks; direct-route assertions; and all explicit exclusions are enforced without protocol interpretation.

Every wait, request, election observation, term query, redirect assertion, commit query, convergence check, transfer, replay, restoration, and teardown must have an explicit finite deadline. Every resource must have one owner and deterministic close order. A missed, duplicate, stale, or conflicting control coordinate fails closed rather than selecting another target, request, term, or connection.

### Authority and observability boundary

Only the actual Ratis election and committed state establish leadership and reference authority. Proxy state and opaque byte counters cannot establish a term, vote, leader, redirect, append, replication, apply, commit, reference, or rejection. A local append or client-side outcome during the election window is uncertain until the converged leader and committed state are queried.

Evidence must remain payload-free. It must not contain opaque byte excerpts, TLS plaintext, Ratis command content, bucket or object keys, object payloads, filesystem paths, headers, credentials, certificates, keys, secrets, or free-form exception text. Structured observations may identify only the bounded experiment coordinates and non-sensitive voter, route, term, index, outcome, generation, and resource counts needed by the oracle.

### Explicit exclusions

This decision does not implement, validate, or promise:

- successful requests, bounded availability, or authoritative absence during the election/no-leader window;
- simultaneous leaders, split brain, acceptance by two leaders, or conflicting committed generations;
- source-specific source→target pair filtering, IP packet filtering, firewall semantics, or arbitrary partition matrices;
- long partitions, election stability over an extended partition, leadership churn, or arbitrary repeated coordinator changes beyond the exact two-change sequence;
- delay, reordering, duplication, mutation, bandwidth limits, selective response loss, or protocol/message-aware faults;
- voter stop, crash, replacement, duplicate live identity, TLS identity change, certificate rotation, or trust-policy change;
- membership admission, promotion, demotion, removal, dynamic membership, topology expansion, two-node availability, scale, capacity, or readiness;
- public S3 behavior, Admin behavior, production activation, production chaos, or production availability;
- broad `REQ-CLUSTER-018`, broad `REQ-CLUSTER-017` completion, or EP-10 completion.

No production or C4 change follows because this decision reuses test-only harness seams and introduces no stable runtime component, public or internal production interface, trust boundary, or deployment unit.

## Consequences

- A bounded target-ingress fault can exercise an actual A-to-B-or-C Ratis leader transition while all three voters remain running and peer TLS remains end to end.
- The deterministic oracle is stable without prescribing whether B or C wins; it requires one sole converged higher-term leader supported by that leader and A.
- Old A must reject a pinned request through an actual Ratis client boundary and identify the current leader, demonstrating post-convergence stale-old-leader fencing without claiming split brain.
- The exact acknowledged reference can commit once through the available new-leader+A majority while the other target ingress remains unavailable.
- Restoration uses ordinary Ratis reconciliation to converge all voter indexes and the authoritative generation-1 reference.
- One explicit transfer back to A and exact replay demonstrate bounded coordinator change and idempotence without recopy, generation 2, or duplicate authority.
- The election/no-leader window remains intentionally unavailable for semantic guarantees; callers cannot infer commit or absence from transient failures.
- Test complexity increases for bounded election observation, term and majority correlation, actual pinned-client `NotLeader` capture, transfer, convergence, replay, and leak-free teardown.
- Target-wide ingress cannot express source-specific links, so this decision does not implement a generalized asymmetric partition matrix.
- `REQ-CLUSTER-046` is implemented and validated only for this exact bounded internal Ability. Broad `REQ-CLUSTER-018` remains not implemented; `REQ-CLUSTER-017` and EP-10 remain partial.

## Alternatives Considered

### Force B or C to be the new leader

Not selected. Proxy opacity and target-ingress routing should not inspect or steer election messages. Accepting either B or C while requiring one sole higher-term leader provides a deterministic semantic oracle without prescribing scheduler or election timing.

### Stop A to force failover

Not selected. Stopping A would test voter lifecycle and leave B+C as the surviving majority. This decision keeps all three voters running and fences old A after a network-induced transition.

### Discard A target ingress as well

Not selected. B or C requires a reachable second voter to form the planned majority. Keeping A ingress forward permits the new leader and A to elect and commit while B/C target ingress remains discarded.

### Use source-specific pair filtering

Not selected. ADR 0051's accepted proxy controls are target-wide. Source-specific filtering would require a different per-source-per-target routing seam and would broaden the work toward the unimplemented `REQ-CLUSTER-018` partition matrix.

### Synthesize `NotLeader` in the harness or infer it from proxy state

Not selected. Fencing must be observed as an actual Ratis client-boundary result from the exact request pinned to old A, including the suggested current leader. The protocol-opaque proxy has no authority to classify it.

### Claim split-brain tolerance from the transition

Not selected. The oracle rejects simultaneous leaders and proceeds only after one converged leader exists. Split brain is explicitly outside this bounded transition and fencing decision.

### Commit during the election window

Not selected. Leadership and request outcomes are transient and potentially uncertain before convergence. Publication assertions begin only after the bounded oracle establishes the sole higher-term leader.

### Add long partitions, delay, reorder, duplication, or repeated leader churn

Not selected. Those require separate requirement-first decisions, controls, bounds, and semantic evidence. None follows from this exact target-ingress transition.

### Add a production network-fault or leadership-control API

Not selected. Existing test-source composition and ordinary Ratis behavior are sufficient for the proposed slice. Production activation would create new operational and security authority and requires a separate decision.

## Evidence

Evidence checked on 2026-07-19 establishes the following for `REQ-CLUSTER-046`:

1. **Implementation boundary.** Test-source `ReqCluster046TestFacade`, dedicated Cucumber runner/glue, the extended `ReqCluster045RatisCluster`, and `OpaquePeerIngressProxy` reuse three actual running `RaftServer` voters with the production `ClusterControlStateMachine`, codec, fixed group/UUID identities, UUID-bound mTLS, identity persistence, snapshots, filesystem behavior, and ordinary Ratis client semantics. Production source is unchanged.
2. **Focused semantic execution.** `target/agent-evidence/req-cluster-046/focused-run-1.log` and `focused-run-2.log` each end in `BUILD SUCCESS`. The selected evidence is 6 source scenarios / 6 selected executions / 134 passing steps. The current Cucumber JSON independently reconciles to 6 scenarios, 134 steps, and zero non-passing steps.
3. **Actual election and fencing.** With all three voters running, B+C target ingress `DISCARD` and A ingress `FORWARD` induce exactly one converged higher-term leader in `{B,C}` through the reachable new-leader+A majority. One exact request pinned to old A's direct client endpoint returns an actual Ratis `NotLeader` result whose suggested leader matches that converged leader; proxy state and synthetic harness outcomes do not substitute.
4. **Ordinary publication and convergence.** An ordinary Apache Ratis client independently discovers the current leader and commits the exact already-durable reference once as generation 1 through new-leader+A. Restoring B+C only permits opaque peer traffic; separate ordinary Ratis reconciliation converges all voters. One leadership transfer returns sole leadership to A, and exact replay returns generation 1 with no recopy, generation 2, or duplicate authority.
5. **Deterministic boundary.** Exact controls, finite deadlines/capacities, idempotent route changes, fail-closed conflicts, payload-free observations, deterministic resource ownership/closure, complete restoration, direct-route assertions, and zero terminal owned-resource leaks pass. The proxies remain TLS-transparent and protocol-opaque.
6. **Independent regressions.** `target/agent-evidence/req-cluster-046/req045.log`, `req044.log`, and `req041.log` each end in `BUILD SUCCESS`; architecture/data/coordination, hygiene, layering, compile, and boundary checks also pass independently. These preserve their own bounded scopes rather than substituting for `046` evidence.
7. **Combined local selector, remote status, and appendix.** The exact configured current-tree selector through `REQ-CLUSTER-046`, including `ReqCluster046LeaderTransitionCucumberTest`, passed locally under a user-confirmed systemd sleep inhibitor with `BUILD SUCCESS` in Maven 15:01. All 26 unique expected Surefire runner reports were present with zero failures and zero errors. The complete log is `target/ci-ep10/req-cluster-008-015-021-046-focused-mechanisms-local.log`. No remote result exists, and remote CI is not claimed green. The generated appendix is fresh at 655 scenarios from 34 feature files.

This evidence remains bounded to the exact two-change sequence and post-convergence oracle. It supplies no split-brain, successful-election-window request, source-specific pair-loss, long-partition, delay/reorder/duplication, identity, membership, scale, readiness, production availability, broad `REQ-CLUSTER-018`, broad `REQ-CLUSTER-017` completion, or EP-10 completion evidence.

## Related Requirements

- `REQ-CLUSTER-046` — implemented and validated for the exact bounded network-induced leader transition, stale-old-leader client fencing, one new-leader+A commit, restoration, transfer back to A, and idempotent replay described here.
- `REQ-CLUSTER-045` — remains implemented-and-validated only for ADR 0051's stable-term target-wide peer-ingress scope; its harness and proxies are reused infrastructure, while `REQ-CLUSTER-046` has separate focused semantic evidence.
- `REQ-CLUSTER-044` — remains implemented-and-validated only for ADR 0050's coordinator/client-ingress scope and actual nonleader result; it does not validate the network-induced transition in this ADR.
- `REQ-CLUSTER-018` — remains `@not-implemented`; this planned bounded slice does not implement or validate its broad partition and generalized fault matrix.
- `REQ-CLUSTER-017` — remains `@partial`; this decision does not complete broad healing, lifecycle, rebalance, cleanup, or repeated coordinator-change behavior.

## Related ADRs

- [ADR 0027 — Authoritative cluster control plane and direct quorum data path](0027-authoritative-cluster-control-plane-and-direct-quorum-data-path.md).
- [ADR 0028 — First three-node cluster implementation baseline](0028-first-three-node-cluster-implementation-baseline.md).
- [ADR 0047 — Bounded independent control-voter and replica-data lifecycle resilience](0047-bounded-independent-control-voter-and-replica-data-lifecycle-resilience.md).
- [ADR 0050 — Bounded test-only TLS-transparent Ratis client-ingress TCP proxies](0050-bounded-test-only-tls-transparent-ratis-client-ingress-tcp-proxies.md).
- [ADR 0051 — Bounded test-only TLS-transparent Ratis peer-routing target-ingress TCP proxies](0051-bounded-test-only-tls-transparent-ratis-peer-routing-target-ingress-tcp-proxies.md).

## Related Architecture

ARC42 chapters 2, 4, 5, 6, 8, 9, 10, 11, and 12 record the accepted implementation-informed `REQ-CLUSTER-046` boundary and its bounded local evidence.

- [ARC42 chapter 2 — Architecture Constraints](../arc42/src/02_architecture_constraints.adoc) — records the bounded transition constraints, deterministic post-convergence oracle, stale-old-leader fencing, restoration, transfer, replay, and exclusions.
- [ARC42 chapter 4 — Solution Strategy](../arc42/src/04_solution_strategy.adoc) — records the implementation-informed test-only strategy and its no-guarantee election/no-leader window.
- [ARC42 chapter 5 — Building Block View](../arc42/src/05_building_block_view.adoc) — records the validated harness responsibilities without introducing a stable production building block, interface, or C4 change.
- [ARC42 chapter 6 — Runtime View](../arc42/src/06_runtime_view.adoc) — records the validated bounded A-to-B-or-C transition, actual client-boundary fencing, majority commit, restoration, transfer, and replay sequence.
- [ARC42 chapter 8 — Cross-cutting Concepts](../arc42/src/08_concepts.adoc) — records the implementation-informed transition, post-convergence authority, and evidence-boundary concepts.
- [ARC42 chapter 9 — Architecture Decisions](../arc42/src/09_architecture_decisions.adoc) — indexes accepted ADR 0052 and its bounded implementation evidence.
- [ARC42 chapter 10 — Quality Requirements](../arc42/src/10_quality_requirements.adoc) — records the implemented-and-validated quality scenario and the exact configured current-tree 26-runner combined local result through `REQ-CLUSTER-046`, while making no remote-green claim.
- [ARC42 chapter 11 — Technical Risks](../arc42/src/11_technical_risks.adoc) — records the overclaiming risk and the open election-window, broader-partition, split-brain, repeated-change, membership, scale, and readiness boundaries.
- [ARC42 chapter 12 — Glossary](../arc42/src/12_glossary.adoc) — defines the accepted bounded network-induced transition, election/no-leader window, and deterministic post-election oracle terms.
