# ADR 0054 — Bounded established-stream Ratis peer response-path loss and uncertain commit reconciliation

## Status

Accepted — Implementation-informed

- Accepted: 2026-07-19
- Drafted: 2026-07-19
- Architectural content: Implementation-informed
- Requirement: `REQ-CLUSTER-048` (implemented-and-validated)
- Source baseline commit: `b9fa25b1c2569615da4a947f7e89b73d15985601`
- Evidence scope: two actual 6-scenario/147-step passes on the test-only proxy-addressed cluster of three real running RaftServer voters; combined exact 28-runner local selector through `REQ-CLUSTER-048` passes under a user-confirmed systemd sleep inhibitor with BUILD SUCCESS in 17:25 (`target/ci-ep10/req-cluster-008-015-021-048-focused-mechanisms-local-retry.log`). No remote result exists, and remote CI is not claimed green.

This decision records the accepted bounded EP-10 slice for established-stream Ratis peer response-path loss and uncertain commit reconciliation. Broad `REQ-CLUSTER-018` remains `@not-implemented`; `REQ-CLUSTER-017` and EP-10 remain `@partial`. Production and C4 remain unchanged.

## Context

[ADR 0027](0027-authoritative-cluster-control-plane-and-direct-quorum-data-path.md) establishes consensus-committed reference authority, quorum publication, stale-writer fencing, and payload exclusion from Ratis. [ADR 0028](0028-first-three-node-cluster-implementation-baseline.md) establishes fixed A/B/C membership, stable UUID identities, UUID-bound mutual TLS, and separate Ratis control and grpc-java replica-data paths. [ADR 0051](0051-bounded-test-only-tls-transparent-ratis-peer-routing-target-ingress-tcp-proxies.md) accepts the test-only proxy-addressed cluster of three real `RaftServer` voters and target-wide TLS-transparent opaque peer-ingress controls. [ADR 0052](0052-bounded-network-induced-ratis-leader-transition-and-stale-old-leader-fencing.md) validates one bounded higher-term transition through reachable A. [ADR 0053](0053-bounded-total-ratis-target-ingress-isolation-and-no-split-brain-recovery.md) validates total target-ingress isolation by closing existing connections and discarding new source-to-target bytes.

This decision addresses a different fault boundary: loss of the **peer response path on already established B/C target-proxy connections**. The source-to-target pump continues forwarding opaque bytes to the real B or C Ratis server. The return pump from the target peer to the originating source discards opaque TCP stream chunks in place. The proxy neither knows nor establishes that a discarded chunk contains a TLS record, HTTP/2 frame, gRPC message, Apache Ratis response, Raft acknowledgement, term, index, or command outcome.

The established-connection boundary is essential. Activating response-path discard by closing a connection would cause the target's downstream bytes on a replacement connection, including possible TLS handshake bytes, to be discarded. That would test fresh connection or TLS-establishment failure rather than post-establishment response-delivery loss. The activation must therefore preserve the exact pre-existing B/C connections used by the forwarding baseline.

The topology is semantically distinct from total isolation. B and C can still receive A's upstream replication on their established target connections and can append the proposed entry before their downstream bytes are discarded. A cannot treat those followers as response-confirmed for majority progress. A may consequently step down. Because A target ingress remains fully forwarding, B or C may campaign through A and become the sole higher-term leader with A as the reachable second voter. That new-leader+A majority may later commit the pending generation-1 command even though the original A-pinned client observed non-success.

A follower's log term/index presence is diagnostic only. It does not establish state-machine apply, leader-observed acknowledgement, majority commit, an authoritative object reference, or client success. Conversely, client non-success is an uncertain outcome and is not proof that the command did not or cannot later commit.

The accepted `REQ-CLUSTER-047` focused and combined evidence, including its scenario, expanded-step, runner, and duration counts, remains historical context for the source baseline only. It is not `REQ-CLUSTER-048` evidence and cannot upgrade this decision's status.

## Decision

### Reuse the accepted test-only topology without production change

`REQ-CLUSTER-048` is implemented as a test-only extension of the accepted ADR 0051–0053 harness. The fixed topology remains three actual Apache Ratis voters A, B, and C using the production `ClusterControlStateMachine`, codec, group identity, stable peer UUIDs, UUID-bound mTLS, snapshots, identity persistence, filesystem semantics, and ordinary control-plane command path.

The address and routing boundary remains:

| Concern | A | B | C | Routing |
|---|---:|---:|---:|---|
| Peer target proxy | `30801` | `30802` | `30803` | The only test fault-control seam |
| Direct Ratis server backend | `19801` | `19802` | `19803` | Direct behind the matching target proxy |
| Direct Ratis client | `19701` | `19702` | `19703` | Direct and independently pinnable |
| Direct Ratis admin | `19601` | `19602` | `19603` | Direct; not fault-controlled |
| Replica data | `19901` | `19902` | `19903` | Direct; not fault-controlled |
| Filesystem roots | Per-voter test roots | Per-voter test roots | Per-voter test roots | Direct; never proxied |

Only B and C peer target proxies participate in the response-path fault. A target ingress remains `FORWARD` in both directions. Client, admin, direct server-backend, replica-data, and filesystem routes remain direct. Exactly three voters remain running. No voter lifecycle, membership, TLS identity, production startup, production configuration, production API, publication-authority, quorum, data-path, dependency, or source change is part of this decision.

The harness, proxy extension, controls, observations, and oracle remain test source. They introduce no stable production component, interface, trust boundary, container, deployment unit, Admin control, or S3 behavior. No C4 change follows.

### Establish the forwarding baseline and bind established connections

Before fault activation, require a fail-closed baseline that establishes:

- A, B, and C are running with the fixed identities and membership;
- all peer target-proxy directions are forwarding to their exact direct backends;
- ordinary end-to-end UUID-mTLS Ratis communication has established the relevant B/C target-proxy connections;
- A is the one and only stable leader at a recorded baseline term;
- the voters' baseline log term/index observations are correlated;
- the selected operation identity has no consensus-committed reference; and
- no command for that operation is in flight.

The cluster behavior outside the proxy establishes the operational peer baseline. A proxy connection-accept event or forwarded-byte count alone is not TLS-handshake, peer-identity, leader, or protocol evidence.

Bind activation to the exact finite set of accepted B/C connections present at the baseline. The established-stream oracle uses only these pre-activation connections. Activation must not close either side, replace a connection, reconnect a route, or wait for a fresh connection. If a required bound connection closes or a replacement connection would be needed before the pre-stepdown response-loss observations complete, the scenario fails closed rather than treating discarded fresh-handshake bytes as established-delivery evidence.

### Discard target-wide `PEER_TO_SOURCE` chunks in place

Introduce one test-only direction named `PEER_TO_SOURCE`. For each B/C target proxy, this direction is the return pump from the target's real Ratis server backend to whatever source reached that target proxy. The fault transition changes only that direction from `FORWARD` to `DISCARD` on every exact established B/C connection while preserving the connection.

During the fault:

- B/C source-to-target pumps remain `FORWARD`;
- B/C `PEER_TO_SOURCE` pumps consume and discard each arbitrary result from the TCP `InputStream` rather than writing it to the source;
- A target proxy continues forwarding both directions;
- discarded bytes are never buffered, retained for replay, parsed, classified, copied into evidence, or mutated; and
- the control is target-wide for B and C, regardless of which source uses the target proxy.

The proxy may count only arbitrary TCP stream chunks and bytes associated with the exact direction, connection, and control epoch. A stream chunk is not an IP packet, TLS record, HTTP/2 frame, gRPC message, protobuf message, Ratis message, Raft response, append acknowledgement, vote response, term, index, or command result. The proxy has no authority to claim why bytes were emitted or what consensus effect their loss caused.

Activation must be one finite operation-bound transition over the exact B/C targets and their bound established connections. A missed, duplicate, stale, incomplete, or conflicting target, connection, direction, experiment, attempt, or control epoch fails closed. A mixed B/C response-path state cannot begin the semantic observation.

### Pin one exact command to stable leader A

After the B/C `PEER_TO_SOURCE` transition completes, submit one and exactly one selected control-plane command through A's direct Ratis client endpoint. It remains pinned to A for the complete attempt: there is no fallback to B or C, client-side leader following, parallel submission, or fault-window retry.

The selected command binds one operation identity, exact already-durable artifact identity, exact existing acknowledgement identities, and expected generation 1. The response-path experiment must perform no payload copy and create no acknowledgement. The single-command boundary excludes unrelated application commands that could make the log correlation ambiguous.

Before A steps down, correlate the converged baseline with one new Raft log term/index observation present on A, B, and C. Within that same pre-stepdown bound, require all of the following for the selected operation:

- no state-machine apply at A, B, or C;
- no consensus-committed object reference;
- no authoritative generation; and
- no client success.

The term/index observations come from bounded Ratis/harness diagnostics outside the proxy. Their presence on followers demonstrates only that source-to-target delivery reached follower logs. It does not prove that A received an acknowledgement, that the entry committed, that any state machine applied it, that a reference exists, or that the client succeeded. The proxy's discarded-byte counts cannot be correlated to particular replies or used as protocol evidence.

### Require ordinary A stepdown and one higher-term B-or-C leader

With B/C peer-to-source bytes discarded, A loses a response-confirmed majority and must step down through ordinary Apache Ratis behavior within a finite deadline. Elapsed time, proxy mode, discarded-byte counts, a harness boolean, or follower log presence cannot substitute for observing A as nonleader.

A target ingress remains fully reachable. The election oracle therefore permits B or C to campaign through A. Before any authority or recovery assertion, require:

- all three configured voters remain running;
- A is no longer leader;
- exactly one converged leader exists and is in `{B, C}`;
- the converged term is strictly higher than A's recorded baseline term;
- no complete correlated sample reports simultaneous leaders; and
- the higher-term leader's reachable majority includes A, as observed through Ratis state rather than inferred from proxy traffic.

The oracle does not prescribe whether B or C wins. It makes no claim about transient candidates, no-leader intervals, unsampled instants, arbitrary-duration behavior, broad split-brain tolerance, readiness, or availability.

### Treat the pinned client outcome as uncertain non-success

The one A-pinned attempt must complete with an actual non-success outcome at the Apache Ratis client boundary within its finite deadline. Synthetic harness failure, proxy state, a forced socket exception, or an inferred outcome cannot substitute. Any client success fails this scenario.

The recorded non-success remains uncertain. It proves neither authoritative absence nor non-commit. A timeout, redirect, rejection, transport failure, or other bounded actual non-success category must not be interpreted as a rollback, a safe retry signal, or evidence that the follower log entries lack future authority.

The new B-or-C leader can use the fully forwarding path through A to establish higher-term majority progress. That new-leader+A majority may commit the pending generation-1 command, including by committing later current-term progress that makes the preceding entry committed, despite the prior client non-success. Only consensus-committed state can determine whether that occurred.

### Restore forwarding, replace fault-era connections, and converge

Restore B and C `PEER_TO_SOURCE` controls to `FORWARD` idempotently. Restoration does not replay, retransmit, synthesize, or buffer any discarded byte; discarded chunks remain irretrievably discarded by the test seam.

Only after forwarding is restored, close both sides of every fault-era B/C connection. This order ensures that replacement connections can perform fresh end-to-end UUID-mTLS establishment with both directions forwarding. Require newly accepted connection identities and ordinary Ratis peer convergence within finite deadlines. The recovery oracle must use actual cluster behavior to establish end-to-end peer convergence; the proxy still cannot classify TLS handshakes or protocol messages.

Restoration, connection closure, new connection acceptance, forwarded-byte counts, and convergence diagnostics grant no command, acknowledgement, apply, commit, generation, or reference authority.

### Resolve committed state before any post-fault submission

After restoration and sole-leader convergence, resolve the uncertain command from consensus-committed state before any post-fault submission. The original client's non-success, follower log presence, proxy counters, leader identity, and connection state cannot replace this query.

Consensus-committed state confirms generation 1 PRESENT. The pending generation-1 command committed through the new-leader+A majority under fault; the post-restore query confirms the same PRESENT generation before action. No retry or submission occurs. Blind retry, payload recopy, recreated acknowledgement, generation 2, and duplicate authority are forbidden.

The bounded result is:

- generation 1 PRESENT;
- zero post-restore command;
- no payload recopy;
- no acknowledgement recreation or duplication;
- no generation 2; and
- no duplicate command or publication authority.

Consensus-committed state remains authoritative. A local log entry may be overwritten or may become committed; neither possibility is decided from the earlier client outcome or transport evidence.

### Implemented semantic scenarios and validated responsibilities

The shared internal `REQ-CLUSTER-048` `Ability` now covers these validated responsibilities, confirmed by two actual 6-scenario/147-step passes:

1. **Established forwarding baseline.** Three actual voters run, all proxy directions forward, sole leader A is stable, baseline log observations converge, the selected reference is absent, and the exact pre-existing B/C connections are bound without assigning TLS or protocol semantics to proxy counters.
2. **In-place target-wide response-path activation.** B/C `PEER_TO_SOURCE` changes to `DISCARD` on the bound established connections without closing or replacing them, while every source-to-target direction and both A directions continue forwarding.
3. **One A-pinned command and pre-stepdown diagnostic correlation.** Exactly one selected command remains pinned to A. Before A steps down, one new term/index observation is present on A/B/C while the selected command has not applied, no committed reference or generation exists, and the client has not succeeded.
4. **Bounded stepdown and sole higher-term election.** A loses response-confirmed majority and steps down; B or C becomes exactly one higher-term leader through reachable A; all voters remain running; simultaneous-leader samples fail closed.
5. **Actual uncertain client non-success.** The exact A-pinned client attempt ends in non-success through actual Ratis behavior, with no fallback or synthetic classification, while the result is explicitly not proof of non-commit.
6. **Possible pending-entry commit.** The oracle permits and resolves the new-leader+A majority committing the pending generation-1 command despite prior client non-success; follower term/index presence and proxy counters remain non-authoritative.
7. **Lossy restoration and fresh peer convergence.** B/C response forwarding is restored without replay or buffering, fault-era connections then close, newly accepted connections use the configured end-to-end UUID-mTLS path, and ordinary Ratis converges within finite bounds.
8. **Committed-state-first continuation.** Consensus-committed state is queried before any post-fault submission. Generation 1 is confirmed PRESENT; zero post-restore command. Blind retry, payload recopy, recreated acknowledgement, generation 2, and duplicate authority are forbidden.
9. **Deterministic controls, finite ownership, evidence discipline, and scope.** Exact bindings, finite deadlines and capacities, fail-closed conflicts, payload-free evidence, deterministic teardown, zero resource leaks, production unchanged, and every explicit exclusion hold.

These are implemented and validated responsibilities, confirmed by passing Gherkin scenarios and runner evidence.

### Deterministic finite control, resource, and evidence rules

Every control and observation must bind the exact experiment, scenario, target proxy, direct backend, direction, control epoch, accepted connection identity, baseline connection set, voter, baseline term/index, new term/index, sample, client endpoint, command attempt, operation identity, artifact identity, acknowledgement identities, expected generation, leader observation, committed-state query, and deadline. Missing, duplicate, stale, late, incomplete, or conflicting coordinates fail closed without retargeting, fallback, inferred success, or inferred authority.

Every baseline wait, route transition, stream observation, command attempt, log correlation, apply/reference query, stepdown wait, election sample, client completion, committed-state resolution, restoration, connection close, reconnection, convergence check, post-restoration committed-state confirmation, and teardown has an explicit finite deadline. Listeners, sockets, both pump directions, buffers, queues, counters, tasks, timers, clients, executors, samples, and retained records have finite capacity and one deterministic owner.

Evidence may contain only bounded structured coordinates and non-sensitive route, connection, chunk, byte, voter, term, index, sample, outcome, generation, authority, and resource counts needed by the oracle. It must not contain opaque byte excerpts, TLS plaintext, TLS-record classifications, Ratis command content, object payloads, bucket or object keys, filesystem paths, headers, credentials, certificates, private keys, secrets, or free-form exception text.

Teardown runs after success, failure, timeout, or cancellation. It restores B/C response forwarding before closing fault-era connections, closes both sides of every accepted connection and every listener, cancels bounded pumps, tasks, and timers, closes clients and executors, releases observations, and reports zero owned-resource leaks. Teardown and restoration grant no semantic authority.

### Explicit exclusions

This decision does not implement, validate, or promise:

- IP-packet, TCP-segment, TLS-record, HTTP/2-frame, gRPC-message, protobuf-message, Ratis-message, Raft-request, Raft-response, heartbeat, vote, append-entries, acknowledgement, command, or payload-aware fault semantics;
- source-specific source-to-target pair filtering, pair matrices, two-component partitions, IP filtering, firewall semantics, or generalized asymmetric routing;
- delay, reordering, duplication, mutation, corruption, bandwidth limits, selective protocol-message loss, or replay of discarded bytes;
- fresh-handshake loss, TLS connection-establishment failure, reconnection failure, or use of those outcomes as established-delivery evidence;
- long or arbitrary partition duration, election stability over an extended fault, repeated leader churn, or arbitrary recovery cycles;
- broad split-brain absence or tolerance, proof over unsampled instants, production availability, request readiness, bounded latency, or successful service during the election window;
- voter stop, crash, restart, replacement, duplicate live identity, TLS identity or trust changes, certificate rotation, or key changes;
- membership admission, promotion, demotion, removal, joint consensus, topology expansion, or two-node availability;
- public S3 behavior, Admin behavior, a production fault-control API, production activation, production chaos, or production controls;
- completion of broad `REQ-CLUSTER-018`, broad `REQ-CLUSTER-017`, or EP-10.

Follower log term/index presence remains diagnostic and never becomes apply, commit, reference, generation, client-outcome, or publication authority. Client non-success remains uncertain and never becomes proof of non-commit.

## Consequences

- The slice distinguishes established response-path delivery loss from source-to-target ingress loss, total isolation, and connection-establishment failure.
- Preserving established B/C connections at activation permits upstream replication to reach follower logs while withholding downstream transport from A, without assigning protocol semantics to discarded chunks.
- The pre-stepdown term/index correlation can diagnose follower log presence while explicit state-machine and committed-state observations preserve the authority boundary.
- A can step down after losing response-confirmed majority even though the selected entry is present in all three logs.
- Keeping A target ingress fully forwarding permits a nondeterministic B-or-C winner to form a higher-term majority with A; correctness requires one sole leader, not a prescribed winner.
- The pending command may commit after the original client has observed non-success, so callers must resolve consensus-committed state rather than infer failure or retry blindly.
- Restoration is intentionally lossy: discarded bytes are not replayed. Forwarding is restored before fault-era connections close so replacement connections can establish fresh end-to-end TLS and ordinary Ratis convergence.
- At-most-generation-1 and no-recopy rules preserve command, artifact, and acknowledgement identity across the uncertain outcome.
- Test complexity increases for in-place directional pumps, exact pre-existing connection binding, pre-stepdown log correlation, actual client completion, higher-term election observation, committed-state-first recovery, and deterministic teardown.
- `REQ-CLUSTER-048` is now implemented-and-validated. Broad `REQ-CLUSTER-018` remains not implemented; `REQ-CLUSTER-017` and EP-10 remain partial. Production and C4 remain unchanged.

## Alternatives Considered

### Close connections when activating discard

Not selected. Downstream bytes on replacement connections could include a new TLS handshake. Their loss would test connection establishment rather than response delivery on established peer streams.

### Discard source-to-target bytes

Not selected. ADR 0051 and ADR 0053 already bound source-to-target target-ingress loss. This decision needs follower term/index presence before A stepdown while A lacks response-confirmed majority.

### Discard only one selected reply, TLS record, gRPC message, or Ratis response

Not selected. The proxy is TLS-transparent and protocol-opaque. It may control only target-wide direction and arbitrary TCP stream chunks; it has no message boundary or semantic selector.

### Filter a specific source-to-target pair

Not selected. The accepted target proxies apply to a target regardless of source. Pair filtering would require a different seam and broaden the work toward the unimplemented generalized partition matrix.

### Discard A target response traffic

Not selected. A's fully forwarding target path is required so B or C can obtain a reachable second voter and form the higher-term new-leader+A majority.

### Treat follower log presence as proof of commit

Not selected. Followers append before their responses establish leader-observed progress. Term/index presence is diagnostic and cannot substitute for state-machine apply or consensus-committed reference authority.

### Treat client non-success as proof that retry is safe

Not selected. The new-leader+A majority may commit the pending entry after the original client has observed non-success. Committed-state resolution must precede any post-fault submission.

### Buffer discarded bytes and replay them on restoration

Not selected. Replay would turn loss into delay/reordering and could create protocol behavior outside the opaque discard model. Discarded bytes remain lost.

### Keep fault-era connections after restoration

Not selected. Recovery requires a clean post-fault end-to-end TLS peer path. Forwarding is restored first, then fault-era connections close and ordinary Ratis creates new connections.

### Add production controls or broader partition claims

Not selected. The bounded internal Ability can be implemented through test-source seams. Production authority, long partitions, arbitrary pair matrices, readiness, availability, and broad split-brain claims require separate requirement-first decisions and evidence.

## Evidence

`REQ-CLUSTER-048` is implemented-and-validated. Two actual 6-scenario/147-step passes on the accepted test-only proxy-addressed cluster of three real continuously running Apache Ratis `RaftServer` voters with production state machine, codec, fixed group/UUIDs, UUID-bound mTLS, identity persistence, and snapshots.

The combined exact 28-runner current-tree local selector through `REQ-CLUSTER-048` passed under a user-confirmed systemd sleep inhibitor with BUILD SUCCESS in 17:25 (`target/ci-ep10/req-cluster-008-015-021-048-focused-mechanisms-local-retry.log`). The first combined attempt failed at Surefire fork startup for `ReqCluster038ParameterizedEcRetirementCucumberTest` after 6:48, with no semantic failure; the immediate focused rerun passed `ReqCluster038ParameterizedEcRetirementCucumberTest` 21/184 in 1:40 (`target/ci-ep10/req-cluster-038-after-048-fork-startup-rerun.log`). The retry combined 28-runner passed with all expected Surefire runner reports present and zero failures/errors.

No remote GitHub Actions result exists, and remote CI is not claimed green.

The generated Gherkin requirements appendix is fresh at 667 scenarios / 34 feature files. The `REQ-CLUSTER-048` scenarios are tagged `@implemented-and-validated` in the shared feature file.

The accepted `REQ-CLUSTER-047` evidence at source baseline `b9fa25b1c2569615da4a947f7e89b73d15985601` remains historical context; it is not `REQ-CLUSTER-048` evidence and must not be carried forward as this ADR's evidence.

## Related Requirements

- `REQ-CLUSTER-048` — implemented-and-validated for the exact bounded established-connection B/C peer response-path loss, uncertain A-pinned client outcome, higher-term new-leader+A resolution, lossy restoration, and committed-state-first continuation described here.
- `REQ-CLUSTER-047` — remains implemented-and-validated only for ADR 0053's bounded total target-ingress isolation and recovery scope; its accepted evidence is historical context, not `REQ-CLUSTER-048` evidence.
- `REQ-CLUSTER-046` — remains implemented-and-validated only for ADR 0052's bounded network-induced transition and stale-old-leader fencing scope.
- `REQ-CLUSTER-045` — remains implemented-and-validated only for ADR 0051's bounded target-wide peer-ingress harness and stable-term source-to-target loss scope.
- `REQ-CLUSTER-018` — remains `@not-implemented`; this decision does not implement or validate its broad partition and generalized fault matrix.
- `REQ-CLUSTER-017` — remains `@partial`; this decision does not complete broad healing, lifecycle, rebalance, cleanup, or repeated coordinator-change behavior.
- EP-10 — remains `@partial`; this slice does not complete the epic.

## Related ADRs

- [ADR 0027 — Authoritative cluster control plane and direct quorum data path](0027-authoritative-cluster-control-plane-and-direct-quorum-data-path.md).
- [ADR 0028 — First three-node cluster implementation baseline](0028-first-three-node-cluster-implementation-baseline.md).
- [ADR 0047 — Bounded independent control-voter and replica-data lifecycle resilience](0047-bounded-independent-control-voter-and-replica-data-lifecycle-resilience.md).
- [ADR 0051 — Bounded test-only TLS-transparent Ratis peer-routing target-ingress TCP proxies](0051-bounded-test-only-tls-transparent-ratis-peer-routing-target-ingress-tcp-proxies.md).
- [ADR 0052 — Bounded network-induced Ratis leader transition and stale-old-leader fencing](0052-bounded-network-induced-ratis-leader-transition-and-stale-old-leader-fencing.md).
- [ADR 0053 — Bounded total Ratis target-ingress isolation and no-split-brain recovery](0053-bounded-total-ratis-target-ingress-isolation-and-no-split-brain-recovery.md).

## Related ARC42 (implementation-informed)

ARC42 chapters 2, 4, 5, 6, 8, 9, 10, 11, and 12 now record this boundary as Implementation-informed with evidence counts. This documentation update includes the README, roadmap, test report, generated requirements appendix (667 scenarios / 34 feature files), and the combined 28-runner evidence:

- [ARC42 chapter 2 — Architecture Constraints](../arc42/src/02_architecture_constraints.adoc) — implementation-informed production-unchanged, established-connection, TLS-transparent, finite-control, and scope constraints.
- [ARC42 chapter 4 — Solution Strategy](../arc42/src/04_solution_strategy.adoc) — implementation-informed test-only target-wide `PEER_TO_SOURCE` opaque-stream strategy.
- [ARC42 chapter 5 — Building Block View](../arc42/src/05_building_block_view.adoc) — implementation-informed test-harness responsibilities without a production building block or C4 change.
- [ARC42 chapter 6 — Runtime View](../arc42/src/06_runtime_view.adoc) — implementation-informed forwarding baseline, in-place discard, A-pinned command, stepdown, higher-term election, restoration, convergence, and committed-state-first sequence.
- [ARC42 chapter 8 — Cross-cutting Concepts](../arc42/src/08_concepts.adoc) — implementation-informed opacity, diagnostic-versus-authority, uncertain-outcome, identity-preserving continuation, and evidence rules.
- [ARC42 chapter 9 — Architecture Decisions](../arc42/src/09_architecture_decisions.adoc) — Accepted lifecycle indexing with evidence.
- [ARC42 chapter 10 — Quality Requirements](../arc42/src/10_quality_requirements.adoc) — implementation-informed quality Scenario 33 with passing evidence.
- [ARC42 chapter 11 — Technical Risks](../arc42/src/11_technical_risks.adoc) — bounded implementation-informed risks for protocol semantics, follower-log authority, client non-success, fresh-handshake loss, arbitrary partitions, split brain, readiness, and production availability.
- [ARC42 chapter 12 — Glossary](../arc42/src/12_glossary.adoc) — implementation-informed definitions for established-stream peer response-path loss, `PEER_TO_SOURCE`, fault-era connection, and committed-state-first continuation.
