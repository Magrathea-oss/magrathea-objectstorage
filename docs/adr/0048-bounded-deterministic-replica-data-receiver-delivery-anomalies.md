# ADR 0048 — Bounded deterministic replica-data receiver delivery anomalies

## Status

Accepted

- Decision date: 2026-07-17
- Evidence checked: 2026-07-17
- Requirement: `REQ-CLUSTER-042` (`@implemented-and-validated` for this exact bounded internal `Ability`)
- Evidence scope: current local working tree

Acceptance is limited to deterministic receiver-observed delivery anomalies in the fixed A/B/C whole-object path. It does not accept packet or transport reordering, the broad fault matrix in `REQ-CLUSTER-018`, completion of `REQ-CLUSTER-017`, completion of EP-10, or production readiness. EP-10 remains `@partial`, and `REQ-CLUSTER-018` remains `@not-implemented`.

## Context

ADRs 0027 and 0028 establish the fixed A/B/C baseline: separate Apache Ratis control traffic and grpc-java replica-data traffic, stable UUID identities, UUID-bound mutual TLS, real filesystem persistence, payload frames of at most 65,536 bytes, `N=3`, `W=2`, no degraded writes, and payload exclusion from Ratis. ADR 0030 establishes deterministic bounded fault selection and payload-free evidence. ADR 0047 validates independent control-voter and replica-data lifecycle behavior without implementing packet-level partition behavior.

The grpc-java replica server disables automatic inbound demand, requests one message at a time, accepts metadata before payload, and advances demand only after the ordinary local sink accepts the current frame. `FileLocalArtifactStore` remains responsible for exact contiguous offsets, bounded length, final SHA-256 verification, durable local publication, and cleanup of unpublished temporary state. `ClusterWriteCoordinator` counts only matching durable transfer results, requires `W=2`, and submits a payload-free reference through Ratis only after preparation succeeds.

`ReplicaTransferFaultPlan` is the narrow receiver interception seam. Its production default is `none()`. The accepted additive contract uses an interruptible `beforePayload` callback, an identity-by-default `deliveredOffset` mapping, and a closed delivery count of one or two presentations. `GrpcReplicaServer` rejects any delivery count outside that range and checks terminal or cancellation state after the callback and before every sink presentation.

Offset substitution and duplicate sink presentation occur after grpc-java has delivered an application message and before the ordinary sink accepts it. This ADR calls them **receiver delivery anomalies**. They are not packet, TCP, HTTP/2, transport-frame, or grpc-java message reordering or duplication, and the evidence makes no packet-reordering claim.

## Decision

### Fixed bounded receiver behavior

Accept internal `Ability` `REQ-CLUSTER-042` for exactly the fixed A/B/C whole-object path. Validation plans bind a stable operation identity, retry attempt, exact target UUID, one-based frame occurrence and index, declared offset, anomaly kind, event ID, and a positive one-fire budget. Selection cannot retarget when a coordinate is absent and cannot depend on random choice, percentage, callback timing, process-global order, or fallback targets.

The accepted cases use a 1,048,593-byte fixture transferred as sixteen complete 65,536-byte frames and one final 17-byte frame. The selected coordinate is frame occurrence/index 2 at offset 65,536.

1. **Default path.** `ReplicaTransferFaultPlan.none()` preserves identity offset mapping, one sink presentation, manual demand, exact bytes, durable acknowledgement, and ordinary A/B/C reference publication without allocating anomaly-owned copies, timers, tasks, evidence writers, or retained resources.
2. **Successful bounded delay.** One selected receiver callback delays for 100 ms under a five-second replica RPC deadline. No next payload is requested while that callback is pending. The unchanged frame is then accepted at offset 65,536, all 17 frames are durably published, and B emits one ordinary operation-bound durable acknowledgement.
3. **Next-offset receiver anomaly.** The selected unchanged frame is presented at offset 131,072 while the sink expects 65,536. The ordinary sequencing check rejects it before those selected bytes are written, aborts and removes unpublished temporary state, demands no later frame, and emits no durable acknowledgement.
4. **Same-offset duplicate receiver anomaly.** The selected frame is accepted once at offset 65,536 and presented again at the same offset before frame 3 is demanded. Because the sink then expects 131,072, it rejects the duplicate, aborts the complete unpublished prefix, publishes no artifact, and emits no durable acknowledgement.
5. **Deadline-expiring delay.** One selected callback is held for 500 ms under a 100 ms replica RPC deadline. Deadline expiry cancels the RPC and terminally aborts the unpublished sink. When the delayed callback later returns, the server's terminal check fences it before sink acceptance, local publication, acknowledgement, demand advancement, coordinator success, proposal, submission, or commit. Repeated terminal signals or callback attempts cannot resurrect authority.

The validation plan owns at most one selected 65,536-byte frame and one finite interruptible delayed action. RPCs, barriers, waits, resources, and teardown remain finite. The production server adds no scheduler, public control API, or persistent anomaly configuration.

### Sequencing, durability, and acknowledgement authority

`FileLocalArtifactStore` remains the sole sequencing and local durability authority. Receiver delivery controls do not bypass or weaken:

- exact contiguous-offset validation;
- declared-length and SHA-256 validation;
- file and directory durability requirements;
- atomic publication of a complete immutable artifact;
- abort cleanup of unpublished temporary state; or
- construction and validation of a durable `TransferResult`.

An anomalous, cancelled, timed-out, incomplete, cleaned, or late result never counts as an acknowledgement. The validation seam cannot manufacture a `TransferResult`, mark bytes durable, alter topology or policy epochs, or convert receiver rejection into coordinator success.

### Quorum and reference publication

The fixed `N=3/W=2` rule and no-degraded-write policy remain unchanged.

- With B anomalous, exact acknowledgements from local A and remote C satisfy `W=2`; one ordinary reference naming only A and C is proposed, submitted to real Ratis, committed, and read back.
- With both remote participants B and C anomalous, only A acknowledges. `ClusterWriteCoordinator` refuses publication below `W=2` before reference proposal or Ratis submission; no generation, fallback, or success signal is created.

Payload bytes, delayed frames, anomaly plans, counters, and receiver evidence never enter Ratis. Ratis receives only the existing payload-free reference metadata after the ordinary acknowledgement and fencing gates succeed.

### Determinism, evidence, and production default

The acceptance harness owns deterministic finite plans and payload-free counters. Replay in forward, reverse, retry, duplicate-callback, and parallel callback order produces the same decision and outcome for the same logical event set. Reusing an event ID with different coordinates fails closed, and an absent coordinate is skipped without consuming its one-fire budget or retargeting another frame.

Counters distinguish selected, fired, delayed, sink-accepted, sequencing-rejected, deadline-cancelled, late-callback-suppressed, acknowledged, below-`W=2` refused, proposed, submitted, committed, demand, and closed-resource outcomes. They contain no payload bytes or excerpts, bucket or object keys, paths, headers, credentials, certificates, secrets, or free-form exception text.

`ReplicaTransferFaultPlan.none()` remains the production default. No S3, Admin, public gRPC, storage-engine object, membership, packet-proxy, or generic network-fault API is added. Ordinary production composition and the accepted `REQ-CLUSTER-040` and `REQ-CLUSTER-041` paths remain unchanged.

### Explicit exclusions

This decision does not implement or validate:

- directional packet loss, packet delay, packet duplication or reordering, asymmetric connectivity, HTTP/2/TCP proxy behavior, or a general network partition engine;
- control-plane or Ratis message loss, delay, duplication, or reordering;
- stale leaders, split brain, duplicate live node identity, or repeated coordinator changes;
- dynamic membership, admission, replacement, promotion, demotion, or removal;
- two-node-loss availability, generalized topology, scale, capacity, readiness, or production availability; or
- broad healing, rebalance, orphan reclamation, or production chaos support.

No C4 change follows because the accepted implementation adds no stable component, container, external interface, deployment unit, or trust boundary.

## Consequences

- Receiver sequencing, deadline cancellation, cleanup, acknowledgement fencing, and fixed-quorum publication are semantically validated without overstating transport behavior.
- Manual one-message demand remains observable: a delayed callback cannot advance demand before ordinary sink acceptance.
- Next-offset and same-offset duplicate presentations fail through the ordinary filesystem sink contract rather than through a substitute validator.
- Terminal state fences a callback completing after deadline so it cannot regain sink, acknowledgement, coordinator, or Ratis authority.
- One rejected remote still permits ordinary A+C `W=2` publication; two rejected remotes prevent proposal and submission.
- The production change is a small additive receiver seam with a no-op default. Deterministic plans, barriers, replay logic, and detailed counters remain validation-only.
- `REQ-CLUSTER-042` is implemented and validated only for this bounded internal Ability. `REQ-CLUSTER-018` remains not implemented, while `REQ-CLUSTER-017` and EP-10 remain partial.

## Alternatives Considered

### Use a packet proxy or network-emulation framework

Not selected. Such tooling would broaden the work into `REQ-CLUSTER-018` and is required before making claims about actual directional packet loss, delay, duplication, or reordering.

### Describe offset substitution as network reordering

Not selected. grpc-java has already delivered the application message when the validation seam changes the offset passed to the sink. Calling that packet or network reordering would overstate the evidence.

### Add a production anomaly scheduler and configuration API

Not selected. The accepted slice needs only a finite interruptible validation callback and terminal checks in the existing receiver. A production scheduler or externally configurable fault API would add authority and lifecycle surface not required by this decision.

### Buffer and reorder multiple payload frames

Not selected. It would retain more payload and complicate demand ownership. The accepted next-offset case changes only the declared sink offset of one bounded frame and does not claim actual message reordering.

### Accept a duplicate as an idempotent replay

Not selected within one active transfer. Stable operation/artifact retry semantics do not permit a second presentation at an already consumed offset in the same stream.

### Count a rejected target or publish below `W=2`

Not selected. Either choice would bypass the durable acknowledgement boundary and contradict the fixed no-degraded-write policy.

### Put anomaly commands, payloads, or evidence in Ratis

Not selected. Receiver anomalies remain on the direct replica-data path, and Ratis remains the payload-free metadata authority.

## Evidence

Evidence checked on 2026-07-17 establishes the following for `REQ-CLUSTER-042`:

1. **Implementation.** `cluster-data-grpc-infrastructure/src/main/java/com/example/magrathea/cluster/data/grpc/ReplicaTransferFaultPlan.java` contains the additive identity-by-default offset and closed delivery-count contract. `cluster-data-grpc-infrastructure/src/main/java/com/example/magrathea/cluster/data/grpc/GrpcReplicaServer.java` invokes it after frame mapping, checks cancellation before sink use, preserves manual demand, and retains `ReplicaTransferFaultPlan.none()` in ordinary constructors.
2. **Focused semantic execution.** `cluster-control-ratis-infrastructure/target/surefire-reports/TEST-com.example.magrathea.cluster.control.ratis.reqcluster042.ReqCluster042ReceiverDeliveryCucumberTest.xml` and `cluster-control-ratis-infrastructure/target/cucumber-json/req-cluster-042-receiver-delivery.json` record all selected scenarios and steps passing. The complete focused log is `target/agent-evidence/req-cluster-042-full-semantic.log` with `BUILD SUCCESS`.
3. **Real-component boundary.** The acceptance harness uses real fixed A/B/C Apache Ratis, real `FileLocalArtifactStore` instances, real grpc-java clients and servers with UUID-bound mTLS, and production `ClusterWriteCoordinator` publication. The 100 ms delay succeeds within the five-second deadline; next-offset and same-offset duplicate presentations are rejected without acknowledgement; and the 500 ms/100 ms deadline case cancels, cleans up, and fences late completion.
4. **Quorum and payload exclusion.** One anomalous remote publishes only from exact A+C acknowledgements. Both anomalous remotes refuse below `W=2` before proposal or submission. Real Ratis commands, persistence, results, and committed references remain free of fixture bytes, delayed frames, plans, and receiver evidence.
5. **Determinism and compatibility.** One-fire coordinate selection, conflict rejection, absent-coordinate skip, replay ordering, payload-free counters, bounded ownership, and the no-op default path pass. The evidence explicitly denies packet, transport-frame, and grpc-java message reorder or duplication claims.
6. **Regression, inventory, and CI boundary.** Focused `REQ-CLUSTER-041`, `REQ-CLUSTER-040`, replica-data, full data-module, and coordination logs under `target/req-cluster-042-evidence/` end in `BUILD SUCCESS`. The checked architecture inventory remains 556 tracked production Java sources, 91 direct non-test dependencies plus 2 profile declarations. Late local evidence in `target/ci-ep10/req-cluster-008-015-021-042-focused-mechanisms-local.log` records the exact configured 22-runner EP-10 selector through `REQ-CLUSTER-042` passing in one Maven command with `BUILD SUCCESS` and Maven `Total time: 01:28 h`; Surefire reports 4685 s for `ReqCluster038ParameterizedEcRetirementCucumberTest`. That wall timing is host-suspension-contaminated, not a `REQ-CLUSTER-038` performance regression: KDE PowerDevil requested host suspension at 2026-07-17 03:08:09, the journal records kernel suspend entry followed by resume/suspend exit at 04:24:42, and Cucumber attributed 4594.269 s to the `REQ-CLUSTER-038` `Before` hook. The proven suspension lasted 1 h 16 min 33 s, so subtracting it from the Maven elapsed time gives an approximate active combined elapsed time of 11 min 27 s. An exact scenario rerun recorded a 2.322 s `Before` hook, a 6.217 s runner, and a 10.626 s Maven reactor; `target/req038-slow-scenario-rerun.log` records `BUILD SUCCESS`, runner 6.217 s, and reactor 10.626 s. The contaminated wall time therefore does not contradict the workflow's 20-minute active execution budget. No remote GitHub Actions result exists for this selector, and remote CI is not claimed green.
7. **Source-to-test ratio.** The shared feature provides 8 selected source scenarios and the Cucumber JSON records 163 expanded steps, an evidence ratio of `8/163`, with zero non-passing steps.

This evidence is bounded to the exact receiver-observed cases in `REQ-CLUSTER-042`. It supplies no evidence for packet reordering, broad `REQ-CLUSTER-018`, EP-10 completion, scale, readiness, or production availability.

## Related Requirements

- `REQ-CLUSTER-042` — implemented and validated for the exact bounded receiver-observed delivery anomaly scope in this ADR.
- `REQ-CLUSTER-041` — implemented-and-validated split control-voter and replica-data lifecycle scope; regression remains passing.
- `REQ-CLUSTER-040` — implemented-and-validated deterministic replica-frame mutation scope; regression remains passing and is not broadened.
- `REQ-CLUSTER-018` — remains `@not-implemented` for broad packet, transport, partition, stale-leader, split-brain, and related generalized fault behavior.
- `REQ-CLUSTER-017` — remains `@partial`; this decision does not complete broad lifecycle, healing, rebalance, or cleanup scope.

## Related ADRs

- ADR 0027 — Authoritative cluster control plane and direct quorum data path.
- ADR 0028 — First three-node cluster implementation baseline.
- ADR 0030 — Deterministic storage-pipeline fault injection.
- ADR 0047 — Bounded independent control-voter and replica-data lifecycle resilience.
