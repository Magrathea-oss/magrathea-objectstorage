# ADR 0049 — Bounded test-only TLS-transparent directional replica-data TCP proxy

## Status

Accepted

- Decision date: 2026-07-17
- Evidence checked: 2026-07-17
- Requirement: `REQ-CLUSTER-043` (`@implemented-and-validated` for this exact bounded internal `Ability`)
- Evidence scope: current local working tree

Acceptance is limited to deterministic directional forwarding loss on replica-data TCP streams in the fixed A/B/C topology. It does not accept broad `REQ-CLUSTER-018`, complete `REQ-CLUSTER-017`, complete EP-10, establish IP-packet behavior, or establish production readiness. `REQ-CLUSTER-018` remains `@not-implemented`; `REQ-CLUSTER-017` and EP-10 remain `@partial`.

## Context

[ADR 0027](0027-authoritative-cluster-control-plane-and-direct-quorum-data-path.md) and [ADR 0028](0028-first-three-node-cluster-implementation-baseline.md) establish separate Apache Ratis control traffic and grpc-java replica-data traffic, stable UUID identities, UUID-bound mutual TLS, direct immutable payload transfer, real filesystem persistence, `N=3`, `W=2`, no degraded writes, and payload exclusion from Ratis. [ADR 0030](0030-deterministic-storage-pipeline-fault-injection.md) establishes bounded deterministic fault selection and payload-free evidence.

[ADR 0047](0047-bounded-independent-control-voter-and-replica-data-lifecycle-resilience.md) validates independently closing control-voter and replica-data roles, but a stopped role does not model directional transport loss. [ADR 0048](0048-bounded-deterministic-replica-data-receiver-delivery-anomalies.md) validates receiver-observed delay, offset substitution, and duplicate sink presentation after grpc-java receipt, but explicitly does not claim packet, TCP, HTTP/2, or grpc-java transport loss.

`REQ-CLUSTER-043` validates bounded loss of forwarding in one selected direction of the real replica-data TCP stream while retaining the actual grpc-java and UUID-bound mTLS exchange. The accepted test-only proxy creates that seam without changing production transport authority, weakening TLS, interpreting encrypted stream content, or partitioning the Ratis control plane. Its opaque TCP read chunks are not IP packets and supply no packet-boundary, sequencing, reordering, or duplication evidence.

## Decision

### Fixed proxy boundary and transparent forwarding

Accept a bounded test-only TCP proxy and harness for `REQ-CLUSTER-043` on exactly fixed nodes A, B, and C. The proxy wraps replica-data connections only. It does not wrap, route, delay, or alter Ratis or any other control-plane connection.

The proxy operates below TLS and application framing:

- real grpc-java UUID-bound mutual-TLS bytes pass through unchanged between the original endpoints as opaque TCP stream chunks;
- the proxy never terminates TLS, presents a certificate, decrypts traffic, or changes peer identity;
- it never parses TLS records, HTTP/2 frames, gRPC messages, protobuf messages, or payload/application frames;
- it never inspects, copies for interpretation, mutates, logs, hashes, or derives decisions from object payload bytes;
- an arbitrary proxy read chunk is not an IP packet or an application frame and supplies no packet semantics; and
- its baseline mode forwards both TCP directions until finite connection teardown.

Direction selection, trigger state, deadlines, counters, and teardown are owned by the test harness. They are not production configuration or runtime authority.

### Deterministic directional-loss cases

The accepted loss controls are closed to two case types. The directions below name B as the selected remote; the same closed rule may bind fixed remote C as A→C or C→A when the B+C case selects both remotes. No node outside fixed B/C and no unselected direction can be targeted.

1. **Upstream A→B loss.** The harness may disable only the A-to-B direction after an operation-bound filesystem probe has verified that B staged the first exact 65,536-byte prefix in its temporary file. The local harness probe is outside the proxy and emits only a payload-free observation and counters; the proxy remains opaque. Prefix observation proves that B began ordinary receive-side staging but grants no durability or acknowledgement authority. The proxy then refuses further upstream forwarding without retargeting another operation, node, connection, or direction.
2. **Downstream B→A loss.** The harness may disable only the B-to-A direction after a bounded missing-artifact preflight has established and retained the target grpc-java mTLS channel and proxy connection. A single exact 134-byte object can continue upstream on that same channel and persist through B's ordinary grpc-java receiver and `FileLocalArtifactStore` while B's return traffic, including its acknowledgement, is suppressed. Filesystem persistence at B cannot be reclassified as an acknowledgement received by A.

All connection establishment, trigger observation, forwarding, loss activation, replica RPCs, waits, retries, restoration, and teardown have explicit finite deadlines. A missed trigger fails the selected experiment without choosing a fallback coordinate or applying loss to another connection.

### Quorum, publication, restoration, and retry

The unchanged fixed whole-object policy remains `N=3/W=2`, with no degraded write or fallback target. Only distinct exact durable acknowledgements actually received and validated by the coordinator count.

- With forwarding disabled toward one remote and the other remote exact, local A plus the exact remote satisfy `W=2`. The coordinator may publish one ordinary reference naming only those exact acknowledgers. A remote that persisted bytes but whose acknowledgement was suppressed is not named merely because its filesystem contains an exact artifact.
- With both B and C selected for upstream forwarding refusal, only local A acknowledges. Preparation refuses below `W=2` before reference construction, proposal, submission, or publication. No reference, generation, reduced-durability result, fallback, or success signal is created.
- The harness restores only the selected proxy directions, closes the lost attempt's connection, and performs one exact retry over a fresh connection using the same operation and artifact identities. Existing exact artifacts and acknowledgements are replayed or deduplicated through the ordinary path, and compare-and-publish may produce at most one generation.

A proxy observation, byte count, socket state, temporary-file observation, or loss-control transition can never manufacture a durable acknowledgement, satisfy quorum, construct a reference, submit to Ratis, or infer a commit.

### Bounded evidence and exact teardown

The accepted harness emits explicit finite payload-free counters and evidence for at least:

- accepted and closed proxy connections;
- baseline upstream and downstream forwarding;
- pre-established target channels;
- target temporary-prefix observations;
- selected, activated, restored, skipped, and deadline-expired directional controls;
- upstream and downstream forwarding refusal;
- remote transfer outcomes and exact acknowledgements received;
- below-`W=2` refusals, reference constructions, proposals, submissions, and commits;
- exact retries and deduplicated or committed generations; and
- closed listeners, sockets, channels, tasks, timers, probes, executors, temporary resources, and operation-owned handles.

Evidence has finite record and numeric bounds and contains no payload bytes or excerpts, TLS plaintext, application frames, bucket or object keys, filesystem paths, headers, credentials, certificates, secrets, or free-form exception text. Exact teardown restores every selected direction, closes both sides of every proxy connection and listener, cancels finite tasks and timers, closes probes and executors, and reports zero operation-owned leaks. Teardown creates no acknowledgement, retry, membership, or publication authority.

### Authority boundary

The proxy and harness are test-only. They have no:

- production authority or production activation;
- configuration, Admin, S3, public gRPC, storage-engine object, or other public API;
- membership, topology, epoch, placement, retry, durability, acknowledgement, quorum, reference-publication, or Ratis authority;
- TLS endpoint, certificate, trust, identity, or key-management role; or
- payload, TLS-record, HTTP/2, gRPC, protobuf, or application-frame interpretation.

They must not be composed into ordinary production startup or represented as a production network component.

### Explicit exclusions

This decision does not implement or validate:

- Ratis or control-plane partition, loss, delay, duplication, reordering, or message interpretation;
- IP-packet loss, delay, reordering, duplication, sequencing, or packet-boundary interpretation;
- stale leaders, split brain, duplicate live identity, or repeated coordinator changes;
- dynamic membership, admission, replacement, promotion, demotion, or removal;
- scale, capacity, generalized topology, readiness, two-node-loss availability, or production availability;
- broad `REQ-CLUSTER-018`, which remains `@not-implemented`; or
- completion of broad `REQ-CLUSTER-017` or EP-10, both of which remain `@partial`.

No C4 change follows from this decision because the proxy is a test-only harness seam, not a stable production component, container, interface, trust boundary, or deployment boundary.

## Consequences

- Directional replica-data stream forwarding loss is validated at a real TCP boundary without terminating mTLS or replacing grpc-java and filesystem behavior.
- The downstream-loss case distinguishes exact remote persistence from an acknowledgement actually received and accepted by the coordinator.
- The upstream-loss case begins only after an exact operation-owned 65,536-byte temporary prefix is verified, making the cut coordinate deterministic while leaving encrypted stream interpretation outside the proxy.
- One exact remote plus local A retains ordinary `W=2` publication, while two selected remotes fail before reference construction, proposal, or submission.
- Restoration and one same-operation retry over a fresh connection preserve stable identities, deduplicate B's exact artifact, and produce one A+B generation.
- The proxy adds test complexity for finite listeners, bidirectional pumps, trigger coordination, deadlines, evidence, restoration, and leak-free teardown.
- The accepted implementation is confined to test sources and changes no production networking, TLS, membership, durability, acknowledgement, quorum, publication semantics, startup, or API.
- `REQ-CLUSTER-043` is implemented and validated only for this bounded internal Ability.

## Alternatives Considered

### Reuse receiver-delivery anomalies as transport-loss evidence

Not selected. ADR 0048 acts after grpc-java has delivered an application message. It cannot establish directional TCP loss or acknowledgement suppression on the encrypted transport.

### Stop replica-data roles

Not selected for this Ability. ADR 0047's lifecycle control makes a complete role unavailable and cannot independently suppress one direction of an already established connection.

### Terminate TLS or parse HTTP/2, gRPC, protobuf, or payload frames in the proxy

Not selected. Termination or parsing would replace the real end-to-end UUID-bound mTLS boundary, expand proxy authority, and create payload/security handling that this test seam does not need.

### Partition the Ratis control plane

Not selected. This decision isolates the replica-data path and preserves healthy fixed A/B/C control membership. Control-plane partition behavior remains outside this bounded slice.

### Add delay, reordering, duplication, or a general network-chaos engine

Not selected. The accepted contract permits only deterministic directional forwarding loss. A broader packet or network matrix belongs to separate requirement-first decisions under the still-unimplemented `REQ-CLUSTER-018` scope.

### Add a production proxy or fault configuration API

Not selected. Production interception, routing, fault activation, or public configuration would introduce a stable component and operational authority not required by this internal validation seam.

### Count exact persisted bytes as an acknowledgement

Not selected. Persistence observed at B cannot substitute for an acknowledgement received and validated by A. Doing so would bypass the existing durable-acknowledgement and `W=2` publication boundary.

## Evidence

Evidence checked on 2026-07-17 establishes the following for `REQ-CLUSTER-043`:

1. **Requirement and implementation.** The shared internal Ability in [phase-ep10-three-node-cluster-mechanisms.feature](../../s3-reactive-api-adapter/src/test/features/specs/phase-ep10-three-node-cluster-mechanisms.feature) contains 7 source scenarios tagged `@implemented-and-validated`. Test-only `DirectionalTcpProxy`, `ReqCluster043Harness`, runner, and explicit steps are under `cluster-control-ratis-infrastructure/src/test/java/com/example/magrathea/cluster/control/ratis/reqcluster043/`. The proxy uses two opaque TCP pumps per accepted connection and has no TLS, HTTP/2, gRPC, protobuf, payload-frame, durability, quorum, publication, or Ratis role. No production source, composition, startup, configuration, or API was changed for this Ability.
2. **Focused semantic execution.** Consecutive complete focused logs `target/reqcluster043-evidence/green-stable-1.log` and `target/reqcluster043-evidence/green-stable-2.log` end in `BUILD SUCCESS` with 7 selected executions passing. `cluster-control-ratis-infrastructure/target/cucumber-json/req-cluster-043-directional-replica-data-loss.json` records 146 passing expanded steps and no non-passing step. The source-to-execution evidence is therefore 7 source scenarios / 7 selected executions / 146 expanded steps.
3. **Real-component boundary and baseline.** The harness composes real fixed A/B/C Apache Ratis, real filesystem-backed `FileLocalArtifactStore` instances, real grpc-java servers and clients authenticated end to end by UUID-bound mTLS through deterministic test-only TLS-transparent proxies, and ordinary coordinator publication. With no loss selected, both proxies forward opaque TCP stream chunks in both directions, all three exact final artifacts persist, exactly three distinct A/B/C acknowledgements are accepted, and one generation naming A, B, and C is committed and read back.
4. **Directional outcomes and authority.** After B stages the first exact 65,536-byte prefix, refusing subsequent A→B stream-chunk forwarding leaves B without a final artifact or acknowledgement while exact A+C acknowledgements satisfy `W=2` and publish one A+C generation. Applying the independently bound cut to B and C leaves only A and refuses below `W=2` before reference construction, proposal, or submission. After same-channel preflight, B→A forwarding loss permits B to durably persist the exact 134-byte final artifact but hides its response; only A acknowledges, no reference or generation exists, and filesystem or proxy observations confer no authority. Restoring the A-B proxy, closing the lost attempt's connection, and retrying the same operation and artifact over a fresh connection reuses A, deduplicates B's existing exact artifact, receives exactly A+B acknowledgements, and commits and reads back one A+B generation.
5. **Determinism, evidence, and teardown.** Exact operation, attempt, proxy, accepted connection, and direction bindings; idempotent activation and release; fail-closed conflicts and missed coordinates; finite five-second deadlines; bounded listeners, sockets, pumps, buffers, queues, tasks, probes, channels, and executors; and zero-resource terminal counters pass. Controls, counters, and resource accounting are deterministic, bounded, and payload-free. Evidence contains no payload bytes or excerpts, decrypted TLS, object identifiers, paths, headers, credentials, certificates, keys, secrets, or free-form exceptions. The proxy forwards or discards arbitrary opaque TCP read chunks; those chunks are not IP packets and provide no packet-boundary, ordering, duplication, or sequencing evidence.
6. **Regression evidence.** `target/reqcluster043-evidence/regressions-final-040-042.log` ends in `BUILD SUCCESS` for `REQ-CLUSTER-042` at 8 selected executions / 163 expanded steps, `REQ-CLUSTER-041` at 6 / 107, and `REQ-CLUSTER-040` at 27 / 234. `target/reqcluster043-evidence/core-data-final.log` and `target/reqcluster043-evidence/core-coordination-final.log` record the data-plane and coordination suites passing with `BUILD SUCCESS`.
7. **CI and active-time boundary.** The current-tree completion gate is the exact configured selector of 23 unique runners through `ReqCluster043DirectionalReplicaDataLossCucumberTest`, run under a systemd sleep inhibitor after the retry-release counter audit. Its complete output in `target/ci-ep10/req-cluster-008-015-021-043-focused-mechanisms-local-final.log` ends in `BUILD SUCCESS` after `12:39 min`, finished at `2026-07-17T12:58:28+02:00`. Historical pre-audit evidence is retained separately: the first combined local attempt in `target/ci-ep10/req-cluster-008-015-021-043-focused-mechanisms-local.log` ended after `08:21 min` only when the Surefire fork for `ReqCluster039ParameterizedEcCleanupCucumberTest` failed during startup, with no semantic test failure or semantic failure report; the immediate focused historical rerun in `target/req039-after-combined-fork-failure.log` passed all 18 selected scenarios and 211 expanded steps with `BUILD SUCCESS` in `01:52 min`; and the earlier all-23 historical retry under a systemd sleep inhibitor in `target/ci-ep10/req-cluster-008-015-021-043-focused-mechanisms-local-retry.log` ended in `BUILD SUCCESS` after `12:31 min`. The preceding historical combined 22-runner local selector through `REQ-CLUSTER-042` also passed with `BUILD SUCCESS`. Its approximately 11 min 27 s active execution was reported as `01:28 h` wall time because the host was suspended for 1 h 16 min 33 s. The exact `REQ-CLUSTER-038` rerun remained fast and passing, so no regression is established and that host-suspension-contaminated wall time does not contradict the 20-minute active execution budget. No remote GitHub Actions result exists for this evidence, and none is claimed green.

This evidence is bounded to directional forwarding refusal on opaque encrypted replica-data TCP streams in fixed A/B/C. It supplies no evidence for IP-packet behavior, a general network partition engine, control-plane faults, broad `REQ-CLUSTER-018`, EP-10 completion, scale, readiness, or production availability.

## Related Requirements

`REQ-CLUSTER-017`, `REQ-CLUSTER-018`, `REQ-CLUSTER-041`, `REQ-CLUSTER-042`, and `REQ-CLUSTER-043` are defined in the shared internal cluster-mechanisms specification: [phase-ep10-three-node-cluster-mechanisms.feature](../../s3-reactive-api-adapter/src/test/features/specs/phase-ep10-three-node-cluster-mechanisms.feature).

- `REQ-CLUSTER-043` — implemented and validated for the exact bounded directional replica-data TCP stream-forwarding scope in this ADR.
- `REQ-CLUSTER-042` — implemented-and-validated bounded receiver-observed delivery anomalies; regression remains passing and does not provide TCP stream-loss evidence.
- `REQ-CLUSTER-041` — implemented-and-validated bounded independent control-voter and replica-data lifecycle behavior; regression remains passing and does not provide directional stream-loss evidence.
- `REQ-CLUSTER-018` — remains `@not-implemented` for the broad partition and generalized fault matrix.
- `REQ-CLUSTER-017` — remains `@partial`; this decision does not complete broad healing, rebalance, cleanup, or lifecycle scope.

## Related ADRs

- [ADR 0027 — Authoritative cluster control plane and direct quorum data path](0027-authoritative-cluster-control-plane-and-direct-quorum-data-path.md).
- [ADR 0028 — First three-node cluster implementation baseline](0028-first-three-node-cluster-implementation-baseline.md).
- [ADR 0030 — Deterministic storage-pipeline fault injection](0030-deterministic-storage-pipeline-fault-injection.md).
- [ADR 0047 — Bounded independent control-voter and replica-data lifecycle resilience](0047-bounded-independent-control-voter-and-replica-data-lifecycle-resilience.md).
- [ADR 0048 — Bounded deterministic replica-data receiver delivery anomalies](0048-bounded-deterministic-replica-data-receiver-delivery-anomalies.md).
