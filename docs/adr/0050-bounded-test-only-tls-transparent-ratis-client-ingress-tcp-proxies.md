# ADR 0050 — Bounded test-only TLS-transparent Ratis client-ingress TCP proxies

## Status

Accepted

- Decision date: 2026-07-17
- Evidence checked: 2026-07-17
- Architectural content: Implementation-informed
- Requirement: `REQ-CLUSTER-044` (`@implemented-and-validated` for this exact bounded internal `Ability`)
- Source baseline commit: `23783adb6bd16464edcbb6b2c12405c57adcbe49`
- Evidence scope: current local working tree

Acceptance is limited to coordinator/client ingress reachability in the fixed A/B/C Ratis topology. Broad `REQ-CLUSTER-018` remains `@not-implemented`; `REQ-CLUSTER-017` and EP-10 remain `@partial`. Production source, startup, configuration, APIs, TLS identity, membership, quorum, replica-data routing, and publication authority remain unchanged.

## Context

[ADR 0027](0027-authoritative-cluster-control-plane-and-direct-quorum-data-path.md) and [ADR 0028](0028-first-three-node-cluster-implementation-baseline.md) establish the fixed A/B/C topology, separate Apache Ratis control traffic and grpc-java replica-data traffic, stable UUID identities, UUID-bound mutual TLS, `N=3`, `W=2`, and payload exclusion from Ratis. [ADR 0047](0047-bounded-independent-control-voter-and-replica-data-lifecycle-resilience.md) separates voter and replica-data lifecycle authority. [ADR 0048](0048-bounded-deterministic-replica-data-receiver-delivery-anomalies.md) bounds receiver-side anomalies, and [ADR 0049](0049-bounded-test-only-tls-transparent-directional-replica-data-tcp-proxy.md) bounds TLS-transparent loss on replica-data streams only.

This decision distinguishes loss of the coordinator's ability to reach Ratis voter client-ingress endpoints from loss of Ratis peer connectivity. Stopping voters or proxying voter-to-voter traffic would change control quorum and would not establish this distinction. The intended topology therefore keeps all real A/B/C voters running and keeps every Ratis peer-to-peer direction direct and healthy. Only the `RatisControlPlaneAdapter` used by the coordinator addresses voter client ingress through three test-only proxies, one for each direct voter client endpoint.

The production Ratis package has the package-private construction points used by test source: the `RatisControlPlaneAdapter` constructor and the fixed group, base-properties, and TLS-parameter helpers in `SingleNodeRatisVoter`. A test-source factory declared in the same production Ratis package reuses those boundaries without making a production constructor or helper public and without changing production composition.

This slice concerns requests that do not reach a voter, or a nonleader redirect whose indicated leader cannot be reached from the coordinator. It deliberately excludes response loss after a request may have been accepted because that creates an uncertain-outcome reconciliation problem beyond this decision.

## Decision

### Preserve direct, healthy Ratis peer traffic

Validate with exactly the existing fixed A/B/C voters, stable peer UUIDs, group ID, membership, roots, certificates, and direct voter endpoints. Every voter-to-voter Ratis connection remains direct and healthy for the complete experiment. The proxies must never be inserted into Ratis server/peer addresses, peer replication, election, heartbeat, snapshot, or other voter-to-voter routes.

Only the coordinator's Ratis client-ingress view is different. Its alternate `RaftGroup` retains each `RaftPeerId` unchanged and retains the real direct server/peer and admin addresses. Each peer's client-ingress address points to that peer's dedicated proxy listener, which forwards to the peer's real direct client endpoint. Consequently, an available current-leader ingress route can still use the unchanged direct A/B/C peer quorum to commit.

The harness must assert this boundary from the effective direct voter group and alternate coordinator group before a scenario proceeds. Proxy state, redirect observations, and client failures must never be interpreted as a Ratis peer partition or quorum partition.

### Test-source adapter factory without production change

Use one test-source factory under:

`cluster-control-ratis-infrastructure/src/test/java/com/example/magrathea/storageengine/cluster/infrastructure/control/ratis/`

The factory is declared in the production Ratis Java package so it may reuse the existing package-private:

- fixed `RaftGroup` and group-ID construction;
- base `RaftProperties` construction;
- Ratis TLS `Parameters` construction; and
- `RatisControlPlaneAdapter(RaftGroup, RaftProperties, Parameters)` constructor.

It constructs a `RatisControlPlaneAdapter` over an alternate `RaftGroup` whose peer IDs and group identity are unchanged, whose server/peer routes remain the direct voter endpoints, and whose client-ingress addresses are the three proxy endpoints. The adapter continues to use the existing properties, retry policy, codec, TLS material, and production control-plane behavior.

This factory and every proxy/control object remain test source. No production API, constructor visibility, helper visibility, startup path, configuration property, dependency, or production Java source is changed.

### TLS-transparent opaque ingress proxies

Use three finite test-only TCP proxies, one coordinator-ingress route per voter. In baseline mode each proxy forwards both directions between the coordinator's Ratis client and the real voter client endpoint. A selected ingress control may discard only coordinator-to-voter opaque TCP bytes for its bound route before a TLS handshake or Ratis request reaches that voter.

The proxies:

- never terminate TLS, present a certificate, decrypt traffic, or participate in peer identity;
- never parse TLS records, HTTP/2 frames, gRPC messages, protobuf messages, Ratis requests, redirects, replies, or command content;
- never inspect, log, hash, copy for interpretation, or derive control decisions from application or Ratis payloads;
- forward or discard arbitrary TCP stream chunks, not IP packets or protocol messages; and
- never delay, reorder, duplicate, mutate, or selectively lose voter-to-coordinator responses.

Leadership and redirect outcomes are observed outside the proxy through bounded harness state and ordinary client results. Proxy counters remain opaque and cannot claim knowledge of a TLS record, request, command, redirect, submission, or commit.

### Validated semantic scenarios

The shared internal `REQ-CLUSTER-044` Ability is limited to these seven source scenarios:

1. **All ingress routes forward.** With all three coordinator-ingress routes forwarding and A/B/C peer traffic direct, exact replica-data acknowledgements from A, B, and C are accepted. The coordinator submits through the ordinary Ratis client path, commits, and reads back exactly one reference generation naming the exact acknowledgers.
2. **No coordinator ingress reaches any voter.** After exact replica-data acknowledgements are available, all three coordinator-to-voter ingress directions discard opaque bytes before a TLS handshake or request reaches a voter. No request is accepted, no command is submitted or committed, and the exact copied bytes and acknowledgements remain non-authoritative.
3. **Only a nonleader ingress route is available.** The bound nonleader route forwards bidirectionally and returns an actual ordinary Ratis `NotLeader` observation identifying the current leader. Every route by which the coordinator could reach the current leader still discards coordinator ingress before TLS/request. The redirect grants no submission or commit authority, and no reference generation is created.
4. **Only current-leader ingress is available.** The coordinator can reach only the current leader's client endpoint. Because all A/B/C peer routes remain direct and healthy, the leader replicates through the real peer quorum and commits exactly one generation from the exact acknowledged data. This is coordinator-ingress restriction with healthy consensus, not quorum degradation.
5. **Restore and retry after no ingress.** Following one failed no-ingress attempt in which no request reached a voter, all three ingress routes are restored. One retry with the same operation, artifact, acknowledgement, and publication identities performs no filesystem publication or grpc-java replica recopy, reuses the exact acknowledgements, and commits exactly one generation through ordinary compare-and-publish behavior. Restoration itself creates no request, acknowledgement, submission, retry, or commit authority.
6. **Bounds and boundary assertions.** Route selection, activation, restoration, client attempts, waits, counters, sockets, tasks, executors, and teardown are deterministic and finite. Evidence is payload-free and opaque, all owned resources close, all routes restore, and the direct peer group remains unchanged.
7. **Compatibility boundary.** The coordinator-only alternate client group and test-only proxy seam preserve the established `REQ-CLUSTER-041`, `REQ-CLUSTER-042`, and `REQ-CLUSTER-043` modes and statuses, introduce no production or stable architecture boundary, and leave broad partition, lifecycle, scale, readiness, and production claims excluded.

Every client operation, leadership observation, redirect observation, route transition, committed-state query, and teardown must have an explicit finite deadline. An ingress control binds one exact scenario, operation, client attempt, peer ID, proxy, accepted connection, and coordinator-to-voter direction. A missed or conflicting coordinate fails closed without selecting another voter, direction, operation, or connection.

### Publication and uncertainty boundary

Exact replica-data bytes and acknowledgements do not become authoritative without a consensus-committed reference. Proxy connection state, forwarded-byte counts, discarded-byte counts, a redirect, a client exception, or a timeout cannot manufacture a submission or prove a commit.

The no-ingress and nonleader-only cases ensure that the target request cannot reach the leader before any submission is possible. The validated retry case follows only that pre-request failure. Loss of a leader response after a request or submission may have reached Ratis is expressly outside this ADR; such an outcome would require authoritative reconciliation rather than an inference from timeout or failure.

### Deterministic evidence and teardown boundary

Accepted counters distinguish only finite transport and harness facts, including listeners opened and closed, connections accepted and closed, routes forwarding or discarding, opaque bytes forwarded or discarded, route restores, client attempts, externally observed redirects or failures, committed-state queries, and owned resources closed. Separate coordinator/Ratis observations may record proposals, submissions, deduplications, and committed generations, but the proxy itself has no protocol-level knowledge or authority.

Evidence must contain no opaque byte excerpts, TLS plaintext, Ratis command content, bucket or object keys, filesystem paths, headers, credentials, certificates, keys, secrets, or free-form exception text. Teardown restores every ingress direction, closes both sides of each accepted connection and all listeners, cancels bounded tasks, closes clients and executors, and reports zero owned-resource leaks.

### Explicit exclusions

This decision does not implement or validate:

- a Ratis peer-to-peer partition, quorum partition, asymmetric peer partition, voter stop, or unhealthy voter-to-voter route;
- response loss or any uncertain outcome after a request may have reached a voter or leader;
- TCP/IP packet semantics, delay, reordering, duplication, mutation, or bandwidth faults;
- stale leaders, split brain, forced election behavior, or repeated leader/coordinator changes;
- duplicate identity, TLS identity changes, certificate rotation, or trust-policy changes;
- membership admission, replacement, promotion, demotion, removal, or any dynamic membership behavior;
- generalized topology, scale, capacity, readiness, production availability, or production chaos; or
- broad `REQ-CLUSTER-018` or EP-10 completion.

No C4 change follows because the factory, proxies, and controls are test-only harness seams, not stable production components, containers, interfaces, trust boundaries, or deployment units.

## Consequences

- Coordinator/client ingress loss can be distinguished from Ratis peer or quorum loss while exercising real fixed A/B/C consensus and TLS.
- A reachable nonleader redirect does not establish leader reachability or publication, while a reachable leader can commit through the unchanged direct peer quorum.
- Exact copied data remains non-authoritative when no coordinator request reaches Ratis.
- Restoring ingress and making one same-operation retry performs no recopy and commits exactly one generation while preserving ordinary deduplication and at-most-one-generation publication.
- End-to-end Ratis TLS remains intact because proxies forward or discard opaque bytes and own no certificate or protocol interpretation.
- Package-private production construction boundaries remain private; same-package test source can compose the alternate client view without a production code or API change.
- The harness adds test complexity for three listeners, bidirectional pumps, route binding, deadlines, counters, restoration, and leak-free teardown.
- `REQ-CLUSTER-044` is implemented and validated only for this bounded internal Ability. Broad `REQ-CLUSTER-018` remains not implemented; `REQ-CLUSTER-017` and EP-10 remain partial.

## Alternatives Considered

### Proxy Ratis peer-to-peer traffic

Not selected. That would test peer connectivity and control quorum, not the coordinator's client-ingress reachability, and would broaden the slice toward the unimplemented partition matrix.

### Stop one or more voters

Not selected. Voter lifecycle changes quorum and election conditions. This decision requires A/B/C voters and every peer route to remain direct and healthy.

### Reuse the production group unchanged and alter network-global routing

Not selected. Network-global routing could affect voter-to-voter traffic and obscure the ingress-only boundary. An alternate coordinator `RaftGroup` makes the three client proxy endpoints explicit while preserving direct peer addresses and stable peer IDs.

### Add a public production factory or alternate-group API

Not selected. Same-package test source can reuse existing package-private constructors and helpers. Expanding production API or startup configuration would create unsupported production authority.

### Terminate TLS or parse Ratis traffic in the proxies

Not selected. It would replace the real end-to-end security boundary, add identity and sensitive-protocol authority, and make the harness materially different from an opaque ingress fault.

### Drop voter-to-coordinator responses

Not selected. Response loss after request acceptance can produce an uncertain outcome. This early slice is restricted to coordinator-to-voter ingress refusal before TLS/request, plus an ordinary nonleader redirect on an available route.

### Add delay, reorder, duplication, stale-leader, or split-brain cases

Not selected. Those are separate semantics requiring separate requirement-first decisions and evidence; none follows from bounded ingress discard.

## Evidence

Evidence checked on 2026-07-17 establishes the following for `REQ-CLUSTER-044`:

1. **Source baseline and implementation boundary.** The source baseline is commit `23783adb6bd16464edcbb6b2c12405c57adcbe49`. The shared internal Ability in [phase-ep10-three-node-cluster-mechanisms.feature](../../s3-reactive-api-adapter/src/test/features/specs/phase-ep10-three-node-cluster-mechanisms.feature) contains 7 source scenarios tagged `@implemented-and-validated`. Test-only `RoutedRatisControlPlaneFactory`, `OpaqueRatisIngressProxy`, `ReqCluster044Harness`, runner, and explicit steps are under `cluster-control-ratis-infrastructure/src/test/java/`. The factory reuses package-private Ratis group, properties, TLS, and adapter construction. Production source, composition, startup, configuration, APIs, TLS identity, membership, durability, quorum, and publication behavior remain unchanged from the source baseline.
2. **Focused semantic execution.** Consecutive complete focused logs `target/story-driven-evidence/req044-green-run-1-final.log` and `target/story-driven-evidence/req044-green-run-2-final.log` end in `BUILD SUCCESS` with 7 selected executions passing. `cluster-control-ratis-infrastructure/target/cucumber-json/req-cluster-044-coordinator-ingress-loss.json` records 151 passing expanded steps and no non-passing step. The source-to-execution evidence is therefore 7 source scenarios / 7 selected executions / 151 expanded passing steps.
3. **Real-component topology and forwarding baseline.** The harness composes real fixed A/B/C Apache Ratis voters with direct peer-quorum endpoints `127.0.0.1:19801`, `127.0.0.1:19802`, and `127.0.0.1:19803`. The coordinator's alternate Ratis client group retains the fixed group and peer identities but reaches real direct client targets `127.0.0.1:19701`, `127.0.0.1:19702`, and `127.0.0.1:19703` through dedicated test-only TLS-transparent proxy ingresses `127.0.0.1:29801`, `127.0.0.1:29802`, and `127.0.0.1:29803`. Real filesystem stores and grpc-java UUID-bound-mTLS replica-data routes remain direct and do not traverse these proxies. With all three ingresses forwarding, the exact A/B/C copies and acknowledgements produce one Ratis submission and exactly one committed generation naming A, B, and C.
4. **Unavailable-ingress authority boundary.** With all three coordinator-to-voter directions discarding opaque chunks from the first byte, the exact filesystem copies and three acknowledgements remain non-authoritative: no request reaches a voter, no submission or commit occurs, and a separate direct healthy-quorum query proves that no reference generation exists. In the nonleader-only case, an exact-peer ordinary Ratis request records an actual `NotLeader` observation and its indicated leader; following that leader through its blocked ingress reports the indicated leader unreachable. No object-reference mutation, submission, commit, success, or extra retry occurs, and direct query proves absence.
5. **Healthy-quorum commit and retry.** With only the current leader's client ingress forwarding, that leader accepts the command and commits exactly one generation through the unchanged direct healthy A/B/C peer quorum. After the all-ingress pre-request failure, idempotent restoration creates no authority; one same-operation retry reuses the exact artifacts and acknowledgements, performs no filesystem publication or grpc-java replica recopy, and commits and reads back exactly one generation with no late first-attempt submission or duplicate generation.
6. **Deterministic opaque controls and resources.** Exact experiment, operation, attempt, peer, ingress, direct-peer endpoint, and direction bindings; idempotent activation/restoration; fail-closed conflicts; finite five-second deadlines; bounded listeners, sockets, pumps, chunks, queues, tasks, timers, clients, and executors; payload-free counters; redacted evidence; route restoration; and zero terminal owned-resource leaks pass. The proxies neither terminate TLS nor parse or claim packet, TLS-record, Ratis-request, redirect, command, submission, or commit semantics.
7. **Focused regressions.** `target/story-driven-evidence/req041-regression.log`, `req042-regression.log`, `req043-regression.log`, `ep10-data-regression.log`, and `ep10-architecture-coordination-regression.log` end in `BUILD SUCCESS`. The focused `REQ-CLUSTER-041`, `REQ-CLUSTER-042`, `REQ-CLUSTER-043`, data, architecture, and coordination regressions each pass independently for their selected scopes.
8. **Combined selector evidence.** The exact configured current-tree selector contains 24 unique runners, including `ReqCluster044CoordinatorIngressLossCucumberTest`. The complete local run under a systemd sleep inhibitor has 24 unique Surefire runner reports, no nonzero failure/error runner summary, and ends in `BUILD SUCCESS` after `13:02 min` at `target/ci-ep10/req-cluster-008-015-021-044-focused-mechanisms-local.log`. The prior inhibited 23-runner selector through `REQ-CLUSTER-043` passed in `12:39 min` and remains historical evidence. No remote result exists, and remote CI is not claimed green.

This evidence is bounded to coordinator-only client-ingress forwarding or pre-request discard in fixed A/B/C. It supplies no evidence for response-loss uncertainty, a Ratis peer or quorum partition, generalized packet or network faults, broad `REQ-CLUSTER-018`, broad `REQ-CLUSTER-017` completion, EP-10 completion, scale, readiness, or production availability.

## Related Requirements

- `REQ-CLUSTER-044` — implemented and validated for the exact bounded coordinator-only Ratis client-ingress scope in this ADR.
- `REQ-CLUSTER-018` — remains `@not-implemented`; this bounded Ability does not implement or validate its broad partition and generalized fault matrix.
- `REQ-CLUSTER-017` — remains `@partial`; this decision does not complete broad cluster lifecycle, healing, rebalance, or cleanup behavior.
- `REQ-CLUSTER-043` — remains implemented-and-validated only for ADR 0049's replica-data stream-loss scope; its focused regression passes independently and does not substitute for Ratis client-ingress evidence.

## Related ADRs

- [ADR 0027 — Authoritative cluster control plane and direct quorum data path](0027-authoritative-cluster-control-plane-and-direct-quorum-data-path.md).
- [ADR 0028 — First three-node cluster implementation baseline](0028-first-three-node-cluster-implementation-baseline.md).
- [ADR 0047 — Bounded independent control-voter and replica-data lifecycle resilience](0047-bounded-independent-control-voter-and-replica-data-lifecycle-resilience.md).
- [ADR 0048 — Bounded deterministic replica-data receiver delivery anomalies](0048-bounded-deterministic-replica-data-receiver-delivery-anomalies.md).
- [ADR 0049 — Bounded test-only TLS-transparent directional replica-data TCP proxy](0049-bounded-test-only-tls-transparent-directional-replica-data-tcp-proxy.md).

## Related Architecture

- [ARC42 chapter 2 — Architecture Constraints](../arc42/src/02_architecture_constraints.adoc) — fixed Ratis, TLS, bounded-fault, and EP-10 status boundaries remain unchanged.
- [ARC42 chapter 6 — Runtime View](../arc42/src/06_runtime_view.adoc) — the fixed A/B/C runtime keeps direct peer quorum and direct replica-data traffic while only the coordinator client view uses test-only proxy ingresses.
- [ARC42 chapter 10 — Quality Requirements](../arc42/src/10_quality_requirements.adoc) — focused `REQ-CLUSTER-044` semantic evidence and the passing exact 24-runner current-tree combined gate remain bounded evidence, not EP-10 completion.
- [ARC42 chapter 11 — Technical Risks](../arc42/src/11_technical_risks.adoc) — broad partition, overclaiming, membership, scale, and readiness risks remain open.
