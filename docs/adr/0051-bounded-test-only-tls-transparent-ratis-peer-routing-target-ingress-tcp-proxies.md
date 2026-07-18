# ADR 0051 — Bounded test-only TLS-transparent Ratis peer-routing target-ingress TCP proxies

## Status

Accepted

- Decision date: 2026-07-17
- Evidence checked: 2026-07-18
- Architectural content: Implementation-informed
- Requirement: `REQ-CLUSTER-045` (`@implemented-and-validated` for this exact bounded internal `Ability`)
- Source baseline commit: `f8617dce1aa2b2d704cbc9c97df4fdb190b10769`
- Evidence scope: current local working tree

Acceptance is limited to target-wide voter-to-voter Ratis peer ingress in the fixed A/B/C test cluster during bounded stable-term observations. All three voters remain running; coordinator client, admin, replica-data, and real server-backend routes remain direct. Broad `REQ-CLUSTER-018` remains `@not-implemented`; `REQ-CLUSTER-017` and EP-10 remain `@partial`. Production source, startup, configuration, APIs, TLS identity, membership, quorum, and publication authority remain unchanged.

## Context

[ADR 0027](0027-authoritative-cluster-control-plane-and-direct-quorum-data-path.md) and [ADR 0028](0028-first-three-node-cluster-implementation-baseline.md) establish the fixed A/B/C topology, separate Apache Ratis control traffic and grpc-java replica-data traffic, stable UUID identities, UUID-bound mutual TLS, `N=3`, `W=2`, and payload exclusion from Ratis. [ADR 0047](0047-bounded-independent-control-voter-and-replica-data-lifecycle-resilience.md) separates voter and replica-data lifecycle authority. [ADR 0048](0048-bounded-deterministic-replica-data-receiver-delivery-anomalies.md) bounds receiver-side anomalies. [ADR 0049](0049-bounded-test-only-tls-transparent-directional-replica-data-tcp-proxy.md) bounds TLS-transparent loss on replica-data streams. [ADR 0050](0050-bounded-test-only-tls-transparent-ratis-client-ingress-tcp-proxies.md) bounds TLS-transparent loss on coordinator-to-voter client-ingress routes while preserving direct, healthy voter-to-voter peer traffic.

This decision addresses **peer-routing target-ingress** loss: the ability of one voter to reach a specific peer's advertised Ratis server endpoint through the voter-to-voter peer replication layer. It distinguishes loss of a specific peer's target-ingress route from voter stop, quorum partition, asymmetric peer partition, or client-ingress loss. The intended topology therefore keeps all real A/B/C voters running, keeps every coordinator-to-voter client-ingress route direct and healthy, and keeps every voter's Ratis server endpoint bound directly. Only the advertised peer addresses used by each voter to reach its peers pass through test-only TLS-transparent target-ingress proxies.

The production Ratis package has the package-private construction points used by test source: the `RaftServer` builder, `ClusterControlStateMachine`, fixed group ID, peer UUIDs, UUID-bound TLS parameters, snapshot and filesystem root helpers, and the `RatisControlPlaneAdapter` constructor. A test-source harness declared in the same production Ratis package can instantiate a real `RaftServer` / `ClusterControlStateMachine` with the same fixed group ID, UUID peers, UUID-mTLS, snapshot, and filesystem semantics, but advertise peer endpoints through TLS-transparent target-ingress proxies.

The decision concerns peer-to-peer Ratis server connectivity — specifically, the ability of a voter to establish a Ratis peer connection to a target voter's advertised server endpoint. It deliberately excludes voter stop, leader isolation, election changes, selective response loss after a quorum may already have committed, and stale-leader/split-brain scenarios. It does include bounded reconciliation of the uncertain local append created when A receives a request but cannot reach B+C majority.

### Stable-term slice boundary

The harness holds a stable Ratis term for each claimed observation window. Its test election timeout exceeds the 1-second publication observation, and each scenario verifies that no leader or term change occurs within that window. Initial leader A is established while all proxy routes forward. Leader isolation, long-partition election behavior, election timeout changes, and repeated leader/coordinator changes are outside this slice.

## Decision

### Preserve direct coordinator, client, and server bindings

Validate with exactly the existing fixed A/B/C voters, stable peer UUIDs, group ID, membership, roots, certificates, and direct voter endpoints. Every coordinator-to-voter Ratis client-ingress connection remains direct and healthy for the complete experiment. Each voter's Ratis server binds its real backend port directly. The proxies must never be inserted into coordinator client-ingress addresses, admin addresses, replica-data routes, or filesystem paths.

Only the voter-to-voter Ratis peer replication view is different. Each voter's advertised peer address for a specific target points to that target's dedicated proxy listener, which forwards to the target's real direct Ratis server endpoint. Consequently, available target-ingress routes still use the unchanged fixed peer identities and quorum to replicate through the opaque proxies to the direct server backends.

The harness must assert this boundary from the effective direct voter server addresses and alternate advertised peer addresses before a scenario proceeds. Proxy state, connection observations, and client failures must never be interpreted as a voter stop, quorum partition, or peer identity change.

### Test-source harness without production change

Use one test-source harness under:

`cluster-control-ratis-infrastructure/src/test/java/com/example/magrathea/storageengine/cluster/infrastructure/control/ratis/`

The harness is declared in the production Ratis Java package so it may reuse existing package-private:

- fixed `RaftGroup` and group-ID construction;
- base `RaftProperties` construction, including a configurable election timeout;
- Ratis TLS `Parameters` construction for UUID-bound mTLS;
- `RaftServer` builder for instantiating a real server with `ClusterControlStateMachine`;
- snapshot and filesystem root helpers; and
- `RatisControlPlaneAdapter(RaftGroup, RaftProperties, Parameters)` constructor.

It constructs a real `RaftServer` / `ClusterControlStateMachine` whose group ID, UUID peers, UUID-mTLS, snapshot, and filesystem semantics are unchanged, whose server backend binds the real direct endpoint, and whose advertised peer addresses for each target point to that target's dedicated proxy listener. The harness continues to use the existing properties, retry policy, codec, TLS material, and production control-plane behavior.

This harness and every proxy/control object remain test source. No production API, constructor visibility, helper visibility, startup path, configuration property, dependency, or production Java source is changed.

### TLS-transparent opaque target-ingress proxies

Use three finite test-only TCP proxies, one voter-to-voter peer route per target voter. In baseline mode each proxy forwards both directions between the source voter's Ratis peer client and the target voter's real Ratis server endpoint. A selected target-ingress control may discard only source-to-target opaque TCP bytes for its bound route before a TLS handshake or Ratis peer replication message reaches that target.

The proxies:

- never terminate TLS, present a certificate, decrypt traffic, or participate in peer identity;
- never parse TLS records, HTTP/2 frames, gRPC messages, protobuf messages, Ratis messages, Raft requests, append-entries, install-snapshot, vote, or command content;
- never inspect, log, hash, copy for interpretation, or derive control decisions from application or Ratis payloads;
- forward or discard arbitrary TCP stream chunks, not IP packets or protocol messages; and
- never delay, reorder, duplicate, mutate, or selectively lose target-to-source responses.

Replication and quorum outcomes are observed outside the proxy through bounded harness state and ordinary cluster results. Proxy counters remain opaque and cannot claim knowledge of a TLS record, Raft message, append-entries, install-snapshot, vote, replication progress, or commit.

### Target-ingress is asymmetric routing configuration

The target-ingress proxy applies to a specific advertised peer address bound to a target voter. It discards all source-to-target opaque TCP bytes regardless of which source voter attempts to reach that target. It is not source-specific pair filtering, IP packet filtering, or network-level firewall configuration. It is an asymmetric routing configuration at the voter-to-voter peer replication level.

### Validated semantic scenarios

The shared internal `REQ-CLUSTER-045` Ability is limited to these six source scenarios:

1. **All peer-routing routes forward; baseline commit.** With all three voter-to-voter target-ingress routes forwarding, coordinator client ingress direct, all three voters running, and leader A established, the ordinary Ratis path replicates and commits exactly one generation. The applied indexes of A, B, and C converge.

2. **Follower-B target ingress isolated; A+C commit and B catches up.** B's target-ingress proxy discards opaque source-to-B bytes while A and C remain reachable. A+C retain majority and commit exactly one reference generation; B's applied index lags while its ingress is blocked. Restoring B creates no independent publication authority, and ordinary Ratis catch-up converges B to the committed index and reference without artifact recopy.

3. **B+C target ingress isolated during stable A term.** For the stable 1-second observation, A may append the proposal locally but cannot replicate it to a majority, commit it, or apply it. The coordinator receives no success, the committed-state observation contains no generation or resolvable reference, and the exact copied artifacts and acknowledgements remain non-authoritative. A local append is explicitly uncertain rather than evidence that no proposal reached A.

4. **Restore B+C and retry the exact same operation.** Restoration may permit ordinary Ratis replication to commit an already pending local entry. The coordinator therefore queries committed state before making one exact same-operation retry. Whether pending replication or the retry completes the command, the result is the same generation, at most one authoritative generation exists, no generation 2 is created, and no artifact recopy or duplicate acknowledgement occurs.

5. **Deterministic opaque controls and resource ownership.** Exact experiment, target, attempt, endpoint, and direction bindings; finite deadlines and capacities; idempotent transitions; fail-closed conflicts; payload-free counters; restoration; and leak-free teardown pass without protocol or payload interpretation.

6. **Compatibility and scope boundary.** All three voters remain running, direct client/admin/server-backend and replica-data routes remain unchanged, prior bounded cluster slices retain their meanings, target-wide ingress remains peer-scoped rather than source-specific pair filtering, and no generalized partition, election, production, scale, or readiness claim follows.

### Asymmetric routing boundary

Target-ingress isolation applies to a specific voter's advertised server port regardless of which source voter initiates the connection. It is not:

- source-specific pair filtering (which would require per-source-per-target discrimination);
- IP packet filtering (which would operate at a different OSI layer);
- a network-level firewall configuration;
- voter stop, voter crash, or voter unavailability (which would change quorum membership);
- a Ratis election timeout or term boundary;
- a stale leader or split-brain condition;
- an asymmetric peer partition (which would require bi-directional connectivity loss between specific pairs); or
- generalized network or quorum-partition semantics beyond this bounded target-wide peer-ingress experiment.

### Publication and uncertainty boundary

Exact replica-data bytes and acknowledgements do not become authoritative without a consensus-committed reference. Proxy connection state, forwarded-byte counts, discarded-byte counts, a replication failure, a client exception, or a timeout cannot manufacture a submission or prove a commit.

The B-isolated case reaches A+C majority and commits while B lags. In the B+C-isolated case, the direct client request reaches A and may be appended locally, but cannot be committed or applied during the stable 1-second no-majority observation. That observation is non-authoritative beyond its bounded window: it does not prove permanent absence and it does not classify the local append as failed.

After restoration, ordinary Ratis replication may commit the pending entry. The coordinator therefore reconciles through committed-state query and one exact same-operation retry; neither timeout nor proxy state is treated as proof of commit or absence. Selective response loss after a quorum may already have committed remains outside this ADR.

### Deterministic evidence and teardown boundary

Accepted counters distinguish only finite transport and harness facts, including listeners opened and closed, connections accepted and closed, routes forwarding or discarding, opaque bytes forwarded or discarded, route restores, client attempts, externally observed redirects or failures, committed-state queries, and owned resources closed. Separate coordinator/Ratis observations may record proposals, submissions, deduplications, and committed generations, but the proxy itself has no protocol-level knowledge or authority.

Evidence must contain no opaque byte excerpts, TLS plaintext, Ratis command content, bucket or object keys, filesystem paths, headers, credentials, certificates, keys, secrets, or free-form exception text. Teardown restores every target-ingress direction, closes both sides of each accepted connection and all listeners, cancels bounded tasks, closes clients and executors, and reports zero owned-resource leaks.

### Explicit exclusions

This decision does not implement or validate:

- a Ratis peer-to-peer partition, quorum partition, asymmetric peer partition, voter stop, or unhealthy voter-to-voter route beyond target-ingress discard;
- selective response loss, or uncertain outcomes caused by response loss after a quorum may already have committed;
- TCP/IP packet semantics, delay, reordering, duplication, mutation, or bandwidth faults;
- stale leaders, split brain, forced election behavior, leader isolation, election timeout changes, or repeated leader/coordinator changes;
- duplicate identity, TLS identity changes, certificate rotation, or trust-policy changes;
- membership admission, replacement, promotion, demotion, removal, or any dynamic membership behavior;
- generalized topology, scale, capacity, readiness, production availability, or production chaos;
- broad `REQ-CLUSTER-018` or EP-10 completion;
- source-specific pair filtering, IP packet filtering, or network-level firewall semantics.

No C4 change follows because the harness, proxies, and controls are test-only harness seams, not stable production components, containers, interfaces, trust boundaries, or deployment units.

## Consequences

- Peer-routing target-ingress loss can be distinguished from voter stop, quorum partition, and client-ingress loss while exercising real fixed A/B/C consensus and TLS.
- A single follower isolated from peer replication lags behind the committed generation; the remaining A+C quorum can still commit at `W=2`.
- A restored follower can catch up to the committed generation through ordinary Ratis peer replication without separate data-plane transfer.
- With B and C target ingress isolated, A may append locally but cannot commit or apply before the bounded deadline; exact copies remain non-authoritative and the local append remains uncertain.
- Restoring both follower ingresses may complete pending replication; committed-state reconciliation plus one exact same-operation retry performs no recopy and yields at most one authoritative generation.
- End-to-end Ratis TLS remains intact because proxies forward or discard opaque bytes and own no certificate or protocol interpretation.
- Package-private production construction boundaries remain private; same-package test source can compose the alternate advertised peer view without a production code or API change.
- The harness adds test complexity for three listeners, bidirectional pumps, route binding, deadlines, counters, restoration, and leak-free teardown.
- The configurable test election timeout must be set long enough to avoid elections during the bounded scenarios; this is a test-only tuning parameter, not a production election timeout change.
- `REQ-CLUSTER-045` is implemented and validated only for this bounded internal Ability. Broad `REQ-CLUSTER-018` remains not implemented; `REQ-CLUSTER-017` and EP-10 remain partial.

## Alternatives Considered

### Stop one or more voters

Not selected. That would change quorum membership and election conditions. This decision requires A/B/C voters and every coordinator-to-voter client-ingress route to remain direct and healthy.

### Proxy coordinator-to-voter client-ingress routes

Not selected. ADR 0050 already addresses client-ingress loss. This decision addresses peer-routing target-ingress loss, which is a distinct failure mode.

### Source-specific pair filtering

Not selected. Target-ingress applies to a specific voter's advertised server port regardless of source. Source-specific filtering would require per-source-per-target discrimination and would broaden the slice toward the unimplemented asymmetric partition matrix.

### IP packet filtering or network-level firewall

Not selected. Operating at TCP stream chunk granularity preserves the opaque TLS-transparent boundary and avoids OSI-layer semantics.

### Change Ratis election timeout or force leader isolation

Not selected. Election timeout changes and leader isolation are separate semantics requiring separate requirement-first decisions and evidence; neither follows from bounded target-ingress discard.

### Add delay, reorder, duplication, stale-leader, or split-brain cases

Not selected. Those are separate semantics requiring separate requirement-first decisions and evidence; none follows from bounded target-ingress discard.

### Use a single combined proxy for both client-ingress and peer-routing

Not selected. Client-ingress (ADR 0050) and peer-routing (this ADR) are independent failure axes. Combining them would conflate distinct boundaries.

## Evidence

Evidence checked on 2026-07-18 establishes the following for `REQ-CLUSTER-045`:

1. **Implementation boundary.** Test-source `ReqCluster045RatisCluster`, `ReqCluster045Harness`, `OpaquePeerIngressProxy`, runner, and explicit steps instantiate three real `RaftServer` voters using the production `ClusterControlStateMachine`, codec, fixed group identity, peer UUIDs, UUID-bound mTLS, identity/snapshot behavior, and ordinary control-plane publication path. All three voters remain running throughout the experiments. No production source, startup path, configuration, API, dependency, TLS identity, membership, or publication-authority change is part of this slice.
2. **Exact topology.** Each shared advertised peer target uses test-only TLS-transparent proxy ingress `127.0.0.1:30801`, `:30802`, or `:30803`, forwarding to real server backend `127.0.0.1:19801`, `:19802`, or `:19803`. Coordinator client endpoints `19701/19702/19703` and admin endpoints `19601/19602/19603` remain direct; replica-data endpoints also remain direct and outside the proxies.
3. **Focused semantic execution.** Consecutive complete focused artifacts `target/req045-reconcile-evidence/final-green-run-1.log` and `final-green-run-2.log` end in `BUILD SUCCESS`. The selected evidence is 6 source scenarios / 6 selected executions / 150 selected passing steps: forwarding baseline; B-ingress loss with A+C majority commit, B lag, and B catch-up after restoration; stable 1-second B+C ingress loss with no apply or commit and an uncertain non-authoritative local append; restoration allowing pending replication plus an exact same-operation retry with no recopy and at most one generation; deterministic opaque controls/resources; and the compatibility boundary.
4. **Authority and uncertainty.** The B+C observation proves only that no majority commit or apply occurs during the stable 1-second window. It does not infer permanent absence from client timeout or proxy counters. Restoration may replicate a pending entry, and committed-state query plus the exact same-operation retry returns the same generation without a second generation, duplicate acknowledgement, or data recopy.
5. **Opaque deterministic boundary.** Target-wide controls discard only source-to-target opaque TCP chunks and neither terminate UUID-mTLS nor parse or classify TLS, Ratis, Raft, protobuf, command, or payload content. Exact bindings, finite deadlines/capacities, idempotent controls, fail-closed conflicts, route restoration, payload-free evidence, and zero terminal owned-resource leaks pass.
6. **Independent regressions.** `target/req045-reconcile-evidence/final-req041-independent.log` and `final-req044-independent.log` each end in `BUILD SUCCESS`. These establish independent regression results for the selected `REQ-CLUSTER-041` and `REQ-CLUSTER-044` scopes; they do not substitute for `REQ-CLUSTER-045` evidence.
7. **Combined-selector evidence.** The exact configured current-tree selector contains 25 unique runners, including `ReqCluster045ClusterControlCucumberTest`. The matching local run passed under a systemd sleep inhibitor with `BUILD SUCCESS` after `14:13 min`; all 25 unique Surefire runner reports are present, with no failures or errors, and complete output is at `target/ci-ep10/req-cluster-008-015-021-045-focused-mechanisms-local.log`. This is combined local validation through `REQ-CLUSTER-045`. No remote result exists, and remote CI is not claimed green.

This evidence is bounded to fixed A/B/C target-wide peer ingress and stable 1-second observations. It supplies no evidence for selective response loss after possible quorum commit, long-partition election behavior, source-specific pair loss, packet-level faults, broad `REQ-CLUSTER-018`, broad `REQ-CLUSTER-017` completion, EP-10 completion, scale, readiness, or production availability.

## Related Requirements

- `REQ-CLUSTER-045` — implemented and validated for the exact bounded target-wide Ratis peer-ingress scope in this ADR.
- `REQ-CLUSTER-018` — remains `@not-implemented`; this bounded Ability does not implement or validate its broad partition and generalized fault matrix.
- `REQ-CLUSTER-017` — remains `@partial`; this decision does not complete broad cluster lifecycle, healing, rebalance, or cleanup behavior.
- `REQ-CLUSTER-044` — remains implemented-and-validated for ADR 0050's coordinator/client-ingress scope; this ADR is distinct peer-routing evidence.

## Related ADRs

- [ADR 0027 — Authoritative cluster control plane and direct quorum data path](0027-authoritative-cluster-control-plane-and-direct-quorum-data-path.md).
- [ADR 0028 — First three-node cluster implementation baseline](0028-first-three-node-cluster-implementation-baseline.md).
- [ADR 0047 — Bounded independent control-voter and replica-data lifecycle resilience](0047-bounded-independent-control-voter-and-replica-data-lifecycle-resilience.md).
- [ADR 0048 — Bounded deterministic replica-data receiver delivery anomalies](0048-bounded-deterministic-replica-data-receiver-delivery-anomalies.md).
- [ADR 0049 — Bounded test-only TLS-transparent directional replica-data TCP proxy](0049-bounded-test-only-tls-transparent-directional-replica-data-tcp-proxy.md).
- [ADR 0050 — Bounded test-only TLS-transparent Ratis client-ingress TCP proxies](0050-bounded-test-only-tls-transparent-ratis-client-ingress-tcp-proxies.md).

## Related Architecture

- [ARC42 chapter 2 — Architecture Constraints](../arc42/src/02_architecture_constraints.adoc) — fixed Ratis, TLS, bounded-fault, production-unchanged, and EP-10 status boundaries remain applicable.
- [ARC42 chapter 6 — Runtime View](../arc42/src/06_runtime_view.adoc) — the fixed A/B/C runtime keeps direct coordinator client, admin, replica-data, and server-backend routes while only advertised peer targets use test-only proxy ingresses.
- [ARC42 chapter 10 — Quality Requirements](../arc42/src/10_quality_requirements.adoc) — focused `REQ-CLUSTER-045` semantic evidence is bounded to six scenarios; the separate exact 25-runner current-tree combined local selector also passes, without changing that boundary.
- [ARC42 chapter 11 — Technical Risks](../arc42/src/11_technical_risks.adoc) — broad partition, overclaiming, membership, scale, and readiness risks remain open.
