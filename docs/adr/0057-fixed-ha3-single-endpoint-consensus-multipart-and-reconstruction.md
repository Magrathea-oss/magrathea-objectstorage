# ADR 0057 — Fixed HA3 single endpoint, consensus multipart, and identity-preserving reconstruction

Date: 2026-08-09

## Status

Accepted for the fixed-HA3 architecture. The implementation and validation observations below
belong to their cited revisions, profiles and original requirement scope.

Partially superseded on 2026-09-27 by [ADR 0108 — Separate HA capacity and competitive performance
profiles](0108-separate-ha-capacity-and-competitive-performance-profiles.md), only for the fixed
small-resource soak acceptance policy. The revised `REQ-CLUSTER-055` remains `@partial` pending
concrete profile selection, runner adaptation and complete new acceptance. The topology, S3,
consensus and recovery decisions are retained; shared Gherkin owns current support status.

## Context

The existing EP-10 mechanism slices prove bounded Ratis, replica-transfer, repair,
and failure behavior, but mechanism evidence alone does not make a useful S3 service.
The first deployable cluster outcome needs one client endpoint, independently packaged
nodes, persistent failure-domain separation, signed S3 behavior during one-node loss,
cross-ingress multipart continuity, and a deterministic recovery procedure.

The initial product scope is intentionally fixed to members A, B, and C. Dynamic
membership, arbitrary replacement identities, wider topology, SMB/VFS, and additional
public protocols remain deferred. Ratis must remain authoritative for membership,
object references and generations, deletion tombstones, multipart sessions, and repair
state. Payload bytes must remain outside Ratis and may cross only the internal
UUID-bound mTLS replica channel. The Admin boundary may report cluster state but must
not become an alternate object API.

A successful whole-object write requires two checksum-valid durable acknowledgements
(`W=2`) before consensus publication. That evidence can name only the two nodes that
were available at commit time, while the configured policy still creates a full A/B/C
placement obligation (`N=3`). Recovery and readiness therefore cannot interpret the
acknowledgement set as the complete long-term placement set.

## Decision

### Packaged topology and one S3 endpoint

The supported first HA topology contains:

- three Spring Boot JVM containers with fixed UUIDs A, B, and C and stable,
  configurable bridge addresses;
- node-specific persistent volumes containing identity, Ratis, object, temporary,
  runtime, and Storage Engine roots;
- Ratis control and immutable replica/health gRPC on separate internal mTLS listeners;
- one NGINX TLS S3 endpoint on port 19443; and
- separate loopback/trusted-network Admin listeners.

NGINX preserves the signed Host and request body. It resolves the three fixed member
names once at startup onto their stable Compose addresses, uses passive upstream
failure detection and bounded retry, and therefore does not withdraw a surviving
member merely because another container is destructively recreated. No
active-health-selection claim is made. S3 credentials,
policy, and S3 encryption master material are coherent across the fixed nodes, while
node certificates, UUIDs, and roots remain distinct.

### Bounded runtime envelope and soak mode

> Historical acceptance policy, superseded by ADR 0108. The numbers and receipt below remain
> evidence for the original constrained profile, not mandatory sizing for the revised HA soak or
> a substitute for the unrestricted `REQ-PERF-042` comparison. Existing Compose defaults are not
> changed by that documentation decision.

The standard Compose envelope limits each JVM node to 768 MiB memory, 2 CPUs, 512
PIDs, and explicit `-Xms128m -Xmx512m -XX:+ExitOnOutOfMemoryError`. NGINX is
separately limited to 128 MiB, 1 CPU, and 128 PIDs. Operators may override these values
for investigation, but such a run is not standard `REQ-CLUSTER-055` evidence unless its
configuration is recorded independently.

The opt-in `ha3-packaged-soak` mode starts from clean volumes and drives eight
reproducibly assigned signed workers through only the TLS endpoint for 900 seconds. It
restarts B once after 300 seconds, checks sampled acknowledged bytes after convergence,
inspects final container limits/restart/OOM state, samples memory/CPU/PIDs, and writes a
redacted machine-readable manifest. This is a finite regression/capacity gate, not a
throughput target, portable sizing result, saturation proof, or competitive benchmark.

### Consensus-owned object and multipart state

Logical object deletion is a Ratis transition that installs a generation-bound
tombstone before S3 success. Physical reclamation remains separately fenced.

Multipart session identity, parts, revisions, and terminal completed/aborted state are
Ratis-owned. Each part body is stored as a quorum-durable internal object beneath the
reserved `.magrathea-internal/` namespace. Public S3 routes reject that namespace and
bucket listings omit it. Completion assembles the ordered part streams, publishes the
final object, commits the terminal session, and then requests internal-part deletion.
An exact already-committed multipart CAS command replay returns the committed revision;
a competing proposal is stale, and a terminal session cannot transition again.
Snapshot schema 8 persists multipart terminal state without payload bytes.

### Full fixed-N placement obligation

In the fixed `replica-n3-w2-v1` policy, every non-EC current object reference creates a
local obligation on each configured voter, even when a voter was unavailable and is
absent from the original durable-acknowledgement set. Production anti-entropy inspects
all such references for its local node. Repair validation and execution accept a fixed
voter as the intended target under that policy while still selecting source bytes only
from committed durable replica locations.

Generic anti-entropy behavior remains reference-location based unless fixed-N3 mode is
explicitly enabled. EC repair continues through its geometry-aware path.

### Truthful readiness and reconstruction

Admin cluster status combines authoritative Ratis membership, UUID-bound mTLS member
health, repair backlog, repair scheduler state, and a completed anti-entropy placement
scan. A node is not converged merely because it rejoined Ratis or because its replica
server answers health. Missing intended placements keep the report degraded until
verified repair completes.

Empty-volume recovery is destructive only for one declared fixed member. Both survivors
must be healthy. The procedure removes that member's roots, recreates the volume with
the same ownership, starts only its declared UUID/address/certificate identity, waits
for Ratis catch-up and placement repair, and rejects a different declared UUID. It is
not dynamic membership or arbitrary node replacement.

## Validation

The shared Business Need is
`s3-reactive-api-adapter/src/test/features/requirements/phase-ep10-s3-production-ha.feature`.
It is executed through both required clients:

- `deploy/ha3/acceptance-aws-cli.sh`; and
- `PhaseEp10ProductionHaWebTestClientCucumberIT` using the
  `ha3-packaged-webtestclient` Maven profile.

Both modes use separately packaged JVM containers, one TLS endpoint, real TCP
listeners, fixed UUIDs, mTLS, and node-specific volumes. They validate core CRUD during
one ingress loss, W=2 publication while that node is absent, N=3 convergence after
restart, deletion persistence, cross-ingress multipart completion and terminal replay
rejection, all-node restart, empty-B reconstruction, wrong-identity rejection, later A
loss, exact reads, and a post-rebuild B/C write.

Focused Ability scenarios supplement but do not replace those outcomes:

- `REQ-CLUSTER-053` proves multipart CAS race, exact replay, terminal fencing, all-voter
  snapshot-v8 restart, and payload exclusion from Ratis;
- `REQ-CLUSTER-054` proves UUID-bound gRPC health and its lack of payload/object
  authority; and
- the clean Java 21 `mvn -Pcoverage clean verify` gate passes all 19 reactor projects.

The production `docker-compose.yml` topology was then executed on
`192.168.5.157`, whose kernel supports `veth`, using Docker 29.7.1 and Compose 5.4.0.
Both packaged client modes pass against the production bridge. The first bridge
WebTestClient attempt exposed a transient NGINX `502`: dynamic Docker DNS withdrawal
had removed stopped members during fixed-identity reconstruction. Stable configurable
bridge addresses and startup-time NGINX resolution fixed that deployment defect; the
complete WebTestClient rerun and subsequent AWS CLI rerun pass without unresolved
upstreams, `no live upstreams`, or HTTP 502 responses. Final evidence is bound to clean revision
`7f033341ad65b8743be404cf4556f732c499c227` and image
`sha256:571bec7825c5ea56756ac7ea7fc9298f8acacfbb1e687cb6162acc12fff69990`
under `target/ep10/production-ha/evidence/bridge-157-clean/`. Independent corroboration
on `192.168.5.161` used clean revision
`3548ec6ae22c82c30091af941eace8ac40022c9f` and image
`sha256:9d7ce7cb057484f19522a3aad626ccd772f2a2b1615b575df352fc9a05f166ec`;
both complete client modes pass there as well, with sanitized evidence under
`target/ep10/production-ha/evidence/bridge-161-clean/`. The host-network Compose file
remains only a fallback for kernels without `veth`.

`REQ-CLUSTER-055` then ran on the same real bridge host from manifest-verified revision
`26a9db35044279d7d8e1f98f3201db43be8edb82` and deterministic image
`sha256:4b23073d7e52a57bfb26811e99281fd7feef04dd143b70eeccd7d51c35921738`.
The 900-second window completed 3,240 mixed-operation cycles and 4,455 signed request
attempts with zero retries, terminal failures, corruptions, OOM kills, or unexpected
container restarts. B restarted and returned to full convergence in 10,768 ms; 45 sampled
acknowledged writes were exact; p99 was 693 ms. Peak memory was 523,134,566 B on A,
708,522,803 B on B, and 794,925,465 B on C, with peak PIDs 91/81/71 respectively.
C's peak is close to the 805,306,368-byte limit, so this observation explicitly does not
justify reducing the limit or projecting a longer/saturated workload. Final Admin status
on every node was quorum-available, non-degraded, placement-scan complete, and zero
repair backlog. A subsequent clean-volume complete AWS CLI `REQ-CLUSTER-050..052`
regression passed against the same image and limits, including multipart and destructive
empty-B reconstruction, without OOM or NGINX upstream failure.

## Consequences

- The three fixed-HA outcomes are usable production-candidate slices, not a general
  elastic-cluster claim.
- A durable acknowledgement set and a placement obligation are intentionally distinct.
- Readiness waits for control catch-up and data convergence.
- Multipart payloads remain on the replica path and internal keys remain non-public.
- Operators receive a deterministic, identity-preserving reconstruction procedure.
- Dynamic membership, broader authorization, saturation, longer-duration and broad
  scale validation, distributed/external key rotation, and vulnerability cleanliness
  remain separate requirements.

## Related decisions

- [ADR 0005 — RouterFunction functional WebFlux pattern](0005-routerfunction-functional-webflux-pattern.md)
- [ADR 0023 — Reactive Spring Security for S3 Security](0023-reactive-spring-security-for-s3-security.md)
- [ADR 0027 — Authoritative cluster control plane and direct quorum data path](0027-authoritative-cluster-control-plane-and-direct-quorum-data-path.md)
- [ADR 0035 — Consensus-owned fixed EC shard monitoring and healing](0035-consensus-owned-fixed-ec-shard-monitoring-and-healing.md)
- [ADR 0056 — Independently switchable Admin boundary](0056-independent-spring-security-reactive-admin-boundary.md)
