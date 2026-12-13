# Magrathea ObjectStore

[![Java](https://img.shields.io/badge/Java-21-blue)](https://openjdk.org/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.0-green)](https://spring.io/)
[![License](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

**Magrathea ObjectStore** is an AWS S3-compatible object store built with Spring Boot 4 WebFlux and Java 21. The public object API is the S3 REST API exposed by the pluggable `s3-reactive-api-adapter` module. In addition, `admin-api-adapter` exposes `/admin/**` endpoints for storage policy, device, and configuration management — these are internal/administrative APIs, separate from the S3 object API.

> **Current architecture status:** EP-10 remains **partial overall**. The duplicate multipart-store bootstrap regression is corrected by one bean definition with a retained alias; focused three-JVM startup, shared-owner and ordinary `java -jar` S3/Admin checks pass. `REQ-CLUSTER-050..052` and `REQ-CLUSTER-055` remain `@partial` pending their complete HA workflows, not merely startup. See the [scoped wiring fix](docs/reports/cluster-multipart-bean-wiring-fix.md). Earlier packaged HA3, soak, coverage and focused `REQ-HEALTH-005` results below remain historical evidence for their original artifacts, not current cluster-startup validation. The reversible storage-transform `REQ-TRANSFORM-001` is `@partial`: the COMPRESS subset (Slice 1), the CRYPT subset (Slice 2, AES-256-GCM `MAGCRYP1` envelope, 2026-08-16), the ERASURE_CODING subset (Slice 3, explicit 4+2 shard-set `EC_4_2`, 2026-08-21), the COMPRESS+CRYPT subset (Slice 4, encrypted-compressed artifact with both compression and encryption descriptors persisted, 2026-08-23), the CRYPT+EC subset (Slice 5, EC shards of the authenticated MAGCRYP1 ciphertext, 2026-08-25), and the COMPRESS+EC subset (Slice 6, EC shards of the compressed framed-GZIP representation, 2026-08-26) are implemented and remote-validated GREEN on both WebTestClient and AWS CLI runners — 7 of 8 examples validated (NONE/PLAIN, COMPRESS, CRYPT, ERASURE_CODING, COMPRESS+CRYPT, CRYPT+EC, COMPRESS+EC); the remaining PARANOID_MODE combined subset remains not implemented. Clean packaged AWS CLI and WebTestClient runs pass through one TLS NGINX endpoint with distinct node roots, fixed UUIDs and stable bridge addresses, Ratis, UUID-bound mTLS replica transport, W=2/N=3 convergence, cross-ingress multipart continuity, and empty-volume reconstruction. AWS trailer-framed uploads are decoded incrementally and CRC64NVME-verified. New local SSE-S3 and credential ciphertext uses randomized, resource-bound AES-256-GCM envelopes; additive durable local-key rotation is JWT-scoped through the Admin listener. Key retirement, external KMS integration, multi-node key authority, backup rehearsal, and bounded SSE body streaming remain pending. The canonical Java 21 `mvn -Pcoverage clean verify` gate passes 19/19 projects with fresh aggregate JaCoCo and no production/test FQCN shadows. Both packaged modes pass independently on the production Docker bridge on two `veth`-capable hosts; the real-TCP host-network topology remains a fallback. A bounded signed 15-minute fixed-HA3 soak with explicit container/JVM limits and one B restart now passes; longer-duration, saturation, and broad scale evidence remain pending. Dynamic membership, vulnerability cleanliness, and a production-ready claim remain out of scope or pending. The executable appendix is fresh at **785 scenarios / 39 feature files**; see the [fixed-HA3 runbook](docs/runbooks/fixed-ha3-s3-operations.md) and [test report](docs/test-report.md).

**Architecture:** [ARC42 entry point](docs/arc42/arc42-template.adoc) · [C4 model](docs/c4/README.md) · [Executable requirements appendix](docs/arc42/generated/gherkin-requirements.adoc) · [Focused evidence](docs/test-report.md)

---

## System Context

<div align="center">
  <img src="docs/c4/images/SystemContext.png" alt="System Context — Magrathea ObjectStore" width="600">
</div>

*Generated from the Structurizr workspace — see `docs/c4/workspace.dsl` and [`docs/c4/README.md`](docs/c4/README.md).*

---

## Features

- **S3 data plane + Admin control plane** — the S3 REST API is the exclusive object interface; `admin-api-adapter` provides separate `/admin/**` health, status, configuration-as-code catalog, validation, capacity/quota, route-inventory, and truthful report-availability contracts
- **S3 semantic coverage** — the generated [`docs/api-coverage.md`](docs/api-coverage.md) matrix currently finds 108/111 official operations with router-handler mappings, but only **25/111** with explicit operation-linked `@implemented-and-validated` evidence; **86/111 remain ineligible for a 100% completion claim** pending implementation or stronger classification/evidence. Route presence is not completion evidence.
- **Fixed-HA3 production candidate — currently partial** — the intended single TLS endpoint, distinct A/B/C roots, Ratis authority, W=2/N=3 durability, UUID-bound mTLS and recovery workflows retain historical evidence; the bootstrap ambiguity is corrected, but complete HA acceptance in both client modes must still be repeated
- **Spring Boot 4 WebFlux** — functional RouterFunction endpoints; Exact clean revision `cbec6351` validates `REQ-PERF-043`, which keeps sustained same-key latest-reference serialization finite and stack-safe through one turn node per registration plus iterative FIFO handoff, including cancellation and saturation evidence
- **Single-pass PLAIN client integrity** — exact clean revision `25bfb3f5` validates `REQ-FS-003` and the three `REQ-UPLOAD-006` integrity-header profiles through the same shared features in WebTestClient and real AWS CLI modes. One non-transformed/non-EC `WHOLE_OBJECT` is streamed without complete server preflight; WebTestClient observes HTTP 200 plus committed ETag/body mismatch, while AWS CLI rejects corrupt bytes with expected-versus-calculated checksum evidence. EC survivor and transformed authenticated-decoding behavior remain separate contracts.
- **One verified committed-manifest snapshot and reconciled broad Phase 3 runners** — exact clean revision `f798390b` validates `REQ-PERF-016/019/029/031/034/035`: one current manifest byte sequence and checksum yields a bounded cached snapshot containing the object manifest plus optional COMPRESS/CRYPT inverse descriptors. Exact revision `683b74c3` then reconciles the predecessor-reproduced Phase 3 fixture drift without changing production: one-MiB policy windows are distinct from 64-KiB request buffers; pipeline-unit EC readback wires the bounded production decoder; schema-2 non-EC compatibility is distinct from ambiguous schema-2 EC reconstruction; cancellation holds a real request open after exactly two unpublished chunks; and local metadata evidence no longer imports cluster ordering. Pipeline-unit 14/14, WebTestClient 8/8, focused `REQ-PIPELINE-017` 5/5, static 25/25, runtime backpressure 1/1, and parameterized `REQ-PIPELINE-018` 10/10 pass. This does not complete cluster/range/legacy adoption or establish a performance result.
- **Request-isolated system health** — PUT/GET/DELETE never enqueue or wake GC/repair/healing. One lifecycle-owned UTC calendar runs timer-free bounded local GC, restart-resumable integrity scrub, whole-replica discovery/repair, EC healing, and EC cleanup through one maintenance worker, skips under foreground S3 pressure, and exposes sanitized Admin status. `REQ-CLUSTER-019/020` pass WebTestClient and AWS CLI; Exact clean revision `8b26d858` validates `REQ-SCRUB-002` bounded/restart/pressure filesystem semantics and `REQ-ADMIN-050` through a secured real Admin listener. Exact clean revision `d8247822` validates `REQ-HEALTH-008` and `REQ-ADMIN-051` as an explicit required-calendar freshness policy: the public readiness probe remains ready through the configured tolerance, returns 503 after a due cycle lacks a successful completion, and recovers only after a later independently scheduled successful cycle; readiness and backend-status reads inspect atomic state and cannot activate work. The production default requires the calendar with a five-minute overdue tolerance, while an intentionally disabled calendar must explicitly opt out of readiness enforcement. Exact clean revision `bf8cdf90` validates `REQ-HEALTH-009` and `REQ-ADMIN-052`: every registered task is visible before its first cycle as `pending-first-run`, with provider availability, atomic cursor state, honest `not-estimated` backlog, zero counters, failure category, and exhausted budget; later bounded-page results replace that pending state without a status read invoking work. Exact clean revision `cbec6351` established the focused `REQ-HEALTH-010` 10,000-operation real-listener isolation gate: 128 signed PLAIN PutObject acknowledgements, 9,808 byte-exact signed GetObject responses, and 64 signed deletes leave the disabled coordinator at zero cycles with all 128 obsolete generations present. Exact clean revision `3532b9af` validates refreshed `REQ-HEALTH-010` plus `REQ-HEALTH-011`, making the later calendar phase physically deletion-bounded: one retirement-owned regular-file removal is one charged unit, partial generations retain their durable manifest across reconstruction, and the 384 PLAIN files converge through six exact 64-deletion pages plus an independently discovered empty page. Exact revision `30116c9d` validates the focused `REQ-HEALTH-004` shared-cycle slice: ordered timer-free providers receive only the remaining records, inspected bytes, repairs, and physical deletions; provider-local page limits remain separate; aggregate status atomically publishes maximum/consumed/remaining values; and registered providers after the first shared exhaustion are reported deferred without invocation. Exact `12f84c03` validates the focused process-local signed-contention sibling: sixteen authenticated one-MiB PLAIN PUTs held after 64 KiB cause the next calendar due to skip before task/worker activation, all later finish with exact MD5 ETags, and an independently occupied shared filesystem-AIO provider also defers through atomic active/queued counters. Held publication and prepared-reader generation fences make local GC return without waiting; a two-second timer-free task times out under the sole lifecycle owner, and a later independent cycle removes only the obsolete PLAIN payload/checksum/manifest while current bytes remain exact. Three repetitions disclose 40/45/41 ms release-to-terminal p99 without a throughput claim. `ManifestAccessFence` is finite per-generation CAS state, not a request-path lock. Exact `95875074` validates focused `REQ-HEALTH-002` lifecycle ownership through three real-calendar runs: the first due starts one timer-free provider, the next due is skipped once without queued catch-up, and only a later independent due starts invocation two. The cycle deadline now uses the sole calendar executor rather than Reactor `parallel`; shutdown cancels active work and CAS-records exactly one `ShutdownCancellation`, clears `nextDue`, and terminates timer/worker resources. Exact `0090b2b4` adds the first focused `REQ-HEALTH-003` provider: `local-storage-device-health` seeks the immutable YAML device catalog in canonical ID order, retains at most the offered record bound plus one continuation entry, checks read-only filesystem facts without creating a configured device path or changing health authority, and durably resumes from an opaque cursor. Three reconstructed component sets prove normal resume, safe bounded repetition after deliberate cursor loss, sanitized aggregate status, and no provider-owned timer/scheduler/subscription/retry. Exact `05af4d9f` adds the focused process-local multipart-expiry provider: a strict configured UTC cutoff uses latest committed initiation/part activity, all five mutating multipart routes share a non-waiting CAS fence with cleanup, eligible authority is durably aborted before any local part or temporary file is removed, and five reconstructed real-calendar pages charge exactly 0/0/2/2/1 deletions while resuming through an opaque cursor. Exact `bf55bd05` adds focused referenced-bucket capacity audit: `local-referenced-capacity-audit` seeks the ordered committed-reference snapshot in two-record pages plus one lookahead, accumulates only one bucket, compares against a lock-free atomic capacity observation, and reports drift without changing used/reserved/quota/rejection authority. Process reconstruction and an intervening logical-length change invalidate the opaque cursor before comparison; later stable pages report authoritative 190 versus observed 170 and exact 150 without a request signal. Exact `33304b11` adds the tenth focused provider for durable configured-empty capacity entries: `local-configured-empty-capacity-audit` seeks canonical two-record ledger pages plus one lookahead and uses one restart-rebuilt hash-index lookup for constant-time committed-reference membership per scanned bucket. Its opaque cursor binds both configured-capacity and reference epoch/generation identities; restart or either mutation suppresses stale findings as `SOURCE_CHANGED`. Eight real due pages scan 10 entries, perform 10 membership checks, match five empty observations, skip one referenced observation, and publish four exact zero-versus-25/30 drift findings without creating or correcting accounting authority. Exact `cbdac0a2` adds provenance-safe state-free multipart cleanup: foreground part creation durably records ordinary schema-1 part provenance before bytes without creating a maintenance record or signal; `local-orphan-multipart-cleanup` later requires a stopped process session, strict cutoff, unchanged token, the shared non-waiting upload fence, and exact `ABSENT` committed-state evidence. Six real due pages charge eight artifact/provenance deletions while preserving strict-boundary, readable/unreadable-state, current-process, and unmarked legacy bytes; cursor loss safely repeats one finite page. Exact `9a31b632` adds the focused cluster-process certificate provider: `local-cluster-certificate-health` pages the configured control/data leaf and trust files in canonical role order, reads one public file at a time under shared byte accounting plus a one-mebibyte ceiling, binds its opaque cursor to the role/path fingerprint, and reports half-open expiry, inclusive warning, malformed/missing/non-regular/oversized, and byte-starved outcomes without receiving key paths or changing PKI/listener authority. Two scenarios / 31 steps pass three times; absent-directory/oversized pages consume zero certificate bytes and a later larger cycle budget safely resumes. Exact `485c550d` adds the sixth focused provider: the foreground file-audit sink publishes a lock-free committed byte boundary and chain tail only after exact append completion, while `local-security-audit-integrity` at order 67 pins and verifies that finite prefix under shared record/byte quotas. Four real due pages verify 7 record observations across a later independent append; six fault pages charge exact `0/0/318/65537/317/1` bytes for missing, directory, same-length tamper, oversized, incomplete, and one-byte-budget cases, six remediated pages recover, and a reopened sink invalidates the source-session cursor before safe rescan. Two Abilities / 26 steps pass three times. Exact `220346c9` adds the seventh focused provider: `MicrometerStorageEventListener` hard-admits 256 timer and 256 counter identities, routes all later unseen identities to two fixed overflow instruments, and publishes count-only atomic evidence. `local-storage-metrics-registry-health` at order 68 reads one source only on a calendar due, without registry enumeration, eviction, deletion, export, cursor, or request signal. Sequential and 16-caller scenarios retain exactly 514 managed meters, preserve admitted instruments, expose exact blocked-offer counts, and reset truthfully with a new process-local registry; two Abilities / 25 steps pass three times. Exact `536105e2` adds the eighth focused provider: `OpenTelemetryStorageEventListener` CAS-admits at most 256 request parents retained across events, counts later starts without retaining their correlation/parent, finishes their terminal stages standalone, and releases an admitted slot only on exact terminal delivery. Sequential and 16-caller scenarios prove exact 256/1 and 256/256 admission/blocking, 256 completed parents, zero active after 512 terminals, immediate slot reuse, and truthful process-local reset. `local-storage-trace-retention-health` at order 69 reads active/maximum/blocked/completed/generation counts only on calendar due and receives no tracer, span, SDK processor, sampler, or exporter authority; two Abilities / 28 steps pass three times. Exact `c3bf9a22` adds the ninth focused provider for the explicitly enabled optional diagnostic recorder: `storage.observability.in-memory-span-recorder.enabled=true` creates one `InMemoryStorageSpanRecorder` that retains the first 256 immutable completed spans and counts/drops later offers without eviction or overwrite. Sequential evidence offers 514/retains 256/blocks 258; sixteen-caller evidence offers 512/retains 256/blocks 256. Order-66 `local-storage-span-recorder-health` receives a separate count-only source, while missing/false remains the truthful production default with no recorder or task; two Abilities / 26 steps pass three times. The broad health catalog, namespace-only buckets without durable capacity-ledger entries, automatic correction, unmarked legacy multipart directories, cluster multipart expiry/accounting, signed/distributed time, chain/revocation/hostname validation, certificate lifecycle automation, audit rotation/retention, finished-span exporter/batch-processor retention, automatic span expiry/deletion, production-default diagnostic recording, and durable/cross-node observability remain partial/open. Exact authorized-host revision `3b8c629f` validates the first focused `REQ-HEALTH-005` leader-loss workflow through both WebTestClient and AWS CLI: one stable Ratis leader probes three named whole-replica targets over bounded UUID-bound mTLS, commits one repair job, exits before claim, and a restarted target completes that persisted job after a different later-term leader is elected. Exact `5c042950` adds the second focused workflow: every whole-replica page acquires finite consensus authority bound to due identity, process session, actual committed Ratis term, and monotonic token; a live old leader paused after its missing-target probe is fenced after ordinary transfer, its old-token ensure is rejected as `STALE_CYCLE_LEASE`, and the successor creates one target job that converges to exact S3 readback in both client modes. Snapshot schema 9 restores the lease, replacement outcome, exact command replays, and repair job. Exact `7d0204b7` adds real wall-clock expiry recovery: a two-second non-renewable page is cancelled while paused after its missing-target probe, ordinary later acquisition returns `EXPIRED_RECOVERY_REQUIRED`, and the same leader/session must explicitly cite the expired token before receiving a newer `RECLAIMED_EXPIRED` token and creating one repair job. Delayed old-token ensure/completion are rejected; both clients reach exact readback after target-local repair and source loss. All three workflows remain maintenance-signal free. Renewable pages are deliberately absent; EC/cleanup leadership, cluster-wide numeric budgets, signed-clock authority, and `REQ-HEALTH-007` remain partial/open. Exact revision `f0533834` passes a clean equal-resource MinIO-first capacity characterization, but that imposed cap is not the signed-PUT fast-path gate and proves nothing about Java's natural footprint. `REQ-PERF-042` now passes at exact revision `e26af4f9` on authorized `.161`: counterbalanced product order Magrathea–MinIO–MinIO–Magrathea, no CPU/memory/swap/PID/heap/GC/processor cap, and Magrathea leads all 6/6 paired repetitions at every concurrency. Geometric Magrathea/MinIO throughput ratios are 2.683× at c1, 2.834× at c4, 2.035× at c8, and 1.502× at c16; p99 is lower in 12/24 phases, while Magrathea uses materially more CPU, RSS, tasks, and CPU/PUT. This establishes workload-specific signed one-MiB PUT throughput superiority, not resource efficiency or universal product superiority; the separate candidate-versus-baseline `REQ-HEALTH-007` and wider health catalog remain partial.
- **Jackson 3 XML** — `tools.jackson.dataformat:jackson-dataformat-xml` with custom WebFlux encoder
- **Pure domain** — no Spring, no JPA, no reactive types in `object-store-domain`
- **In-memory infrastructure** — reactive in-memory bucket, object, and multipart repositories
- **Local bounded EC reconstruction** — schema-3 manifests bind explicit stripe/shard/k/m/parity/length/SHA-256/location facts; a transport-neutral output-only decoder supports ADR 0039's finite parameterized envelope on a dedicated one-worker/16-queue scheduler, has exhaustive MDS survivor evidence, and fails closed without publishing artifacts
- **Deterministic pipeline and receiver fault seams** — guarded schema-1 local source/temp and fixed A/B/C replica-frame actions preserve ownership, integrity, acknowledgement/quorum, replay, bounded evidence, and fail-closed activation; bounded receiver-delivery delay/offset/duplicate cases additionally preserve sink sequencing and late-callback fencing without claiming packet reordering. Legacy random chaos remains exploratory only
- **Testing** — JUnit, shared Cucumber requirements, packaged WebTestClient, and real AWS CLI compatibility. Fixed-HA3 `REQ-CLUSTER-050..052` historically passed both packaged modes on two independent production bridge hosts, but the focused bootstrap repair does not replace complete current HA acceptance; focused `REQ-SEC-014`, `REQ-CLUSTER-053`, and `REQ-CLUSTER-054` cover bounded CRC64 streaming, multipart CAS/replay/snapshot-v8, and gRPC health. The current clean Java 21 coverage verify passes all 19 projects; production readiness is not claimed. **JaCoCo is the current coverage baseline** (Clover/OpenClover is optional/legacy)

---

## Architecture

| Module | Responsibility | Notes |
|---|---|---|
| `s3-reactive-api-adapter` | Pluggable AWS S3 HTTP adapter | Auto-configuration, RouterFunction, XML responses, Cucumber tests |
| `admin-api-adapter` | Internal/admin HTTP adapter | `/admin/**` JSON API for health/readiness, backend/catalog status, read-only catalogs, non-persistent validation, capacity/quota, route inventory, and report-provider availability; separate from S3 object API |
| `object-store-domain` | S3 domain model | Zero framework dependencies |
| `object-store-reactive-repository-application` | Reactive CQS repository interfaces | Bucket, object, and multipart command/query ports |
| `object-store-reactive-application` | Reactive application services and DTOs | Native Mono/Flux service APIs |
| `object-store-reactive-infrastructure` | Reactive in-memory repository implementations | No HTTP API, no S3 router |
| `object-store-reactive-repository-storage-engine-infrastructure` | Anti-Corruption Layer + adapter: Object Store → Storage Engine | Implements repository interfaces using single-node Storage Engine or bounded cluster repositories |
| `storage-engine-cluster-application` | Transport-neutral cluster application layer | Fixed-slice control/data ports, `N=3/W=2` whole-object coordination, bounded repair, and process-local bounded periodic current-reference discovery; no Ratis/gRPC dependencies |
| `cluster-protocol` | Internal versioned protobuf contracts | No S3 API or domain policy |
| `cluster-control-ratis-infrastructure` | Fixed-cluster control infrastructure | Ratis voter/state machine, current-reference/deletion/multipart authority, repair lifecycle, snapshot schemas through v8, fixed bootstrap, control mTLS |
| `cluster-data-grpc-infrastructure` | Direct replica transport infrastructure | grpc-java bounded write/read/repair transfer and health, checksums, deadlines/cancellation, UUID-bound replica mTLS |
| `storage-engine-domain` | Storage Engine domain model (pure) | Policy, workflow, device, trace, manifest — zero framework dependencies |
| `storage-engine-reactive-application` | Storage Engine reactive orchestration | Ports, Chunker, ReactiveStorageOrchestrator |
| `storage-engine-reactive-infrastructure` | Storage Engine filesystem cluster backend | YAML catalogs, FileSystemStorageCluster, content address index, manifest repository, chaos decorator |
| `bootstrap-application` | Spring Boot entry point | Includes S3/admin adapters and serves generated UI/documentation assets from classpath `static/**` resources |

### Backend selection

The Object Store repository implementations are selected by profile:

| Profile | Backend | Module |
|---|---|---|
| `storage-engine` | **Default and only supported single-node product backend** | `object-store-reactive-repository-storage-engine-infrastructure` |
| `storage-engine,cluster` | Bounded fixed A/B/C consensus and whole-object backend | Storage Engine adapter plus the four cluster modules above |
| `legacy-in-memory-test` | Explicit test-only in-memory adapters; unsupported as a product backend and eligible for retirement | `object-store-reactive-infrastructure` |

The packaged JVM and native container images activate `storage-engine` by default and package the YAML storage-policy/device/disk-set catalogs under `/app/config`. Bare and packaged single-node product runs share the same Storage Engine default; blank backend selection also resolves to Storage Engine. Containers do not activate the cluster profile by default. The `cluster` profile is limited to the fixed first slice and requires explicit node/root/address/mTLS configuration; unsupported cluster operations fail rather than falling back to single-node semantics.
The ACL translation layer lives in `object-store-reactive-repository-storage-engine-infrastructure`,
which translates Object Store concepts into Storage Engine commands and delegates persistence
to the Storage Engine bounded context.

### Storage Engine Architecture

The Storage Engine bounded context is a separate domain model for object persistence,
independent of the S3 API domain. It defines:

- **StoragePolicy / EffectiveStoragePolicy** — base policy vs request-resolved policy
- **VirtualDevice** — BucketDevice (non-dedup) and DedupDevice (content-addressed)
- **DedupNamespace** — GlobalDedupNamespace and BucketDedupNamespace
- **WorkflowCompatibilityKey / DeviceConfigurationHash** — deterministic device identity
- **StepPlan / StepExecutionTrace** — fixed 6-step pipeline with EXECUTED/SKIPPED/BYPASSED
- **ObjectManifest** — persisted chunk layout, separate from StoredObject aggregate
- **CompleteUpload** — common phase for PutObject and MultipartUpload
- **Deterministic fault-injection architecture** — ADR 0030's no-op-default bounded plan/evidence kernel is implemented and validated for exact schema-2 committed-shard tooling plus schema-1 local source/temp and fixed A/B/C replica-frame actions in declared internal modes

The pipeline order is fixed: DEDUP → COMPRESS → CRYPT → ERASURE_CODING → REPLICATION → STORE.
EC differentiates DedupDevice; replication does not.

### `MINIO_STANDARD` policy semantics

`MINIO_STANDARD` is the first executable Storage Engine policy use case. Its S3-facing storage class is `STANDARD` (`storageClassId: STANDARD`). Phase 5 semantics are explicit and test-backed: deduplication disabled, erasure coding enabled as `4 data / 2 parity`, replication factor `1`, compression disabled, and encryption disabled by default. Local storage-engine evidence verifies physical EC 4+2 policy shards, schema-3 reconstruction facts, exact readback, and output-only bounded decoding. ADR 0039 additionally validates 46 local `k/m` geometries without changing the `MINIO_STANDARD` policy. ADRs 0033, 0035–0038 separately validate fixed A/B/C publication, one-stripe healing/reads, one two-shard placement swap, and cleanup of its exact old sources. ADRs 0041–0046 validate bounded parameterized publication, representative EC 3+4 healing/reads, one exact request-scoped rebalance, non-destructive retirement of its two old pairs, and exact cleanup of only those two V2 jobs while keeping payload/probes outside Ratis and historical V1 bytes compatible. These scopes do not claim all-geometry reads/healing/rebalance/cleanup, multi-stripe behavior, wider membership, broad rebalance/garbage collection, generalized chaos, scale, or production readiness.

### Admin API (configuration-as-code)

The Admin API is an internal/operator JSON API under `/admin/**`. It is **not** part of the AWS S3 object API and must not be counted in S3 semantic coverage. Its validated route inventory contains no object or bucket data-plane operations.

The S3 and Admin listeners are independent. `s3.api.enabled` / `S3_API_ENABLED` and `admin.api.enabled` / `ADMIN_API_ENABLED` control whether their respective ports bind; both can be disabled. `admin.security.enabled=true` / `ADMIN_SECURITY_ENABLED=true` enables Spring Security OAuth2 Resource Server JWT validation. Configure a standard issuer URI, JWK set URI, or `ReactiveJwtDecoder`; secured startup fails closed when no decoder is available. Health, live, and ready probes remain anonymous, reads require `magrathea.admin.read` (or write scope), and mutations require `magrathea.admin.write`. The default `admin.security.enabled=false` is trusted-network mode and must not be exposed as an enterprise security boundary.

The bootstrap Maven `verify` lifecycle runs `PhaseEp7PackagedBoundaryCucumberIT` after Spring Boot repackaging. It starts a separate Java 21 JVM for every S3/Admin activation combination, keeps disabled ports reserved during startup to catch accidental binds, and uses AWS CLI ListBuckets in both S3-enabled combinations.

Current runtime mutability decision: storage policies, storage devices, and disk sets/topology are YAML-backed **configuration-as-code**. The runtime exposes read-only catalog views. Policy validation is non-persistent: it validates a submitted JSON policy shape and returns structured results without writing YAML or changing active runtime state. Backend/status and capacity/quota contracts are implemented. The single-node storage-engine profile now configures a real read-only scrub provider: it returns the latest bounded calendar page without running or waking scrub, and exposes counts/categories rather than storage or client identities. Admin recovery, GC, audit-report, metrics, and traces providers remain absent and return typed HTTP 503 not-configured responses.

| Endpoint | Purpose | Runtime mutability |
|---|---|---|
| `GET /admin/health` | Admin API health and links | Read-only |
| `GET /admin/live` | Liveness probe for the Admin API process | Read-only |
| `GET /admin/ready` | Readiness probe for configured storage-policy, storage-device, and disk-set catalogs | Read-only |
| `GET /admin/backend-status` | Selected backend, profile/property evidence, catalog sources/counts, and storage roots | Read-only |
| `GET /admin/storage-policies` | List configured storage policies | Read-only YAML catalog |
| `GET /admin/storage-policies/{id}` | Read one storage policy | Read-only YAML catalog |
| `POST /admin/storage-policies/validate` | Validate a policy payload | Non-persistent validation only |
| `POST /admin/storage-policies` | Policy creation request | Rejected at runtime (`405 Method Not Allowed`) |
| `PUT /admin/storage-policies/{id}` | Policy update request | Rejected at runtime (`405 Method Not Allowed`) |
| `DELETE /admin/storage-policies/{id}` | Policy delete request | Rejected at runtime (`405 Method Not Allowed`) |
| `GET /admin/storage-devices` | List configured storage devices | Read-only YAML catalog |
| `GET /admin/storage-devices/{id}` | Read one storage device | Read-only YAML catalog |
| `GET /admin/disk-sets` | List configured disk sets/topology groups | Read-only YAML catalog |
| `GET /admin/disk-sets/{id}` | Read one disk set/topology group | Read-only YAML catalog |
| `GET /admin/buckets/{bucket}/capacity` | Read logical capacity/quota accounting | Read-only administrative accounting |
| `PUT /admin/buckets/{bucket}/quota` | Configure a logical bucket quota | JWT write scope required |
| `GET /admin/security/s3-keys` | Read metadata-only local S3 key-ring status | JWT read or write scope; no key bytes/path |
| `POST /admin/security/s3-keys/rotate` | Atomically add and select a new local S3 encryption key | JWT write scope; retained old decrypt keys; deliberately unavailable in `cluster` profile |
| `GET /admin/reports/scrub` | Read the latest bounded single-node integrity-scrub page | Read-only; never activates maintenance; pending-first-run or sanitized available report |
| `GET /admin/reports/{recovery\|garbage-collection\|audit\|metrics\|traces}` | Read an operational report only when a real provider is configured | HTTP 503 `report-provider-not-configured` while absent |

Use the [local S3 key-rotation runbook](docs/runbooks/local-s3-key-rotation.md); never hand-edit or commit the runtime key ring.

### Admin UI and Product Shell

EP-7 implements a product-neutral `@magrathea/product-shell`, an explicit Product Extension contract, the Object Storage extension/application, an independent example product, and a reusable product template. The validated UI covers health/readiness/backend status, read-only policy/device/disk-set catalogs, non-persistent policy validation, capacity/quota, truthful unavailable operational-report states, and an optional S3 HeadObject diagnostic through the S3 Data Plane.

The bounded Admin UI/catalog scope through `REQ-ADMIN-037`, quota-operation feedback `REQ-ADMIN-047`, metadata-only key-management UI `REQ-ADMIN-048`, and backend/listener local-key contracts `REQ-ADMIN-045/046` are implemented and validated: **94/94 Vitest** tests (93 component + 1 accessibility) and **81/81 Playwright/axe** tests (78 acceptance + 3 infrastructure smoke at Chromium widths **360/768/1440**, axe 0 violations, 15/15 visual-regression baselines), plus deterministic extension removal, reproducible dual-product packaging, canonical Docker frontend-packaging validation, an **offline browser-mode e2e** (`REQ-ADMIN-023`, 3/3: local assets only, no external requests), **21 applicable Admin API contract executions**, and **8 applicable real-listener boundary executions**. The local-key page displays an explicit metadata allowlist and performs confirmed additive rotation through the write-scoped Admin route; it exposes neither key material nor the key-ring path. EP-7 overall remains partial in the executable Admin requirements: credential/tenant administration and real Admin recovery, GC, audit-report, metrics, and traces providers are absent. `REQ-ADMIN-050` validates the real secured-listener scrub report independently; the Admin request leaves its invocation count, durable cursor, report identity, and artifacts unchanged. `REQ-ADMIN-051` validates overdue 503 and recovered 200 readiness through the real Admin listener while both readiness and backend-status reads leave calendar counters, provider invocations, and the next due instant unchanged. `REQ-ADMIN-052` validates the registered local-GC/scrub task catalog before the first due instant, including startup-loaded cursor presence and a byte-unchanged durable cursor after the authorized read. Routes without providers intentionally return `503 report-provider-not-configured`; this is not real operational data.

The admin panel (`magrathea-ui/apps/object-storage-admin`) adopts the `magrathea-git` `graphical-web-frontend` V3 visual system (2026-08-27, `BJL-FE-ADMIN-PANEL-GRAPHICS-001`): tokens canvas `#eef3ef`, ink `#10282b`, accent `#0c776e`, night `#08282d`, and locally copied/provenanced `forge-icons-v3` assets (27/27). User corrections on 2026-08-28/29 removed the sidebar and glossy nav tiles, wired the unframed `magrathea-orbit.svg`, and aligned the information architecture with the template: visible brand `Magrathea`, one global product destination `Object Storage`, a meaningful `Location` breadcrumb bar, and only relevant sibling links outside the header. The dashboard exposes the eleven implemented non-dashboard views as compact factual links under `Runtime evidence`, `Storage configuration`, and `Admin tools`; abstract `Operations`/`Storage`/`Administration` header filler was removed. The non-sticky header measures approximately 52px at 360/768/1440. Existing REQ-ADMIN-021 was refreshed—no new Gherkin requirement or Admin API/backend behavior was introduced. Template commit `2da9a07a88a9766bb0b29fd8f26d7d49505f7c99` now defines the shared chromatic night palette; Product Shell maps dark canvas/surfaces to teal night values and uses pale `#f2faf7` / `#d5e7e3` copy instead of neutral gray on near-black navy. The frontend gate is GREEN: 47-module/build-products, vitest 94/94 (93 component + 1 accessibility), six-workspace typecheck, ESLint, Playwright 81/81 (78 acceptance + 3 infrastructure smoke), axe 0 at 360/768/1440, and 15 baselines. Exact revision `4604298e` also passes canonical Docker `frontend-packaging-validation` on authorized `.157`, with two byte-identical normalized builds and Product Shell digest `sha256:d1bc8eeed253d2ecd0372f8d2e45791392782831d4b318c30f2548b9eb43d52e`. `REQ-ADMIN-049` remains partial until the new dark screenshots receive user visual acceptance. Post-IA functionality slices now connect quota submission (`REQ-ADMIN-047`) and metadata-only local key status/confirmed additive rotation (`REQ-ADMIN-048`) to existing typed Admin API routes with duplicate prevention, authoritative response refresh, and evidence preservation on rejection. Offline browser-mode REQ-ADMIN-023 passes 3/3: the logo and the nine flat custom icons actually needed by global/contextual navigation load locally (HTTP 200), with no external request or runtime `magrathea-git` reference; unused provenanced icons are not rendered merely for volume. The PARANOID_MODE transform slice is deferred.

### Container build, native image and generated static assets

The JVM image build pins its OCI base-image indexes, verifies the Node archive and uses the checked-in Maven Wrapper. Ubuntu build and runtime packages come only from the signed snapshot `20261210T120000Z`. Refresh the image digests and snapshot together with the build and runtime qualification.

Generated bootstrap static resources are not expected to be committed or copied from the host into the image. `.dockerignore` excludes generated `bootstrap-application/src/main/resources/static/**` docs, assets, and entry files. The JVM `Dockerfile` installs the frontend/documentation toolchains in the builder stage, checks/regenerates the Gherkin appendix, regenerates ARC42/ADR/test-report JSON, copies source-controlled documentation images, builds `magrathea-ui`, and packages those regenerated static assets into the Spring Boot JAR without Maven fail-never mode.

The canonical JVM container path is:

```bash
# Use the source revision's timestamp for generated documentation and image layers.
SOURCE_DATE_EPOCH="$(git show -s --format=%ct HEAD)"
export SOURCE_DATE_EPOCH
storage_revision="$(git rev-parse HEAD)"
storage_version="0.1.0-SNAPSHOT" # Use the product version of the checked-out revision.

# deterministic dual-product + documentation packaging gate
docker build --network=host --target frontend-packaging-validation \
  --build-arg "SOURCE_DATE_EPOCH=$SOURCE_DATE_EPOCH" \
  -t magrathea-frontend-packaging-validation:local .

docker build --network=host -f Dockerfile \
  --build-arg "SOURCE_DATE_EPOCH=$SOURCE_DATE_EPOCH" \
  --build-arg "OCI_VERSION=$storage_version" \
  --build-arg "OCI_REVISION=$storage_revision" \
  --build-arg OCI_SOURCE=https://github.com/Magrathea-oss/magrathea-objectstorage \
  -t magrathea-objectstorage:jvm .
docker run --rm --network=host magrathea-objectstorage:jvm

# Docker-required non-root, persistent-volume, SIGTERM/replacement requirement
./mvnw -Pdocker-cucumber-tests -pl s3-reactive-api-adapter -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=PhaseEp5JvmContainerReplacementRequirementsCucumberIT test
```

The replacement gate is intentionally opt-in for ordinary Maven runs and mandatory before release publication. Its validated procedure is documented in [`docs/runbooks/container-replacement.md`](docs/runbooks/container-replacement.md).

The JVM runtime image uses public ECR mirrored Maven/Temurin bases, runs as the non-root `magrathea` user with writable `/app/data`, activates the `storage-engine` profile with packaged YAML catalogs, exposes ports 8080/8081, and has an Admin API healthcheck. EP-6 enforces the documented `0.1.x` single-node object, multipart, timeout, concurrency, connection, and request-rate safety bounds; mandatory 45-second CI load and weekly/manual 15-minute soak profiles validate bounded operation under `-Xmx256m`. `REQ-PERF-014` records an opt-in signed real-TCP `PLAIN` whole-object/no-EC curve under `-Xmx512m`; ADR 0063 moves file-backed security lookup/audit work off the request thread and removes duplicate plain-PUT measurement/reference publication, ADR 0064 removes namespace-wide overwrite cleanup scans, ADR 0065 reuses one verified local GET plan, and ADR 0066 hashes eligible exact signed object PUT on the same DataBuffers consumed by storage rather than caching a complete authentication replay body. ADR 0067 then found and disabled a scenario-only copy-on-write read observer in the shared performance child, superseding every earlier no-EC GET, aggregate, memory, and cross-run interpretation. That first isolated packet completed 277,872 operations. ADR 0068 removes the identified response conversion copy, and ADR 0069 fills response-native buffers directly from deferred asynchronous file channels through four finite lifecycle-owned workers. Its clean packet completed 226,097 operations with zero request/integrity failures, 108,789,760 bytes peak heap, and 683,196,416 bytes sampled RSS without a cgroup limit. The +2.0% aggregate movement from ADR 0068 remains within substantial phase variation, so no throughput or causal memory improvement is attributed. ADR 0070 historically required file force, strict same-directory atomic replacement, and final parent-directory force across the local S3 publication chain; those mechanism gates passed but controlled power-loss validation never existed. ADR 0086 now supersedes that local payload/checksum boundary with Spring asynchronous write completion, retained persisted-byte SHA-256 verification, atomic runtime visibility, and no power-loss durability claim. The historical ADR 0070 first post-change clean packet completed 275,360 operations with zero request/integrity failures; every PUT observation moved -28.6% to -58.2% and GET moved -0.6% to +70.4% versus ADR 0069, so the historical strict-force cost is visible but no single-run causal magnitude or aggregate throughput claim is attributed. ADR 0071 then removed reserve/resize/release ledger publication; its clean packet completed 267,741 operations with zero request/integrity failures and all PUT observations moved +19.6% to +44.5% with lower p99 versus ADR 0070, without establishing a causal magnitude. ADR 0072 removes the final successful capacity-commit publication: durable latest references now reconstruct exact used bytes on every startup, while quota and rejection telemetry retain strict ledger publication. Its clean packet completed 241,046 operations with zero request/integrity failures; PUT moved -8.6% to +10.3% and GET -39.6% to +19.3% versus ADR 0071, so the removed transaction has no consistent single-run throughput magnitude. ADR 0073 moves obsolete-generation marker/deletion work after acknowledgement through four finite workers sharing one bounded queue, with latest-reference, active-publication, and prepared-read fencing plus restart orphan reconciliation. Its clean packet completed 260,478 operations / 254.373 GiB with zero request/integrity failures and exact physical convergence in 22.166 seconds; all PUT observations moved +9.7% to +313.5% versus ADR 0072, while GET remained variable, so no single-run causal magnitude is attributed. ADR 0074 / `REQ-PERF-022` validates a pinned same-host MinIO profile with equal 4-CPU/768-MiB/512-PID cgroups and one exact signed phase curve: clean `f84ffdc` recorded zero failures with phase-specific MinIO/Magrathea PUT ratios 1.553–2.999 and GET ratios 0.905–1.807. This is one bounded cache-hot observation, not parity or a general competitive result. ADR 0075 / `REQ-GC-007` removes the redundant post-acknowledgement pending-marker transaction while preserving payload-before-manifest directory-force order, restart orphan discovery, and legacy-marker recovery; its clean matched rerun remained variable and established no causal improvement. Profiling then found sustained same-directory force contention, so ADR 0076 / `REQ-FS-008` batches only callers registered before one force generation while routing later arrivals to a subsequent generation and preserving commit uncertainty. Its clean rerun improved several concurrency-4/8 observations but remained phase-order-variable. ADR 0077 / `REQ-PERF-023` removes the unused per-version `metadata/objects` JSON projection from plain PutObject while retaining manifest identity, latest-reference visibility/restart authority, and dedup index publication. Clean `1cb00f0` passed broad WebTestClient/AWS CLI restart and matched gates with zero duplicate files: Magrathea PUT reached 250.22–392.99 MiB/s at concurrency 4–16 with 21–510 ms p99, improving all six throughput/p99 pairs by 12.9–57.9% / 22.0–91.5% versus the initial matched baseline; current PUT ratios are 1.817–2.809. These remain single-pair directional observations. ADR 0078 / `REQ-PERF-024` now skips trace hashing/span construction when no recorder is configured and caches finite low-cardinality meters; ADR 0079 / `REQ-PERF-025` builds committed-size and liveness snapshots in one startup scan and removes a duplicate latest-reference read before reservation. Their semantic, capacity, restart, and two consecutive clean matched gates pass. Same-revision Magrathea totals differed by 10.0% and paired PUT ratios spanned 1.321–3.490, so neither change receives an isolated throughput magnitude. ADR 0080 / `REQ-PERF-026` adds fail-closed MinIO-first execution and 32 per-phase cgroup CPU/throttle/block-I/O records. Its first reversed packet passes with zero failures and correlates PUT success with 7,645 CPU µs / 47.99 writes for Magrathea versus 3,605 µs / 22.10 for MinIO; delayed I/O and finite ordering prohibit causal attribution. ADR 0081 / `REQ-PERF-027` removes three close/reopen descriptor cycles while retaining every file/directory force; broad and matched gates pass, but opposite repetition movement establishes no throughput or I/O magnitude. ADR 0082 / `REQ-PERF-028` lets security and dispatch share one authoritative request-scoped route result and one message-reader list. Signed/matched gates pass; profiling-only sampled allocation/GC moves from 60.711 GiB / 1,744 to 54.160 GiB / 1,557, while throughput remains directional. ADR 0083 / `REQ-PERF-029` verifies current manifest bytes before reusing a bounded ID+checksum parse; matched/restart gates pass and profiling-only sampled allocation/GC moves from 54.160 GiB / 1,557 to 39.967 GiB / 1,150, with no throughput magnitude claim. ADR 0084 / `REQ-PERF-030` hashes persisted manifest bytes directly; targeted UTF-8/checksum allocation signatures fall 52.7%/53.6%, but variable whole-run totals prevent a broad allocation or throughput claim. ADR 0085 / `REQ-PERF-031` replaces timestamped generic manifest/reference writers with deterministic compatible text; serializer-family allocation/execution falls 51.7%/62.3%, while matched phase variation still prevents throughput attribution. ADR 0086 / `REQ-PERF-032` then makes composed Spring-owned asynchronous payload/checksum channels the current local baseline without application subscription/scheduler or artifact force; focused, broad signed, normal-restart, pooled-lifecycle, and clean matched gates pass, but PUT ratios widen to 2.151–5.340 so no improvement is claimed. Profiling identifies per-block verification-buffer allocation; ADR 0087 / `REQ-PERF-033` now reuses one 64-KiB asynchronous verification buffer. Semantic, restart, clean matched, and profiling-only gates pass; sampled `HeapByteBuffer.<init>` weight falls 93.69%, while mixed phase movement supports no causal throughput claim. ADR 0088 / `REQ-PERF-034` then writes checksum-bearing immutable manifests through one caller-owned asynchronous channel before atomic visibility without request-time manifest file/directory force; semantic, restart, clean matched, and profiling-only gates pass, but mixed throughput and rising total force/allocation under other-force/run variation support no causal improvement claim. ADR 0089 / `REQ-PERF-035` now makes latest-reference bytes asynchronous, same-key serialization cancellation-aware and non-blocking, and unavoidable namespace work finite/lifecycle-owned, without reference force or global bounded-elastic scheduling; focused/static/WebTestClient/AWS CLI/restart gates pass. Its dedicated-host MinIO-first packet also passes with zero failures, exact convergence, PUT ratios 1.182–4.046, and GET ratios 0.714–1.909; because the predecessor packet ran on another host, no cross-revision or causal magnitude is claimed. ADR 0090 / `REQ-PERF-036` preserves storage-consumed exact SigV4 verification while replacing `DataBuffer.toByteBuffer()` with scoped readable component views, eliminating the second payload-byte copy without transferring buffer ownership or claiming allocation-free processing; focused, shared S3, matched, and profiling-only gates pass without a causal throughput magnitude. ADR 0091 then removes successful process-local capacity scheduler hops and supersedes ADR 0089's dedicated latest-reference executor for successful replacement while retaining reactive same-key serialization, exact asynchronous bytes, atomic visibility, restart, and cleanup. ADR 0092 removes the application audit Scheduler awaited by signed security and preserves finite admission, exact asynchronous SHA-256 chain order, visible saturation, and fail-closed completion through a provider-owned channel. Functional/static/WebTestClient/AWS CLI gates pass. A user-directed MinIO-first rerun at exact revision `8cb3a16c` also passes its two applicable scenarios, but is rejected as quantitative evidence because an unrelated `llama-server` remained at 171–178% CPU throughout. A later profiling-only `bb861607` audit samples no filesystem native method on Netty while confirming worker-backed JDK AIO and detached retirement force. ADR 0093 / `REQ-PERF-039` adds a Magrathea-only fresh-root diagnostic that explicitly constructs zero runtime-retirement workers. A clean historical one-off instead used never-reused PUT keys, unrestricted sequential products, zero obsolete generations, and signed post-phase deletion; Magrathea led six of eight PUT phases while consuming more CPU/RSS/PIDs, with wide concurrency-16 variation. Its temporary comparative harness was removed, and no versioning, Object Lock, sizing, statistical superiority, or retirement-cost claim follows. ADR 0094 / `REQ-PERF-040` then makes S3 security stateless, supplies payload/verification/manifest/reference/audit channels from one 16-worker/256-queue lifecycle, owns one deadline timer, and omits unused single-node EC reconstruction wiring. Its clean PUT-only census reduces maximum JVM threads 127→80 and OS tasks 130→92 with zero default Reactor parallel/JDK AIO workers and no post-warm-up bounded-elastic/AIO growth; seven faster and five slower Magrathea phases prohibit a causal throughput or sizing claim. The temporary census harness was removed. These packets remain cache-hot loopback characterization—not saturation, cold-read, disk-media, production-sizing, statistical, causal, or competitive evidence; see [`docs/runbooks/performance-capacity.md`](docs/runbooks/performance-capacity.md). Graceful shutdown is enabled for the bootstrap application. The 2026-07-10 validation used `--network=host` because the local Docker sandbox cannot create bridge networking; it passed Admin health, `/admin/live`, `/admin/ready` with ready catalog status, S3 ListBuckets XML, bucket/object PUT/GET, selected-backend log verification, SIGTERM committed-object recovery, SIGTERM draining of active streaming PutObject, multipart UploadPart, and CompleteMultipartUpload requests, including concurrent PutObjects, a bounded mixed read/write load, cancelled-and-aborted part cleanup, abort-wins multipart completion overlap, and restart durability checks, offline storage-root backup/restore, declared single-node DR RTO/RPO rehearsal, object-manifest, multipart-session, bucket-registry, object-configuration, object-reference, and object-ACL schema-version compatibility checks, shipped SLO/alerting rule coverage, opt-in live Prometheus-to-Alertmanager webhook delivery, and generated-password log checks. The validated graceful shutdown, offline backup, disaster recovery, schema migration, and alert response procedures—and the not-yet-power-loss-validated local filesystem contract—are documented in `docs/runbooks/graceful-shutdown.md`, `docs/runbooks/backup-restore.md`, `docs/runbooks/disaster-recovery.md`, `docs/runbooks/schema-migration.md`, `docs/runbooks/slo-alerts.md`, and `docs/runbooks/local-filesystem-durability.md`.

A native-image path is also available for JVM-free deployment:

```bash
# host build; Spring Boot 4 native runtime requires GraalVM 25 native-image on PATH
./mvnw -Pnative -pl bootstrap-application -am -DskipTests native:compile
./bootstrap-application/target/magrathea-objectstorage

# optimized Alpine runtime image; native build happens in the Docker builder stage
docker build -f Dockerfile.native -t magrathea-objectstorage:native .
docker run --rm -p 8080:8080 -p 8081:8081 magrathea-objectstorage:native
```

`Dockerfile.native` keeps the same Docker-driven documentation/frontend regeneration gates, then compiles a GraalVM native executable with the `native,native-musl` Maven profiles and runs it from Alpine without requiring Java in the final image. The native runtime also activates `storage-engine` and uses packaged YAML catalogs. Use a GraalVM 25 native-image toolchain for Spring Boot 4 native builds; older GraalVM 21 native images can fail during link or produce a binary that Spring Boot rejects at startup. The native Docker slice is validated by Admin API health/readiness plus S3 ListBuckets XML/JSON and bucket/object PUT/GET smoke checks; the regular `Dockerfile` is now validated as the canonical JVM image while native packaging remains the JVM-free distribution path.

### S3 API activation

```properties
# default: enabled when s3-reactive-api-adapter is on the classpath
s3.api.enabled=true

# disable S3 routes even with s3-reactive-api-adapter present
s3.api.enabled=false

# Set a randomly generated secret of at least 32 UTF-8 bytes in multi-process deployments.
# The environment variable is S3_LIST_OBJECTS_V2_TOKEN_SIGNING_KEY.
s3.api.list-objects-v2.token-signing-key=${S3_LIST_OBJECTS_V2_TOKEN_SIGNING_KEY:}
```

ListObjectsV2 continuation tokens are HMAC-SHA256 authenticated. When the key is blank, each
process generates a private random key; those tokens cannot be resumed after process restart or
on another listener. Multi-process deployments must configure the same strong secret on every
S3 listener. The key is separate from S3 request authentication and must not be exposed to clients.

`S3ApiConfig` and `JacksonXmlCodecConfig` are loaded through:

```text
s3-reactive-api-adapter/src/main/resources/META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports
```

---

## Quick Start

Use the checked-in Maven Wrapper to select Maven 3.9.11 and verify its distribution checksum. Java 21 is required.

For reproducible generated ARC42 dates and Maven archive timestamps, export
`SOURCE_DATE_EPOCH` as shown in the container build section and pass
`-Dproject.build.outputTimestamp="$SOURCE_DATE_EPOCH"` to Maven. Without the
environment variable, the ARC42 generator uses the current date.

```bash
./mvnw clean test
./mvnw -pl bootstrap-application -am package -DskipTests
java -jar bootstrap-application/target/bootstrap-application-0.1.0-SNAPSHOT.jar

# optional JVM-free native executable
./mvnw -Pnative -pl bootstrap-application -am -DskipTests native:compile
./bootstrap-application/target/magrathea-objectstorage
```

In another shell:

```bash
aws --endpoint-url http://localhost:8080 s3api list-buckets
aws --endpoint-url http://localhost:8080 s3api create-bucket --bucket test-bucket
printf 'Hello\n' > /tmp/hello.txt
aws --endpoint-url http://localhost:8080 s3api put-object --bucket test-bucket --key hello.txt --body /tmp/hello.txt
aws --endpoint-url http://localhost:8080 s3api get-object --bucket test-bucket --key hello.txt /tmp/out.txt
```

---

## Testing

| Level | Type | Command |
|---|---|---|
| 1 | All unit + integration tests | `mvn test` |
| 2 | Domain JUnit only | `mvn test -pl object-store-domain` |
| 3 | S3 API Cucumber only | `mvn test -pl s3-reactive-api-adapter -am -Dsurefire.failIfNoSpecifiedTests=false` (latest evidence: 248 tests, 0 failures/errors/skips) |
| 3b | Focused local EC reconstruction | `mvn -B -pl s3-reactive-api-adapter -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=ReqPipeline017EcReconstructionCucumberTest test` (5 scenarios / 46 steps passed) |
| 3c | EP-7 Admin API Cucumber | `mvn -B -pl s3-reactive-api-adapter -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=PhaseEp7AdminApiRequirementsCucumberTest test` (18 scenarios / 132 steps passed) |
| 3d | Frontend unit/component/accessibility | `cd magrathea-ui && npm test` (72/72 passed) |
| 3e | Real-browser Playwright/axe | `cd magrathea-ui && npm run test:e2e:ci` (39/39 at 360/768/1440 passed) |
| 4 | JaCoCo aggregate coverage | `./mvnw -Pcoverage clean verify` |
| 4b | Clover coverage (optional/legacy) | `./mvnw -Plegacy-clover clean verify` |
| 5 | AWS CLI compatibility | `bash test-aws-cli.sh` |
| 6 | AWS CLI via Maven profile | `mvn verify -Paws-cli-tests` (auto-starts/stops server) |

Consolidated Markdown report: [`docs/test-report.md`](docs/test-report.md)

The EP-10 semantic claim comes from its focused shared real-process WebTestClient/AWS CLI gates and focused Ratis/gRPC/cross-module runners documented there. Local `REQ-PIPELINE-017` evidence is separate: an ordinary root `mvn test` pass must not replace its 5-scenario / 46-step focused result or the distinct `REQ-CLUSTER-015` 5-scenario / 39-step distributed mechanism result; neither bounded result upgrades EP-10 to complete. Likewise, root Maven must not be substituted for the 14 / 188 shared cluster result, 4 / 80 repair-only result, 7 / 168 `024` result, 2 / 36 `027` result, or 22 / 294 repair-control regression. The current dirty-working-tree root pass is likewise not acceptance supply-chain evidence: `REQ-SUPPLY-001` remains implemented-not-e2e-validated until a clean-revision application SBOM/license/image packet covers all four cluster modules.

### Requirements appendix generation

The ARC42 Gherkin requirements appendix is generated deterministically from all shared `.feature` files under `s3-reactive-api-adapter/src/test/features/requirements` and `s3-reactive-api-adapter/src/test/features/specs`.

```bash
python3 scripts/generate-gherkin-requirements-appendix.py
python3 scripts/generate-gherkin-requirements-appendix.py --check
```

The generated source is `docs/arc42/generated/gherkin-requirements.adoc` and is included from the ARC42 source docs. Do not commit regenerated static web assets for this step.

### Coverage

**JaCoCo** is the coverage baseline. From the reactor root, run `./mvnw -Pcoverage clean verify` to instrument tests and aggregate the report under `target/site/jacoco-aggregate/`. The standard `./mvnw clean verify` does not activate this profile and must not be reported as a coverage run. Inspect the generated report and the execution log before making a coverage claim.

Clover/OpenClover is optional and uses the separate `legacy-clover` Maven profile. The historical `scripts/commit-with-coverage.sh` also commits and pushes; inspect it before use and do not treat it as a substitute for the canonical JaCoCo reactor command.

AWS CLI tests require:

- AWS CLI installed
- Port 8080 free (the profile starts/stops the server automatically)
- Optional endpoint override: `ENDPOINT_URL=http://host:port bash test-aws-cli.sh`

#### Workflow

```bash
# Manual: start server in one shell, run tests in another
java -jar bootstrap-application/target/bootstrap-application-0.1.0-SNAPSHOT.jar
bash test-aws-cli.sh

# Automatic via Maven (starts server, runs tests, stops server):
./mvnw verify -Paws-cli-tests
```

The Maven profile (`aws-cli-tests`):
1. **pre-integration-test** — starts the JAR on port 8080
2. **integration-test** — runs `test-aws-cli.sh`
3. **post-integration-test** — stops the server

Use `mvn verify -Paws-cli-tests` for a fully automated AWS CLI compatibility run.

---

## S3 API Roadmap

The generated semantic coverage inventory tracks all Amazon S3 actions from:

<https://docs.aws.amazon.com/AmazonS3/latest/API/API_Operations.md>

> ⚠️ **Coverage reporting has been reclassified.** The `111/111` figure reflects a route/surface inventory only — it means 111 S3 API action routes are mapped. It does **not** mean 111 operations are semantically implemented, stateful, or AWS CLI compatible.
>
> API coverage is generated in [`docs/api-coverage.md`](docs/api-coverage.md) from the canonical 111-operation inventory, router mappings, and executable requirement tags. The current conservative baseline is **108 mapped**, **25 implemented-and-validated with explicit operation-linked evidence**, and **86 not yet eligible for a 100% completion claim**.
> AWS CLI parity has improved for the canonical object CRUD subset (put default headers, get content, head, list v1/v2, delete/idempotent delete, versionless DeleteObjects with Quiet true/false, `STANDARD` storage class via object attributes, and slash-containing object keys through catch-all routes/key normalization), but it is **not complete** for all S3 scenarios. DeleteObjects remains `@partial`: object-version selection and per-key error results are not supported.
> See [`docs/test-report.md`](docs/test-report.md) for observed evidence and the [executable Gherkin appendix](docs/arc42/generated/gherkin-requirements.adoc) for requirement status.

Phases A–F route mapping is recorded in [ADR 0012](docs/adr/0012-phase-f-advanced-s3-operations.md). Semantic completion is governed by shared Gherkin requirements and their validated runner evidence.

---

## Documentation

| Artifact | Location |
|---|---|
| Executable requirements appendix | [`docs/arc42/generated/gherkin-requirements.adoc`](docs/arc42/generated/gherkin-requirements.adoc) |
| Generated S3 API semantic coverage | [`docs/api-coverage.md`](docs/api-coverage.md) |
| Positioning & competitive analysis | [`docs/positioning.md`](docs/positioning.md) |
| Public roadmap | [`docs/roadmap.md`](docs/roadmap.md) |
| Release policy | [`docs/release-policy.md`](docs/release-policy.md) |
| EP-7 Admin UI implemented scope/backlog | [`docs/admin-ui-plan.md`](docs/admin-ui-plan.md) |
| JVM container replacement runbook | [`docs/runbooks/container-replacement.md`](docs/runbooks/container-replacement.md) |
| Performance and capacity validation | [`docs/runbooks/performance-capacity.md`](docs/runbooks/performance-capacity.md) |
| ARC42 architecture docs | [`docs/arc42/`](docs/arc42/) |
| ADRs | [`docs/adr/`](docs/adr/) |
| C4 diagrams | [`docs/c4/`](docs/c4/) |
| C4 workflow | [`docs/c4/README.md`](docs/c4/README.md) |

---

## License

[MIT](LICENSE)
