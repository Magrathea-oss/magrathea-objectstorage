# Consolidated standby and remaining-work backlog

## Scope and reading rules

This companion completes the [reactive-execution roadmap](reactive-execution.md) with **all known
remaining work**, including explicitly paused delivery, validation-only gaps, source/status
reconciliation, operator decisions and future/optional product tracks. Priority determines sequence,
not whether a recorded item disappears. Overlap with an RX wave is a dependency/link, not a second
implementation task.

Baseline: `8f10d691f92e3a11afc97a2e4ba5e3ce6a244a4e`, reconciled on 2026-09-06 from shared Gherkin,
ADRs, current source, `docs/test-report.md`, the public roadmap, and the recorded user deferral.
Historical audits/receipts are context and are checked against later requirements/evidence. `PLAN.md`
is neither read as authority nor modified. No implementation, lifecycle transition, deployment,
publication, destructive retention, or restart is authorized by capturing this backlog.

Primary source links: [shared features](../../s3-reactive-api-adapter/src/test/features/),
[ARC42 risks](../arc42/src/11_technical_risks.adoc), [observed validation report](../test-report.md),
[ADR 0095 transforms](../adr/0095-manifest-authoritative-reversible-storage-transform-composition.md),
[ADR 0103 signed time](../adr/0103-signed-fixed-voter-maintenance-time-authority.md),
[ADR 0104 expiry](../adr/0104-consensus-cluster-multipart-expiry-authority.md), and the
[historical EP-7 scope](../admin-ui-plan.md). Later scrub/readiness/task-status evidence supersedes
that historical EP-7 document's missing-scrub entry.

SB labels are planning references, not requirement IDs or Tasks CLI handles. The named owner is a
capability/review responsibility, not a claim that an agent/workflow is active. All entries need a
fresh requirement/evidence review before execution; no date or delivery status is inferred here.

**Canonical roadmap closure delta (2026-12-30; [ADR 0136](../adr/0136-canonical-roadmap-closure-local-eventing-abac-inventory-and-ha3-soak.md), [ADR 0137](../adr/0137-sb27-operational-telemetry-prewarmed-pools-and-ha3-v2-soak-closure.md), [ADR 0138](../adr/0138-native-apple-timemachine-mdns-durable-handles-and-active-adapter-closure.md), [ADR 0139](../adr/0139-post-quantum-only-paranoid-mode-mlkem-mldsa-and-modular-pipeline-manual.md)):** the shared Gherkin suite now spans **1,017 scenarios across 68 feature files**, and the generated 111-operation S3 coverage matrix ([`docs/api-coverage.md`](../api-coverage.md)) stands at **`97 implemented-and-validated`, `0 partial`, `14 config-only` (external AWS Cloud-only `Accelerate`, `Analytics`, `Metrics`, `IntelligentTiering`), and `0 pending-evidence`**. Closed across ADRs 0136–0138: **`SB-03..06`** (`PARANOID_MODE` v1/v2 `DEDUP→COMPRESS→CRYPT→EC`, Schema-4 manifest authority, policy-history & fail-closed composition specs `REQ-TRANSFORM-001..008`, plus `REQ-PERF-041` physical preflight across all 8 modes), **`SB-24`** (product-owner visual acceptance of the Magrathea Night Palette Dark UI across the 9 live console/admin views, `REQ-ADMIN-049`), **`SB-27`** (all 6 read-only sanitized operational report providers `recovery`, `garbage-collection`, `scrub`, `audit`, `metrics` with live JVM heap/non-heap/direct-buffer/thread MXBean telemetry, and `traces` across both single-node and `storage-engine,cluster` modes, plus cluster worker/EC/JVM visibility in `/admin/backend-status` and `AdminPage.vue`), **`SB-32`** & **`SB-33`** (real local runtime execution for Bucket Notification webhooks/sink buckets, Bucket ABAC tag-based authorization, live `journal`/`inventory` Metadata Tables, `CSV`/`JSON` Bucket Inventory + MD5 manifest, bencoded BitTorrent v1 `GetObjectTorrent`, and single-node/storage-engine parity), **`SB-36`** (`REQ-QUAL-003/004` complete 22-module OWASP Dependency-Check scan against the 454,212-record local NVD database with `0` unsuppressed findings), **`SB-37`** (`REQ-SUPPLY-001` 21-production-module CycloneDX JSON/XML SBOMs and SPDX license inventory), **`SB-39`** (full appendix/API-matrix/reactive-inventory/arc42 reconciliation), and **`SB-44`** (all 4 peer inbound protocol adapters — S3, WebDAV `G10`, Samba VFS `G11`, and Native Pure-Java Apple Time Machine `ADR 0138` with RFC 6762/6763 UDP mDNS `_adisk._tcp.local.` discovery and SMB3 Durable Handle v2 `DH2Q`/`DH2C` — active and validated over the untouched S3 reactive application boundary, with optional 5th `Magrathea Drive` sync client retained as future track). With bounded pre-warmed Netty/gRPC/Ratis/AIO worker pools, shared `RaftClient`, and predeclared `ha3-soak-bounded-jvm-v2` (`2.0.0`, SHA-256 `02e64ec7b7de1ab86e7b3783172cfcb4eba86a575bbbf06d68f7bf2f517acc6d`), the full 900-second Fixed-HA3 soak (`PhaseEp10ProductionHaSoakCucumberIT`, `REQ-CLUSTER-055`, clean revision `7b96d57acabaad76918b56b7f1b1c3b083a23978`, `result.json` SHA-256 `418f51900fb46d68221201ee67ad2e829a82e0d847d6cd323ea12bdfdabbbea5`) passed **13/13 acceptance criteria** (`BUILD SUCCESS`: `992/992` retained objects byte-for-byte SHA-256 verified, `0` retries, `0` corruptions, p50 `15 ms` / p95 `88 ms` / p99 `180 ms`, Node B convergence `8.195 s <= 60 s`, max cgroup memory growth `1.114x <= 1.50x`, host headroom `88.90% >= 25%`, retained task growth `+10 / -14 / +4 <= 16`), promoting `REQ-CLUSTER-055` and `PutObject` to `@implemented-and-validated`.

**Current evidence delta (2026-10-25; dirty working tree):** canonical Docker `documentation-source-export` r6 reports 851 shared feature definitions in 47 files (116 protocol-smoke; 735 non-smoke). The current inherited-status audit `target/gherkin-status-audit-post-phase4-all-runner-evidence-20261025-r1.json` (SHA-256 `e2d56366830d3e5bac90f15a6c8182698440358dfeedda188ed43acaf111e39b`) counts 530/735 exact-status closures (320 Ability; 210 Business Need) and 205 remaining declarations: 22 implemented-not-e2e-validated, 56 partial, 69 config-only, 24 not-implemented, 7 placeholder, 2 absent, and 25 untagged; there are zero conflicting status sets. These are declaration counts, not pass rates. REQ-S3-006-E validates exactly one `environment=staging` bucket-tag round trip followed by an empty tag set through WebTestClient and AWS CLI on separate one-node storage-engine roots; REQ-DUR-004 separately reads that tag through `GetBucketTagging` after a full JVM process restart (not power-loss evidence). `GetBucketTagging`, `PutBucketTagging`, and `DeleteBucketTagging` remain partial in the conservative matrix; single-node object-tagging is limited to one `env=test` read/delete result on the in-memory backend. ACL semantics and full tagging compatibility remain open. The shared CRUD scenarios validate exact GetObject and PutObject bytes through both runners only on the default in-memory backend; their focused JDK 21 evidence and narrow limits are recorded in the [test report](../test-report.md), and the generated operation matrix still marks both operations partial. All seven shared Phase-4 REQ-OBS-001..006 definitions now carry `@implemented-and-validated`: ten selected examples / 152 passing scenario steps span pipeline-unit, WebTestClient, bootstrap integration, metrics, tracing, recovery, and log/redaction modes. They cover only the declared one-node storage-engine profile. Synthetic Authorization sentinels with security disabled prove telemetry redaction only, not SigV4/authentication. The full JDK 21 reactor also passes the Phase-3 static architecture scenario that checks one committed GetObject snapshot and bucket/key preservation in the identity-aware staged read context. Latest root `mvn -B -ntp -Djava.io.tmpdir="$TMPDIR" test` passed all 19 projects in 38:33. All 253 Surefire reports are fresh: 11,505 testcase elements (1,781 non-skipped / 9,724 skipped; zero failures/errors); Maven module summaries separately total 7,909 / 1,781 / 6,128. Their 3,596-count difference reconciles per module to duplicate `(classname,name)` identities (3,706) minus repeated executed identities (110). The full log and structured audit are `target/root-test-post-phase4-allrunner-jdk21-20261025-r5.log` (SHA-256 `8ecd9a9e65e37e0db57b733050c41b3273871bb3b0183b2c28f50174a23b744e`) and `target/root-test-post-phase4-allrunner-jdk21-20261025-r5-audit.json` (SHA-256 `238491c83e2a6de8bf398ac8b895cc4ec970e254961602d350b15c8eb8b14bc6`). Earlier root-only REQ-CLUSTER-045/028 timeouts and the R32 fork exit remain unexplained after later passes. The generated appendix/API-matrix/reactive-inventory hashes are `66db415aaf5b879ff3c1d3dad35ef3746d563a0f630794d3541865318e5147d5`, `63cffe3297896a5b5dbc9b53b21a6d2787e23cd954966e90dca0b7d8c7ef78cb`, and `13e8e755c39acd697d0e90a60b293ad0d575f08c60eacd5f1ce74746f668acbe`; the canonical Docker build receipt is `target/doc-export-phase4-observability-20261025-r6.build.log` (SHA-256 `833f1d0329e1f94dabaed2e3a5b636619ebe5a7940a73c266b94540d4c562606`). RX-00 remains partial, and the inventory is source-review evidence rather than runtime certification. The 111-operation S3 matrix remains 23 implemented-and-validated / 15 partial / 1 config-only / 72 pending; REQ-S3-007-A..F remain open (A/C/D/E/F partial; B config-only). REQ-DOC-003 treats matching `@absent` Business Needs as explicit limitations. The inventory table below remains the dated 2026-09-06 planning baseline, not a current audit.

**Focused S3 versioning validation delta (2026-10-25; dirty working tree):** shared `REQ-S3-007-A` and `REQ-S3-007-B` now run through both WebTestClient and AWS CLI against isolated one-node storage-engine profiles. A checks the initial non-Enabled versioning read; B calls Put/GetBucketVersioning, then uploads `uploads/unversioned.txt` and verifies no object version ID is returned. Both focused client suites pass; the B scenario's ten steps pass in both. AWS CLI runner glue was added test-first after an expected undefined-binding RED. The canonical Docker export now lists both modes for `GetBucketVersioning` (still `partial`) and `PutBucketVersioning` (still `config-only`); version history, delete markers, suspension, and lifecycle interaction remain open. Exact receipts, the unexplained one-entry AWS CLI class/Maven roll-up difference, and Docker-export hashes are recorded in the [test report](../test-report.md). No full-reactor rerun followed these test-only changes; r5 predates them. Declaration/status counts and the backlog remain unchanged.

Planning states:

- **Held:** an explicit user pause still applies; inclusion does not lift it.
- **Linked RX:** execution remediation already has a canonical RX owner; do not duplicate it.
- **Requirement first:** the next useful outcome needs a new/refreshed shared scenario before code.
- **Validation pending:** implementation/evidence exists only for a narrower, stale, or incomplete mode.
- **Decision/review:** product, architecture, security, operations or human visual approval is required.
- **Future/optional:** retained in scope planning, not silently promoted into the current release.

## Inventory snapshot — not test results

Static reading of all 39 feature files found 790 scenario/scenario-outline definitions. Outlines are
not expanded into runner executions. Counting feature-plus-scenario status tags produces:

| Classification of the declaration | Definitions | Backlog treatment |
|---|---:|---|
| Exactly `@implemented-and-validated` | 462 | Preserve scoped evidence; regression review only unless a current finding establishes a new gap. This is not a fresh PASS count. |
| Exactly one non-final support tag | 140 | Assigned to the capability/validation work below. |
| Multiple distinct support tags | 10 | Human scope/status reconciliation; do not select the most optimistic tag. |
| No explicit support status | 178 | Classification/evidence review, not automatic unimplemented work. 175 have requirement IDs; three are internal concurrency scenarios without IDs. |

The 140 single non-final declarations comprise 22 `@implemented-not-e2e-validated`, 13 `@partial`,
25 `@not-implemented`, 68 `@config-only`, nine `@placeholder`, and three `@absent` definitions.
Counts are scenario definitions, not distinct requirements, tasks, APIs, or defects. Some requirement
IDs occur in both completed and open scopes.

The ten mixed-tag definitions are four `REQ-S3-007-A..D` scenarios in
`requirements/phase-5-s3-semantic-compatibility.feature` and six `REQ-OBS-001/002/004/005/006`
scenarios in `specs/phase-4-observability.feature`. This is the dated 2026-09-06 inventory baseline, not current declaration status. Subsequent JDK 21 shared-runner evidence validates all seven Phase-4 scenario definitions for their declared scope; the current parser audit reports exact `@implemented-and-validated` status and zero conflicts. REQ-S3-007-A/C/D/E/F are explicitly `@partial`, and REQ-S3-007-B is `@config-only`; all six remain open. Current exact-status and remaining-declaration counts are in the evidence delta above. The inventory counts below remain historical, and the appendix parser's inherited feature/scenario status must be considered explicitly.

The [coverage table below](#shared-feature-coverage) assigns every non-final, mixed or untagged
feature group. ADR-only/future gaps and user-held work are added explicitly. This is a planning
snapshot, not a generated requirements appendix and not an alternative status authority.

## Immediate continuity and reactivity

| Work item | State and source | Resume gate / useful completion | Review owner |
|---|---|---|---|
| **SB-01 — Complete cluster multipart expiry** | Closed 2026-10-21 for the declared fixed-topology `REQ-CLUSTER-057` scope; ADR 0104/0107 authority preserved | Both WebTestClient and AWS CLI pass the shared real-process five-MiB/15-replica failure-and-recovery workflow, including bounded pages, injected deletion failure, leader/target restart, durable node-bound continuation, exact per-node convergence, and young/completed S3 protection. Five focused page Ability examples also pass. Evidence: [test report](../test-report.md). Dynamic topology, other signed-time consumers, EC cleanup, broad distributed budgets, and RX-00 remain separate. | Cluster/S3/bootstrap, semantic evidence |
| **SB-02 — Complete all reactive execution boundaries** | Linked RX-00..12; current generated ledger reports 79 files with targeted source reviews, 103 without targeted scope review, and 30 review groups covering 1,303 exact scopes. The earlier 145-anchor/125-candidate-file count is historical; source review is not runtime validation. | Close the entire ledger, including low-impact/legacy/start/stop/fault paths and explicitly approved native residuals. No second task queue for the same ACL/SSE/gRPC/listing work. | Architecture, adapter/storage owners, evidence |

## Storage transformations and performance

| Work item | State and source | Resume gate / useful completion | Review owner |
|---|---|---|---|
| **SB-03 — PARANOID_MODE v1 round trip** | **Closed 2026-12-27/29** (`REQ-TRANSFORM-001`, ADRs 0135/0136) | All 8 transform subsets including `PARANOID_MODE` round-trip and physical shard/descriptor verification are `@implemented-and-validated`. | Storage transforms/S3, user scope decision |
| **SB-04 — Ordered manifest authority, schema 4 and policy history** | **Closed 2026-12-27/29** (`REQ-TRANSFORM-002/004/005`, ADRs 0135/0136) | Schema-4 ordered inverse plans, Schema-2/3 historical compatibility, catalog change/removal resilience, and contradiction rejection pass in `StoragePolicyTransformCompositionSpecsCucumberTest`. | Storage domain/application/persistence |
| **SB-05 — Complete transform failure/physical/budget contracts** | **Closed 2026-12-27/29** (`REQ-TRANSFORM-003/006/007`, ADRs 0130/0135/0136) | Fail-closed damaged-boundary verification, rejection of pass-through `NoOpErasureCodingStep`, bounded 64 KiB windows, and mid-pipeline shard rollback are `@implemented-and-validated`. | Storage transforms, integrity/resource validation |
| **SB-06 — Future DEDUP-enabled PARANOID_MODE version** | **Closed 2026-12-27/29** (`REQ-TRANSFORM-008`, ADRs 0135/0136) | `PARANOID_MODE` v2 (`DEDUP,COMPRESS,CRYPT,ERASURE_CODING`) with concurrent `DedupArtifactPinRegistry` GC fence and Ratis `SNAPSHOT_VERSION_11` parity is `@implemented-and-validated` without mutating v1 manifests. | Storage policy/dedup, security review |
| **SB-07 — Extend transformed operations beyond ordinary PUT/full GET** | Decision/requirement first; explicit exclusions in ADR 0095 | Separate shared Business Needs for ranges, CopyObject, multipart, cluster/legacy adoption and online re-encryption/recompression/migration. Decide SSE + storage-policy CRYPT interaction before permitting double encryption. | S3/storage architecture |
| **SB-08 — Full transform performance matrix** | **Preflight closed 2026-12-29** (`REQ-PERF-041` `@component-spec-required` `@implemented-and-validated`); `.161` hardware benchmark scenario remains `@not-implemented` | Physical/reversible preflight passes across all 8 modes in `TransformPerformancePreflightSpecsCucumberTest`; execute quantitative timing matrix on dedicated host `.161` when scheduled. | Performance/evidence |
| **SB-09 — Signed PLAIN/maintenance contention and active-S3 thresholds** | Validation pending; `REQ-PERF-014/039`, broad `REQ-HEALTH-001/007`; linked RX-09/12 | Refresh current signed topology/throughput evidence and choose/test active-request/shared-AIO pressure thresholds under the actual envelope. Preserve accepted local `REQ-HEALTH-004/010` results; do not infer a safe threshold from one historical run. | Performance, maintenance/operations |
| **SB-10 — Production resource envelopes and collector choice** | Decision/validation pending; ARC42 risks 7/13/27, ADR 0094 | Clean controlled ABBA/repetitions for GC candidates under identical limits; saturation/longer soak, cold/range/HEAD/DELETE/multipart and broader cluster/EC loads, restart/snapshot under load, native-memory headroom and integrity. Serial/G1/Parallel/ZGC startup alone is not acceptance; no general MinIO claim from one pair. | Performance/operations |
| **SB-11 — Strict stable-media/power-loss mode** | Decision/requirement first; strict-mode scenarios `REQ-FS-007/008` and `REQ-PERF-027` remain `@not-implemented`; ADRs 0070/0086..0089 | Agree storage/filesystem/mount/cache contract and an authorized isolated VM/device fault protocol; preserve async ordinary-mode semantics. Controlled power interruption or equivalent, uncertain-commit recovery and evidence are required before any stronger durability claim. | Storage/operations, explicit fault authorization |

## Cluster authority, topology and recovery

| Work item | State and source | Resume gate / useful completion | Review owner |
|---|---|---|---|
| **SB-12 — Remaining signed-time and discovery authority families** | Requirement first; broad `REQ-HEALTH-005`, ADRs 0103/0104 | Outcome-sized EC/healing/cleanup and other authority workflows with signed voter time, exact term/session/token fences and recovery. Already validated whole-replica acquisition/recovery and consensus multipart expiry are not rebuilt. Renewal or same-term cross-owner takeover stays prohibited unless explicitly redesigned. | Cluster control/security |
| **SB-13 — Replay, job and snapshot-history retention/compaction** | Decision/requirement first; ADR 0103 §6 and ARC42 risk 23; linked RX-07/10 | Define finite histories/checkpoints without losing idempotency, command binding, dedup or destructive fencing; demonstrate long-running history growth, snapshot installation, compaction/restart and exact old-command outcomes. No silent deletion of authoritative replay evidence. | Ratis/cluster persistence, operations |
| **SB-14 — Distributed numeric budgets and quotas** | Requirement first; broad `REQ-HEALTH-005` / ARC42 risk 5 | Consensus-authoritative cluster-wide records/bytes/repairs/deletions/quota coordination under competing nodes and recovery. The implemented process-local accountant is a prerequisite, not distributed evidence. | Cluster application/control plane |
| **SB-15 — Broader healing, rebalance and fenced orphan cleanup** | Requirement first; `REQ-CLUSTER-017`, broader `REQ-DIST-004/005`, ARC42 risks 21/24/27/31 | Complete operator/S3 workflows for capacity-driven healing, wider supported EC geometry/multi-stripe objects, discovery fairness and unreachable artifact cleanup. Preserve exact bounded retirement/cleanup cases and protect current/legacy references before destructive effects. | Cluster storage/recovery, operations |
| **SB-16 — Dynamic membership and topology/catalog migration** | Decision/requirement first; `REQ-CLUSTER-016`, ADR 0027, ARC42 risks 14/15/17 | Consensus admission/promotion/demotion/removal/replacement and parent-linked zone/rack/host/disk-set/device UUID schema, epochs, duplicate ownership rejection, rollback and DR. Evaluate independent failure-domain/resource placement and a future dedicated-voter option separately. Empty-volume replacement of a fixed identity is not dynamic membership. | Cluster architecture/control, operations |
| **SB-17 — Broader real partition and failure-domain matrix** | Requirement first; `REQ-CLUSTER-018`, `REQ-DIST-001..006` | Real isolated-process/network workflows for unvalidated asymmetric/long/repeated partitions and failure-domain cases; authoritative outcomes after recovery, not proxy counters or finite observations promoted to unsampled guarantees. Keep validated `041..048` cases scoped. | Cluster/S3 acceptance, operations |
| **SB-18 — Rolling/mixed-version maintenance and multi-node DR** | Decision/requirement first; ARC42 risks 6/8/13/19, EP-10 roadmap | Real rolling upgrades/maintenance, dependency/protocol compatibility, catch-up/snapshot installation under load, online/multi-node backup/restore and traffic continuity. Require version policy and distinct-root failure/recovery evidence. | Release/cluster/operations |
| **SB-19 — Conditional/versioned/chunked cluster semantics** | Decision/reconciliation first; `REQ-CLUSTER-006/007` | Reconcile old first-slice multipart exclusions against validated `REQ-CLUSTER-051`; retain only actual gaps. Specify conditional/versioned/chunked cluster writes as complete S3 workflows, without implying that fixed multipart continuity implements them. | S3/cluster requirements |

## Security and keys

| Work item | State and source | Resume gate / useful completion | Review owner |
|---|---|---|---|
| **SB-20 — Production PKI lifecycle and trust validation** | Decision/requirement first; ARC42 risk 20, ADR 0015 and fixed-voter TLS scope | Enrollment, custody, chain/hostname/revocation/key-match policy, trust distribution/rotation, expiry handling and DR. Mounted four-role certificate observation is already validated but has no authority to mutate PKI/listeners. | Security/operations |
| **SB-21 — Local key lifecycle beyond additive rotation** | Decision/requirement first; ADRs 0060/0061, ARC42 risk 41 | Key-ring backup/restore rehearsal, finite retirement/cryptographic-deletion policy, retained-generation compatibility and explicit magic-less legacy-object migration. Require protection against making referenced ciphertext unreadable. | Security/storage/operations |
| **SB-22 — Multi-node key authority and external KMS/HSM** | Future/decision; ADR 0061, EP-1 roadmap | Separate consensus-safe multi-node generation authority from the external provider/custody integration. Establish provider outage, rotation, restart, historical decrypt, authentication and evidence contracts before enabling either. Node-local Admin rotation remains unavailable in cluster mode meanwhile. | Security/cluster architecture |
| **SB-23 — Production exposure and security mode defaults** | Decision/requirement first; ARC42 risk 4 and dated full-project audit | Explicit secured-production/trusted-network acknowledgement, binding and packaging gates; preserve intentional test/trusted modes without silently exposing unauthenticated S3/Admin listeners. SSE streaming itself is SB-02/RX-04, not duplicated here. | Security/bootstrap/deployment |

## Admin UI and operational coverage

| Work item | State and source | Resume gate / useful completion | Review owner |
|---|---|---|---|
| **SB-24 — Human visual acceptance of the night palette** | **Closed 2026-12-29**; `REQ-ADMIN-049` (`@implemented-and-validated`, ADR 0136) | Product-owner visual review accepted across the 9 live Magrathea Night Palette Dark UI views (Storage Console, Buckets, File Manager, Share Link QR, Version Rewind, Connect Device, Users & Access Keys, Quota Config, and Data Hygiene), alongside WCAG AA and Playwright checks. | User/design, frontend |
| **SB-25 — Secured browser-to-Admin integration and S3 diagnostics** | Decision/requirement first; dated audit, EP-7 security boundary | Choose OIDC Authorization Code + PKCE or same-origin BFF/session design, then validate against real secured listeners without route interception. Define a production S3 signing provider for diagnostics; do not place bearer tokens or long-lived S3 secrets in static assets/localStorage. | Security/frontend/Admin |
| **SB-26 — Credential and tenant administration** | Requirement first; EP-7 explicitly absent scope | Define actual Admin API/UI lifecycle, authorization, durable effects, audit and failure handling. Existing backing security services and disabled UI affordances are not implementation of these products. | Admin/security/product |
| **SB-27 — Real missing operational report providers and cluster UI** | **Closed 2026-12-30** ([ADR 0137](../adr/0137-sb27-operational-telemetry-prewarmed-pools-and-ha3-v2-soak-closure.md)) | `SystemHealthOperationalReportsConfig`, `ClusterOperationalReportsConfig`, and `JvmRuntimeTelemetrySnapshot` expose bounded, sanitized, request-isolated `recovery`, `garbage-collection`, `scrub`, `audit`, `metrics` (with live JVM heap, non-heap, direct/mapped NIO buffer pool, GC, and thread MXBeans), and `traces` reports across both single-node and `storage-engine,cluster` modes; `ClusterAdminBackendStatusProvider` and `AdminPage.vue` surface live cluster EC worker/read/rebalance and JVM runtime status (`Sb27OperationalReportsAndJvmTelemetryTest` & `PhaseEp10ProductionHaSoakCucumberIT` green). | Admin/observability/frontend |
| **SB-28 — Complete health obligations, readiness and backlog policy** | Requirement first; broad `REQ-HEALTH-003/005/006` | Enumerate remaining providers/obligations, absence/degradation policy, real backlog estimators, integrity/capacity readiness policy and multi-node aggregate health; extend request-isolation evidence to failed/degraded multipart traffic. Preserve all ten validated focused providers; an implemented count-only observer does not imply correction or fleet policy. | Maintenance/Admin/operations |
| **SB-29 — Audit/telemetry retention and external delivery** | Decision/linked RX-09/11; ARC42 risks 5/6/41 | Audit segment rotation/retention/compaction/archival, finished-span exporter/batch retention and other recorder policies; durable/cross-node telemetry and deployment-specific Loki/pager delivery. Separate observation from mutation authority, require retention approval, and keep production-default diagnostic recording explicit. | Observability/security/operations |
| **SB-30 — Remaining local capacity and orphan-policy coverage** | Decision/requirement first; ARC42 risk 5, `REQ-HEALTH-003` | Namespace-only buckets without durable capacity-ledger entries, explicit automatic-correction policy, unmarked legacy directories and generalized orphan classes. Require ownership/provenance proof and unchanged live data before cleanup; read-only drift findings do not authorize repair. | Storage/maintenance/operations |
| **SB-31 — Future Admin catalog mutation scope** | Future/decision; current Admin catalog Business Needs | Decide whether policy/device/disk-set/topology mutation is wanted; if so, specify persistence, authority, runtime effects, validation and rollback first. Current read-only/non-persistent catalog scope is complete where declared and is not reopened as defective. | Product/Admin/storage policy |

## S3 semantic depth and conformance

| Work item | State and source | Resume gate / useful completion | Review owner |
|---|---|---|---|
| **SB-32 — Bucket configuration runtime enforcement** | **Closed 2026-12-29 for all locally executable families** (ADRs 0127–0131, 0134, 0136) | Local runtime enforcement is `@implemented-and-validated` across CORS, lifecycle, policy, encryption, logging, website, notification (HTTP/HTTPS webhooks & local sink buckets), replication (local target rules), request payment, ownership controls, public-access block, ABAC (tag-based runtime authorization), object-lock configuration, metadata/journal/inventory tables, and CSV/JSON bucket inventory reports. Only the 14 external AWS Cloud-only operations (`Accelerate`, `Analytics`, `Metrics`, `IntelligentTiering`) remain explicitly `@config-only`. | S3/product/storage policy |
| **SB-33 — Object/metadata/extended-operation gaps** | **Closed 2026-12-29** across single-node and storage-engine S3 semantics (ADRs 0125–0136) | Durable multi-versioning & delete markers, Object Lock WORM retention & Legal Hold, streaming 64 KiB SSE-S3/SSE-C & KMS, conditional CopyObject/UploadPartCopy, full bucket/object tagging & ACL enforcement, archive/restore headers, streaming `SelectObjectContent`, and bencoded BitTorrent v1 `GetObjectTorrent` are `@implemented-and-validated`. | S3/security/storage |
| **SB-34 — SDK/tool conformance and data-lake scope** | Future/requirement first; KA-2/KA-3 public roadmap | External s3-tests/SDK/AWS CLI matrix and full checksum compatibility; then separately scoped conditional writes, presigned URLs, Iceberg/Spark and S3 Tables bounded context. Known failures remain visible; a route inventory is not conformance. | S3/product/conformance |

SB-32 includes **all 22 currently recorded families**, not only popular options:
CORS, lifecycle, policy, encryption, logging, website, notification, replication, request payment,
ownership controls, public-access block, acceleration, analytics, inventory, metrics,
intelligent-tiering, ABAC, object-lock configuration, metadata configuration, metadata table,
inventory table and journal table. Runtime ownership/PAB/CORS/policy subsets may already have later
semantic evidence; reconcile before duplicating implementation. Notification/replication/tiering
execution shares one owner with SB-41 rather than forming duplicate work.

## Validation, supply chain, documentation and tooling

| Work item | State and source | Resume gate / useful completion | Review owner |
|---|---|---|---|
| **SB-35 — Current reactor-wide coverage and build-profile consolidation** | Validation pending; `REQ-QUAL-001/002`, test report | Clean exact-source JaCoCo baseline including cross-module Cucumber, no fixture shadows/mismatched classes, machine-readable honest coverage; consolidate duplicate coverage profiles after checking current POMs. No invented thresholds or clean-build claim from old dirty evidence. | Build/quality evidence |
| **SB-36 — Complete dependency vulnerability assessment** | **Closed 2026-12-29** (`REQ-QUAL-003/004` `@implemented-and-validated`, ADR 0136) | Aggregate OWASP Dependency-Check 12.2.2 completed across all 22 reactor projects against the 454,212-record local NVD database (`scanStatus: "complete"`, `unsuppressedFindings: 0`, `suppressedFindings: 1`, `scanErrors: 0`), verified by `DependencyCheckQualityEvidenceSpecsCucumberTest`. | Security/supply chain |
| **SB-37 — Fresh complete-reactor SBOM and clustered hardening evidence** | **Closed 2026-12-29** (`REQ-SUPPLY-001` `@implemented-and-validated`, ADR 0136) | Regenerated CycloneDX JSON/XML SBOMs, SPDX-normalized license inventory, and `evidence-manifest.json` covering all 21 composed production modules on clean source revision, verified by `ReqSupply001ApplicationSbomCucumberIT`. | Release/supply chain/operations |
| **SB-38 — Packaging, hosted CI and known baseline failures** | Validation/reconciliation pending; `REQ-PKG-004`, recorded S3 suite limitations | Current native recompilation/package gates after module changes and hosted CI evidence; separate real failures from opt-in skips. Reproduce/reconcile the recorded PhaseEp8 pair, stale S3 semantic-coverage artifact and archive-without-`.git` `REQ-CLUSTER-014` failure without weakening semantic requirements or fabricating repository identity. | Build/release/evidence |
| **SB-39 — Source/status/documentation reconciliation** | **Closed 2026-12-29** (ADR 0136): reconciled all **1,016 scenarios across 68 shared feature files**, rebound `docs/roadmaps/reactive-execution-reviewed-boundaries.json` and `reactive-execution-method-inventory.md`, regenerated `docs/arc42/generated/gherkin-requirements.adoc` and `docs/api-coverage.md` (`96 implemented-and-validated / 1 partial / 14 config-only / 0 pending-evidence`), and aligned ADR 0022, ADR 0136, arc42 §9, `docs/roadmap.md`, `docs/test-report.md`, and the User Manual. Historical 2026-10-25 baseline notes are retained in the evidence delta above. | Preserve ongoing appendix/API-matrix/reactive-inventory freshness through `S3ApiSemanticCoverageReportSpecsCucumberTest`, `ReactiveExecutionInventoryCucumberTest`, and `PhaseEp8ArchitectureContractCucumberTest` on every change. | Requirements/architecture/documentation |
| **SB-40 — Delegation and tracking setup** | Tooling decision, not a product blocker | At this planning baseline the runtime tool reports no active workflow; activate the chosen available workflow only through the supported user command when delegation is wanted. Historical delegation stalls need a reproducible route-specific check, not an assumed current failure. The inspected Tasks pilot has no ObjectStorage project/profile; register it only when persistent board tracking is requested. The roadmap requires neither action to remain usable. | User/tooling |

## Future product/distribution tracks retained explicitly

| Work item | State and source | Resume gate / useful completion | Review owner |
|---|---|---|---|
| **SB-41 — Eventing, tiering, multi-site and federation** | Future; KA-4 public roadmap | Real notification/lifecycle/cold-tier effects (shared with SB-32), then inter-cluster/NAS replication after EP-10 and suitable infrastructure; OIDC/LDAP/Kerberos federation with explicit security/compatibility workflows. | Product/S3/cluster/security |
| **SB-42 — Broader distribution and air-gap operations** | Future; KA-5 public roadmap | Air-gap bundle, operator dashboards, own CLI and Helm/operator as separately specified deliverables. Existing JVM/native/Alpine slices remain preserved; this is not permission to redo them or publish artifacts. | Release/operations/product |
| **SB-43 — Public proof and comparative publication** | Future; KA-6 after EP-6 + KA-2 | Reproducible, scoped benchmarks and published conformance results with exact source/environment, fair envelopes, failures and limitations. Internal isolated runs do not automatically authorize general claims or publication. | Evidence/release/product |
| **SB-44 — Multi-protocol gateways (WebDAV, Samba VFS & Native Apple Time Machine)** | **Closed 2026-12-30 across all 4 peer inbound protocol adapters** (WebDAV `G10` ADR 0123, Samba VFS `G11` ADR 0124, Native Pure-Java Apple Time Machine [ADR 0138](../adr/0138-native-apple-timemachine-mdns-durable-handles-and-active-adapter-closure.md)); optional 5th desktop/CLI selective sync client (`Magrathea Drive`) retained as future track | `webdav-reactive-api-adapter` (`WebDavG10AcceptanceTest`), `samba-vfs-gateway-grpc-adapter` + `libmagrathea_vfs.so` (`SambaVfsG11AcceptanceTest`), and `timemachine-reactive-api-adapter` (`TimeMachineMdnsResponderTest`, `Wave4TimeMachineAndPeerAdaptersAcceptanceTest` `REQ-WAVE4-001..008`) delegate 1:1 through the untouched `object-store-reactive-application` boundary (`ADR 0121`) with automatic server-side multipart switching, wire-level RFC 6762/6763 UDP mDNS `_adisk._tcp.local.` (`adVF=0x82`) discovery, SMB3 Durable Handle v2 (`DH2Q`/`DH2C`) Wi-Fi drop recovery, and cross-adapter `.sparsebundle` backup/restore parity. Evaluate optional `Magrathea Drive` desktop/CLI sync client separately. | Product/protocol architecture |

## Maintainer domain and naming debt

| Work item | State and source | Resume gate / useful completion | Review owner |
|---|---|---|---|
| **SB-45 — Remaining aggregate lifecycle and immutability design** | Decision/requirement first; `docs/test-report.md`, domain-quality bounded first pass | Review explicit `Bucket` deleted terminal state and broader `StoredObject`/aggregate lifecycle design one subject at a time. Refresh an internal Ability before implementation, preserve defensive-copy/restore-invariant evidence, and validate external S3 lifecycle effects where promised. Mutability through controlled methods is not automatically a defect. | Domain/S3, architecture review |
| **SB-46 — Ambiguous encryption types and package naming** | Decision/reconciliation first; test-report domain/layering gaps | Resolve duplicate/ambiguous encryption names and `objectstore` versus `objectstorage` package roots only after current reference/serialization/configuration inventory. Use previewable refactoring, keep layer guards and historical persistence compatibility, and validate the affected semantic workflows. A cosmetic rename alone is not a new product capability. | Domain/module architecture, build |

## Shared-feature coverage

All paths here are relative to `s3-reactive-api-adapter/src/test/features/`. The table maps every
feature containing a non-final, mixed or untagged declaration; it deliberately links source text
instead of duplicating scenarios. `Open/mixed` includes the ten review cases above; it is not a
count of confirmed unimplemented behaviors.

| Feature | Open/mixed | Untagged | Canonical work owner |
|---|---:|---:|---|
| `requirements/phase-5-s3-semantic-compatibility.feature` | 5 | 0 | SB-33, SB-39 (`REQ-S3-002-C`, `REQ-S3-007-A..E`) |
| `requirements/phase-ep10-three-node-s3-cluster.feature` | 3 | 0 | SB-01, SB-19 (`REQ-CLUSTER-057/006/007`) |
| `requirements/phase-ep2-metadata-durability.feature` | 3 | 0 | SB-39 (three legacy `REQ-DUR-001..003` exemptions) |
| `requirements/phase-ep7-admin-panel.feature` | 1 | 0 | SB-24 (`REQ-ADMIN-049`); explicit scope gaps also SB-25..31 |
| `requirements/single-node-backend-bucket-configuration.feature` | 64 | 84 | SB-32, SB-39 — every configuration family and its smoke/status classification |
| `requirements/single-node-backend-bucket-operations.feature` | 2 | 20 | SB-02/RX-05, SB-33, SB-39 — versioning config and legacy bucket scenarios |
| `requirements/single-node-backend-multipart-upload.feature` | 0 | 12 | SB-02/RX-03..05, SB-39 — preserve existing multipart semantics |
| `requirements/single-node-backend-object-crud.feature` | 0 | 20 | SB-39 — reconcile evidence/defaults rather than rebuild working CRUD |
| `requirements/single-node-backend-object-extended-operations.feature` | 6 | 11 | SB-33, SB-39 |
| `requirements/single-node-backend-object-metadata-tagging.feature` | 4 | 14 | SB-02/RX-02, SB-33, SB-39 |
| `requirements/single-node-backend-put-object-header-handling.feature` | 6 | 12 | SB-02/RX-04, SB-33, SB-39 |
| `requirements/single-node-backend-runtime-effects.feature` | 0 | 2 | SB-32, SB-39 — preserve later ownership/PAB enforcement evidence |
| `requirements/storage-policy-transform-round-trip.feature` | 3 | 0 | SB-03..05 (`REQ-TRANSFORM-001..003`) |
| `specs/fs-concurrency.feature` | 0 | 3 | SB-02/RX-03, SB-39 — classify the three no-ID internal scenarios |
| `specs/phase-3-reactive-pipeline.feature` | 3 | 0 | SB-11 (`REQ-PERF-027`, `REQ-FS-007/008`); broader reactivity in SB-02 |
| `specs/phase-4-observability.feature` | 6 | 0 | SB-27/29/39 (`REQ-OBS-001..006`; the focused WebTestClient/tracing-inspection example for REQ-OBS-004 passes; six definitions and their declared pipeline-unit, metrics, event, recovery, and log probes remain open) |
| `specs/phase-6-distributed-readiness.feature` | 15 | 0 | SB-15..18, SB-39 — all `REQ-DIST-001..006` subcases |
| `specs/phase-ep10-three-node-cluster-mechanisms.feature` | 4 | 0 | SB-01/15/16/17 (`REQ-CLUSTER-057/017/016/018`) |
| `specs/phase-ep6-resource-bounds.feature` | 3 | 0 | SB-09/10 (`REQ-PERF-014/039`) |
| `specs/phase-ep8-cluster-architecture-supply-chain.feature` | 1 | 0 | SB-37 (`REQ-SUPPLY-001`) |
| `specs/phase-ka5-distribution.feature` | 1 | 0 | SB-38 (`REQ-PKG-004`) |
| `specs/quality-security-evidence.feature` | 4 | 0 | SB-35/36 (`REQ-QUAL-001..004`) |
| `specs/storage-policy-transform-composition.feature` | 8 | 0 | SB-04..06 (`REQ-TRANSFORM-004..008`) |
| `specs/storage-policy-transform-performance.feature` | 2 | 0 | SB-08 (`REQ-PERF-041`) |
| `specs/system-health-maintenance-calendar.feature` | 5 | 0 | SB-02/09/12/14/27..30 — broad `REQ-HEALTH-001/003/005/006/007` |
| **Total** | **150** | **178** | 140 single non-final + 10 mixed; no inference of new test results |

## Suggested resumption sequence and decision gates

1. **Immediate continuity:** SB-01 / RX-01 after RX-00 scope agreement; preserve the complete expiry
   scenario. SB-39 can reconcile current evidence before any promotion, but cannot replace the fix.
2. **Reactive execution:** follow RX-02..12 without dropping low-impact rows. Linked standby work
   shares their mechanisms/gates; do not bill or implement the same boundary twice.
3. **Human gates:** SB-24 visual acceptance and SB-25 browser-auth design need explicit decisions.
   SB-03 remains held until the user resumes PARANOID_MODE; this backlog does not override the pause.
4. **Transform completion:** on resumption, SB-03 then the relevant SB-04/05 historical/failure
   contracts; SB-08 performance waits for semantic admission. SB-06 DEDUP is a distinct future version,
   not a hidden dependency of the first PARANOID_MODE round trip.
5. **Cluster production breadth:** SB-12/13/14 safety contracts precede broader destructive
   healing/membership/rolling/partition claims in SB-15..19. Select complete operator/S3 outcomes,
   not micro-slices that end at codecs or counters. PKI/key authority gates SB-20/22 remain explicit.
6. **Admin and operational completion:** SB-26..31 follow actual providers/authority, not fabricated UI
   data. Missing-provider responses remain truthful while integrations are pending.
7. **S3/product breadth:** SB-32..34 then SB-41/42/44 only after scope decisions; do not require
   implementing every optional API merely to close the reactive execution contract.
8. **Maintainer debt and tooling:** select SB-45/46 one subject/refactoring at a time after current
   references and lifecycle requirements are agreed. SB-40 remains a user/tooling choice, not a
   reason to block ordinary implementation or change tracking state automatically.
9. **Release evidence:** SB-35..39 closes on a clean current revision and accepted validation modes;
   SB-43 publication is last and separately authorized.

Cross-track prerequisite work may be selected earlier by agreement, but this is not permission to
run concurrent Maven reactors in one checkout. Functional/build/package execution stays on `.157`,
performance on `.161`, using exact checksummed revisions and sanitized observed results. New
requirements precede implementation; all agreed S3 runners reuse the same feature. No local backend
execution is part of this planning update.

## Preserve completed work and open uncertainty

Do not recreate the seven validated transform subsets, signed fixed-voter acquisition/recovery time,
consensus expiry authority, ten focused health providers, bounded GC/scrub, calendar readiness,
registered-task status, or fixed-HA3 `REQ-CLUSTER-050..055` workflows. Their narrower evidence remains
valuable. Revalidate changed dependencies, and add a new requirement only for the remaining scope.

Likewise, do not revive removed independent maintenance schedulers or request-triggered repair,
repeat the corrected pooled-body-limit fix as if absent, or reopen the corrected cluster start/stop
client closure based solely on an old audit. The user-held S7 receipt, `.telemetry/` and UI probes
remain untouched and are not staged as part of this roadmap.

This catalog covers all **known and source-recorded** standby items at the baseline, not an assurance
that future source/runtime review will find no new work. New discoveries receive a canonical owner
and an explicit resumption gate. Contradictory statuses need human review; completion always requires
production behavior plus semantic evidence, never the presence of a roadmap row.
