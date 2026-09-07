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
scenarios in `specs/phase-4-observability.feature`. The latter inherit
`@implemented-not-e2e-validated` from the feature while declaring `@implemented-and-validated` on
the scenario. These can mix unsupported-capability and validated-response meanings; they require
review, not a guessed implementation downgrade. The current appendix parser reports scenario-local
status, so inheritance must be considered explicitly during reconciliation.

The [coverage table below](#shared-feature-coverage) assigns every non-final, mixed or untagged
feature group. ADR-only/future gaps and user-held work are added explicitly. This is a planning
snapshot, not a generated requirements appendix and not an alternative status authority.

## Immediate continuity and reactivity

| Work item | State and source | Resume gate / useful completion | Review owner |
|---|---|---|---|
| **SB-01 — Complete cluster multipart expiry** | Linked RX-01; `REQ-CLUSTER-057`, ADR 0104; narrow Reactor fixes applied and existing 22-step component GREEN on `.157`, overall still partial | Add dedicated wrapper semantic coverage and typed outcomes, cycle-wide deletion budget, continuation, failure/absence distinction and bounded resumable record examination; pass extended component plus real-process shared S3 failure/recovery workflows. Preserve accepted consensus authority. See [focused evidence](../reports/expiry-three-reactor-fixes.md). | Cluster/S3/bootstrap, semantic evidence |
| **SB-02 — Complete all reactive execution boundaries** | Linked RX-00..12; 145 source anchors, including all 125 initial candidate files | Close the entire ledger, including low-impact/legacy/start/stop/fault paths and explicitly approved native residuals. No second task queue for the same ACL/SSE/gRPC/listing work. | Architecture, adapter/storage owners, evidence |

## Storage transformations and performance

| Work item | State and source | Resume gate / useful completion | Review owner |
|---|---|---|---|
| **SB-03 — PARANOID_MODE v1 round trip** | **Held by user** since 2026-08-27; `REQ-TRANSFORM-001`, ADR 0095; untracked S7 receipt is context only | Explicit resumption, then refresh the shared eighth example: COMPRESS → CRYPT → EC and exact reverse, four-MiB fixture, physical shards/descriptors, both clients on `.157`. Preserve the seven validated subsets. DEDUP and mandatory schema-4 migration are not added to this held slice by implication. | Storage transforms/S3, user scope decision |
| **SB-04 — Ordered manifest authority, schema 4 and policy history** | Requirement first; `REQ-TRANSFORM-002/004/005`, ADR 0095 | Versioned self-sufficient inverse plan, old-format compatibility, changed/removed catalog and restart behavior; reject contradictory plans without guessing. Existing schemas 2/3 are not called schema 4. | Storage domain/application/persistence |
| **SB-05 — Complete transform failure/physical/budget contracts** | Requirement first; `REQ-TRANSFORM-003/006/007`; linked RX-04/08 | Exact damaged-boundary failure, no pass-through enabled stage, chained length/checksum evidence, bounded forward/inverse windows and cancellation for the complete declared composition. Existing subset tests remain regression evidence. | Storage transforms, integrity/resource validation |
| **SB-06 — Future DEDUP-enabled PARANOID_MODE version** | Future; `REQ-TRANSFORM-008`, ADR 0095 | After v1/history contracts, publish a new immutable version with DEDUP before byte transforms, compatible artifact-reuse key, owner/scope leakage policy, bounded windows and unchanged old-object reads. Never mutate the meaning of v1. | Storage policy/dedup, security review |
| **SB-07 — Extend transformed operations beyond ordinary PUT/full GET** | Decision/requirement first; explicit exclusions in ADR 0095 | Separate shared Business Needs for ranges, CopyObject, multipart, cluster/legacy adoption and online re-encryption/recompression/migration. Decide SSE + storage-policy CRYPT interaction before permitting double encryption. | S3/storage architecture |
| **SB-08 — Full transform performance matrix** | Requirement first / validation pending; `REQ-PERF-041` remains `@not-implemented` | Semantic preflight for each physical/reversible mode, then all eight modes with compressible/high-entropy fixtures, logical/stored throughput, amplification, CPU/RSS/threads/latency on `.161`. No timings for unvalidated PARANOID_MODE or pass-through codecs. | Performance/evidence |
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
| **SB-24 — Human visual acceptance of the night palette** | **Decision: user visual review**; `REQ-ADMIN-049`, template-faithful EP-7 scope | Present the actual light/dark/responsive UI against the authoritative graphical template and obtain acceptance or concrete corrections. Technical/axe/screenshot/Docker passes are already recorded; they cannot approve the visual result for the user. | User/design, frontend |
| **SB-25 — Secured browser-to-Admin integration and S3 diagnostics** | Decision/requirement first; dated audit, EP-7 security boundary | Choose OIDC Authorization Code + PKCE or same-origin BFF/session design, then validate against real secured listeners without route interception. Define a production S3 signing provider for diagnostics; do not place bearer tokens or long-lived S3 secrets in static assets/localStorage. | Security/frontend/Admin |
| **SB-26 — Credential and tenant administration** | Requirement first; EP-7 explicitly absent scope | Define actual Admin API/UI lifecycle, authorization, durable effects, audit and failure handling. Existing backing security services and disabled UI affordances are not implementation of these products. | Admin/security/product |
| **SB-27 — Real missing operational report providers and cluster UI** | Requirement first; `REQ-ADMIN-023/024/037`, `REQ-HEALTH-006` | Recovery, GC, audit-report, metrics and traces providers with bounded sanitized current data; expose wider cluster worker/EC/read/rebalance state and render it truthfully. Preserve delivered scrub, calendar readiness and registered-task views (`050..052`); do not list scrub as still absent. | Admin/observability/frontend |
| **SB-28 — Complete health obligations, readiness and backlog policy** | Requirement first; broad `REQ-HEALTH-003/005/006` | Enumerate remaining providers/obligations, absence/degradation policy, real backlog estimators, integrity/capacity readiness policy and multi-node aggregate health; extend request-isolation evidence to failed/degraded multipart traffic. Preserve all ten validated focused providers; an implemented count-only observer does not imply correction or fleet policy. | Maintenance/Admin/operations |
| **SB-29 — Audit/telemetry retention and external delivery** | Decision/linked RX-09/11; ARC42 risks 5/6/41 | Audit segment rotation/retention/compaction/archival, finished-span exporter/batch retention and other recorder policies; durable/cross-node telemetry and deployment-specific Loki/pager delivery. Separate observation from mutation authority, require retention approval, and keep production-default diagnostic recording explicit. | Observability/security/operations |
| **SB-30 — Remaining local capacity and orphan-policy coverage** | Decision/requirement first; ARC42 risk 5, `REQ-HEALTH-003` | Namespace-only buckets without durable capacity-ledger entries, explicit automatic-correction policy, unmarked legacy directories and generalized orphan classes. Require ownership/provenance proof and unchanged live data before cleanup; read-only drift findings do not authorize repair. | Storage/maintenance/operations |
| **SB-31 — Future Admin catalog mutation scope** | Future/decision; current Admin catalog Business Needs | Decide whether policy/device/disk-set/topology mutation is wanted; if so, specify persistence, authority, runtime effects, validation and rollback first. Current read-only/non-persistent catalog scope is complete where declared and is not reopened as defective. | Product/Admin/storage policy |

## S3 semantic depth and conformance

| Work item | State and source | Resume gate / useful completion | Review owner |
|---|---|---|---|
| **SB-32 — Bucket configuration runtime enforcement** | Requirement/status review first; 64 config-only definitions in `single-node-backend-bucket-configuration.feature` | Review every family listed below against current enforcement before writing code. For genuinely open scope, deliver the configured side effects or explicitly retain unsupported/config-only status; persisted XML/JSON alone is insufficient. | S3/product/storage policy |
| **SB-33 — Object/metadata/extended-operation gaps** | Requirement/status review first; legacy single-node object/header features and semantic coverage | Destination-bucket CopyObject validation; versioning/Object Lock/retention/legal hold semantics; encryption/SSE-C headers versus actual enforcement; ACL/tagging CLI semantic evidence; archive/restore/torrent/Select behavior. Unsupported query shapes must never silently overwrite data. Use actual S3 APIs, not invented storage-engine routes. | S3/security/storage |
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
| **SB-36 — Complete dependency vulnerability assessment** | Blocked on valid feed/access/evidence; `REQ-QUAL-003/004` | Securely inject authorized NVD access in CI, complete the scan under declared CVSS/completeness policy, then triage actual findings. Historical missing-key/HTTP-429 errors remain unknown, never zero vulnerabilities. No credentials are recorded here. | Security/supply chain |
| **SB-37 — Fresh complete-reactor SBOM and clustered hardening evidence** | Validation pending; `REQ-SUPPLY-001`, ARC42 risk 16 | Clean current application/image SBOM and license review covering all composed modules; real clustered deployment hardening where declared. Preserve NOASSERTION/unknown cases and unpublished artifact status; no release/push is implied. | Release/supply chain/operations |
| **SB-38 — Packaging, hosted CI and known baseline failures** | Validation/reconciliation pending; `REQ-PKG-004`, recorded S3 suite limitations | Current native recompilation/package gates after module changes and hosted CI evidence; separate real failures from opt-in skips. Reproduce/reconcile the recorded PhaseEp8 pair, stale S3 semantic-coverage artifact and archive-without-`.git` `REQ-CLUSTER-014` failure without weakening semantic requirements or fabricating repository identity. | Build/release/evidence |
| **SB-39 — Source/status/documentation reconciliation** | Review; 10 mixed-tag and 178 untagged definitions | Resolve inherited/multi-status meanings with human review, classify missing status/requirement IDs, reconcile old in-memory-default features and old cluster multipart exclusions, complete shared-runner parity including `REQ-S3-002-C`, preserve narrower exemptions `REQ-DUR-001..003`, and align API matrix/ADR/ARC42/evidence. Canonical generated documentation uses Docker; no host-built appendix is authoritative. | Requirements/architecture/documentation |
| **SB-40 — Delegation and tracking setup** | Tooling decision, not a product blocker | At this planning baseline the runtime tool reports no active workflow; activate the chosen available workflow only through the supported user command when delegation is wanted. Historical delegation stalls need a reproducible route-specific check, not an assumed current failure. The inspected Tasks pilot has no ObjectStorage project/profile; register it only when persistent board tracking is requested. The roadmap requires neither action to remain usable. | User/tooling |

## Future product/distribution tracks retained explicitly

| Work item | State and source | Resume gate / useful completion | Review owner |
|---|---|---|---|
| **SB-41 — Eventing, tiering, multi-site and federation** | Future; KA-4 public roadmap | Real notification/lifecycle/cold-tier effects (shared with SB-32), then inter-cluster/NAS replication after EP-10 and suitable infrastructure; OIDC/LDAP/Kerberos federation with explicit security/compatibility workflows. | Product/S3/cluster/security |
| **SB-42 — Broader distribution and air-gap operations** | Future; KA-5 public roadmap | Air-gap bundle, operator dashboards, own CLI and Helm/operator as separately specified deliverables. Existing JVM/native/Alpine slices remain preserved; this is not permission to redo them or publish artifacts. | Release/operations/product |
| **SB-43 — Public proof and comparative publication** | Future; KA-6 after EP-6 + KA-2 | Reproducible, scoped benchmarks and published conformance results with exact source/environment, fair envelopes, failures and limitations. Internal isolated runs do not automatically authorize general claims or publication. | Evidence/release/product |
| **SB-44 — Optional WebDAV and SMB gateways** | Future/optional; EP-9/EP-11 | Explicit product go/no-go and Business Needs/ADRs first; WebDAV and Samba VFS delegate object semantics through the sanctioned S3 boundary. Neither becomes a parallel storage-engine object API. | Product/protocol architecture |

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
| `requirements/phase-5-s3-semantic-compatibility.feature` | 5 | 0 | SB-33, SB-39 (`REQ-S3-002-C`, `REQ-S3-007-A..D`) |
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
| `specs/phase-4-observability.feature` | 7 | 0 | SB-27/29/39 (`REQ-OBS-001..006`, including feature-tag inheritance) |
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
