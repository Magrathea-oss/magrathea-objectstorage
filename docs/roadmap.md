# Magrathea ObjectStore — Public Roadmap

> **Status:** Reconciled on 2026-07-16 against the ARC42 implementation-status source and executable requirements. Completion claims are limited to the declared and validated scope; this roadmap is not a promise of delivery dates. **EP-10 remains the active implementation phase.** ARC42 owns architecture risks and deferred quality-review items; those items do not replace the EP sequence.

---

## Phase 1 — Foundation (Prototype Quality)

| Area | Status | Key deliverables |
|---|---|---|
| S3 API surface | ⚠️ 108/111 operations mapped; 21 carry explicit validated evidence | Generated semantic coverage distinguishes mapped routes from implemented behavior; route presence does not imply compatibility |
| Object CRUD (Put/Get/Head/Delete) | ✅ Stateful + WebTestClient-validated | Read-after-write, slash keys, metadata, ETag, CopyObject |
| Bucket lifecycle | ✅ Stateful + WebTestClient-validated | Create/Head/Delete/List, ListObjects V1/V2 |
| Multipart upload lifecycle | ✅ Stateful and restart-safe for the declared scope | Initiate, UploadPart, UploadPartCopy, ListParts, completion/abort, persisted part bodies, ordered assembly, ETags, XML errors, and full-process restart completion |
| Upload durability & restart safety | ✅ `@implemented-and-validated` | REQ-UPLOAD-001/002/004/005/006 — object bytes, manifests, and object references survive restart |
| Filesystem reliability | ✅ `@implemented-and-validated` | Atomic publication, SHA-256 checksums, recovery scanner, SHA-256 sidecar/trailer checksums |
| Storage-engine backend | ✅ Wired with declared metadata durability | Object bytes, manifests, references, bucket registry/configuration, multipart state, object tags/ACLs, and per-object configuration survive the validated restart modes |
| Admin API (read-only catalogs) | ✅ Delivered | Storage policies, devices, disk sets — YAML-backed, read-only, non-persistent validation |
| MIT License | ✅ Delivered | [`LICENSE`](../LICENSE), ADR 0019 |

---

## Phase 2 — Enterprise Production Readiness (EP-0 .. EP-11)

| Phase | Priority | Status | Description |
|---|---|---|---|
| **EP-2** Complete Metadata Durability | Blocker | `@implemented-and-validated` | Declared storage-engine metadata families survive restart; handler-local configuration state moved behind durable repositories |
| **EP-3** Reactive Streaming Completion | Blocker | `@implemented-and-validated` for its declared local storage-engine pipeline scope | Bounded single-pass upload/read, multipart assembly, conditional chunking, whole-object units, physical EC shards, schema-3 reconstruction facts, and output-only bounded EC decoding are validated. Focused `REQ-PIPELINE-017/018` pass **5 / 46** and **10 / 53**. Local deterministic fault Slice A `REQ-PIPELINE-019` separately passes **26 / 303** through production filesystem persistence; no S3, distributed, generalized-chaos, or production-readiness claim follows. |
| **EP-1** Security & Identity | Blocker | `@implemented-and-validated` for built-in scope | SigV4, deny-by-default authorization, durable audit, SSE-S3, credentials, policy and key services |
| **EP-4** Space Management & Data Hygiene | High | `@implemented-and-validated` for single-node scope | Typed GC, dedup reachability, quotas, ENOSPC behavior, and transform-aware periodic scrubbing |
| **EP-5** Operability & Delivery | High | `@implemented-and-validated` for `0.1.0` preview | Full CI gate, SemVer/OCI release workflow, persistent-volume replacement, backup/DR, schema compatibility, SLOs, probes, and graceful shutdown. JVM/native Docker build contexts now mirror all 18 reactor modules, including the EP-10 cluster modules; the JVM image build and runtime smoke pass, while full native-image recompilation was not rerun for the 2026-07-14 context-only correction. Bare and packaged single-node launches now share Storage Engine as the validated default (`REQ-PKG-005`). |
| **EP-6** Performance & Capacity Validation | High | `@implemented-and-validated` for single-node envelope | Enforced object/admission/timeout/connection limits, deterministic 45-second CI load, 15-minute soak, bounded-memory and reproducible result manifests |
| **EP-7** Complete Admin Panel | High | `@partial` overall; `REQ-ADMIN-001..037` complete | Product Shell, Object Storage extension/application, task-grouped navigation, priority dashboard, progressive disclosure, operation feedback, appearance support, truthful unavailable states, accessibility, visual regression, and packaging are validated. Credential/tenant administration and real recovery/GC/scrub/audit/metrics/traces providers remain absent; unavailable providers truthfully return 503 not-configured. |
| **EP-8** Cluster Architecture ADR & Supply Chain | Medium | `@implemented-and-validated` for architecture/evidence wiring only | ADR 0027 accepted target architecture; clean-revision CycloneDX application/image SBOMs, truthful license inventory, fail-closed OWASP monitoring evidence, hardened single-node runtime proof, and CI artifact retention validated. No publication or clustered-deployment hardening claim. |
| **EP-10** S3 Cluster (Multi-Node) | High | `@partial`; bounded fixed/parameterized lifecycles, ADR 0030 target, and split-role resilience validated | Fixed A/B/C implements bounded whole-object and EC lifecycle scopes through `REQ-CLUSTER-041`. Split-role lifecycle `041` passes **6 source scenarios / 107 expanded steps** with real Ratis, filesystem artifact stores, grpc-java UUID-bound mTLS, production coordination, and a validation-only publication barrier. It proves B-data-down A+C `W=2`, B/C-data-down pre-proposal refusal, post-copy control-quorum loss with authoritative absence, and one exact retry without production changes. Broad cluster `017`, packet-level `018`, dynamic membership, multi-stripe/wider topology and cleanup, scale/readiness, and production chaos remain partial or absent. |
| **EP-9** WebDAV API Adapter | Future | `@absent` | Optional WebDAV protocol adapter; delegates to S3 services (INV-4) |
| **EP-11** SMB Gateway (Samba VFS) | Future | `@absent` | Optional Samba VFS C module; maps file ops to S3 semantics (INV-4) |

**Enterprise readiness exit criteria:**

- [x] EP-1: SigV4 authentication, deny-by-default authorization, audit logging, and real SSE validated for built-in scope
- [x] EP-2: Declared metadata families survive restart in storage-engine mode
- [x] EP-3: Declared storage-engine GetObject and multipart paths stream with bounded memory; later static review items do not interrupt active EP-10 work or revoke the validated scope
- [x] EP-4: Typed GC, dedup reachability, quotas, ENOSPC, and scrubbing validated for single-node scope
- [x] EP-5: `0.1.0` preview CI/delivery gates, backup/restore, probes, shutdown, and persistent-volume replacement validated
- [x] EP-6: Single-node load/soak limits documented and reproducibly validated under `-Xmx256m` (non-benchmark scope)
- [ ] EP-7: Complete authoritative scope delivered and validated — `REQ-ADMIN-001..037` is complete, but credential/tenant administration and real operational report providers remain
- [x] EP-8: ADR 0027 accepted as target architecture; supply-chain evidence/CI wiring validated without publication. OWASP remains unknown/error.
- [ ] EP-10: Overall cluster capability complete — the Java 21 shared real-process gate passes `REQ-CLUSTER-001..005/019/020/030` (18 scenarios / 232 steps; `030`: 4 / 44; repair-only `019/020`: 4 / 80), focused `008..013`, `024` (7 / 168), `027` (2 / 36), `028` (10 / 60), latest fixed regressions `029` (4 / 29), `032` (4 / 22), `034` (5 / 26), `035` (5 / 29), exact parameterized rebalance `037` (10 / 90), bounded retirement `038` (21 / 184), and exact cleanup `039` (7 source scenarios → 18 / 211); prior representative read `036` remains 8 / 118 and was not rerun because read code was unchanged. `015` remains 5 / 40, `031` 4 / 24, `033` 5 / 25, and `014` 1 / 18 only in its internal source/build mode. Local prerequisites `REQ-PIPELINE-017/018` pass **5 / 46** and **10 / 53**; local deterministic Slice A `REQ-PIPELINE-019` passes **11 source scenarios → 26 scenarios / 303 steps**. Exact current status: `008..015` and `019..041` are implemented-and-validated within bounded modes; broad cluster `017` remains partial; `006/007/016/018` remain not implemented. Other geometry/stripe/object cleanup, multi-stripe, wider geometry/membership, broad discovery/garbage collection, capacity/scale, and readiness remain open. For `REQ-CLUSTER-040`, affected RefactorKit classes are clean and the repository baseline remains non-gating. The refreshed architecture contract covers 18 reactor modules, 91 direct non-test dependencies plus 2 profile declarations, 556 tracked production Java sources, one versioned proto3 contract, 12 mandatory missing/empty/malformed fail-closed probes, and 4 supported POSIX unreadable probes. Final local reconciliation ran the exact configured **21-runner** EP-10 focused selector through `041` as one Maven command; all runners passed in **11:11**, with complete output at `target/ci-ep10/req-cluster-008-015-021-041-focused-mechanisms-local.log`. No remote GitHub Actions result exists for this selector, remote CI is not claimed green, and bounded statuses remain unchanged.
- [ ] EP-9 (optional): WebDAV adapter, if built, meets binding constraints
- [ ] EP-11 (optional): SMB gateway, if built, meets binding constraints

### Active Execution Focus — EP-10 Completion

The fixed and bounded parameterized lifecycles remain complete in their declared scopes. ADR 0030's two ordered deterministic slices are now both current and passing, which completes its reviewed semantic target only in the declared internal modes:

| Order | EP-10 continuation | Current status / next gate |
|---|---|---|
| **1 — complete** | Fixed one-stripe EC 4+2 shard placement and direct transfer (`REQ-CLUSTER-015`) | `@implemented-and-validated` internally at 5 scenarios / 40 steps; no clustered S3 EC read or healing claim. |
| **2 — complete** | Early bounded ADR 0030 kernel + committed-shard fault subset (`REQ-CLUSTER-028`) | `@implemented-and-validated` internally at 10 scenarios / 60 steps; no scanner, repair, replacement, or generalized-chaos claim. |
| **3 — complete** | EC monitoring/self-healing (`REQ-CLUSTER-029`) and clustered S3 EC reads (`REQ-CLUSTER-030`) | The latest `REQ-CLUSTER-029` regression passes **4 scenarios / 29 steps** for bounded one-stripe healing. `REQ-CLUSTER-030` passes **4 scenarios / 44 steps** through WebTestClient and AWS CLI for exact one-stripe reconstruction from four authoritative current-generation survivors and fail-closed behavior below four. No multi-stripe, cleanup, dynamic-membership, parameterized-cluster, scale, or production-readiness claim follows from those read/healing requirements; rebalance has separate bounded `031` evidence. |
| **4 — complete** | Fixed-EC two-shard rebalance (`REQ-CLUSTER-031`) | **4 scenarios / 24 steps** validate six exact target acknowledgements, atomic generation change, failure safety, stale fencing, and replay. Request-scoped one-stripe swap only; broad `REQ-CLUSTER-017` remains partial. |
| **5 — complete** | Exact fenced rebalance cleanup (`REQ-CLUSTER-032`) | **4 scenarios / 22 steps** validate canonical retirement, global reachability and retention checks, permanent tombstones, exact delete/fsync, conflict blocking, crash recovery, snapshot/restart, audit history, and publication fences. Broad or legacy garbage collection remains absent. |
| **6a — complete** | Bounded parameterized local EC (`REQ-PIPELINE-018`) | 46 geometries, 7,374 survivor combinations, and representative schema-3 bounded-workspace reconstruction pass at 10 scenarios / 53 steps. |
| **6b — complete** | Parameterized cluster geometry and placement (`REQ-CLUSTER-033`) | **5 scenarios / 25 steps** classify 34 cluster-safe and 12 unsafe local geometries and prove deterministic balanced placement plus exact geometry identity. |
| **6c — complete** | Versioned parameterized Ratis publication (`REQ-CLUSTER-034`) | Latest regression **5 scenarios / 26 steps** validates exact `k+m` acknowledgements for all 34 safe geometries, versioned EC 3+4 command/reference/snapshot authority, idempotent replay, all-voter restart, and unchanged legacy EC 4+2 coexistence. |
| **6d — complete** | Geometry-aware EC 3+4 healing (`REQ-CLUSTER-035`) | Latest regression **5 scenarios / 29 steps** validates geometry-bound repair jobs, exactly `k=3` survivors, data/parity replacement, blocked outcomes, restart fencing, and legacy V1 compatibility. |
| **6e — complete** | Authoritative parameterized clustered S3 reads (`REQ-CLUSTER-036`, ADR 0043) | **8 scenarios / 118 steps** through real three-JVM WebTestClient and actual AWS CLI validate one 3,145,728-byte EC 3+4 stripe, exactly `k=3` canonical survivors, 48 × 64 KiB frames, independent evidence rejection, legal complete-reference fencing, all-voter snapshot/restart coexistence with fixed EC 4+2, and no repair or authority mutation. This is representative EC 3+4 only, not all 34 safe geometries. |
| **6f — complete** | Bounded parameterized EC 3+4 rebalance (`REQ-CLUSTER-037`, accepted ADR 0044) | Five source scenarios execute as **10 scenarios / 90 steps** in focused real Ratis/filesystem/grpc-java UUID-bound-mTLS/codec/all-voter-restart mode. Generation 21 A=`0,3,6`, B=`1,4`, C=`2,5` swaps shard 0 A→B and shard 1 B→A atomically to generation 22 A=`1,3,6`, B=`0,4`, C=`2,5` after exactly seven durable acknowledgements. Type 6/version 1 rejects unknown v2; exact replay performs no I/O/generation; fixed type-4 command/reference bytes remain unchanged; old sources remain; no retirement/tombstone/deletion/cleanup occurs. |
| **6g — complete** | Bounded parameterized EC retirement (`REQ-CLUSTER-038`, accepted ADR 0045) | Five source scenarios expand to **21 scenarios / 184 steps** against real three-voter Ratis with global current-reference inspection, codec bytes, all-voter snapshot/restart, and real filesystem inspection. Exactly two old EC 3+4 pairs retire independently after complete current-reference/replacement/geometry/epoch/global-unreachability/five-minute-retention fences. Fixture-neutral full-fact-bound V2 IDs, type-41/version-2-only `RETIRE`, durable idempotent `READY` records/fences, mixed-V1/V2 schema 5, schemas 1–4/fixed V1 byte compatibility, and byte-exact old files pass. Parameterized query/claim/authorization/token/delete/complete/block/worker cleanup remains disabled. |
| **6h — complete** | Exact parameterized EC cleanup (`REQ-CLUSTER-039`, accepted ADR 0046) | Seven source scenarios expand to **18 scenarios / 211 steps** against real three-voter Ratis and target-local filesystems. Only the two V2 jobs left by `038` progress through version-isolated queries 51–52 and commands 42–45, target-local UUID/session/≤30-second/increasing-generation claims, exact probes, canonical `<id>-delete-v2-<generation>` tokens, exact length/SHA-256 delete plus parent fsync, completion, authorized-missing crash recovery, stale-token fencing, exact replay/conflicting-ID durability, semantic schema 6, and serial non-overlapping max-16 scheduling. V1 bytes, type-41 V2 retirement, schema 5, schemas 1–4, references/replacements/current object, and Ratis payload exclusion remain exact. One pair may block while the other succeeds. Late 2026-07-16 evidence records three consecutive passing loaded Java 21 mechanism sequences for `033`–`035` and `037`–`039` at current counts, plus three total passing fixed-`032` runs (two focused and loaded sequence 1); `036` remains separate prior real-process evidence. That historical 19-runner reconciliation through `039` passed in 10:38, and the prior 20-runner reconciliation through `040` passed in 10:44. Final reconciliation passed the exact configured **21-runner** local EP-10 focused CI selector through `041` as one command in **11:11** (`target/ci-ep10/req-cluster-008-015-021-041-focused-mechanisms-local.log`). No remote GitHub Actions result exists for the 21-runner selector, remote CI is not claimed green, and bounded statuses remain unchanged. No broad GC, other geometry/stripe/object cleanup, dynamic membership, scale/readiness, or EP-10 completion claim follows. |
| **7a — complete** | ADR 0030 local schema-1 fault slice (`REQ-PIPELINE-019`) | Eleven source scenarios expand to **26 scenarios / 303 steps** through production `FileSystemStorePort` and a real filesystem. The two local actions preserve exact checksum rejection, no final publication on mismatch, single subscription, pooled-buffer ownership, deterministic replay/parallel isolation, bounded redacted evidence, dual guards, no-op default, fail-closed malformed plans, and one-worker/four-queue saturation. Existing schema-2 `REQ-CLUSTER-028` remains **10 / 60** unchanged. No S3, cluster, Ratis, acknowledgement, or production-readiness claim follows. |
| **7b — complete** | ADR 0030 replica-frame schema-1 fault slice (`REQ-CLUSTER-040`) | Nine source scenarios expand to **27 scenarios / 234 steps** with real grpc-java UUID-bound mTLS, filesystem, fixed A/B/C coordination, and Ratis observation. Exact bounded frame mutation, checksum/ack exclusion, unchanged `N=3/W=2`, retry/replay/parallel isolation, manual demand, cancellation/cleanup, queue-four/fifth saturation, sticky mandatory evidence, collision safety, redaction, and fail-closed invalid/cross-version inputs pass. Legacy random chaos remains exploratory; broad partitions, membership, topology/scale/readiness, broad GC, `017`, and EP-10 remain partial or absent. |
| **7c — complete** | Independent control-voter / replica-data lifecycle resilience (`REQ-CLUSTER-041`, accepted ADR 0047) | Six source scenarios / **107 expanded steps** pass using real fixed A/B/C Ratis, three `FileLocalArtifactStore` instances, grpc-java UUID-bound mTLS, `ClusterWriteCoordinator`, and a pre-submission publication barrier. Normal operation accepts three acknowledgements; B-data-down publishes from A+C at exact `W=2` with control membership intact; B/C-data-down refuses before proposal; post-copy B/C-voter loss leaves non-authoritative copies and no commit/reference, with same-root restart/query proving absence; one exact retry creates at most one generation with stable UUIDs, epochs, and counters. No production change was needed; harness controls are not authority. Full control module **1,557 tests** and focused `040/027/023/024`, coordination, and data regressions pass. The exact configured local 21-runner selector through `041` passed as one command in 11:11 (`target/ci-ep10/req-cluster-008-015-021-041-focused-mechanisms-local.log`); no remote GitHub Actions result exists, and remote CI is not claimed green. Broad `018`, `017`, and EP-10 remain absent/partial as declared. |

---

## Phase 3 — Killer-App Track (KA-1 .. KA-6)

| Phase | Start condition | Status | Description |
|---|---|---|---|
| **KA-1** Positioning & Licensing | Immediate | `@implemented-and-validated` for the declared documentation/governance scope |
| **KA-2** Ecosystem Conformance | After minimal EP-1 (SigV4) | `@absent` | s3-tests gate, SDK/tool matrix, full checksum matrix |
| **KA-3** Data-Lake Readiness & S3 Tables | After EP-1 + EP-3 | `@absent` | Conditional PUT, presigned URLs, Iceberg/Spark workloads; separate S3 Tables adapter + table-store BC |
| **KA-4** Eventing, Tiering, Multi-Site, Federation | After EP-1/EP-2/EP-4; multi-site after EP-10 and suitable NAS infrastructure | `@absent` | Notification delivery, lifecycle execution, cold-tier, and later inter-cluster/NAS-backed replication; OIDC + LDAP + Kerberos federation |
| **KA-5** Distribution | After EP-5 (single-binary ADR may start earlier) | `@partial`; native/Alpine and JVM container slices validated | JVM-free GraalVM native image and canonical JVM container paths exist; broader air-gap bundle, dashboards, own CLI, and Helm/operator work remain backlog |
| **KA-6** Public Proof | Last; after EP-6 + KA-2 | `@absent` | Reproducible benchmarks vs MinIO/Garage/SeaweedFS; published s3-tests pass-rate matrix |

**Killer-app exit criteria:**

- [x] KA-1: MIT LICENSE, licensing ADR, factual positioning, and public roadmap published
- [ ] KA-2: s3-tests pass-rate published with honest known-failures
- [ ] KA-3: Iceberg/Spark validated (conditional PUT + presigned URLs working)
- [ ] KA-3: S3 Tables adapter + table-store BC delivering namespaces/tables
- [ ] KA-4: Notification delivery (built-in backend) + lifecycle execution + multi-site validated
- [ ] KA-4: OIDC + LDAP + Kerberos federation validated incl. at least one legacy-path e2e
- [ ] KA-5: Single-binary distribution shipped and air-gap installable
- [ ] KA-6: Public reproducible benchmarks published

---

## How to Read This Roadmap

- **Architecture authority:** ARC42 is the central integrated architecture and mutable risk/status source. This public roadmap schedules/summarizes work and must not broaden a status beyond the linked ARC42 scope.
- **Status tags** follow the AGENTS.md convention: `@implemented-and-validated`, `@implemented-not-e2e-validated`, `@partial`, `@config-only`, `@placeholder`, `@absent`, `@not-implemented`.
- No capability is marked done until the production code implements promised behavior and semantic tests validate observable outcomes.
- Route counts, handler names, and README claims are not completion evidence — only passing requirement scenarios count.
- The authoritative evidence table lives in [`PLAN.md`](../PLAN.md) (Baseline Evidence section). This roadmap is a planning artifact, not a status report.
- EP phases must reach `@implemented-and-validated` before the corresponding enterprise readiness exit criteria are considered met.
- KA phases depend on EP prerequisites and never bypass INV-1..INV-5 or the evidence discipline.
