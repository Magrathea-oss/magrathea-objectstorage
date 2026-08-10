# Magrathea ObjectStore — Public Roadmap

> **Status:** Reconciled on 2026-07-19 against the ARC42 implementation-status source and executable requirements. Completion claims are limited to the declared and validated scope; this roadmap is not a promise of delivery dates. **EP-10 remains the active implementation phase.** ARC42 owns architecture risks and deferred quality-review items; those items do not replace the EP sequence.

---

## Phase 1 — Foundation (Prototype Quality)

| Area | Status | Key deliverables |
|---|---|---|
| S3 API surface | ⚠️ 108/111 operations mapped; 24 carry explicit validated evidence | Generated semantic coverage distinguishes mapped routes from implemented behavior; route presence does not imply compatibility |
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
| **EP-1** Security & Identity | Blocker | `@implemented-and-validated` for built-in authenticated-envelope scope | SigV4, route-owned deny-by-default authorization, durable audit, randomized resource-bound AES-256-GCM SSE-S3/credential envelopes, and additive durable local-key rotation with JWT-scoped Admin status/mutation. Key retirement, backup/restore rehearsal, explicit legacy-object migration, multi-node authority, external KMS/HSM integration, and bounded SSE body streaming remain pending. |
| **EP-4** Space Management & Data Hygiene | High | `@implemented-and-validated` for single-node scope | Typed GC, dedup reachability, quotas, ENOSPC behavior, and transform-aware periodic scrubbing |
| **EP-5** Operability & Delivery | High | `@implemented-and-validated` for `0.1.0` preview | Full CI gate, SemVer/OCI release workflow, persistent-volume replacement, backup/DR, schema compatibility, SLOs, probes, and graceful shutdown. JVM/native Docker build contexts now mirror all 18 reactor modules, including the EP-10 cluster modules; the JVM image build and runtime smoke pass, while full native-image recompilation was not rerun for the 2026-07-14 context-only correction. Bare and packaged single-node launches now share Storage Engine as the validated default (`REQ-PKG-005`). |
| **EP-6** Performance & Capacity Validation | High | `@implemented-and-validated` for single-node envelope | Enforced object/admission/timeout/connection limits, deterministic 45-second CI load, 15-minute soak, bounded-memory and reproducible result manifests |
| **EP-7** Complete Admin Panel | High | `@partial` overall; `REQ-ADMIN-001..037` complete | Product Shell, Object Storage extension/application, task-grouped navigation, priority dashboard, progressive disclosure, operation feedback, appearance support, truthful unavailable states, accessibility, visual regression, and packaging are validated. Credential/tenant administration and real recovery/GC/scrub/audit/metrics/traces providers remain absent; unavailable providers truthfully return 503 not-configured. |
| **EP-8** Cluster Architecture ADR & Supply Chain | Medium | `@implemented-and-validated` for architecture/evidence wiring only | ADR 0027 accepted target architecture; clean-revision CycloneDX application/image SBOMs, truthful license inventory, fail-closed OWASP monitoring evidence, hardened single-node runtime proof, and CI artifact retention validated. No publication or clustered-deployment hardening claim. |
| **EP-10** S3 Cluster (Multi-Node) | High | `@partial` overall; fixed HA3 `REQ-CLUSTER-050..055` validated | One packaged TLS endpoint now validates signed core lifecycle continuity, cross-ingress multipart continuity, fixed-identity empty-volume reconstruction, and one bounded 15-minute signed mixed-load/B-restart envelope on the production Docker bridge. `REQ-CLUSTER-053/054` validate multipart consensus and UUID-bound health. Dynamic membership, saturation/longer soak/broad scale, trust rotation, and generalized recovery remain separate future requirements. |
| **EP-9** WebDAV API Adapter | Future | `@absent` | Optional WebDAV protocol adapter; delegates to S3 services (INV-4) |
| **EP-11** SMB Gateway (Samba VFS) | Future | `@absent` | Optional Samba VFS C module; maps file ops to S3 semantics (INV-4) |

**Enterprise readiness exit criteria:**

- [x] EP-1: SigV4 authentication, deny-by-default authorization, audit logging, authenticated randomized SSE, and additive local-key rotation validated for the built-in scope; retirement, key-ring backup rehearsal, multi-node authority, external KMS, migration, and bounded SSE streaming remain production-hardening gates
- [x] EP-2: Declared metadata families survive restart in storage-engine mode
- [x] EP-3: Declared storage-engine GetObject and multipart paths stream with bounded memory; later static review items do not interrupt active EP-10 work or revoke the validated scope
- [x] EP-4: Typed GC, dedup reachability, quotas, ENOSPC, and scrubbing validated for single-node scope
- [x] EP-5: `0.1.0` preview CI/delivery gates, backup/restore, probes, shutdown, and persistent-volume replacement validated
- [x] EP-6: Single-node load/soak limits validated under `-Xmx256m`; ADR 0063–0066 remove request-time security I/O, duplicate measurement, namespace scans, duplicate GET planning, and normal exact-PUT replay aggregation. ADR 0067 found that a scenario-only copy-on-write read observer contaminated every earlier no-EC GET, aggregate, memory, and cross-run interpretation. The first isolated signed `PLAIN` / no-EC baseline passed 277,872 operations. ADR 0068 removes the local GET response conversion copy, and ADR 0069 removes the intermediate filesystem array through response-native asynchronous reads on four finite lifecycle-owned workers. Its clean packet passed 226,097 operations with zero failures, 108,789,760-byte peak heap, and 683,196,416-byte sampled RSS without a cgroup limit. The +2.0% aggregate movement and mixed GET phases support no throughput claim. ADR 0070 / `REQ-FS-007` now closes Java-level file/atomic-move/parent-directory publication ordering and commit-uncertain reference reconciliation; controlled power-loss validation remains pending. The first post-change clean packet passes 275,360 operations with zero request/integrity failures; all eight PUT observations move -28.6% to -58.2% while GET remains variable, so no single-run causal magnitude or aggregate throughput claim is made. ADR 0071 / `REQ-PERF-020` removes reserve/resize/release ledger I/O; its clean post-change packet passes 267,741 operations with zero request/integrity failures and all PUT observations move +19.6% to +44.5% with lower p99 versus ADR 0070, without establishing causal magnitude. ADR 0072 / `REQ-PERF-021` now derives committed used bytes from durable latest references on every startup and removes the final successful capacity-commit publication while keeping quota/rejection state strict; its clean packet passes 241,046 operations / 235.396 GiB with zero request/integrity failures; PUT moves -8.6% to +10.3% versus ADR 0071, so no consistent single-run magnitude is attributed. ADR 0073 / `REQ-GC-006` now removes globally serialized marker/deletion work from acknowledgement through four finite workers sharing one bounded queue with read/publication fencing and restart orphan reconciliation; its clean real-process packet passes 260,478 operations / 254.373 GiB with zero request/integrity failures and exact physical convergence in 22.166 seconds; all PUT observations move +9.7% to +313.5% versus ADR 0072, without establishing causal magnitude. ADR 0074 / `REQ-PERF-022` validates the pinned same-host/equal-cgroup/same-client MinIO profile at clean `f84ffdc`: zero failures, PUT ratios 1.553–2.999, and GET ratios 0.905–1.807; the result is bounded to one cache-hot pair and exposes concurrency-4–16 PUT p99 as the next hot-path target. ADR 0075 / `REQ-GC-007` removes the redundant routine marker transaction while retaining ordered payload/manifest deletion force and restart recovery; its clean matched rerun remained inconsistent (PUT ratios 1.817–3.978), so no causal gain is assigned. A 185-second profile then found 1,228 slow force events and 40.4 seconds cgroup throttling; ADR 0076 / `REQ-FS-008` adds ordered generation batching without force elision; clean `6669cb6` passes with PUT ratios 1.547–3.480 and improves both concurrency-8 throughput/p99 observations, but other movement remains mixed. ADR 0077 / `REQ-PERF-023` removes the unused unbounded per-version object JSON projection while keeping manifests/latest references authoritative; clean `1cb00f0` passes WebTestClient/AWS CLI restart and matched gates with zero duplicate files, current PUT ratios 1.817–2.809, and concurrency-4–16 throughput/p99 improved 12.9–57.9% / 22.0–91.5% versus the initial matched baseline. The remaining controlled gap is still roughly 1.8–2.8× per PUT phase. ADR 0078 / `REQ-PERF-024` removes absent trace-sink work and reuses bounded meters; ADR 0079 / `REQ-PERF-025` removes a duplicate admission-time reference read through the restart-rebuilt committed-size index. Semantic/capacity/restart gates and two clean same-revision matched runs pass; Magrathea totals differ by 10.0% and PUT ratios span 1.321–3.490, so no isolated magnitude is assigned. ADR 0086 now supersedes the local payload/checksum force boundary: one Spring-owned asynchronous channel completes the write without application subscription/scheduler, persisted bytes remain SHA-256 verified, atomic rename retains runtime visibility, and `REQ-FS-007/008` return to `not-implemented` because no controlled power-loss evidence exists. `REQ-PERF-032` passes focused, broad signed, normal-restart, pooled-lifecycle, and clean matched validation, although its 2.151–5.340 PUT ratios establish no improvement. ADR 0087 / `REQ-PERF-033` reuses one 64-KiB asynchronous verification buffer after profiling exposed per-block allocation; semantic, restart, clean matched, and profiling-only gates pass, with sampled `HeapByteBuffer.<init>` weight down 93.69% and no causal throughput claim. ADR 0088 / `REQ-PERF-034` writes checksum-bearing immutable manifests through one caller-owned asynchronous channel before atomic visibility without request-time manifest file/directory force; semantic, restart, clean matched, and profiling-only gates pass, but mixed throughput and rising total force/allocation under other-force/run variation support no causal improvement claim. ADR 0089 / `REQ-PERF-035` now reconstructs exact latest-reference state at startup, serializes same-key mutation with bounded cancellation-aware reactive leases, completes deterministic reference bytes asynchronously, and confines unavoidable namespace calls to four finite workers/256 queued tasks without reference force or global bounded-elastic scheduling; focused 14/14, repository 39/39, static 22 applicable, WebTestClient 9+7, and AWS CLI 9+4 pass. A dedicated-host MinIO-first packet passes 2 applicable scenarios with zero failures, exact convergence, PUT ratios 1.182–4.046, and GET ratios 0.714–1.909; the prior packet ran on a different host, so no cross-revision or causal throughput magnitude follows. ADR 0090 / `REQ-PERF-036` removes the exact-payload verifier's second payload-byte copy through scoped readable component views while preserving storage demand, buffer identity/ownership, and terminal mismatch semantics; focused 4/4, static 23 applicable, EP-1 services 19 applicable, WebTestClient 15/15, AWS CLI 15/15, clean matched, and profiling-only targeted-signature gates pass without a causal throughput or allocation-free claim. ADR 0091 revises `REQ-PERF-035` to remove the dedicated latest-reference executor from successful replacement and adds `REQ-PERF-037` so successful process-local capacity transitions remain in the subscribing chain; reference 14/14, capacity 6/6, repository 47/47, static 24 applicable, WebTestClient/AWS CLI upload-filesystem 9+7/9+4, and capacity 3+3 pass. Its attempted matched run is rejected because an unrelated CPU-active `llama-server` contaminated the authorized host, so no comparative or causal performance magnitude is claimed. ADR 0092 / revised `REQ-SEC-022` / `REQ-PERF-038` removes the remaining application Scheduler awaited by signed security while retaining a finite reactive audit FIFO, exact asynchronous hash-chain order, visible saturation, and failure propagation; focused 4/4, EP-1 Ability 19 applicable, WebTestClient 15/15, and AWS CLI 15/15 pass. A user-directed MinIO-first run at exact revision `8cb3a16c` passes its two applicable scenarios but remains rejected as quantitative evidence because that unrelated process occupied 171–178% CPU throughout.
- [ ] EP-7: Complete authoritative scope delivered and validated — `REQ-ADMIN-001..037` is complete, but credential/tenant administration and real operational report providers remain
- [x] EP-8: ADR 0027 accepted as target architecture; supply-chain evidence/CI wiring validated without publication. OWASP remains unknown/error.
- [ ] EP-10: Overall cluster capability complete — fixed-HA3 `REQ-CLUSTER-050..055` is validated, while dynamic membership, broad topology/EC/scale, saturation/longer soak, trust rotation, and generalized recovery remain explicitly outside the completed scope.
- [ ] EP-9 (optional): WebDAV adapter, if built, meets binding constraints
- [ ] EP-11 (optional): SMB gateway, if built, meets binding constraints

### Active Execution Focus — EP-10 Completion

Four outcome-sized fixed-HA3 Business Needs are implemented and validated:

- `REQ-CLUSTER-050` — signed core lifecycle continuity through one TLS endpoint;
- `REQ-CLUSTER-051` — cross-ingress consensus multipart continuity;
- `REQ-CLUSTER-052` — fixed-identity empty-volume reconstruction and N=3 repair; and
- `REQ-CLUSTER-055` — bounded signed 15-minute mixed load with explicit resource limits and one B restart.

The authoritative workflow and status are the shared Gherkin requirements, with architecture decisions in ADR 0057 and observed evidence in `docs/test-report.md`. This roadmap intentionally does not duplicate their scenario text, mechanism inventory, or execution logs. Any next cluster outcome must begin as a new or refreshed shared Business Need; dynamic membership and broader topology are not implied by fixed A/B/C reconstruction.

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
- Authoritative requirements live in shared Gherkin, architecture decisions in ADRs, and observed results in `docs/test-report.md`. This roadmap is a planning artifact, not a status report.
- EP phases must reach `@implemented-and-validated` before the corresponding enterprise readiness exit criteria are considered met.
- KA phases depend on EP prerequisites and never bypass INV-1..INV-5 or the evidence discipline.
