# Magrathea ObjectStore — Public Roadmap

> **Planning reconciliation: 2026-09-27.** EP-10 fixed-HA3 remains the active delivery priority. This snapshot includes the uncommitted working tree based on `586d94dcc958aa159f7f5bf05904ac3a94b493f3`; it is not a release receipt. Shared Gherkin owns requirements and support status; ADRs own architecture decisions. This roadmap neither changes a requirement nor promotes a capability by itself.

## 1. Product direction and resource policy

The objective is a correct, durable, operationally useful S3-compatible store, with competitive performance on adequately provisioned hardware. A small JVM/container footprint is **not** the overriding product objective.

Keep three distinct questions separate:

| Track | Question | Resource/evidence policy |
|---|---|---|
| Fixed-HA3 acceptance and soak | Does the supported deployment preserve S3 behavior, recover, and remain stable under sustained load? | Use an explicitly recorded, adequately provisioned deployment profile. Measure CPU, RSS/native memory, heap, tasks, latency, integrity and recovery. Do not silently impose the historical small-node profile as the product sizing target. |
| Competitive performance | How does Magrathea perform against pinned MinIO for the declared workload? | Preserve `REQ-PERF-042`: same authorized host/filesystem, sequential isolated products, counterbalanced order, identical signed workload, no imposed CPU/memory/swap/PID/heap/GC/active-processor caps, and disclosed resource costs. Higher resource use and higher throughput are different observations. |
| Optional constrained-capacity regression | What behavior is supported within a deliberately small resource budget? | Keep a separately named and recorded profile if retained. Its results establish only that profile's capacity; they cannot replace the unrestricted comparison or determine general product sizing. |

The 768-MiB / 2-CPU / 512-PID / 512-MiB-heap HA profile originated in commit `26a9db35` and [ADR 0057](adr/0057-fixed-ha3-single-endpoint-consensus-multipart-and-reconstruction.md). That ADR explicitly calls the soak a finite capacity/regression gate, **not** production sizing or a competitive benchmark. The root `docker-compose.yml` contains those configurable defaults; `deploy/ha3/docker-compose.host-validation.yml` is a separate host-network fallback and does not contain them. An earlier local diagnosis claiming that the root Compose file did not exist was incorrect.

**Requirement-first realignment is now documented in [ADR 0108](adr/0108-separate-ha-capacity-and-competitive-performance-profiles.md) and the refreshed shared `REQ-CLUSTER-055` Business Need.** The contract requires a predeclared versioned HA profile, measured resource growth/headroom, complete retained-write verification and final recovery, rather than the historical fixed small-node limits. Concrete profile selection, runner adaptation and new acceptance remain pending; the runner and deployment defaults are unchanged. Do not discard integrity/recovery assertions, invent a sizing target, or relabel either failed soak as passing the revised contract. `055` stays `@partial`, and the percentages below are unchanged.

## 2. What the percentages mean

The source snapshot contains **810 scenario/scenario-outline definitions in 42 shared feature files**. Outlines count once, not once per client/example. There are 122 protocol-smoke definitions, excluded from the semantic closure metric. The snapshot is one definition larger than the previous roadmap revision because ADR 0109 added `REQ-PERF-044`.

For the remaining **688 definitions**, a definition counts as declared closed only when the union of its feature and scenario status tags is exactly `@implemented-and-validated`. Partial/config-only/placeholder/absent/not-implemented/not-e2e-validated definitions, conflicting tags, and missing status do not count as closed. The existing appendix parser supplies the feature/scenario structure; this inventory also considers inherited status tags explicitly.

| Source inventory | Declared closed / definitions | Declared closure |
|---|---:|---:|
| All non-smoke requirement/spec definitions | 471 / 688 | **68.5%** |
| External Business Needs (`requirements/`) | 160 / 311 | **51.4%** |
| Internal Abilities (`specs/`) | 311 / 377 | **82.5%** |

These are **declaration-coverage percentages, not percentage of engineering effort, a fresh test pass rate, full S3 compatibility, or production readiness**. The remaining **217** non-smoke definitions break down as 68 `@config-only`, 62 without any status tag, 24 `@partial`, 24 `@not-implemented`, 23 `@implemented-not-e2e-validated`, 9 `@placeholder`, 3 `@absent`, and 4 with conflicting status tags (all four in `requirements/phase-5-s3-semantic-compatibility.feature`, where validated and not-implemented examples share one scenario). Unknown is not synonymous with unimplemented. Future work without executable scenarios is not in this denominator. Known current failures remain blockers even where a historical scenario tag still says validated.

**Counting correction.** The previous revision of this roadmap reported 465 / 687 (67.7%), 160 / 311 and 305 / 376. The closed counts were produced by a parser that did not read the generated appendix's `Declared/validated status` row, so they were low by five definitions in `specs/` and one in the whole-product row. The figures above are recomputed from the current generated appendix with the exact rule stated in this section, and supersede those numbers. The `requirements/` row is unchanged.

### Declared closure by bounded source scope

Paths below are relative to `s3-reactive-api-adapter/src/test/features/`. These rows are not a weighted whole-product score and do not erase broader phase backlog.

| Area | Closed / definitions | Declaration closure | Exact source scope and remaining limitation |
|---|---:|---:|---|
| Foundation upload/filesystem behavior | 12 / 12 | 100.0% | `requirements/phase-1-upload-storage-engine.feature` + `specs/phase-2-filesystem-reliability.feature`; declared restart/integrity scope, not controlled power-loss proof. |
| EP-1 built-in security | 33 / 33 | 100.0% | `requirements/phase-ep1-security-identity.feature` + `specs/ep1-security-services.feature` + `specs/sigv4-verifier.feature`; external KMS, broader key/trust lifecycle and bounded SSE streaming remain separate. |
| EP-2 metadata durability | 18 / 21 | 85.7% | `requirements/phase-ep2-metadata-durability.feature`; three definitions retain `@implemented-not-e2e-validated`. |
| EP-3 pipeline and transform semantics | 60 / 74 | 81.1% | `specs/phase-3-reactive-pipeline.feature`, `requirements/storage-policy-transform-round-trip.feature`, `specs/storage-policy-transform-composition.feature`; preserve validated subsets, do not count partial outlines as complete. |
| EP-4 core capacity/space management | 12 / 12 | 100.0% | `requirements/phase-ep4-capacity-protection.feature` + `specs/phase-ep4-space-management.feature`; single-node scope, not complete distributed accounting. |
| Calendar-owned system health | 22 / 27 | 81.5% | `specs/system-health-maintenance-calendar.feature`; broader providers, distributed authority and performance/non-inferiority remain open. |
| EP-5 operability/delivery/migration | 26 / 26 | 100.0% | `requirements/phase-ep5-operability.feature`, `specs/phase-ep5-delivery.feature`, `specs/phase-ep5-storage-migration.feature`; historical declared scopes, **not a current green build or release clearance**. |
| EP-6 performance/capacity including transform matrix | 23 / 29 | 79.3% | `requirements/phase-ep6-performance-capacity.feature`, `specs/phase-ep6-resource-bounds.feature`, `specs/storage-policy-transform-performance.feature`; the unrestricted `REQ-PERF-042` PUT evidence is preserved; `REQ-PERF-022` is a non-comparative constrained characterization whose runner is adapted but unexecuted (`@implemented-not-e2e-validated`), and `REQ-PERF-044` is `@implemented-and-validated` with its runtime-policy and interference-veto contract executed on the designated host inside the same ABBA run (ADR 0109). |
| EP-7 Admin/UI | 56 / 57 | 98.2% | `requirements/phase-ep7-admin-panel.feature` + `specs/phase-ep7-product-shell.feature`; **two current packaged-boundary failures override any readiness inference**. Missing providers, credential/tenant administration, secured browser integration and human visual approval remain separate. |
| EP-8 architecture/supply-chain wiring | 14 / 15 | 93.3% | `specs/phase-ep8-cluster-architecture-supply-chain.feature`; this is not a complete current vulnerability assessment or clustered-hardening receipt. |
| KA-5 bounded distribution scope | 4 / 5 | 80.0% | `specs/phase-ka5-distribution.feature`; experimental native work is not a supported preview release artifact. |
| RX review/runtime contracts | 0 / 14 | 0.0% | `specs/reactive-execution-inventory.feature` + `specs/reactive-runtime-resources.feature`; all are partial, **not zero implementation or zero useful review work**. |
| Current quality/security evidence gates | 0 / 4 | 0.0% | `specs/quality-security-evidence.feature`; all are partial; current full-baseline/coverage/vulnerability evidence is not closed. |
| S3 semantic compatibility (phase 5) | 28 / 33 | 84.8% | `requirements/phase-5-s3-semantic-compatibility.feature`; four definitions carry conflicting validated/not-implemented tags and are counted as open. |
| Single-node backend protocol surface | 0 / 135 | 0.0% | the eight `requirements/single-node-backend-*.feature` files; 122 of their 257 definitions are `@protocol-smoke` and excluded, the remaining 135 carry no validated status tag. |
| EP-10 fixed topology and cluster mechanisms | 156 / 180 | 86.7% | `requirements/phase-ep10-three-node-s3-cluster.feature`, `requirements/phase-ep10-s3-production-ha.feature`, `requirements/phase-ep10-admin-expiry-policy.feature`, `specs/phase-ep10-three-node-cluster-mechanisms.feature`, `specs/phase-6-distributed-readiness.feature`; dominated by internal mechanism specs and **not** a milestone score — section 3 uses the six named outcomes instead. |
| Other internal specs | 7 / 11 | 63.6% | `specs/fs-concurrency.feature`, `specs/s3-api-semantic-coverage-report.feature`, `specs/phase-4-observability.feature`. |

Do not derive a general EP-10 completion percentage from its numerous internal mechanism scenarios. The active client/operator outcomes are counted separately below.

## 3. Active fixed-HA3 milestone: 4 of 6 outcomes closed — 66.7%

The denominator is explicitly `REQ-CLUSTER-050/051/052/055/056/057`. Each requirement counts once; mechanism tests and multiple client examples do not increase its weight. This is the **current fixed-topology milestone**, not all future multi-node capabilities.

| Outcome | State | Evidence / remaining acceptance |
|---|---|---|
| `050` — signed S3 lifecycle continuity through one TLS endpoint during node loss/restart | Closed | Complete packaged WebTestClient and real AWS CLI workflows pass. |
| `051` — cross-ingress multipart continuation and completion | Closed | Both packaged clients pass after the consensus idle-age/young-upload safety correction. |
| `052` — empty-node fixed-identity reconstruction and N=3 replica restoration | Closed | Both packaged clients pass after correcting leader-scoped discovery observation and waiting for repair backlog completion. |
| `056` — consensus expiry-policy Admin commit/report | Closed | Packaged Admin workflow and the no-cluster 503 contract pass. This is **not** an AWS CLI validation claim for the Admin surface. |
| `055` — sustained mixed-load HA and resource stability | Open | Two local runs completed the 900-second load window but the overall scenarios failed container inspection. ADR 0108 and the shared requirement now define the revised profile contract; concrete profile selection, runner adaptation and complete acceptance remain pending. Sampled readback is not exhaustive retained-write verification. |
| `057` — physical multipart expiry convergence after recovery | Open | Young-upload eligibility and consensus policy mechanisms are prerequisites, not full physical reclamation. Charged deletion budgets, bounded enumeration/continuation, failure-versus-absence accounting, node/leader recovery and physical replica evidence remain required in both clients. |

Fresh local acceptance receipts inspected for this reconciliation:

- `/tmp/ha3-acceptance6.log`: WebTestClient suite, nine discovered / five skipped / four executed, zero failures or errors in that suite.
- `/tmp/ha3-awscli3.log`: AWS CLI suite, seven discovered / four skipped / three executed, zero failures or errors in that suite.
- `/tmp/ha3-soak1.log` and `/tmp/ha3-soak2.log`: the soak remains failed; elapsed load alone is not completion evidence.
- The same Maven invocations end in `BUILD FAILURE` because of the two `PhaseEp7PackagedBoundaryCucumberIT` failures: Admin-only and listenerless startup require a missing `S3MultipartPartStore` through maintenance wiring.

These local working-tree receipts must be preserved and bound to exact source/image identities before a release claim. No new commit, publication or deployment is implied by this roadmap.

## 4. Corrected execution order

### A. Close the fixed-HA3 milestone without shrinking the product to a small-container target

1. **Implement the predeclared HA profile contract.** Requirement/ADR realignment is complete under ADR 0108; runtime work is not. Select and record a profile appropriate to the intended HA workload, adapt the runner with preflight before destructive setup, and observe resource growth/headroom plus full retained-write verification. Keep competitive and optional constrained-capacity experiments separate. One scope decision is still open: the revised Then names JVM heap and native memory, which the packaged deployment does not observe today — `/admin/reports/metrics` and `/admin/reports/traces` are validated `not-configured` providers (`REQ-ADMIN-024/037`), and the production JVM options are only `-Xms/-Xmx/ExitOnOutOfMemoryError`. Either scope the requirement to cgroup-observable measurements with the heap/native gap tracked under `SB-27`, or add a JVM resource observation surface as its own decision; an honest preflight would otherwise reject every run.
2. **Restore a trustworthy packaged baseline.** Fix the independently scoped Admin-only/listenerless maintenance wiring regression; rerun its semantic boundary scenarios. Preserve currently passing S3/HA behavior. A targeted pass does not replace the eventual full-reactor gate.
3. **Complete the refreshed HA soak.** Real isolated nodes, distinct roots, networking/mTLS, eight signed workers, the complete 900-second workflow, B restart, integrity, classified failures, actual container state and final authoritative convergence. Validate the declared write-verification coverage rather than silently accepting a smaller sample.
4. **Complete physical expiry (`057`).** Reuse ADR 0107 policy authority and eligibility safety. Deliver bounded control-plane enumeration, shared actual-deletion accounting, durable continuation and honest failure/absence outcomes, then prove physical reclamation after leader/target recovery through shared WebTestClient/AWS CLI requirements.
5. **Revalidate the candidate as one coherent fixed-HA3 package.** Repeat the agreed client modes and changed-profile acceptance, preserve evidence, and pass the relevant current build gates. Do not infer rolling upgrades or dynamic membership from this result.

Completing `055` makes this milestone 5/6 (83.3%); completing `057` as well makes it 6/6 (100%). Those are outcome counts, not estimates of remaining effort: `057` is materially larger than a harness correction.

### B. Preserve and extend competitive performance evidence

The [unrestricted `REQ-PERF-042` contract](../s3-reactive-api-adapter/src/test/features/specs/phase-ep6-resource-bounds.feature) is already declared validated. [ADR 0098](adr/0098-calendar-owned-request-isolated-system-health-maintenance.md) records accepted revision `e26af4f9`: Magrathea leads all six matched repetitions at each concurrency, with geometric signed one-MiB PUT throughput ratios of **2.683x / 2.834x / 2.035x / 1.502x** at concurrency 1/4/8/16. Resource use is higher and p99 is mixed. This is historical, workload/revision-specific evidence, not an unmeasured current-tree or universal performance claim.

Runner adaptation for ADR 0109 is complete as code and has been executed on the designated test host `192.168.5.161`, with the host otherwise left exactly as found (nothing stopped, `llama-router` and the four unrelated containers still running). All 12 `REQ-PERF-022` and all 9 `REQ-PERF-044` steps are bound, and packet `schemaVersion` is 4 for the matched runner and 2 for the ABBA runner. The matched runner no longer computes or publishes cross-product ratios (`PhaseComparison`, the ratio summary column and the comparison block are removed; evidence gains `runtimePolicy`, `declaredAs` and `crossProductRatioPublishable=false`), a probe resolves each product's effective runtime policy from live processes and the pinned image environment, the cgroup phase observer records epoch-millisecond windows for every measured phase, and the host-interference sampler must name every CPU-active foreign process as `name=pid=cpuPercent`. A phase is invalidated when one named foreign process reaches at least half of one CPU core in a sample overlapping either product window, or when the named foreign total averages at least one whole core across the phase; wins, the geometric mean and the exact sign probability are computed only over surviving observations, and a vetoed observation can never satisfy the predeclared criterion. Those two limits are declared in the requirement text before observation, because a zero-CPU rule is unsatisfiable on any host that also serves a person and would void every phase for disturbances far below measurement resolution.

Three executions on that host produced three different lessons. The first voided all 24 observations because the sampler named the measurement itself: its `docker ps` query used the `{{.Id}}` template, which Docker 29 rejects (the field is `.ID`), so no container was ever recognised and the MinIO process under test, at 68 to 286 percent of a core, was recorded as foreign interference. The second voided 17 of 24 for the related reason that the veto threshold was any CPU activity at all. The third, after both harness defects were fixed, recorded 24 interference-valid observations with background contamination between 0.2 and 0.6 percent of a core (Prometheus, Grafana, `herdr`, `system76-scheduler`, `accounts-daemon` and two unrelated JVMs), which is below the declared materiality limit and therefore admissible. Its geometric ratios are **3.378x / 3.342x / 2.076x / 1.721x** at concurrency 1/4/8/16, every one of them with 6 wins from 6 valid observations and an exact one-sided sign probability of 0.015625, which is the predeclared bound itself. That is workload-scoped evidence for one host, one revision and one 1 MiB PUT-only workload, not a general performance claim. The `REQ-PERF-022` constrained characterization has still not been re-executed since the rewrite and the matched profile is invasive, so it stays `@implemented-not-e2e-validated`; the `REQ-PERF-044` gate was executed with the result described above. Neither execution lifts the other, and re-execution of either requires a designated test host, never the development machine.

[ADR 0109](adr/0109-product-ratios-require-unrestricted-runtime.md) designates that unrestricted gate as the **comparison of record** and corrects the earlier equal-ceiling methodology. A declared 768 MiB budget is not neutral hardware: a JVM derives its maximum heap from the cgroup limit at roughly 25% of container memory and selects the serial collector at low available processors, while the Go runtime reaches its ceiling through `GOGC`/`GOMEMLIMIT` behaviour with no collector change, and `-XX:ActiveProcessorCount=4` has no MinIO counterpart even though the matched runner sets it. The same product leads 1/8 PUT phases under that ceiling and 6/6 unrestricted, so the ceiling was selecting the winner. Consequently `REQ-PERF-022` is rescoped as a non-comparative constrained characterization reporting per-product observations only and is downgraded to `@partial`; new `REQ-PERF-044` (`@implemented-not-e2e-validated`) requires recording each product's effective runtime policy and vetoing any phase contaminated by a foreign CPU-active process. A budget such as 2 GiB is still a budget — the JVM's default heap inside a 2 GiB cgroup is about 512 MiB — so deployment budgets stay profiles under ADR 0108 and cannot establish natural footprint. The magnitude supported by accepted evidence is a geometric mean of **2.930x** with a per-phase maximum of **5.480x** *inside the constrained 4-CPU/768 MiB envelope*; the unrestricted comparison of record measured on the same host afterwards produced a cross-phase geometric mean of **2.52x** (3.378x/3.342x/2.076x/1.721x by concurrency), so neither figure may be quoted as the other's confirmation and larger figures are not recorded and must not be used.

Next performance work must:

- retain the accepted result and protocol rather than replace it with the historical constrained-capacity comparison;
- refresh exact-candidate evidence after relevant production changes, including the separate candidate-versus-baseline non-inferiority obligation (`REQ-HEALTH-007`);
- keep workload, cache state, security, durability/representation semantics, filesystem, client and interference observations explicit for both products;
- extend separately to sustained/saturated load, GET/range/HEAD/DELETE/multipart, cold data and cluster behavior when specified; and
- measure latency, CPU/RSS/native memory and recovery alongside throughput without converting a resource-cost observation into a claim that the slower product was faster.

No forced heap/GC/container downsizing is a prerequisite for repeating the unrestricted comparison. Production capacity planning and leak/backpressure safety still require independent evidence. No general benchmark publication is authorized here.

### C. Close the actual production-readiness gates

Preserve already validated security, metadata, single-node GC, pipeline and delivery subsets. Address remaining work as outcome-sized requirements, not a rewrite of those capabilities:

- current complete-reactor baseline, coverage, packaging, fresh SBOM and complete vulnerability evidence;
- PKI/trust/key lifecycle, explicit deployment exposure policy, secured browser-to-Admin integration and missing operational providers;
- broader request-isolated maintenance obligations, backlog/retention policy and distributed authority where the chosen deployment requires them;
- S3 semantic enforcement and external SDK/tool conformance, distinguishing persisted configuration from real runtime effects; and
- supported recovery, backup/restore and version-activation procedures for the declared release topology.

The [release policy](release-policy.md) currently supports a **single-node `v0.1.0` preview**, not an HA release. Any HA release designation requires an explicit policy/scope update and its actual release gates. The current overall build is not green; there is no defensible single percentage for production readiness.

### D. Keep broader and held tracks explicit, but outside the fixed-HA3 denominator

| Track | Planning state / dependency |
|---|---|
| Complete reactive execution (`RX-00..12`) | Preserve the existing review ledger and completed narrow fixes. Finish outcome-specific caller/terminal/runtime contracts; hundreds of reviewed methods do not equal completed client outcomes. Link expiry work to its RX owner rather than duplicate it. |
| Transform composition, schema 4/history, DEDUP, transform performance | Preserve validated subsets. `PARANOID_MODE` remains explicitly held pending user resumption. No timing of pass-through or semantically unvalidated transforms. |
| Dynamic membership, broader EC/topology/rebalance, partitions, history compaction | Separate requirements and ADR decisions after the fixed-topology scope; fixed-UUID reconstruction is not dynamic membership. |
| Rolling/mixed-version maintenance and multi-node DR | Separate future scope. ADR 0107 activation remains coordinated stop plus homogeneous restart; no silent rolling-upgrade claim. |
| KA-1 positioning/licensing | Preserve delivered MIT/governance scope and factual claims. |
| KA-2 conformance; KA-3 data-lake/S3 Tables | Broader external conformance remains open; data-lake/Table behavior needs its own scoped requirements. |
| KA-4 eventing/tiering/multi-site/federation | Future product tracks; stored configuration is not runtime enforcement. |
| KA-5 broader distribution | Preserve JVM/native slices; air-gap tooling, own CLI and Helm/operator remain separate. |
| KA-6 public proof | Internal accepted measurements exist, but reproducible public comparative/conformance publication is a separate deliverable. |
| EP-9 WebDAV / EP-11 SMB | Optional product decisions, not hidden blockers for S3 fixed-HA3. Neither may expose a parallel storage-engine object API. |

## 5. Authority and continuity

- [Shared Gherkin](../s3-reactive-api-adapter/src/test/features/) is the executable scope/status authority. This reconciliation changes no tags and does not rewrite failed tests into successful evidence.
- [ADRs](adr/) record architecture; [ARC42 risks](arc42/src/11_technical_risks.adoc) retain the wider operational/architecture obligations.
- [Consolidated standby backlog](roadmaps/standby-backlog.md) retains the full SB-01..46 scope, dependencies and user holds. Its older counts and wiring/expiry observations are dated context, not a replacement for the current snapshot above.
- [Reactive-execution roadmap](roadmaps/reactive-execution.md) and its linked inventories retain detailed RX ownership. Recent idle-age/policy fixes do not close physical-expiry/runtime obligations.
- [Performance runbook](runbooks/performance-capacity.md), [test report](test-report.md) and dated reports retain historical evidence; do not rewrite history to match a later result.
- `PLAN.md` remains a legacy artifact and is not used or updated. No task-board registration, implementation, live-cluster lifecycle action, commit or publication is authorized merely by recording this roadmap.
