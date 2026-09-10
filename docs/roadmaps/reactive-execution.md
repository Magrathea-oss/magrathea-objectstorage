# Complete reactive-execution remediation roadmap

## Mandate, baseline, and authority

The requested scope is **every remaining execution boundary**, including low-frequency, low-impact,
startup, shutdown, maintenance, compatibility, and opt-in fault paths. Priority changes delivery
order, not inclusion. A blocking operation already placed on `boundedElastic` is still in scope.

This is a **proposed delivery sequence**, not an executable requirement, implementation authorization
or completion report. The later RXA-001 user approval accepts only ADRs 0105/0106 and PROP-EXPIRY as
design contracts; it does not approve the whole sequence, an individual native site or an RX-01 start.
No new runtime behavior was implemented or tested while preparing the sequence. Before implementing each wave, refresh the shared Gherkin first and
record architectural changes in focused ADRs. Existing statuses remain limited to their declared
scope; `PLAN.md` is not used or modified.

Baseline: `8f10d691f92e3a11afc97a2e4ba5e3ce6a244a4e`, reviewed on 2026-09-06.

- 659 tracked production Java files across 16 modules containing production Java.
- RefactorKit indexed 1,153 Java files across 17 indexed modules, including tests.
- The five initial candidate inventories identify 125 distinct files, **not 125 defects**.
- Current production-pattern counts include 52 global `Schedulers.boundedElastic()` references,
  one explicit Reactor `.block()` call, two explicit `.subscribe()` calls, and one eager
  `.thenReturn(...status())`. Counts alone miss delegated I/O, unqualified `wait()`, library defaults,
  lifecycle adapters, and semantically incorrect composition.
- The [source coverage ledger](reactive-execution-inventory.md) assigns every initial candidate,
  plus additional caller/composition boundaries, to a wave. These are review assignments, not
  certifications. RX-00 expands them to exact methods and callers before implementation.
- Raw static evidence is retained outside the checkout at
  `/home/paperboy/workspace/.tmp/objectstorage-8f10d691-reactivity-audit/`, including the report,
  source manifest, source identity, candidate lines, and RefactorKit output.

The scope covers backend Java and any S3/Admin client adaptation needed by changed response
contracts. It does not turn ordinary domain value objects into Reactor objects or initiate unrelated
browser authentication, new S3 versioning, dynamic membership, or external KMS implementation.
Those and all other known paused, validation-only and future tracks are retained in the
[consolidated standby backlog](standby-backlog.md). Its linked RX entries reuse this sequence rather
than creating duplicate tasks; explicit user holds remain unchanged.

## What counts as a solution

A `Mono` wrapper, virtual thread, or scheduler handoff is not by itself a solution. Each inventory
entry must end with one of these explicitly evidenced dispositions:

| Disposition | Meaning |
|---|---|
| Asynchronous | Deferred/composable asynchronous API, demand or finite admission, cancellation, typed failure, and owned resources; no thread waits for another operation to finish. |
| Bounded streaming | Payload/record processing has finite frames/pages/retained bytes; allocation does not grow with the entire object, bucket, audit history, or elapsed process lifetime. |
| Removed | Obsolete synchronous overload/adapter or detached subscription is removed, or test-only support is moved out of production composition with verified references. |
| Bounded pure computation | CPU-only work has bounded input/allocation and evidenced execution placement. Keeping finite computation synchronous is a reasoned result, not an ignored non-reactive path. |
| Explicit platform residual | An unavoidable synchronous JDK/native operation has a named provider, finite admission, execution context, error/cancel/shutdown semantics, measurement, and an ADR. It is **isolated, not eliminated**. |

On the current Linux/JDK stack, `AsynchronousFileChannel` is worker-backed; filesystem open, rename,
metadata probes, directory traversal, and force have synchronous APIs. This roadmap cannot honestly
promise a thread-free filesystem. RXA-001 accepts ADR 0106's explicit-residual policy direction,
not an individual call site. A future requirement for literally zero synchronous native calls needs a
separate native-filesystem feasibility/ADR decision rather than being inferred from this acceptance.
No residual is accepted merely because it seems inexpensive.

Preserve ADRs [0091](../adr/0091-remove-successful-putobject-scheduler-boundaries.md),
[0092](../adr/0092-provider-owned-asynchronous-security-audit.md),
[0094](../adr/0094-stateless-s3-security-and-shared-bounded-filesystem-aio.md), and
[0098](../adr/0098-calendar-owned-request-isolated-system-health-maintenance.md):

- no scheduler added to successful in-memory bookkeeping merely for uniformity;
- no per-request/per-file executor or uncontrolled multiplication of pools;
- share the existing finite AIO provider where suitable, with explicit per-role admission/fairness;
- isolate slow unavoidable metadata work and expensive CPU work only behind justified owned budgets;
- keep pure domain decisions transport-neutral;
- no request-triggered repair, scrub, retention, or orphan discovery;
- preserve atomic visibility, restart safety, checksums, and all currently promised force ordering;
  neither deleting force calls nor changing thread placement establishes power-loss durability.

## Delivery order

RX identifiers are planning labels, **not requirement IDs or support-status tags**. Every row is
pending delivery acceptance; existing implementations may satisfy parts of its gate. No wave is
optional because of its expected traffic volume. Execute sequentially; prerequisites explain which
contracts cannot be bypassed if the order is later changed. No calendar dates are promised before
RX-00 fixes scope and the resource envelopes.

| Wave | Useful result | Prerequisites | Acceptance outcome |
|---|---|---|---|
| RX-00 | Complete method/caller inventory and agreed execution contract | None | Every candidate assigned; numeric budgets, residual decisions, Gherkin/ADR owners and baseline evidence defined. |
| RX-01 | Trustworthy bounded multipart expiry and reported outcomes | RX-00 | Actual parts, typed page/cycle results, continuation, fencing, and shared deletion accounting agree after recovery. |
| RX-02 | S3 ACL and terminal cleanup cannot stall request/deadline threads | RX-01 | Slow metadata I/O, cancellation, timeout, and saturation preserve S3 outcomes and release resources. |
| RX-03 | Asynchronous local persistence beyond the normal PLAIN happy path | RX-02 | Bucket/multipart/config/quota/read/delete paths preserve bytes and metadata across errors and restart without hidden waits. |
| RX-04 | Bounded SSE and signed-body verification for every admitted upload shape | RX-03 | Large objects/parts stream with authenticated output, bounded memory, unchanged S3 metadata, and safe legacy reads. |
| RX-05 | Complete, bounded S3 and Admin enumeration | RX-03 | Ordered pages remain exact after restart and partial cache warm-up; no whole-namespace response assembly. |
| RX-06 | Bounded asynchronous replica transfers under slow peers and node loss | RX-03 | Real mTLS cluster workflow survives overload/cancellation/recovery with finite queues, frames, timers and disk resources. |
| RX-07 | Asynchronous consensus access without parked request workers | RX-06 | Real quorum loss/re-election/retry preserves authoritative decisions and bounded outstanding operations. |
| RX-08 | Bounded CPU, EC and opt-in fault execution without concealed waits | RX-04, RX-06 | Transform/EC outcomes remain exact; compute/fault limits and caller responsiveness are evidenced. |
| RX-09 | All maintenance pages compose asynchronous work and respect common budgets | RX-01, RX-03, RX-07 | Calendar-only work resumes safely with no hidden full scans, blocked timer, or swallowed failure. |
| RX-10 | Bounded startup and catalog/index reconstruction | RX-03, RX-05, RX-09 | Large or malformed roots/configuration produce finite progress, safe readiness and resumable initialization. |
| RX-11 | Complete audit/worker/listener lifecycle, including partial startup | RX-02, RX-07, RX-09, RX-10 | Every admitted operation terminates; shutdown/start failure leaves no owned channel, waiter, worker, timer or unreported append. |
| RX-12 | Project-wide closure with continuous regression prevention | All prior waves | No unclassified boundary or unapproved residual; shared semantic and runtime gates pass for each declared profile. |

Infrastructure changes must travel with one of these useful outcomes. A scheduler factory, port
rename, source scan, counter test, codec probe, or test-only seam cannot alone complete a cluster
wave or promote EP-10.

## Wave details

### RX-00 — Freeze the complete inventory and execution budget

**Progress — partial, not closed:** the source-bound [AST method/callback inventory](reactive-execution-method-inventory.md)
and [reviewed next-wave caller/budget catalog](reactive-execution-budgets.md) now implement the inventory
contract in shared `specs/reactive-execution-inventory.feature` (REQ-RX-001..010). All original candidate
paths are frozen and checked against the ledger; all other production files have explicit review ownership.
Syntactic callers, source defaults and design-approved targets remain distinct from runtime reachability,
enforcement and individual native acceptance. Reviews bind **796 scopes in 26 groups** to source/POM
hashes; targeted scopes span **47 Java files**, while supporting guards cover **72 Java/POM files**.
**111 ledger files lack a targeted review**; assigning an owner is not reviewing its methods.

The [historical resource baseline](../reports/rx00-runtime-resource-baseline.md) reproduced duplicate
multipart-store injection with both the observer and plain `java -jar`. The separately authorized
[wiring correction](../reports/cluster-multipart-bean-wiring-fix.md) replaces that duplicate factory
with an alias on the same concrete store. Shared REQ-RX-011..013 now check unique type selection,
identical S3/expiry ownership, three real cluster JVMs, S3 bytes and Admin liveness, including an
ordinary packaged launcher without an observer. Current packaged HA requirements 050/051/052/055
remain `@partial`: this startup correction does not validate their complete recovery/load workflows.
It introduces no scheduler, expiry behavior, numerical contract or RX-01 implementation.

Explicit [RXA-001](reactive-execution-design-approval.json) accepts ADRs 0105/0106 and exact PROP-EXPIRY as
design, settling RXD-001/003/004. The [lifecycle continuation](reactive-execution-lifecycle-review.md) adds
Ratis/voter/TLS/signed-time and full calendar-composition source reviews. **39 numeric observations** and
two input-allowance products are checked, not measured heap. RXD-002/005/006 remain open: complete relevant
caller/profile/terminal review, concrete library/runtime lifecycle and justified per-boundary budgets.
Downstream limits still cannot bound an already aggregated Ratis reply. RX-01 is not authorized or started;
no new pool, individual native residual, runtime change or EP-10 promotion follows from design acceptance.
See [initial evidence](../reports/rx00-inventory-baseline.md), [cluster evidence](../reports/rx00-boundary-review.md),
[request evidence](../reports/rx00-request-budget-review.md) and [approval/lifecycle evidence](../reports/rx00-design-approval-review.md).
The [finite remaining-obligations review](../reports/rx00-remaining-obligations.md) follows the shared
REQ-RX-011..013 Rule's twelve batches. It reuses the passing cluster artifact rather than repeating
initial inventory: actual topology is identified, while a non-terminated Ratis callback/TLS pool and
an uncaptured EC scheduler bean make the remaining lifetime/coverage questions concrete. No batch or
technical gate is closed merely by organizing that work; RX-00 still does not implement remediation.
[REQ-RX-014](../reports/rx00-ratis-executor-ownership.md) subsequently supplies controlled runtime
attribution: four real closed control TLS sessions retain four additional references to the actual
shared Ratis executor. Positive counts outlive listener termination through the 10s observation;
this confirms the scoped release defect without repairing it or closing the wider lifecycle gate.

1. Expand the ledger to `module / class / method / caller / profile / trigger / terminal path`.
   Check request, subscription, `onNext`, success, empty completion, error, cancellation, retry,
   constructor/start failure, and stop/close separately. Trace library calls, not only keywords.
2. Include all 52 global boundedElastic sites, default `Schedulers.single/immediate` overloads,
   `FileChannel`/`InputStream`, `wait/notify`, synchronous locks, futures/RPC waits, eager publisher
   arguments, collections/caches, PKI/config loading, and fault-support sources in `src/main`.
3. Assign a finite budget vector to every boundary: active work, pending work, retained bytes,
   input/frame/page length, deadline, retry attempts/age, and shutdown drain time. Define rejection
   and failure mapping before selecting executor sizes. Reserve bounded terminal-cleanup capacity
   so saturation cannot prevent resource release. Do not use `CallerRunsPolicy` to push disk work
   back onto a request thread.
4. Retain existing AIO defaults 16 workers/256 queued tasks and read defaults 4/128 as a baseline,
   not universal sizing. Specify admission across shared roles before deciding whether another
   pool is justified. Audit library-owned Ratis, Netty, TLS, tracing and exporter resources too.
5. Refresh the accurate existing features; add a new `Ability` section/file only where no accurate
   internal contract exists. Define any residual-platform ADR before implementation relies on it.

**Gate:** zero unassigned initial candidates; all added runtime-discovered candidates also assigned;
explicit numeric acceptance envelopes and no unresolved scope decisions for the next wave.

### RX-01 — Correct expiry results before changing execution topology

**Progress — partial, not closed:** the narrow page-emission, scan-guard terminal-ordering and eager
wrapper-status defects are corrected. The existing complete component scenario passed on `.157`
with 22/22 steps and Maven exit 0, then passed again after debug removal. Five previously undefined
step expressions were aligned using quoted strings and a numeric integer; assertions were preserved.
See [validation scope and source identity](../reports/expiry-three-reactor-fixes.md).
The wrapper timing change compiled but was not semantically exercised by this provider-level runner.
Typed outcomes, common deletion accounting, failure/absence distinction and continuation remain open.
Truthful examined-record accounting also requires the offered record cap and a resumable sweep;
a cap without cursor progress must not strand later uploads. Paged/durable enumeration remains an
RX-09 concern in the original plan, but source review proves authoritative upload/part pages are a
prerequisite of bounded expiry. Accepted ADR 0105 includes those pages and whole-object physical
retirement in future RX-01; unrelated history compaction stays later. RXA-001 settles that scope decision,
not implementation authorization or runtime acceptance.
The component's three removals are logical in-memory part removals, not physical replica convergence.
Committed-activity recomputation, consensus-bound idle age and completed-state rejection are missing
from the current expiry apply branch. The actions below describe future work, not completion.

- Preserve the corrected lazy page-result emission in `ClusterMultipartPartReclaimStore`; replace the
  remaining task-level result loss and Boolean inference with truthful typed physical/logical outcomes.
- Replace eager `thenReturn(provider.status())` and before/after counter inference with a typed
  per-cycle outcome; publish telemetry from that same outcome. Keep active execution distinct
  from incomplete work. Do not derive continuation from `scanActive`.
- Release the scan guard deterministically before success/error notification, preserving overlap
  suppression and cancellation ownership. A delayed filesystem cancellation must not release a
  fence while the protected operation can still mutate data.
- Charge actual local replica-file removals against each node's remaining shared deletion budget across
  uploads and other providers. Keep logical retirement units separate, propagate page stop reasons,
  stop traversal on exhaustion, and distinguish absence, failure and uncertain termination.
- Establish authoritative bounded upload/part query pages before encoding/decoding; bind signed expiry
  to committed activity and agreed idle age, reject completed state, and retain exact physical retirement
  authority/continuation through leader loss and target restart as proposed in ADR 0105.
- Preserve abort-before-delete consensus authority, signed fixed-voter time, follower behavior and
  non-waiting foreground fences; establish durable cluster continuation rather than claiming it from
  current scan order. Keep the already removed temporary debug logging out of production.

**Proposed gate:** the complete `REQ-CLUSTER-057` Business Need is GREEN through real isolated A/B/C
processes, distinct roots, mTLS and shared WebTestClient/AWS CLI failure/recovery validation, including
committed eligibility, bounded queries, fifteen exact retired replica files, young/completed-data safety
and per-node physical accounting. Component, wrapper and codec checks are supplementary. Historical
`09a65927` passes are not proof of this gate. The new 22-step GREEN resolves the existing component
failure only; it does not supply the still-missing wrapper, failure and shared-budget coverage.

### RX-02 — First vertical asynchronous boundary: ACL and terminal cleanup

- Put `S3ObjectAclStore.find/save` behind a deferred asynchronous persistence boundary; bound record
  size and concurrent writes and define atomic update/cancellation behavior. Never depend on a
  preceding cache miss to happen to move execution away from Netty.
- Replace synchronous filesystem work in `doOnError`, `doFinally`, cancellation callbacks, and error
  classification, including `FileSystemCapacityErrors` filesystem-space probes. A typed ENOSPC
  failure must not require a new synchronous disk query on the error-signalling thread.
- Use asynchronous resource scopes such as `usingWhen` where appropriate, not detached cleanup
  subscriptions. On cancellation, downstream does not wait for a completion signal: track actual
  cleanup termination and keep ownership/fences until it is safe to release them.
- Treat native open/rename/delete/close as explicit provider residuals if the agreed platform still
  requires them. Introduce the reusable boundary only together with this S3 workflow.

**Gate:** ACL round-trip/restart plus client disconnect, timeout, disk error and saturated-cleanup
cases; exact object/temporary-file state, pooled-buffer ownership, released permits, and responsive
request/deadline threads. No swallowed cleanup failure or unbounded retry.

### RX-03 — Local stores, metadata, locks and durable mutations

- Migrate bucket and multipart JSON, object configuration sidecars, quota configuration/rejection
  telemetry, latest-reference deletion, content-address index and stored-object metadata. Keep
  already asynchronous successful payload/manifest/reference writes and cache-only reads intact.
- Convert synchronous `InputStream`/`Flux.generate` object reads to demand-aware asynchronous file
  channels. Bounded shard reads may retain one admitted shard, never infer a bound from `byte[]`.
- Replace waiters parked on striped locks or directory-force generations with finite cancellation-
  aware asynchronous admission/completion. Preserve ordering and uncertain-commit outcomes; migrate
  both module-local `DirectoryForceBatcher` implementations. Short in-memory critical sections need
  an explicit bounded-computation result, not automatic lock-free rewrites.
- Centralize the contract of `DurableJson`, `DurableFileCommit`, `FileSystemDurability` and
  `BlockingFileSystemOperation`; eliminate implicit global scheduler selection from production
  entry points. Do not create a redundant pool per helper.
- Include the legacy filesystem multipart adapter: migrate it if retained, or remove/move it after
  reference/profile verification. Leaving an unused synchronous overload in production is not closure.

**Gate:** S3 metadata/object/multipart/quotas under concurrent mutation, failure, cancellation and
restart; no worker parked waiting for another admitted operation; strict existing durability
semantics unchanged. Native residuals have exact contexts and tests, not blanket allowances.

### RX-04 — SSE, exact payload hashes and bounded body admission

- Replace SSE full-object `collectList/join/byte[]` processing with versioned framed authenticated
  streaming. Reuse audited crypto primitives through the sanctioned object-store/storage boundary;
  do not expose storage-engine object endpoints or blindly reuse an incompatible envelope format.
- Authenticate each frame before releasing its plaintext. Specify truncation/final-frame failure,
  ranges, metadata/ETag/content-length and supported copy/multipart combinations in Gherkin/ADR.
- Preserve legacy envelope readability. Where whole-envelope authentication is required before any
  plaintext release, use explicitly quota-bounded temporary disk spooling or an approved migration,
  not full-heap accumulation or unauthenticated early plaintext. This is a compatibility gate.
- Extend storage-consumed incremental hash verification to supported exact-hash multipart and other
  admitted body shapes. Metadata bodies get explicit small limits. Preserve fail-before-publication
  behavior and the already streaming AWS trailer decoder.
- Remove inspection copies from production composition or provide an explicitly bounded asynchronous
  copy path with documented necessity, ownership and failure behavior.
- Couple concurrency admission to retained bytes as well as request count. Bound unknown-length and
  compressed/decoded input independently; reject before unbounded buffering.

**Gate:** shared S3 scenarios with objects larger than the test heap, concurrent signed parts,
randomized ciphertext, tampered/truncated/legacy envelopes, range behavior, cancellation and restart.
Measure retained heap/direct buffers and temporary-disk use, not just successful checksums.

### RX-05 — Every enumeration, not only ListObjectsV2

- Use authoritative persisted/indexed state for lexicographic ListObjects pages. Fix the non-empty
  cache shortcut that can hide uncached objects after restart. Apply prefix, delimiter, marker,
  continuation and `max-keys` before materialization; never `collectList` then slice.
- Review ListObjects V1/V2, ListParts, ListMultipartUploads, ListBuckets, version-list DTOs,
  multi-delete requests/results and internal control-plane enumeration. Implement the advertised
  pagination/size contracts, or keep unsupported capabilities explicitly unsupported without doing
  an unbounded scan. This work does not silently introduce full S3 versioning.
- Bound Admin policy/device/disk-set catalogs, report pages and validation request bodies; adapt
  affected UI consumers to pagination. These remain read-only/non-persistent where declared.
- Retain `collectList` only where the upstream has a proven finite bound, e.g. fixed voters,
  registered health providers, an admitted EC stripe, or one page. Bound command/XML/JSON field sizes
  too; a bounded item count alone does not bound memory.

**Gate:** multiple pages after restart and one pre-list GET, exact ordered membership without
missing/duplicate keys, invalid tokens/oversized requests, stable memory as total cardinality grows,
and unchanged truthful unsupported/config-only statuses.

### RX-06 — Real replica transport and disk acceptance

- Replace producer readiness polling with an event-driven drain; use at most the admitted number
  of frames per stream and issue further demand only after asynchronous disk acceptance.
- Make `LocalArtifactPort` source/sink operations asynchronous behind transport-neutral cluster
  ports. Remove synchronous file read/write/force from gRPC callbacks and caller-side repair sinks.
- Apply queue, concurrent-stream, frame and retry bounds before allocating/submitting work. Specify
  gRPC callback rejection, typed saturation, cancellation propagation, terminal cleanup capacity,
  and per-peer fairness; merely replacing an executor factory is insufficient.
- Bound idle/deadline registrations by admitted streams and remove cancelled timer entries. Bound
  retained frame-fault decisions independently of transfer length. Reuse channels and lifecycle
  resources, not one executor per request.

**Gate:** real separately isolated A/B/C processes or containers, distinct persistent roots, real
mTLS, slow disk/peer, more transfers than admission permits, one node loss and recovery. Shared S3
clients verify durable bytes and multipart continuity; Admin reports bounded in-flight/backlog/error
state. No codec-only or queue-only completion claim.

### RX-07 — Consensus client and snapshot boundaries

- Use lifecycle-owned Ratis asynchronous client operations rather than `client.io().send*` on
  global boundedElastic; define bounded outstanding proposals/queries, retry/deadline budgets,
  cancellation and authoritative outcomes when a reply is lost after commit.
- Keep state-machine decisions deterministic and serialized. Do not make consensus application
  order asynchronous merely to remove `synchronized`. Stage/schedule snapshot file I/O only through
  a Ratis-supported lifecycle that preserves apply-index and snapshot publication ordering.
- Page large namespace/multipart/repair enumerations and bound codec fields/decoded records.
  Finite three-voter collections and bounded command encoders remain legitimate computations.
- Include voter startup/leadership-transfer/close APIs and the fixed-three-node support class; remove
  implicit scheduler overloads or move test-only orchestration out of production when appropriate.

**Gate:** real quorum outage/re-election, reply loss/replay, cancelled queries, snapshot/restart and
S3 recovery. No lost acknowledged decisions, duplicate authoritative effects, parked request workers
or orphan client resources. Preserve signed time and mTLS validation.

### RX-08 — CPU transforms, EC and fault-support paths

- Review encode and decode for GZIP/Zstd, AES-GCM, hashing/checksums, Reed-Solomon, dedup windows,
  certificates/signatures, deterministic codecs and ID generation. Declare maximum input/frame/stripe
  and expansion geometry, number of concurrent jobs, and retained intermediate bytes.
- Keep cheap bounded computations inline only with explicit evidence. Route expensive computations
  through finite CPU admission/execution where necessary, without starving AIO completion workers.
  Use measurements to decide placement, not an automatic scheduler per operator.
- Replace cluster read/healing/rebalance whole-artifact accumulation where its admission/geometry
  cannot prove a bound. Preserve authenticated reconstruction and repair authority; no GET-triggered
  healing is reintroduced.
- Remove `sleep/await/join` polling from opt-in fault execution/evidence writers where completion
  signals can be composed. Keep intentional simulated stalls confined to the activated fault
  boundary, finite and cancellable. Retain fail-closed evidence and exact pooled-buffer disposal.
- Review all bounded leases, token buckets, deterministic fault-state monitors and small serializers.
  Record why each retained critical section/allocation is bounded; these are mandatory ledger entries.

**Gate:** local and cluster transform/EC semantics, decode expansion attacks, saturation/cancellation,
fault evidence, retained-memory bounds and event-loop/AIO responsiveness. CPU/memory measurements
cover the actual enabled composition, not pass-through transforms or only PLAIN traffic.

### RX-09 — Maintenance, scans, cursors and failure accounting

- Preserve the single calendar and timer-free providers. Adapt synchronous file/scan/cursor work to
  composed asynchronous ports or approved provider residuals; keep timers and status reads free of I/O.
- Cover GC, orphan/provenance cleanup, local/cluster multipart expiry, capacity/device/certificate
  observation, audit integrity, repair, anti-entropy, EC healing/cleanup and rebalance.
- Bound discovery as well as effects: records, bytes, repairs, deletions, queued work and elapsed time
  share the offered cycle budget. Stop traversal on exhaustion, retain an exact resumable cursor,
  and preserve signed authority/generation/fence checks before each effect.
- Distinguish missing, blocked, failed and completed results. Replace detached recovery-event
  publication with caller-owned completion. Keep synchronous full-root recovery/scrub helpers out
  of live request composition; page them if retained operationally.
- Do not make read-only health observers mutate audit, tracing, metrics, capacity, certificates or
  membership. New retention/rotation authority requires its own requirement and lifecycle contract.

**Gate:** disabled-calendar request isolation, foreground-pressure deferral, slow/cancelled page,
shared-budget exhaustion, leader loss, restart resume and physical convergence. Status reads cannot
advance work. Existing validated finite observers are regression scope, not automatically reopened.

### RX-10 — Startup, configuration and index scale

- Move dataset-dependent I/O out of constructors into an owned initialization sequence. Stream/page
  bucket, multipart, reference, capacity, manifest/content-address, provenance and audit-tail recovery;
  close resources on every partial initialization failure.
- Define supported metadata cardinality explicitly. Bound caches; if full authoritative maps exceed
  the target, choose a paged durable index/checkpoint design in an ADR. Do not apply cache eviction
  to the only authoritative state or treat a warm-cache list as complete.
- Parse bounded YAML/properties/JSON/PEM records, cap file and catalog sizes, handle classpath/JAR
  resources as well as disk roots, and publish immutable validated snapshots atomically. Avoid a
  partially loaded namespace while S3 readiness is green.
- Include key-ring, certificate/trust, node-identity loading, filesystem layout/device mapping,
  legacy reload/reset methods and fail-before-start paths. Do not accept them as harmless just
  because they run once.

**Gate:** large and malformed roots/configuration under an explicit heap/time envelope; bounded
progress and safe readiness, interrupted initialization/resume, complete namespace/capacity recovery,
and no leaked file descriptor or partially registered resource.

### RX-11 — Audit, observability and whole-process lifecycle

- Remove/deprecate the synchronous audit `record()` from reactive production contracts; move
  whole-file `events/verifyIntegrity` compatibility helpers to test support or bounded async pages.
  Retain the finite asynchronous append FIFO and chain ordering already implemented.
- Replace whole-file tail loading with bounded checkpoint/segment verification. Specify segment
  limits, rotation/retention policy and restart chain continuity before any deletion; no silent audit
  drops and no automatic authority granted to the read-only health task.
- Bound logger/exporter/batch-processor queues and shutdown behavior, not only application meter/span
  maps. Decide explicit overflow/failure semantics for mandatory audit versus optional diagnostics.
- Make custom Admin bind/start failures and graceful drain deterministic. Prefer asynchronous
  bind/disposal and completion callbacks; where a framework requires a synchronous lifecycle
  boundary, isolate and time-bound that boundary explicitly. Report running only after readiness.
- Transactionally own cluster clients/servers/voters, AIO/read/CPU pools, probes, timers and fault
  writers across constructor failure, partial start, never-started close and repeated stop. Current
  `ClusterNodeRuntime` already closes clients in its start catch and stop; preserve that fix rather
  than reimplementing the stale August finding. Verify remaining constructor/termination edges.
- Stop admission, drain/fail in-flight work, finish protected cleanup/publication, then close shared
  resources in dependency order. A cancellation request or `shutdownNow()` alone is not evidence
  of actual termination. Avoid monitor-held I/O that blocks concurrent health/status reads.

**Gate:** real SIGTERM/start failure during S3 write, Admin quota/key mutation, audit append and
maintenance; every caller sees its defined outcome, persisted state recovers, all owned threads,
channels, file descriptors, timers, waiters and retained buffers return to the declared idle/closed
bounds. Operator status is sanitized and does not itself start work.

### RX-12 — Close every row and prevent regression

- Re-run exact-method/caller inventory and compare to RX-00. Resolve every added, removed and changed
  call site. Target zero unclassified blocking/aggregation/wait/subscription boundaries and zero
  implicit application-owned global scheduler selections in production composition.
- A retained finite collection/CPU monitor requires a bound and evidence. A native residual requires
  explicit approval/ADR and runtime placement proof. Unreachable compatibility code requires verified
  references and removal/test-support isolation, not a comment asserting that it is unused.
- Combine semantic gates with static architecture checks, a compatible blocking detector, JFR/thread
  evidence, queue/retained-byte metrics, FD/thread census and pooled-buffer checks. Sampling alone
  does not prove absence; a clean keyword scan is equally insufficient.
- Cover `storage-engine`, fixed `cluster`, deliberately retained legacy profiles, security/SSE modes,
  configured transforms, Admin enabled/disabled, cold/warm state and opt-in fault composition.
- Publish per-wave requirement IDs, source/archive hashes, commands, actual exit codes, tested profile,
  resource envelopes, results and pending residuals. Regenerate requirements/ADR/ARC42/frontend
  documentation via the canonical Docker path when their source changes; do not commit host-built
  static assets. Never infer acceptance from the generated appendix.

**Final gate:** every ledger entry has code or a documented retained-boundary decision **and** semantic
and runtime evidence for its declared scope. Low-impact rows are not left as optional polish.

## Requirements and evidence mapping

Paths below are relative to `s3-reactive-api-adapter/src/test/features/`. They are the places to
refresh **before** the corresponding implementation, not duplicate scenario text in this roadmap.
New scenarios need stable requirement IDs and functional/non-functional classification as appropriate.
Create a better-matched feature section if an existing one cannot accurately express the behavior.

| Waves | Existing feature anchors |
|---|---|
| RX-00 / RX-12 | `specs/reactive-execution-inventory.feature` (REQ-RX-001..010 inventory-tool contract), `specs/phase-3-reactive-pipeline.feature`, `specs/phase-ep6-resource-bounds.feature`, `specs/quality-security-evidence.feature` |
| RX-01 | `requirements/phase-ep10-three-node-s3-cluster.feature` and `specs/phase-ep10-three-node-cluster-mechanisms.feature` (`REQ-CLUSTER-057`); `specs/system-health-maintenance-calendar.feature` |
| RX-02 / RX-03 | `requirements/phase-ep2-metadata-durability.feature`, `requirements/single-node-backend-object-metadata-tagging.feature`, `requirements/phase-ep4-capacity-protection.feature`, `specs/phase-2-filesystem-reliability.feature`, `specs/fs-concurrency.feature` |
| RX-04 | `requirements/phase-ep1-security-identity.feature`, `requirements/single-node-backend-multipart-upload.feature`, `requirements/storage-policy-transform-round-trip.feature`, `specs/ep1-security-services.feature` |
| RX-05 | `requirements/phase-5-s3-semantic-compatibility.feature`, `requirements/single-node-backend-bucket-operations.feature`, `requirements/single-node-backend-multipart-upload.feature`, `requirements/phase-ep7-admin-panel.feature` |
| RX-06 / RX-07 | Shared EP-10 S3/HA Business Needs plus `specs/phase-ep10-three-node-cluster-mechanisms.feature`; fixed-HA3 `REQ-CLUSTER-050..055` regressions |
| RX-08 | `specs/phase-3-reactive-pipeline.feature`, `specs/storage-policy-transform-composition.feature`, `specs/storage-policy-transform-performance.feature` and shared transform/EP-10 Business Needs |
| RX-09 | `specs/system-health-maintenance-calendar.feature`, `specs/phase-ep4-space-management.feature`, shared EP-10 and Admin Business Needs |
| RX-10 / RX-11 | `requirements/phase-ep5-operability.feature`, `requirements/phase-ep7-admin-panel.feature`, `specs/phase-4-observability.feature`, `specs/ep1-security-services.feature`, `specs/phase-ep5-delivery.feature` |

Every wave starts RED against its real observable contract, then GREEN and behavior-preserving
refactoring. JUnit and source/codec tests supplement, not replace, the stakeholder/maintainer
Gherkin. WebTestClient and AWS CLI reuse shared S3 features where both modes apply. Cluster vertical
acceptance uses separate JVMs/containers, distinct persistent roots, real networking and mTLS, real
S3/Admin listeners, and persisted outcomes after the relevant failure/recovery boundary.

Validation remains on dedicated hosts: functional/build/package work on `192.168.5.157`, performance
on `.161`. No local backend tests. Transfer exact revisions with verified archive hashes, run one
Maven reactor per checkout, retain actual remote exit codes and sanitized evidence. Performance
thresholds and baselines are fixed before measurement; there is no invented speedup target.

## Progress policy

The roadmap is complete as a planning artifact only when its coverage ledger is internally
consistent. **Remediation is not complete today.** Track observed completion in Gherkin and evidence
reports, architecture in ADRs, and use this document only for sequencing. A wave closes only after
all its low- and high-impact entries pass their declared gates; documentation-only delivery does
not close a production wave.
