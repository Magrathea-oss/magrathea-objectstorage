# RX-00 execution contracts, reviewed boundaries and open decisions

**Status: partial; RX-01 not started.** RX-00 now includes the complete syntax baseline, a checked
manual review registry for **1,303 exact scopes in 30 groups**, a library/default-profile audit, two
accepted ADRs and the exact expiry design envelope. Source review is not runtime dispatch proof, a
measured budget or approval of a native residual. Production is based on `53ccd84cb4e237ce424d985009323ebff3e7e489`
plus the separately authorized single-bean/alias bootstrap correction; that fix establishes no new budget.
The historical candidate baseline remains `8f10d691f92e3a11afc97a2e4ba5e3ce6a244a4e`; its 125 paths are
preserved in [the initial manifest](reactive-execution-initial-candidates.txt).

## Authority and evidence layers

- Shared [REQ-RX-001..010](../../s3-reactive-api-adapter/src/test/features/specs/reactive-execution-inventory.feature)
  owns the inventory evidence contract. Its tooling scenarios do not close a runtime remediation wave.
- [The file ledger](reactive-execution-inventory.md) assigns waves and dispositions to establish.
- [The generated summary](reactive-execution-method-inventory.md) and `execution-inventory.json` bind all
  production file digests to exact syntax scopes, callbacks, outbound calls and possible inbound names.
- [The manual registry](reactive-execution-reviewed-boundaries.json) binds selected reviewed scopes and
  supporting Java/POM hashes to explicit callers, profiles, trigger/provider, all nine execution/terminal
  contexts, effects and budget decisions. Missing or stale evidence fails generation. These are manual
  source conclusions, not compiler-resolved virtual dispatch or a validated Spring/profile matrix.
- [The budget catalog](reactive-execution-contracts.json) separates source defaults, a design-approved finite
  expiry envelope, accepted design decisions and remaining technical gates. A `budget_review_ref` means investigate applicability, not
  every method uses that provider or has an approved budget. Missing bounds are not fake zeros.
- [The request/audit budget review](reactive-execution-request-budgets.md) binds 26 numerical observations
  to unique source literals and units, and checks two input-allowance products without calling them heap
  bounds. It traces admission, replay, SSE, mandatory audit, fallback and shared AIO terminal ownership.
- [The library/default-profile audit](reactive-execution-library-defaults.md) follows exact resolved
  Maven scopes and versioned source factories; artifact/source hashes are in its linked evidence receipt.
- Accepted [ADR 0105](../adr/0105-bounded-cluster-multipart-expiry-and-physical-convergence.md) defines the
  future expiry vertical scope. Accepted [ADR 0106](../adr/0106-explicit-linux-jdk-native-execution-residuals.md)
  defines the native-residual policy. [RXA-001](reactive-execution-design-approval.json) records explicit user
  approval of both and PROP-EXPIRY as design contracts, not runtime implementation or individual residuals.
- The [lifecycle/authority continuation](reactive-execution-lifecycle-review.md) added seven source-review groups and 13 numeric observations. The current S3 lifecycle review adds one further group of 397 exact scopes; the inventory binds **39** numeric observations total. These are not execution or memory certification.

RefactorKit class definitions/references corroborate composition; its earlier method lookup and generated
source diagnostics did not establish a resolved call graph. The deterministic Java-21 parse-only AST
fallback remains explicitly syntactic. No scope is auto-closed, certified pure/unreachable, or made an
approved native residual by a name match, a scheduler hop or the absence of a keyword.

## Observed numerical baselines

These are source defaults and scoped historical evidence, not newly measured global budgets.

| Provider | Observed default | Scope and missing contract |
|---|---|---|
| Shared filesystem AIO | 16 workers / 256 queued | `StorageEngineFilesystemConfig.storageEngineAsyncFileExecutor`; preserve ADR 0094's narrow signed PLAIN evidence. Retained bytes, shared-role fairness and protected terminal reservations remain to specify. |
| Reader executor | 4 workers / 128 queued | `storageEngineFileReadExecutor`; not permission to create another pool per file/request or a complete cancellation/drain guarantee. |
| S3 admission | 16 concurrent requests, 64 connections, 300-second deadline; 268435456 PUT/assembled bytes, 67108864 part bytes | `S3CapacityProperties`; bounded admitted object size does not prove SSE/copy/replay retained memory. Sixteen buffered 256-MiB bodies do not fit the EP-6 256-MiB heap. |
| Shared health cycle | 30 seconds, 64 records, 16 repairs, 64 deletions, 268435456 inspected bytes | `SystemHealthProperties` and `SystemHealthCycleBudget.offer/accept`; one remaining vector across ordered providers. Enforcement after a returned result cannot prevent an already excessive side effect. |
| Health pressure | Active S3 threshold 1, active AIO threshold 16, queued AIO threshold 1 | Calendar deferral is not bounded discovery or a provider's actual cancellation proof. |
| Cluster composition | Transfer 5 seconds, read 5 seconds, time attestation 1 second, slow acceptance zero | `ClusterProfileProperties.Deadlines`; distinct from the transport's five-minute maximum. |
| Data transport declarations | Frame queue/in-flight 1/1, 65536-byte frames, 1048576-byte inbound messages, maximum retry count 1, maximum RPC deadline 5 minutes, idle timeout 30 seconds | `ReplicaTransferLimits`; actual producer/callback queues are not capacity 1 and the client does not read maxRetryCount. These declarations are not complete enforcement. |
| Ratis client | Per-call client, retry policy maximum count 30 with 100-ms sleep | `RatisControlPlaneAdapter.invoke`; not a total deadline, process-wide admission limit or safe reply-loss outcome. Library client timeout defaults to 3s; the 2s application override is the server key. |
| Audit-integrity observer | One 65536-byte record buffer plus a 256-byte read window | Previously validated finite-prefix `REQ-HEALTH-003` observer; not a bound on sink startup, compatibility reads, loggers, rotation or exporters. |

Additional source-traced defaults include Reactor's 100000 pending tasks per boundedElastic backing thread,
HTTP workers `max(processors,4)`, data gRPC cached callback/offload executors, and Ratis's max-32 worker
factory with an **unbounded queue**. They are detailed in the library audit, not approved here as budgets.
OpenTelemetry SDK dependencies in the resolved bootstrap tree are test scope; an absent injected Tracer
is no-op. Do not fabricate production exporter workers from test classpath entries.

## Design-approved expiry acceptance envelope

`PROP-EXPIRY` is accepted by RXA-001 as an exact design target, not implemented or enforced. The stronger shared Business Need retains the
complete physical outcome and distinguishes accounting units instead of adapting that promise to a Boolean.

| Dimension | Accepted design maximum | Meaning |
|---|---:|---|
| Active / pending cycles | 1 / 0 | One independently due calendar cycle; overlap is typed deferral, not a waiting subscriber. |
| Retained page data | 4194304 bytes | Includes decoded records, queued work and copies; no hidden complete upload/parts list. Encoded bytes alone do not bound heap. |
| Examined records / encoded response | 64 / 65536 bytes | Bound before control-plane encoding and client decoding, including individual upload part pages. Stop discovery as well as effects; reject or version oversized records before unbounded allocation. |
| Inspected bytes | Remaining offered allowance, default 268435456 | Shared across the node's providers; not an extra per-upload allowance. |
| Physical deletions / repairs | Remaining local deletion allowance, default 64 / 0 | Each actually removed local artifact file charges once. Logical retirement uses finite record/admission work; it is not a physical deletion. No cluster-wide 64-deletion pool. |
| Cycle deadline | 30000 ms | Finite admission/effect deadline under valid signed authority, not a guaranteed syscall duration. |
| Application attempts / retry age | 1 / 0 ms | No immediate application retry loop. Underlying Ratis retransmission/reply-loss limits remain a separate open vector; later calendar cycles use persisted continuation. |
| Terminal reservation | 1 active + 1 pending terminal record, 65536 retained bytes | Reserved before effects, not a new-pool approval. Saturation must not push disk work to a caller thread. |
| Shutdown decision deadline | 30000 ms | Report unresolved/uncertain drain rather than pretending an uninterruptible effect terminated or releasing its fence unsafely. |

This envelope cannot be met by current aggregate multipart replies or the current logical-delete-only
path. Query/part paging and physical retirement authority must be delivered inside the useful expiry
workflow if RX-01 is to close. Shared-provider/library retained state is an additional obligation, not
silently excluded from the overall execution contract by calling it outside a page.

## Reviewed caller/profile conclusions

The registry supplies exact signatures/spans rather than fragile hand-maintained line ranges:

| Group | Reviewed boundary and conclusion |
|---|---|
| RXB-EXPIRY | Order-65 calendar provider reads the consensus-committed idle-age policy before bounded upload-summary/part pages; absent policy is inert, eligible aborts retire logical references under the shared record budget, and separate order-66 work charges physical artifact deletion. Upload continuation is process-local and safely re-scans after restart; runtime remains pending. |
| RXB-RECLAIM | Bootstrap override uses bounded summary/part pages and removes logical references only; query/delete errors are preserved and a failed attempt stops before later parts. Its cursor is process-local and re-scans safely after restart; no durable cursor is claimed. Local `Instant.now` is distinct from the provider Clock and signed authority. |
| RXB-AUTHORITY | Ratis applies the command's activity versus signed time without recomputing committed activity, applying idle age, or rejecting completed state in that branch. Aggregate query/codec work precedes Flux emission. |
| RXB-RETIREMENT | `deleteObject(S3Object)` selects the cluster repository, removes reference and records tombstone. It does not call physical whole-object replica deletion; current `deleteRetired` production caller is EC cleanup. |
| RXB-WIRING | The shared cluster part-store is a Spring alias, not a duplicate definition; order-65 consensus multipart expiry, order-66 node-local physical cleanup, and order-40 non-cluster S3 lifecycle are separate providers with separate logical-record/deletion accounting. Status maps completed work after the active guard is released; broader partial-start unwind and runtime composition remain pending. |
| RXB-S3-LIFECYCLE | Order-40 local calendar pages committed current-object references, applying enabled Prefix/Expiration Days and generation-checked deletion under shared record/deletion budgets. The tested slice is current objects in unversioned, unlocked buckets only. Cursor file/parent metadata is forced, but reference records use atomic replacement without file/directory force; no power-loss guarantee or RX runtime certification follows. |
| RXB-LIFECYCLE | Selected seven-argument runtime construction and overload delegation; existing start-failure cleanup retained, later constructor failure and checked termination still missing. |
| RXB-GRPC-CLIENT | Two peer clients in fixed-node composition, unbounded producer queue, inherited cached callback/offload pools, readiness polling, synchronous read-sink acceptance and incomplete cancellation/drain ownership. |
| RXB-GRPC-SERVER | Explicit probe 1/16 bound preserved; normal callback and delayed queues unbounded, executors precede TLS build, synchronous sink work and unchecked shutdown waits. |
| RXB-INHERITED-PARTS | `S3MultipartHandler` invokes overridden MultipartUpload methods. Protected superclass constructor sets null roots without filesystem loading; it is not the public path-taking constructor. |
| RXB-LEGACY | `filesystem-multipart` constructor creates a directory; full JSON reads and pre-filter scans remain. No retained upload map/reload method exists in this adapter; reset remains synchronous. Not certified test-only. |
| RXB-OBSERVABILITY | Optional tracer/recorder absence is no-op; actual SDK/exporter injection and logger lifecycle remain distinct from audit and object durability. |

The earlier four-dimensional `SystemHealthCycleBudget` accounting remains a bounded-computation review
candidate: short monitor work is not automatically a lock-free rewrite. Its post-task checks do not make
an unbounded provider safe. Calendar status reads must remain observation-only.

The eight additional request/provider groups and their per-boundary `budget_gaps` are described in the
[request/audit budget review](reactive-execution-request-budgets.md). The 4-GiB PUT and 1-GiB part products
are configured input allowances, not resident-memory or accepted byte budgets. The 1024-entry audit FIFO
is a separate lifetime from request admission; the observer's 65536-byte buffer is not an append limit.

## Accepted decisions and remaining gate

The shared REQ-RX-011..013 Rule organizes the remaining work into **twelve finite review batches**
(C1..C4, L1..L4, B1..B4), with no source/profile exclusions or new implementation authority.
The [remaining-obligations report](../reports/rx00-remaining-obligations.md) separates already covered
startup/topology facts from exact caller, lifetime and numerical outputs still required. In the tested
cluster close samples, 32 of 33 captured executor handles terminate after the observation delay;
the shared relocated Ratis callback/TLS pool does not. Those handles are not independent pool budgets.

- **RXD-001 — accepted design:** ADR 0106's explicit-residual policy direction, not a zero-synchronous-native
  guarantee or approval of any individual caller or arbitrary offload.
- **RXD-003 — accepted design:** ADR 0105 and exact PROP-EXPIRY authority, idle-age policy, logical/physical
  accounting, continuation and terminal targets. The runtime Business Need remains partial.
- **RXD-004 — accepted design:** authoritative query/part pages and physical retirement belong in the same
  future useful expiry slice; unrelated history compaction stays later. RX-01 is not authorized or started.
- **RXD-002 — still open:** extend exact caller/profile/terminal review beyond the 1,303 attached scopes and
  validate actual selected/runtime composition. The 79 target files and 109 guarded source/POM files are
  different quantities; 103 ledger files still have no targeted scope review. Assignment is not closure.
- **RXD-005:** finish shaded transport, DNS/native/logging and optional exporter resource/lifecycle review,
  and validate the observed defaults under the real selected profile rather than citing source alone.
- **RXD-006:** fill the remaining per-boundary active/pending/byte/input/deadline/retry/drain and terminal
  budgets with justified values. Missing dimensions remain blocking; no generic numbers are invented to close rows.

Closure requires zero unassigned and unreviewed relevant boundaries, accepted numerical envelopes and no
unresolved next-wave scope decisions. Tool GREEN is evidence hygiene, not that acceptance.

## Regeneration and validation

Functional/build validation remains on `.157` using hash-verified isolated archives; no local backend
tests. `.161` is reserved for performance, which this increment does not run. Dockerfile-driven source
report generation preserves the full canonical documentation/frontend packaging boundary:

```bash
docker build --target documentation-source-export --output type=local,dest=target/rx00-doc-export .
cp target/rx00-doc-export/docs/roadmaps/reactive-execution-method-inventory.md docs/roadmaps/
cp target/rx00-doc-export/docs/arc42/generated/gherkin-requirements.adoc docs/arc42/generated/
cp target/rx00-doc-export/docs/api-coverage.md docs/
python3 scripts/generate-reactive-method-inventory.py --check
python3 scripts/generate-gherkin-requirements-appendix.py --check
python3 scripts/generate-s3-api-coverage.py --check
mvn -B --no-transfer-progress -pl s3-reactive-api-adapter -am \
  -Dtest=ReactiveExecutionInventoryCucumberTest,S3ApiSemanticCoverageReportSpecsCucumberTest \
  -Dsurefire.failIfNoSpecifiedTests=false test
```

Keep full JSON/Cucumber evidence in `target/`, not bootstrap static resources. See the historical
[first inventory receipt](../reports/rx00-inventory-baseline.md), [cluster review evidence](../reports/rx00-boundary-review.md)
and [request-budget review evidence](../reports/rx00-request-budget-review.md), followed by the
[design-approval/lifecycle review receipt](../reports/rx00-design-approval-review.md).
No deployment, publication, production restart, new pool, destructive maintenance, schema-4/PARANOID/
DEDUP/transform-performance work or `PLAN.md` update is authorized by this increment.
