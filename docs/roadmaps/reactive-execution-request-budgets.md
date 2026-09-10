# RX-00 request, replay, encryption and audit resource review

**Source-reviewed, runtime-pending. RX-00 remains partial; RX-01 is not started.** This follows the
cluster/library review into the actual request and shared-provider composition. It adds eight source-bound
review groups / 206 exact scopes; at that increment the registry covered **306 scopes in 19 groups**,
guarded by 55 Java/POM files. The later [lifecycle review](reactive-execution-lifecycle-review.md) expands
coverage to **797 scopes / 26 groups**. The subsequent single-bean/alias bootstrap correction removes
one redundant factory, leaving **796 reviewed / 12503 total scopes**, with generated runtime contexts
still pending; counts are not runtime closure or defect counts.

This request-source review is anchored to `53ccd84c`; the later bootstrap registration change does
not alter these request/audit implementations or approve their budgets. RefactorKit class references for `S3CapacityProperties` succeeded and
corroborated the configuration/filter/handler callers. They do not resolve framework invocation, virtual
dispatch or execution threads. Exact scope IDs come from the existing Java-21 parse-only inventory;
the [review registry](reactive-execution-reviewed-boundaries.json) records source/POM digests, selected
and compatibility paths, all nine execution/terminal contexts and explicit byte/terminal gaps.

## Source-bound numbers, not a sizing certificate

REQ-RX-007/008 were written before the numeric validator. The [contract catalog](reactive-execution-contracts.json)
first bound **26 numeric observations** (now 39 after lifecycle review) to a decimal/product expression in a
unique literal of the cited production source, explicit units and, where needed, a Duration conversion.
The validator accepts only a small decimal multiplication subset, refuses unsupported/overflowing
expressions, never evaluates arbitrary code and is **not a Java constant/type resolver**. Manual review
still owns the meaning and applicability of each literal. Source presence is not runtime enforcement.

Previously the catalog could keep `maxConcurrentRequests = 16` as evidence while changing its reported
`active` value independently. That now fails. So do absent bindings, unsupported expressions, mismatched
Duration units, wrong products, unknown factors, worker-for-request substitutions and claimed runtime bounds.

| Calculation | Source facts | Result | Permitted interpretation |
|---|---|---:|---|
| `CALC-S3-PUT` | 16 request slots × 268435456 input bytes | 4294967296 bytes (4 GiB) | Configured PUT input allowance for one enabled S3 listener/JVM |
| `CALC-S3-PART` | 16 request slots × 67108864 input bytes | 1073741824 bytes (1 GiB) | Configured UploadPart input allowance for that composition |

These are neither observed simultaneous residency nor minimum/maximum heap measurements. They exclude
ciphertext, replay, transient copies, pooled/direct transport buffers, audit events and other providers.
They therefore cannot be used as a complete memory bound or production sizing guidance. The default
16-worker AIO pool happens to have the same number as request admission; its **worker** unit cannot
substitute for **request slots** in this product. No new finite envelope is invented or approved.

## Selected request chain and admitted input scope

The source chain is `S3ApiConfig` / `S3SecurityConfig` -> capacity filter -> secured authentication and
authorization -> authenticated request decoration -> optional SSE -> S3 handler -> object service/storage.
Order values and factory wiring are source evidence, **not** a booted filter-order/profile matrix.

| Boundary | Source observation | Remaining obligation |
|---|---|---|
| Capacity/profile | API defaults enabled; capacity defaults enabled; security defaults disabled. Enabled capacity bypasses `/health`, `/actuator`, `/admin` and descendants. | Actual packaged overrides and disabled/custom compositions; never assign the S3 budget to independent Admin/RPC work. |
| Request vs connection | Non-waiting semaphore admits 16 requests; connection customizer admits 64 physical TCP connections on Boot's main listener only. Rejected connections are disposed; accepted disposal releases once. | HTTP buffering before admission, logger/transport retention and protocol multiplexing are separate resources. |
| PUT / UploadPart | No-copy PUT receives the single limit, or the part limit when both `uploadId` and `partNumber` are present. Declared excess rejects before permit; consumed buffers are counted and excess fails. | Header length is not a reservation for all retained buffers or downstream copies. Per-subscription counting and collector cleanup need terminal evidence. |
| Copy | Copy requests bypass that body's limiter; object/part handlers check source object size separately. | Copy metadata, transfer/retention and failure ownership; do not call the bypass unlimited object-copy acceptance. |
| POST completion | Completion first reads XML as a String and resolves parts; later it sums stored sizes with overflow handling and applies the 256-MiB assembled ceiling. | Body codec/metadata list/cardinality must be bounded before that later check. The assembled-object limit is not a POST-body or part-list allocation limit. |
| GET | Request admission applies, but upload body ceilings do not limit response bytes. | Objects may predate or exceed today's input defaults; encrypted response retention needs its own limit. |
| Request terminal | `doFinally` releases the permit on reactive success/error/cancellation; timeout uses the injected named timer. | Actual audit/storage/kernel termination belongs to its own provider. Timer expiry is not effect completion. |

`filter()` acquires before returning its decorated publisher; it has no local guard around synchronous
`chain.filter` construction failure. This is a review obligation for direct/custom invocation and repeat
subscription, not a demonstrated normal-Spring permit leak: framework defer behavior and actual caller
placement have not been validated in this increment. Convenience constructors still use global
`Schedulers.single`, whereas the factory selects the four-argument named-timer constructor.

## Authentication, replay and SSE are not covered by count-only streaming

- The exact-hash converter defers verification into storage consumption only for a positive-length normal
  object PUT without copy, with absent/identity encoding and no query, blank query or `x-id=PutObject`.
  **UploadPart does not match** that eligibility. Its exact-hash fallback uses `collectList`, per-buffer
  chunks, growing `ByteArrayOutputStream`, a final copied byte array and exchange-cached replay.
- The converter's releases are inside its successful map loop. Correct release of already collected
  pooled buffers on body error/cancel requires Reactor/runtime evidence; an upstream discard hook is not
  automatically a downstream collector guarantee. This review does not claim a measured leak.
- `S3StreamingBody.bounded` limits demand by buffer count (four, with upstream batch three); it does not
  enforce a byte length per buffer. It cannot undo previous aggregation or split the one full encrypted
  object buffer created by SSE.
- SSE PUT collects the complete plaintext, invokes full-array AES-GCM, optionally writes an inspection
  file synchronously, and presents a full encrypted buffer to the handler. GET joins the successful AES256
  response, copies ciphertext and decrypts to a complete plaintext array. KMS envelope construction and
  parsing copy ciphertext too. Cipher/random provider execution and copy residency remain unmeasured.
- SSE's `objectRoute` requires **null raw query**, unlike exact-verifier eligibility. In source, adding
  `?x-id=PutObject` changes SSE selection even though the verifier permits it. Query/copy/multipart/range
  equivalence therefore remains a scoped semantic validation obligation, not demonstrated compatibility.
- Optional inspection calls `createDirectories` and `Files.write` inside the PUT flatMap before the
  handler. No timer, publisher wrapper or later AIO hop converts that call into asynchronous I/O.

The KMS group covers payload envelope methods only. Key-file load, additive rotation, retained key
history, secret migration and full lifecycle remain separate obligations and do not become complete here.
No cryptographic protection is removed, and transform-performance/DEDUP/PARANOID holds are unchanged.

## Mandatory audit has a different lifetime and memory domain

`S3ReactiveAuthorizationManager` awaits an allow/deny append before its decision. Public-access denial
and successful SSE also call `recordAsync`; current reactive security call sites do not call blocking
`record`. The legacy `S3SecurityWebFilter` remains production source but is not created by the current
security auto-configuration. It must not be called unreachable or allowed to redefine the selected chain.

The file sink has **one active append plus at most 1024 queued AuditAppend events**. Only the active
append serializes/base64-encodes/hashes and creates its line buffer. Its resource domains are distinct:

| Domain | What source bounds | What it does not bound |
|---|---|---|
| Request admission | Current reactive requests | Previously admitted audit work after subscriber cancellation |
| Audit FIFO | Queued event count | Event field strings, total encoded bytes, startup file size, partial-write attempt age |
| Shared AIO | Workers and queued Runnables | The sink's queued events, captured buffer bytes, role fairness or reserved terminal work |
| Audit-integrity observer | Previously validated 65536-byte record buffer plus fixed read window | **Not an append limit** on `AuditEvent` or the writer FIFO |

ADR 0092 **intentionally** retains admitted mandatory appends after subscriber cancellation to preserve
chain continuity. That is not an accidental detached subscription and must not be removed merely to
match the request semaphore. It does mean new requests can be admitted while old audit work remains.

Additional reviewed paths remain open, without invalidating narrow existing success evidence:

- Startup `readLastHash`, compatibility `events` and `verifyIntegrity` read the complete file. Source tail
  initialization is not full integrity verification and has no history byte ceiling.
- `record()` explicitly blocks on its reactive counterpart. Interface default `recordAsync` only defers
  a synchronous implementation; the file sink overrides it, but the in-memory implementation inherits it.
- Partial completion with zero written bytes resubmits with no explicit zero-progress/age bound.
- Failure truncates the partial tail synchronously under the writer monitor. If truncation itself fails,
  the failure is suppressed on the reported error and the next append still starts. Safe subsequent
  history/restart under that failure needs semantic evidence; no new failure recovery is implemented.
- The constructor can fail after opening a channel without a local explicit close. `close` rejects queued
  events, closes the channel and expects the active callback to terminate; it does not await that outcome.
- Successful append publishes a write-complete prefix; it does not force the file or claim stable-media
  durability. No rotation/retention/physical deletion authority is added.

### The in-memory fallback is not protected by a test profile

`S3SecurityProperties.auditFile` has no initializer. With security opt-in and no effective nonblank audit
path, **both** profile branches select `InMemoryS3SecurityAuditSink`. Its `CopyOnWriteArrayList` has no
count/byte retention limit; every append and `events()` copy grows with history. Default `close()` does
not clear it. Comments calling it a test fallback do not establish test-only wiring. Actual packaged
external settings must still be checked before describing a particular deployment as using this path.

The retained legacy filter's two-argument constructor also creates an in-memory sink. If explicitly
wired, its highest-precedence order differs from capacity's `+20`; current auto-configuration instead
uses Spring Security's AuthenticationWebFilter. Source presence does not prove runtime activation.

## Shared AIO and reader terminal boundaries

`StorageEngineFilesystemConfig` selects the existing shared 16/256 AIO provider and separate 4/128 reader,
both with bounded array queues and AbortPolicy. `BoundedFilesystemAsyncIoExecutor` counts outstanding and
active wrapped tasks; rejection rolls back its count, delegate completion decrements in `finally`, and
`shutdownNow` unwraps queued tasks for the caller. It neither measures captured bytes nor reconciles the
returned callbacks for their owners. Counter sampling is observation, not transactional termination proof.

Bean destruction names `shutdown`, with no explicit await in those factories. Native interruption, shared
dependent close ordering, partial construction and terminal reservations remain RXD-001/005/006. Qualified
construction is preserved; compatibility filesystem constructors and non-storage-engine audit still select
implicit providers. No new executor, worker split, shutdown policy or native residual is approved.

## Remaining work and evidence

The new groups are `RXB-REQUEST-ADMISSION`, `RXB-REQUEST-WIRING`, `RXB-AUTH-REPLAY`, `RXB-SSE`,
`RXB-KMS-PAYLOAD`, `RXB-AUDIT`, `RXB-AUDIT-FALLBACK` and `RXB-FILESYSTEM-AIO`. Their `budget_gaps`
separate known counts from missing retained bytes, input scope and actual terminal completion. Review them
before choosing per-role numerical envelopes; a `budget_refs` entry is not an enforced provider budget.

The later explicit [RXA-001 approval](reactive-execution-design-approval.json) accepts ADRs 0105/0106 and
PROP-EXPIRY as design, settling RXD-001/003/004. RXD-002/005/006 remain open; source provenance and approved
expiry targets do not fill the other per-provider byte/terminal vectors. This tooling/review increment is not RX-00 closure or S3,
cluster, audit durability, resource-leak, performance or release acceptance. See the [validation receipt](../reports/rx00-request-budget-review.md)
and the [canonical Docker regeneration procedure](reactive-execution-budgets.md#regeneration-and-validation).
