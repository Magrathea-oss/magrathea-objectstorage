# RX-00 finite remaining obligations and reused runtime evidence

**Later focused evidence:** [REQ-RX-014 ownership characterization](rx00-ratis-executor-ownership.md)
attributes one additional retained shared-executor reference to each of four closed control TLS sessions.
This resolves that specific attribution question, not the full L2/L4 batches or the remaining absolute
reference counts. The source-only conclusions and earlier runtime samples below retain their original scope.

**Status: partial.** This is a review/evidence report, not new implementation authorization.
The shared `specs/reactive-runtime-resources.feature` Rule defines the twelve review batches below;
REQ-RX-001..010 retain the inventory/approval contract. No new runner, validator, production code,
dependency change or RX-01 implementation is introduced. Existing failing and passing receipts remain intact.

## Finite scope and stopping rule

The review set is the existing 659-file production snapshot, 125 frozen initial candidates and 145
file-ledger anchors, plus their actual library/runtime dependencies. The original source inventory
already records their identities: do not start a second general scan or treat 12503 syntax scopes
(including fields and types) as 12503 defects or tests. The checked manual catalog still covers
796 scopes in 26 groups / 47 target files / 72 guards; 111 ledger files lack targeted review.
The additional bounded source reads in this report do **not** silently increase those checked counts.

The twelve batches are work organization, not a reduced definition of relevant boundaries. Called
helpers, generated dispatch, field initialization, defaults, optional paths and the 514 non-ledger
files are not excluded. A new runtime-discovered dependency is assigned to the matching batch with
its reason and identity; it is not a reason to restart the whole inventory. A boundary can finish
RX-00 review with an explicitly documented current defect and future-wave disposition. It cannot
finish review with unresolved caller/ownership/budget questions disguised as that disposition.
Runtime remediation and its complete acceptance remain in the owning waves.

## The remaining list

All twelve batches are **open** for their full scope; the covered facts below reduce specific unknowns,
not entire gates. IDs are the obligations in the shared Rule, not new product requirement IDs.

| Obligation / owner | Existing scope and covered evidence | Exact remaining output / completion criterion |
|---|---|---|
| RXD-002/C1 — API/repository maintainers | S3/Admin entry points, metadata/payload stores and query DTOs; request/replay/SSE/AIO source groups exist. Part-store type selection and shared S3/expiry identity pass on A/B/C. | Complete handler-to-service-to-store paths for cache hit/miss, local/cluster and retained legacy profiles. Include ACL, metadata, multipart, enumeration and Admin mutation terminals; record exact scopes and nine execution contexts, not merely class references. |
| RXD-002/C2 — cluster maintainers | Runtime, replica clients/server, voter/consensus adapter and selected authority branches are reviewed. Running data/control resources now have actual identities. | Finish coordinator/artifact source/sink, reconstruction, state-machine/codec/snapshot and generated protobuf dispatch paths. Distinguish eager encoding, subscription, callback and apply threads, with error/cancel/retry/close ownership. |
| RXD-002/C3 — lifecycle/maintenance maintainers | Calendar/budget/composition reviewed; baseline leaves the calendar enabled but not due. Admin listener and pipeline factories receive the bounded source review below. | Trace every registered health provider, catalog/index loader and start/stop adapter through actual collaborators. Include never-started and partial-construction ownership, read-only status and cursor/result effects. No maintenance acceptance is inferred from idle startup. |
| RXD-002/C4 — module/crypto/fault maintainers | Signed-time and several compatibility paths reviewed. No-keyword sources remain owned by RX-00/RX-12. | Finish crypto/transform/fault helpers, inherited and convenience overloads, legacy reset/clear and remaining non-ledger relevance review. Retained pure work needs bounded input/allocation; alleged unused code needs actual reference/profile evidence. Holds do not erase review scope or authorize changes. |
| RXD-005/L1 — runtime maintainers | Actual HTTP/data/Ratis loop families, sharing, callback/producer/probe queues, TLS classes and packaged versions are identified below. | Complete graph/override coverage, including scheduler beans, transient per-call Ratis clients, resolver/offload/timer state and other retained profile selections. Record each owner and alias; do not count delegating wrappers as extra worker pools. |
| RXD-005/L2 — TLS/resolver maintainers | Control and data OpenSSL contexts observed; data channels use direct-address resolution. | Trace DNS-enabled selections, bounded PEM/trust loading, engine/context/native-memory ownership and terminal release. Define missing evidence under handshake failure/reconnect, not a TLS upgrade or DNS test against the loopback-only sample. |
| RXD-005/L3 — observability/security maintainers | File audit selected; actual root ConsoleAppender and no-op trace composition distinguished from optional SDK/exporters. | Complete audit/logger/exporter startup, bytes/overflow/error and drain ownership. Console output has synchronous writes; specify how enabled optional exporters are selected and bounded rather than inventing default production SDK workers. |
| RXD-005/L4 — lifecycle maintainers | Normal single-node close, diagnostic cluster close, ordinary SIGTERM and one Admin bind failure observed. Ratis callback pool remains non-terminated at the delayed sample. | Resolve the specific pool ownership gap; cover late constructor failure, never-started close, and cancel/shutdown with admitted work. State last effect/ownership/uncertainty separately from close return and process exit. A timed idle sample is not universal drain. |
| RXD-006/B1 — request/capacity maintainers | 16 requests, input ceilings and the 4-GiB PUT / 1-GiB part allowance products have checked provenance. | Justify request/body/metadata active, pending, preallocation, copies, retained heap/direct/temp bytes, deadline and protected terminal vector. Input allowance is not a heap budget; include replay, SSE, unknown-length input and response retention. |
| RXD-006/B2 — storage/health maintainers | AIO 16/256, reader 4/128, calendar worker 1/1 and offered health vector are known. PROP-EXPIRY is exact accepted design. | Justify shared-role byte admission/fairness and native/maintenance cancellation, cleanup reservation and shutdown decision limits. Account target-local physical units once; do not extend PROP-EXPIRY to other providers or equate post-effect accounting with pre-effect admission. |
| RXD-006/B3 — cluster/capacity maintainers | 64-KiB frames, 5s selected transfer/read, 1s attestation, per-client retry defaults and actual unbounded queues are distinguished. | Justify per-process/per-peer/per-stream/command counts, queued bytes, codec/state/snapshot retention, retries/age and terminal ownership, including committed-but-reply-lost outcomes. Two peers are not two request slots; max-32 worker configuration is not queue admission. |
| RXD-006/B4 — startup/crypto/observability maintainers | Signed-time accepted-input limits and audit queue are reviewed; EC scheduler's source-only 1/16 declaration is identified below. | Supply justified catalog/key/history cardinality and byte/expansion/CPU/fault/audit/exporter vectors, startup deadlines and terminal reservations. Preserve authenticated output, old-key readability, deterministic replay and mandatory-audit continuation. |

Every budget output must name its unit and aggregation scope, backing evidence/assumption, current
enforcement or implementation gap, pre-effect reservation point, rejection mapping, cancellation owner,
retry policy and terminal uncertainty. Unknown dimensions stay **unknown**, not zero. Numeric review
must reconcile a chosen process memory envelope with retained inputs/copies, queued work, shared
library/native state and reserved cleanup before values can be accepted. No additional value is approved here.

## Evidence already covered: do not repeat it as an initial baseline

The unchanged tested artifact is the wiring-fix JAR SHA-256
`8307e26ac734bddc6cbdd1a87dc1b8b328baea34eff0b14a24c320a9e9650294`.
Its production hashes still match this checkout. This increment **reanalyzes** the preserved `.157`
evidence; it does not claim a new runtime test execution or new HA acceptance. See the
[wiring-fix receipt](cluster-multipart-bean-wiring-fix.md) for the 4 scenarios / 33 steps and ordinary
launcher control. All 98 entries of its sanitized final evidence manifest were reverified.

| Current artifact observation | Scope that is now established | What remains unknown |
|---|---|---|
| One canonical multipart-store candidate and one alias, identical handler/expiry instance in A/B/C | The previous production bootstrap ambiguity is resolved; ordinary `java -jar` also serves exact 8192-byte S3 data and Admin liveness. | Full multipart/failover/soak workflows, not merely startup. |
| HTTP `MultiThreadIoEventLoopGroup`, four children and epoll listener channels | S3/Admin share the same actual group within each sampled JVM. | Every override/profile and its byte/native/shutdown contract. |
| Data gRPC shared two-child epoll worker group; separate one-child server boss group | Both peer clients and server worker path share the worker identity. Producers each expose 1/1 workers with LinkedBlockingQueue; server callbacks expose 2/2 and the same unbounded queue type; probe is 1/16 with AbortPolicy. | Aggregate streams, bytes, demand under overload and true terminal release. |
| Ratis three observed service-server paths | They share one relocated cached callback/TLS executor and their relocated boss/worker groups. The separate Ratis async request executor is core 0 / maximum 32 with an unbounded LinkedBlockingQueue. | Per-call client graph, override matrix and bounded process admission; the two executor roles must not be conflated. |
| Data OpenSslClientContext and OpenSslServerContext; three relocated Ratis OpenSslServerContext identities | Actual TLS-context class selection in this artifact; six captured context identities per cluster JVM. | Outbound Ratis TLS-context coverage, refcounts, native memory and all engine releases. |
| RetryingNameResolver around DirectAddressNameResolverProvider | Data peer resolution for the actual loopback addresses. | DNS cache/query/retry/negative-cache behavior is not exercised. |
| Logback LoggerContext / root ConsoleAppender | An actual synchronous output-capable appender, not a guessed AsyncAppender. | Effective output/encoder byte ceilings, blocked output, complete hierarchy, override/exporter and stop behavior. |

Each cluster workload receipt has 84 resource paths but only 45 distinct identities, including
wrappers and SSL contexts. There are 33 captured executor-service handles, **not 33 independent
pools**. All A/B/C delayed close samples report **32 terminated / 1 not terminated**. The remaining
handle is `resource-182`, reached from the three Ratis service `executor` and TLS negotiator paths;
it has core 0 / maximum 2147483647, SynchronousQueue, zero queued tasks, and both `shutdown=false`
and `terminated=false`. That queue's zero storage is not a finite active-thread admission contract.
The sampled single-node case reports 9/9 terminated; this final artifact's Admin-bind failure captured
only 4/4. Earlier baseline 9/9 bind-failure and 12/12 failed-cluster observations concern different
startup progress/artifacts and must not be substituted here.

The observer sleeps 2000ms after context close before the delayed executor and thread census.
The cluster census still contains daemon gRPC, boundedElastic, parallel and timer threads. Every
application process later exits without forced cleanup; the ordinary launchers exit 143 on requested
SIGTERM. Neither a later process exit nor an empty reflection-error list proves complete resource drain.

## Bounded source conclusions and ownership gaps

### Ratis TLS callback borrowing — L2/L4, future RX-11

The versioned `ratis-thirdparty-misc:1.0.11` source distinguishes these reference owners:

1. `ServerImpl.checkForTermination` returns its callback executor after server transports terminate.
2. `NettyServer.shutdown` closes the protocol negotiator; `serverTls(...).close()` returns its own
   extra executor reference.
3. `ProtocolNegotiators.ServerTlsHandler` separately calls `executorPool.getObject()` in its constructor.
   The complete class stores only the executor, has no corresponding `returnObject` or removal cleanup,
   and passes the executor to SslHandler. This is an additional unmatched borrow in the supplied class,
   not proof that returning the server's or negotiator's own reference balances it.
4. `SharedResourceHolder` schedules destruction after one second **only after the reference count
   reaches zero**; a later get cancels destruction. One second is not a process shutdown guarantee.

`javap -p -c` on the **actual nested library from the tested JAR**, on `.157`, corroborates the handler
constructor borrow and absence of a class-local return/removal implementation. Its identity and complete
disassembly are retained with the JSON receipt. This is a concrete library ownership gap consistent with
the still-live callback pool, not a measured attribution of every retained runtime reference, a permanent
leak/heap-growth certificate or authorization to patch/upgrade gRPC/Ratis. Preserve it under L4/RX-11;
actual reference ownership, pending work and release behavior still require bounded runtime evidence.

### Scheduler outside the observer graph — C3/L1/B4

`StorageEnginePipelineConfig.storageEcReconstructionScheduler()` unconditionally declares
`newBoundedElastic(1, 16, "storage-ec-reconstruction")` with Spring destroy method `dispose`.
The actual scheduler bean class is present in all A/B/C workload bean maps, but absent from their
captured resource graph: the observer selects application objects/ExecutorService roots, not this Reactor
Scheduler bean. This is a known coverage gap despite empty reflection-error arrays. Reactor 3.8.0
initializes an eviction scheduler and `dispose()` requests shutdown; that method alone is not an
awaited native termination contract. No EC reconstruction workload, new pool or performance work is run.

### Admin listener and local key adapter — C1/C3/L4

`AdminServerConfig` defaults to enabled. Its listener sets `running=true` before synchronous `bindNow()`;
a failed bind does not execute a local flag-reset catch. `stop()` calls `dispose()` without awaiting
termination and then clears `running`. The successful idle/bind-failure receipts do not establish a
truthful running flag during failure, concurrent Admin mutation drain or all repeated-start states.
Static routes also delegate packaged resources to Spring; this is not a new external storage-engine API.

`S3KeyManagementAdminConfig` selects `LocalS3KeyManagementAdminAdapter` only for
`s3.security.enabled=true` and `!cluster`, absent another Admin provider. Its status path reads an
immutable published key-ring snapshot; `LocalS3KeyManagementService.status()` is not synchronized and
must not be described as waiting on the rotation monitor. Rotation is subscription-deferred onto global
boundedElastic, then calls synchronized durable additive rotation. Complete cancellation/admission,
ring growth and terminal behavior remain open; cluster Admin liveness never exercises this local-only path.

### Selected console appender — L3/B4

Logback 1.5.21 `OutputStreamAppender.writeOut` allocates encoded bytes before obtaining the write lock;
`writeBytes` locks and directly writes to the OutputStream, flushing if enabled (source default true).
`ConsoleAppender` selects a console stream. No asynchronous admission queue, byte ceiling or request-
thread isolation follows from this selected appender. Actual flush overrides and pathological output
behavior are not sampled, and mandatory file audit is a separate lifetime/authority contract.

RefactorKit's corrected installed distribution was checked against all 214 manifest hashes. Bounded
class/member lookups succeeded; its `StorageEnginePipelineConfig` reference query returned no references
although the running bean map contains the configuration and scheduler. This directly demonstrates why
lexical reference absence cannot prove Spring unreachability. Source reads, source-JAR entry hashes and
packaged bytecode evidence are retained; no further RefactorKit change is made.

## Next executable review order and validation scope

Continue L4's specific Ratis/TLS ownership question together with L1's known scheduler/transient-client
gaps, then C1/C3's uncatalogued listener/terminal paths. Use the existing shared requirement and real
packaged harness if additional lifecycle observations are needed; do not broaden this into a replacement
runtime observer framework. Complete C2/C4 and the corresponding B vectors from exact dependencies,
not invented pool counts. Full HA 050/051/052/055, physical expiry 057 and performance remain separate.

The shared Ability was refreshed before this review; its executable scenario steps and runners are
unchanged. No additional standalone test or production mechanism is added. Docker documentation
regeneration and the existing inventory/API-report contract suite validate the changed reporting inputs
on `.157`; they do not rerun or upgrade the historical packaged runtime evidence.

Final reporting validation passed in `/home/paperboy/workspace/.tmp/rx00-obligations-validation-ki9mRlWO`:
**30 existing Cucumber scenarios / 156 steps**, no failures/errors/skips, 16-project reactor. Docker
source export, all three freshness checks, Docker/host inventory byte comparison, source hygiene,
layering and actionlint exit 0. Input: 1801 files, archive SHA-256
`4f0108f92fdc78e833b07f4878879d03804454eb6b42488d03ea0d1c30109b8f`.
Only the two changed Docker-generated reports differ from that input during validation; all other
inputs match. The validation evidence archive is SHA-256
`d74836a382099a1dab815ed2bae4058648f681fd4a486b862c5fdceb34f82909`, with 42 manifest entries
verified after transfer. The raw library-source archive is SHA-256
`75cfe902fed73734217de8161d5f335f5539603ee991adb8ed9d3467bf1a2f70`; packaged bytecode evidence is
`988803e3c3002dfe167254f7da90646d4f8116112c968a8af398d9f019ac2853`.
Evidence resides under `/home/paperboy/workspace/.tmp/objectstorage-rx00-obligations-53ccd84c/`.

This final paragraph and the [JSON receipt](rx00-remaining-obligations.json) are finalized after the
reporting validation. Production/test/harness sources, accepted ADRs, RXA-001, numerical observations
and `PLAN.md` remain unchanged. This is the finite-list/evidence-reconciliation increment, not
completion of the twelve batches or RXD-002/005/006, and not a new packaged runtime acceptance.
