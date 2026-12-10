# RX-00 library and selected-profile execution review

**Source review with partial packaged observations.** This closes specific unknowns about declared
dependency scope and library defaults; it does not close RXD-005 or approve those defaults as execution budgets.
The [historical resource baseline](../reports/rx00-runtime-resource-baseline.md) observes single-node
resources and an Admin bind failure, and reproduces duplicate cluster part-store injection. The
[scoped wiring correction](../reports/cluster-multipart-bean-wiring-fix.md) replaces the extra factory
with an alias on the same store. REQ-RX-011..013 also exercise running cluster resources and ordinary
packaged startup. The production delta from `53ccd84c` is limited to that Spring registration. The [source/dependency receipt](../reports/rx00-library-source-evidence.json)
records exact versions, scopes, source-JAR and entry SHA-256 values. No third-party source is copied into
production or committed as a generated frontend asset.

## Resolution method and limits

On `.157`, an isolated copy of the hash-verified previous RX-00 archive resolved:

```bash
mvn -B --no-transfer-progress -pl bootstrap-application -am dependency:tree \
  -DoutputType=json -DoutputFile=target/rx00-dependencies.json
mvn -B --no-transfer-progress -pl bootstrap-application -am dependency:sources \
  -DincludeGroupIds=org.apache.ratis,io.grpc,io.projectreactor,io.projectreactor.netty,io.netty,io.opentelemetry,ch.qos.logback
```

Both commands exited 0. Bootstrap's dependency tree, not just the root dependency-management table,
determines the scopes below. The source evidence follows factories into implementations where needed:
notably Ratis's method named `newCachedThreadPool` is **not** the unbounded-thread JDK factory when its
maximum parameter is 32. It instead has an unbounded pending queue. Name matching alone would get this wrong.

An initial attempt to combine compilation with dependency inspection failed first because Node/npm was
not on that shell's PATH, then because skipping exec left no frontend distribution for Ant to copy. Those
are failed packaging-related invocations, not passing build evidence. Dependency-only goals require neither
host-generated static resources nor a running backend. Final Java/component validation is recorded separately.

## Actual module/library boundaries

| Family | Resolved identity | Selected-composition consequence |
|---|---|---|
| Application data gRPC | `io.grpc:*:1.82.2`, including `grpc-netty-shaded` | `GrpcReplicaClient` uses this core with shaded transport. It is distinct from Ratis's relocated gRPC classes and from HTTP's unshaded Netty. |
| Consensus | Ratis `3.2.2`, `ratis-thirdparty-misc:1.0.11` | Own relocated gRPC core/default resources. Do not assign data-plane gRPC version/budgets to this stack. |
| Reactive execution | Reactor core `3.8.0` | Default/global scheduler sites remain part of RX-00; finite thread count alone is not a retained-byte or cancellation contract. |
| HTTP transport | Reactor Netty `1.3.0`, unshaded Netty `4.2.7.Final` | Loop resources differ from the data and consensus gRPC transports. Native/classifier dependencies do not mean every native transport is active. |
| Tracing | OpenTelemetry API/common/context `1.55.0` in compile scope; SDK trace/common/testing/metrics/logs are **test scope** in the bootstrap tree | `StorageEngineObservabilityConfig` returns a no-op when no `Tracer` is injected. Do not invent a default production BatchSpanProcessor/exporter queue from test dependencies. Custom injected SDK/exporter composition remains in scope. |
| Logging | Logback classic/core `1.5.21` | Dependency presence does not establish async appenders, finite queues or non-blocking console/file output. Configuration and terminal drain remain pending. Mandatory security audit is a different provider. |

## Default values and factory behavior actually traced

Source-entry paths below are inside the versioned source JARs in the receipt. Values are library defaults
unless the application override column says otherwise. They are not JVM-wide limits or measured topology.

| Boundary / source | Observed default or factory | Application override / remaining gap |
|---|---|---|
| Reactor `reactor/core/scheduler/Schedulers.java:82–123` | `defaultPoolSize` falls back to available processors; boundedElastic falls back to **10 × available processors**, **100000 pending tasks per backing thread**, virtual-thread mode false | The 52 global sites do not all share the explicit 16/256 filesystem AIO budget. Queue bytes, retained work and terminal reservations remain unresolved. Do not multiply defaults into a claimed observed thread count. |
| Reactor Netty `reactor/netty/resources/LoopResources.java:41–74` | HTTP workers `max(availableProcessors,4)`; selector default `-1` means no separate selector, not a negative thread budget; quiet period **2s**, shutdown timeout **15s** | System-property overrides and actual Spring/Reactor resource ownership need packaged proof. These waits do not prove all in-flight native operations have terminated. |
| Netty `io/netty/util/concurrent/SingleThreadEventExecutor.java:57–58` | Default pending task setting `max(16, Integer.MAX_VALUE)` | A representational maximum is not a useful application admission envelope. Concrete event-loop queue overrides and retained bytes remain to trace; this is not automatically a bound on every Netty queue. |
| Data gRPC `io/grpc/internal/ManagedChannelImplBuilder.java:110–191` and `GrpcUtil.java:557–600` | Callback and offload pools default to shared **JDK cached threads**; shared scheduled timer has one core; channel idle timeout **30 minutes**; retry-buffer defaults **16 MiB/channel**, **1 MiB/RPC** | Client builder supplies no executor/offload override. The server explicitly supplies its own callback executor. Retry buffer ceilings are not total-stream memory or proof that a configured retry policy is active. |
| Ratis relocated `org/apache/ratis/thirdparty/io/grpc/internal/{ManagedChannelImplBuilder,GrpcUtil}.java` | Separate default shared cached callback/offload resource and retry-buffer defaults in its own relocated classes | These are not the application's data gRPC executor. Repeated per-command client construction/close remains a resource-lifecycle concern. |
| Ratis `org/apache/ratis/client/RaftClientConfigKeys.java:45–100` | Client RPC request timeout **3s**; async outstanding request default **100 per client** | `SingleNodeRatisVoter.baseProperties` overrides **server** request timeout to 2s, not this client key. Current adapter uses synchronous `io().send*` and creates a client per call: 100 cannot be cited as a process-wide outstanding-command limit. |
| Ratis `GrpcConfigKeys.java:192–217`, `GrpcServicesImpl.java:159–164`, `ConcurrentUtils.java:108–127` | Async server executor cached=true, maximum=**32**; factory uses core **0**, max **32**, keepalive **60s**, **unbounded LinkedBlockingQueue** | Do not describe this as either 32 guaranteed workers or the ordinary JDK cached pool. The queue/byte budget and each instantiated service executor remain separate from the maximum thread parameter. |
| Ratis `GrpcConfigKeys.java:297–310` | Message-size literal **64MB**, flow-window literal **1MB** | Neither is the desired finite multipart query page or a bound on retained control state/codec copies. Existing aggregate responses and `writeUTF` snapshot limits remain separate risks. |
| JDK factories selected by `GrpcReplicaClient` / `GrpcReplicaServer` | One single-thread producer per client; server fixed pool **2**; all use unbounded pending queues. Scheduled server timer has an unbounded delayed queue | `ReplicaTransferLimits.queueCapacity=1` is not used as these queue capacities. Fixed three-node composition creates two peer clients per node; it does not bound the number of queued operations. |
| `GrpcReplicaServer` probe worker | Explicit **1 worker / 16 queued / AbortPolicy** | This finite probe queue is preserved. It is not a byte bound for arbitrary metadata nor a certificate for TLS startup, transport loops, normal callbacks or shutdown. |
| `ClusterProfileProperties.Deadlines` | Actual composition defaults: transfer **5s**, read **5s**, attestation **1s**, slow acceptance zero | Distinguish these from `ReplicaTransferLimits.maximumRpcDeadline=5 minutes`. The maximum retry count field is not read by the data client; it is not one enforced application retry. |

The original `grpc-netty-shaded` source artifact did **not** contain the requested transport Java entries.
The subsequent Docker-packaged artifact independently identifies embedded Netty versions through their
version-entry bytes: application gRPC **4.1.133.Final**, Ratis **4.1.130.Final**, HTTP **4.2.7.Final**.
This is packaged provenance, not an inference from HTTP dependencies or proof of live cluster selection.
The real single-node sample identifies shared S3/Admin HTTP loop ownership, AIO/read/calendar pools,
Logback appenders and a selected file-audit bean. After the bootstrap correction, the narrow cluster
sample also distinguishes actual data/control TLS-context subclasses, shaded and relocated gRPC resources.
That sample is not general DNS/TLS qualification. DNS cache/query, TLS native memory, shared scheduler
internals and logger/exporter drain remain open.

`GrpcServicesImpl.closeImpl` first calls each server's `shutdownNow`, then **no-argument
`awaitTermination()`**, before `ConcurrentUtils.shutdownAndWait(executor)` on the non-interrupted path.
The application lifecycle deadline is not a bound on that synchronous call. This source finding must
remain distinct from the successful, idle single-node context close and from a physical-drain contract.

## Post-fix runtime and ownership reconciliation

The [remaining-obligations report](../reports/rx00-remaining-obligations.md) reanalyzes the preserved
post-fix JAR `8307e26a` evidence rather than claiming another runtime run. It establishes actual data
worker/client sharing, three Ratis service-server paths sharing relocated callbacks/loops, and separate
max-32 Ratis async-request versus cached callback pools. All sampled cluster TLS contexts are concrete
OpenSSL subclasses. Outbound Ratis TLS, DNS and native lifetime remain additional coverage.

After the 2000ms observation delay, each A/B/C close receipt reports 32/33 captured executor handles
terminated. The remaining Ratis callback/TLS executor is still neither shutdown nor terminated;
zero SynchronousQueue capacity does not cap active cached threads. Normal process exit is not a drain
certificate. The versioned ServerTlsHandler source and disassembly from the actual nested library
show a separate executorPool borrow with no class-local matching return; server/negotiator returns
balance their own references, not that extra borrow. This concrete ownership gap is consistent with
the runtime sample; REQ-RX-014 subsequently confirms one retained reference per controlled closed TLS session through
[real three-JVM ownership characterization](../reports/rx00-ratis-executor-ownership.md). The positive
counter persists after all listener transports terminate, at close and the 2s/10s samples, with no
scheduled destruction. Total retained-reference attribution and corrective acceptance remain L4/RX-11,
not an authorized library patch or dependency upgrade.

The actual storageEcReconstructionScheduler bean is outside the observer's selected resource roots;
its source-only 1/16 boundedElastic declaration and dispose hook do not prove captured termination.
The actual root ConsoleAppender writes encoded bytes synchronously under OutputStreamAppender's lock;
its source default flush setting is not an observed override or a byte/backpressure contract. Nine
new source entries and the exact packaged handler bytecode are hash-bound in the linked report receipt.

## Selected caller/profile/terminal review

This library/cluster review initially attached **11 source-bound groups to 100 exact AST scopes**.
The [manual review registry](reactive-execution-reviewed-boundaries.json) grew to **19 groups / 306
scopes** in the [request/audit budget review](reactive-execution-request-budgets.md), then **26 groups / 797
scopes** in the [lifecycle continuation](reactive-execution-lifecycle-review.md), with **796** remaining
after removing the duplicate bean factory. The original groups cover expiry/reclaim/authority/logical deletion, Spring cluster wiring,
cluster construction/lifecycle, data client/server, inherited part operations, retained legacy multipart
and optional observability. Java and governing POM hashes prevent silently reusing those observations
after source/dependency declaration changes. This is manually traced source evidence, not compiler-resolved
virtual dispatch or a real Spring boot/profile matrix.

Important resolved distinctions:

- `SystemHealthMaintenanceConfig` requires `storage-engine`; expiry beans also require `cluster`.
  `ClusterProfileConfiguration` requires both, and selects the **seven-argument** runtime constructor.
  The normal local object repository requires `storage-engine & !cluster`.
- `S3MultipartHandler` calls the `MultipartUpload` overloads on the injected part store. In cluster these
  execute the `ClusterS3MultipartPartStore` overrides through the bootstrap reclaim subclass. Its implicit
  protected superclass constructor sets null roots and **does not call filesystem provenance loading**;
  it must not be mistaken for the public path-taking constructor.
- The `filesystem-multipart` adapter remains a real profile-selected legacy bean. It creates its directory
  in the constructor, reads whole JSON per upload, scans all JSON files before bucket filtering and has a
  synchronous reset. It has **no retained upload map or reload method** in this revision. Removal still
  needs caller/profile evidence; a legacy profile name is not proof of test-only isolation.
- Existing `ClusterNodeRuntime.start` failure cleanup is preserved. The remaining constructor gap is later
  failure after clients are created, outside the client-construction catch; server constructors also create
  executors before TLS/build succeeds. `awaitTermination(5s)` return values are ignored, and executor
  `shutdownNow` without completion is not a proven drain.
- `Mono.using` releases expiry scan/fence ownership on cancellation, but does not prove that a synchronous
  Ratis call or delayed native effect has stopped. Callback/result telemetry remains unable to report this
  distinction accurately; a future typed cycle result must do so.

## Remaining decision and validation gates

Accepted [ADR 0105](../adr/0105-bounded-cluster-multipart-expiry-and-physical-convergence.md) places authoritative
paging, trusted idle-age eligibility and physical convergence in future RX-01. Accepted
[ADR 0106](../adr/0106-explicit-linux-jdk-native-execution-residuals.md) defines the platform residual policy
without approving any individual site. [RXA-001](reactive-execution-design-approval.json) records explicit
user design approval, including PROP-EXPIRY. Implementation was separately undertaken; the fixed-topology `REQ-CLUSTER-057` workflow has since passed its shared WebTestClient/AWS CLI recovery acceptance (2026-10-21). This does not close RX-00 or certify unrelated RX-01 runtime boundaries.

Still open: remaining scopes/profile combinations, concrete shaded transport/DNS/logging and optional
exporter resources, complete active/queued/retained-byte/terminal budgets and selected-profile lifecycle evidence. No historical S3/cluster support status is promoted by this source review.
