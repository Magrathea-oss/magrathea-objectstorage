# Local filesystem persistence and durability evidence

ADR 0086 governs the current single-node `storage-engine` payload baseline; ADR 0088 refines
immutable-manifest publication; ADR 0089 introduced asynchronous latest-reference publication, and
ADR 0091 supersedes its dedicated-executor decision for successful replacement. None describes
Ratis/cluster replica semantics or claims stable-media power-loss durability.

## Current Spring write-completion contract

For a local payload, Magrathea:

1. creates one caller-owned `AsynchronousFileChannel` for a unique temporary path;
2. returns/composes Spring `DataBufferUtils.write(source, channel)` under the owning WebFlux
   subscription—application code starts no subscription and applies no `subscribeOn`;
3. releases each buffer after Spring reports its write completion and closes the channel on
   completion, failure, or cancellation, including controlled pooled-buffer paths;
4. calculates incoming length and SHA-256 during that same source subscription;
5. rereads the completed temporary file through a caller-owned asynchronous channel, reusing one
   64 KiB ByteBuffer for the complete incremental SHA-256 pass, and compares it with the incoming
   digest;
6. writes the checksum sidecar through the same composed asynchronous-channel lifecycle;
7. atomically renames checksum first and payload last as the runtime visibility point; and
8. asynchronously writes and atomically publishes the immutable manifest; and
9. serializes the same-key latest-reference mutation through a bounded reactive lease, writes its
   deterministic bytes through one caller-owned asynchronous channel, and atomically publishes it
   before completing the S3 request.

The payload, checksum, and their parent directory are not forced. Completion means that Spring's
asynchronous write operations completed; it does not mean that controller caches or media survived
an abrupt loss of power.

## Required runtime filesystem behavior

The current visibility protocol requires Linux same-filesystem, same-directory
`StandardCopyOption.ATOMIC_MOVE`. Unsupported atomic movement fails the operation rather than
copying a partially visible payload. Atomic rename is a reader-visibility property, not power-loss
evidence.

Validate normal process restart, exact readback, checksum rejection, cancellation cleanup, and
interrupted-write recovery on the deployment filesystem. Report those outcomes by name; never
rename ordinary restart evidence as a storage-cache or sudden-power-loss rehearsal.

## Current immutable-manifest visibility contract

ADR 0088 wraps the complete deterministic checksum-bearing manifest bytes in one ByteBuffer, writes
them through one publisher-owned `AsynchronousFileChannel`, validates exact completion, invokes the
existing fault boundary, and then performs a same-directory atomic rename before cache installation.
Completion, error, and cancellation close the channel. Request-time manifest publication performs
no temporary-file or parent-directory force. Manifest integrity and normal restart remain tested;
power-loss survival is not claimed.

## Current latest-reference visibility contract

ADR 0089 rebuilds exact current-reference, liveness, and committed-size snapshots from one startup
scan. Same-key read-compose-write uses a bounded cancellation-aware reactive lease without parking a
worker. ADR 0091 removes the additional `BoundedReferenceIoExecutor` from successful replacement:
deterministic UTF-8 bytes complete through one reactive-chain-owned `AsynchronousFileChannel` using
the JDK provider directly, and exact completion precedes same-filesystem atomic replacement and
process-snapshot update without `subscribeOn`, `publishOn`, or an application executor hop. Channel
scope still owns completion/error/cancellation close and unpublished-temp cleanup. Reference deletion
remains outside this successful PutObject slice on its blocking boundary. No reference file or parent
directory is forced, and this does not claim that JDK open/rename/delete calls are non-blocking.

## Transitional metadata mechanisms

Manifest reads, JSON metadata, quota/rejection records, multipart parts, and physical retirement
still contain blocking scheduler wrappers or pre-ADR-0086 file/directory force helpers. They support
existing tested process/restart behavior but are transitional and do not establish measured
stable-media durability. Migrate them requirement-first to composed asynchronous or another
evidence-backed persistence boundary.

Historical ADR 0070/0076/0081 tests and benchmark packets remain revision-bound traceability. Their
mechanism results do not describe the current payload path. `REQ-FS-007`, `REQ-FS-008`, and
`REQ-PERF-027` are `not-implemented` for the current product baseline.

## Background obsolete-generation retirement

ADR 0073 allows overwrite/delete acknowledgement before physical byte deletion. Four
`storage-artifact-retirer-*` workers share a finite queue (default 256). Prepared or active read
leases defer deletion; startup reconciliation discovers obsolete manifests and legacy markers.

Temporary physical amplification is expected. Do not manually remove manifests, payloads,
checksum files, or legacy pending markers. Performance evidence reports exact post-phase
reference/manifest/payload convergence separately from timed request phases.

## Failure handling

A failure before payload rename leaves an unpublished temporary artifact and no S3 success.
Checksum-first/data-last publication lets recovery distinguish an interrupted sidecar from a
visible payload. Cancellation closes the asynchronous channel and performs best-effort cleanup;
startup scanning handles survivors.

A latest-reference adapter can still report post-move uncertainty when the namespace operation
reports failure after visibility; it rereads authority in the owning reactive continuation before
updating snapshots. Treat that response as retryable and do not manually delete referenced
generations.

## Validation status

`REQ-PERF-032` is `implemented-and-validated` for the declared write-completion contract:

- focused Spring-write/fault/pooled-lifecycle tests: 10/10 pass;
- storage infrastructure: 100/100 pass;
- Phase 3 static architecture: 19 applicable pass;
- one source subscription and exact completed-write readback are covered;
- persisted temporary-byte SHA-256 verification remains covered;
- broad WebTestClient: 234 applicable pass;
- signed AWS CLI upload/filesystem suites: 9+4 applicable pass;
- packaged normal Spring restart: 1/1 passes;
- repository infrastructure: 40/40 passes.

Controlled in-flight pooled-buffer cancellation and asynchronous-error release pass. Clean
MinIO-first evidence at `0d5ff5a` also passes with zero failures, 274,336 / 326,248 operations, PUT
ratios 2.151–5.340, and GET ratios 0.865–1.196. This validates the contract but does not establish a
performance improvement.

`REQ-PERF-033` is `implemented-and-validated`: storage infrastructure 103/103, focused
write/fault/pooled lifecycle 13/13, static Phase 3 20 applicable, broad WebTestClient 234+9+7
applicable, signed AWS CLI 9+4, repository 40/40, and normal restart 1/1 pass. Clean MinIO-first
revision `539330d` also passes with zero failures and exact convergence; profiling-only sampled
`HeapByteBuffer.<init>` weight falls 93.69%. This validates the reusable-buffer lifecycle/allocation
contract, not power-loss durability or a causal PUT improvement.

`REQ-PERF-034` is `implemented-and-validated`: manifest atomic/integrity/lifecycle tests 12/12,
storage infrastructure 106/106, static Phase 3 21 applicable, broad WebTestClient 234+9+7
applicable, signed AWS CLI 9+4, repository 40/40, and normal restart 1/1 pass. Clean MinIO-first
revision `988327b` also passes with zero failures and exact convergence. Profiling confirms manifest
temporary-file force leaves the reported top paths, while total force/allocation remains variable;
no causal improvement follows.

`REQ-PERF-035` is `implemented-and-validated`: focused latest-reference lifecycle/concurrency tests
pass 14/14, repository infrastructure 39/39, static Phase 3 22 applicable, shared WebTestClient Phase
1/2 9+7 applicable, and shared AWS CLI Phase 1/2 9+4 applicable. A clean-tree-equivalent dedicated-
host MinIO-first packet also passes 2 applicable scenarios with zero failures, exact 249-reference/
manifest/payload convergence in 17 ms, PUT ratios 1.182–4.046, and GET ratios 0.714–1.909. It
characterizes the current gap only: the preceding packet ran on a different host, so no causal or
cross-revision throughput magnitude follows. Retirement, multipart, and other forced/blocking
metadata adapters remain broader follow-up scope.

Current exact revision `f798390b` refreshes `REQ-PERF-029/031/034/035` against descriptor-aware
manifests and the shared filesystem AIO provider. One current manifest byte sequence is checksum-
verified and parsed into a bounded aggregate snapshot containing optional COMPRESS/CRYPT inverse
metadata; descriptor-aware bytes still complete through one asynchronous channel before atomic
visibility; latest-reference replacement uses the shared executor only as its JDK channel provider.
Storage infrastructure 133/133, repository 52/52, and complete static architecture 25 selected / 67
filtered pass. See ADR 0065 and the checksummed snapshot evidence packet. Controlled power-loss
evidence is absent by design; a future strict mode must define and validate real failure outcomes
before it can make a durability claim.
