# ADR 0086: Spring-owned asynchronous payload write completion

- Status: Accepted and validated for the declared local payload slice; verifier allocation refined by ADR 0087
- Date: 2026-08-10
- Requirement: `REQ-PERF-032`
- Supersedes: ADR 0070/0076/0081 only for local payload/checksum force and their parent-directory force

## Context

The local streaming writer used Spring `DataBufferUtils.write(Publisher, Path, ...)`, which opened
and closed an `AsynchronousFileChannel`. Production code then reopened the temporary payload,
forced it, read its size, reread it for SHA-256 verification, wrote and forced a checksum sidecar,
renamed both files, and forced the parent directory. The force and later filesystem operations were
wrapped with `Mono.fromCallable(...).subscribeOn(Schedulers.boundedElastic())`.

That mechanism had Java-level ordering tests but no controlled power-loss or storage-cache evidence.
A force call is therefore not reported as measured durability. The product vision now establishes
Spring asynchronous write completion as the first observable baseline and defers stronger
stable-media behavior until it is backed by real failure evidence.

Spring Core exposes `DataBufferUtils.write(Publisher<DataBuffer>, AsynchronousFileChannel)` as a
cold `Flux<DataBuffer>`. The application can compose that publisher into its returned chain rather
than starting a detached subscription or moving the write through `subscribeOn`.

## Decision

1. `FileSystemStorePort` owns one `AsynchronousFileChannel` for each temporary local payload and
   passes it to `DataBufferUtils.write(source, channel)`.
2. `Flux.using` ties channel open/close to the owning WebFlux subscription. `FileSystemStorePort`
   contains neither `subscribe()` nor `subscribeOn()`; write-root creation occurs at adapter
   construction rather than through a request-time scheduler wrapper.
3. Each buffer emitted after Spring reports write completion is released exactly once. Discarded
   buffers retain an explicit release hook, and error/cancellation closes the owned channel.
   Controlled pooled-Netty-buffer tests cover both an in-flight cancellation and asynchronous error.
4. S3 completion remains downstream of the completed Spring write. Incoming size and SHA-256 are
   measured incrementally during the same source subscription.
5. The complete temporary payload is still asynchronously reread and SHA-256 verified before
   visibility publication. The first implementation used Spring 64 KiB DataBuffers; ADR 0087
   subsequently reuses one bounded JDK ByteBuffer. This is observed byte-integrity checking, not a
   power-loss claim.
6. The checksum sidecar is also written through the composed Spring channel publisher.
   `AtomicChunkWriteProtocol` then atomically renames checksum followed by payload, but performs no
   payload/checksum `FileChannel.force` and no parent-directory force. Atomic rename remains the
   runtime visibility boundary only.
7. The baseline is explicitly named **Spring write completion**. It does not claim stable-media,
   storage-controller, cache-flush, or power-loss durability.
8. ADR 0088 later migrates immutable manifest byte writes to caller-owned asynchronous completion
   plus atomic visibility. Latest-reference, capacity, JSON, multipart, retirement, and manifest-read
   paths still contain older forced/blocking mechanisms. They remain transitional and prevent a
   claim that the whole PutObject path is end-to-end asynchronous. Each migration is requirement-first.

## Validation

- `FileSystemInterruptedWriteFaultInjectionTest` proves one source subscription, completed write
  visibility, exact readback, interrupted-write isolation, and recovery cleanup.
- `FileSystemDurabilityTest` proves checksum-first/data-last atomic visibility without force.
- The storage infrastructure reactor passes 100 tests with zero failures/errors, including two
  controlled pooled-buffer cancellation/error lifecycle tests.
- The Phase 3 static architecture runner executes 19 applicable scenarios with zero failures and
  proves caller-owned channel composition, no application subscription/scheduler in the adapter,
  explicit buffer release, no artifact force, asynchronous persisted-byte verification, and truthful
  durability classification.
- Broad single-node WebTestClient passes 234 applicable scenarios; signed AWS CLI upload/filesystem
  suites pass 9+4 applicable scenarios; the packaged Spring-context normal-restart test passes 1/1;
  repository infrastructure passes 40/40.
- Clean MinIO-first matched evidence at `0d5ff5a` passes with zero request/integrity/OOM/restart
  failures: 274,336 / 326,248 operations, PUT ratios 2.151–5.340, and GET ratios 0.865–1.196.
  Result SHA-256 is `f173e1674c9fc874ccbcf68886a0fbe50360979295fa943215d7633754027c37`;
  evidence-manifest SHA-256 is `6d31082c6ae2e12630f3b4387bcb7c921360e358b87999802de5267044ebe6b0`.
  The PUT result is worse than ADR 0085 in several phases, so no improvement is claimed; ADR 0087
  addresses the observed per-block verifier allocation separately.
- `REQ-PERF-032` is implemented and validated for this declared write-completion contract.
  Forced/blocking publication in separate metadata adapters remains broader follow-up scope.

## Consequences

- Local payload streaming follows the Spring publisher lifecycle directly and removes one
  close/reopen/force sequence plus artifact parent-directory force.
- `REQ-FS-007` and `REQ-FS-008` return to `not-implemented`; Java mechanism tests are no longer
  represented as real power-loss evidence. `REQ-PERF-027` is deferred with the strict mode.
- A normal process restart can still be observed and tested, but it must not be relabeled as sudden
  power-loss durability.
- Existing ADR 0070/0076/0081 evidence remains historical for the implementation that produced it;
  it is not current-product durability evidence after this decision.
