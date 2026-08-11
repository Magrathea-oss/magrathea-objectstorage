# ADR 0092: Provider-owned asynchronous security audit append

- Status: Accepted and validated for the declared local file-audit slice
- Date: 2026-08-10
- Requirements: revised `REQ-SEC-022`, `REQ-PERF-038`
- Supersedes: ADR 0063's application-owned `s3-audit-writer` Scheduler decision
- Superseded in part by: ADR 0094 shared bounded filesystem AIO ownership
- Follows: ADR 0091 successful PutObject scheduler-boundary removal

## Context

The signed S3 request path awaited `FileS3SecurityAuditSink.recordAsync` before authorization or
security-filter completion. The sink wrapped a synchronized blocking `FileChannel.write` in one
application-owned bounded-elastic Scheduler named `s3-audit-writer`, then dispatched completion
again through `Schedulers.parallel()`. Its one worker and 1,024-task queue preserved hash-chain
order and bounded saturation, but every allowed signed PutObject paid application queueing and two
scheduler boundaries before storage began.

The audit contract still requires one exact append order, a SHA-256 chain derived from the last
successfully written record, visible saturation, no per-event force, startup tail recovery, and
fail-closed propagation to the owning reactive request. Removing the Scheduler must not permit
concurrent line interleaving, detached subscription, unbounded buffering, partial-tail reuse, or
silent audit loss.

`AsynchronousFileChannel` provides completion callbacks through the JDK provider. This does not make
Linux filesystem I/O thread-free or prove stable-media durability; it removes the additional
application Scheduler/ExecutorService boundary.

## Decision

1. `FileS3SecurityAuditSink` opens one `AsynchronousFileChannel` directly through the JDK provider
   with `CREATE` and `WRITE`. It tracks explicit append offsets instead of `APPEND` mode.
2. `recordAsync` is a cold `Mono.create` publisher. Subscription admits one `AuditAppend` to a
   monitor-protected finite FIFO: one active append plus at most 1,024 queued appends. Excess work
   fails immediately with `RejectedExecutionException`.
3. Only the active append derives its serialized fields and next SHA-256 from the cached successful
   chain tail. One ByteBuffer is reused across partial callbacks, and the next append starts only
   after exact completion updates the committed offset and hash.
4. A failed append truncates any partial tail back to the last completed offset before the next
   queued append starts. Failure is propagated to the owning subscriber.
5. Downstream cancellation does not tear or reorder an already admitted mandatory audit append; the
   finite queue completes it to preserve audit continuity. A cancelled subscriber receives no false
   completion signal.
6. The source declares no application `Scheduler`, `ExecutorService`, `ThreadPoolExecutor`,
   `subscribeOn`, `publishOn`, or detached subscription for audit append.
7. Synchronous `record` remains an explicit compatibility API and waits on `recordAsync`; production
   reactive security sources continue to call only `recordAsync`.
8. Synchronous inspection, integrity verification, and clear operations require an idle append
   queue. Close rejects queued work, closes the channel, and lets an in-flight callback fail closed.
9. Startup still reads the existing chain tail once. No event performs file/directory force, and no
   sudden-power-loss claim is introduced.

## Validation

Requirements-first validation passes:

- `FileS3SecurityAuditSinkAsyncTest`: 4/4 for 64 ordered provider-owned appends with an exact valid
  hash chain, deterministic finite-queue rejection without an application executor, admitted-write
  completion after subscriber cancellation, and one-buffer partial-write completion;
- EP-1 security services Ability: 19 applicable scenarios, zero failures, including startup
  snapshots, source boundary, finite queue evidence, and asynchronous audit composition;
- signed security WebTestClient: 15/15; and
- real AWS CLI security: 15/15.

At the user's explicit direction, exact source revision
`8cb3a16cefa9f82b27d8c26763c8970f7e2451a1` subsequently completed the MinIO-first matched
runner on authorized host `pop@192.168.5.161`: 14 examples were discovered, 2 executed, 12
filtered, and zero functional, integrity, OOM, restart, representation, cleanup, or redaction
failures occurred. The packet is deliberately rejected as quantitative evidence because unrelated
PID 53064 `llama-server` remained present in all 87 five-second external samples at 171–178% CPU
and 19.3–19.5% memory. Result SHA-256 is
`e78a7a2499136fe547801d8767a722ad6cab17aca8a047e38f7564cb4cf069db`; evidence-manifest
SHA-256 is `2c80aa1e90faec06b392317d8c9be701e2cb4f50b868949d072953e078c03426`. This establishes
functional runner completion only: no throughput, p99, CPU, allocation, parity, cross-revision, or
causal improvement is claimed for this ADR.

A separate 185-second profiling-only thread audit at exact revision
`bb8616074c921d0fadfbc92a19bad6f60c85698f` sampled no filesystem native method on a
`reactor-http-*` event-loop thread. Audit, payload, verification, manifest, and reference AIO share
the JDK provider boundary; the recording started 33 unnamed default-AIO workers. This is sampled
thread-placement evidence only, not proof of thread-free I/O, a bounded provider pool, or a
performance improvement. Raw recording data was deleted after sanitized aggregation.

## Consequences

- The normal signed PutObject chain no longer enters an application-owned audit worker or a parallel
  completion scheduler before storage admission.
- Hash-chain order, exact append completion, finite backpressure, startup tail recovery, integrity
  verification, and visible saturation remain explicit.
- `s3-audit-writer-*`, its Scheduler lifecycle, and its task queue are removed. The finite queue is
  now reactive state owned by the sink; byte execution belongs to the JDK AIO provider.
- At this decision revision the JDK provider still used unnamed implementation workers, and
  synchronous startup/inspection/clear APIs remained blocking. ADR 0094 subsequently supplies the
  audit channel with the shared bounded filesystem executor. Neither decision proves a thread-free
  or fully non-blocking filesystem.
- Audit records are write-complete rather than file/directory forced. Stable-media or abrupt
  power-loss survival remains outside the current contract.
