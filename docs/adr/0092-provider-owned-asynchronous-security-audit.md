# ADR 0092: Provider-owned asynchronous security audit append

- Status: Accepted and validated for the declared local file-audit slice
- Date: 2026-08-10
- Requirements: revised `REQ-SEC-022`, `REQ-PERF-038`
- Supersedes: ADR 0063's application-owned `s3-audit-writer` Scheduler decision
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

The authorized performance host `pop@192.168.5.161` remained occupied by an unrelated CPU-active
`llama-server` after ADR 0091 validation. No additional benchmark was run and no throughput, p99,
CPU, allocation, parity, or causal improvement is claimed for this ADR.

## Consequences

- The normal signed PutObject chain no longer enters an application-owned audit worker or a parallel
  completion scheduler before storage admission.
- Hash-chain order, exact append completion, finite backpressure, startup tail recovery, integrity
  verification, and visible saturation remain explicit.
- `s3-audit-writer-*`, its Scheduler lifecycle, and its task queue are removed. The finite queue is
  now reactive state owned by the sink; byte execution belongs to the JDK AIO provider.
- The JDK provider still uses implementation workers, and synchronous startup/inspection/clear APIs
  remain blocking. This ADR must not be cited as proof of a thread-free or fully non-blocking
  filesystem.
- Audit records are write-complete rather than file/directory forced. Stable-media or abrupt
  power-loss survival remains outside the current contract.
