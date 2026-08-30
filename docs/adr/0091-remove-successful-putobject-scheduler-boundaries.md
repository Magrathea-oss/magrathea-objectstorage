# ADR 0091: Remove successful PutObject scheduler boundaries

- Status: Accepted and functionally validated for the declared local successful-path slice
- Date: 2026-08-10
- Requirements: revised `REQ-PERF-035`, `REQ-PERF-037`, and `REQ-PERF-043`
- Supersedes: ADR 0089 decision 5 and its latest-reference executor lifecycle/saturation consequences
- Refines: ADR 0071/0072 process-local capacity coordination
- Follows: ADR 0090 zero-copy exact payload hashing

## Context

A profiling-only signed `PutObject PLAIN` audit found three successful capacity transitions on
Reactor's global `boundedElastic` scheduler and a separate application-owned
`BoundedReferenceIoExecutor` at latest-reference publication. The latter used four workers and a
256-task queue and also backed its `AsynchronousFileChannel`. These boundaries added enqueue,
worker handoff, queue contention, and lifecycle management to an acknowledgement path already
continued by worker-backed JDK asynchronous file callbacks.

Successful reserve, resize, commit, release, and capacity lookup mutate only finite process-local
maps under one monitor. They perform no filesystem publication. Quota configuration and
rejected-admission telemetry are different: those paths still publish the strict durable capacity
ledger.

Latest-reference replacement must retain deterministic complete bytes, atomic visibility,
same-key reactive serialization, cancellation cleanup, restart reconstruction, and visible
post-move uncertainty reconciliation. None of those semantics requires a second application thread
pool in the successful replacement chain.

This decision does **not** claim that Java filesystem operations become non-blocking. On Linux,
`AsynchronousFileChannel` is itself worker-backed, channel open and namespace mutation have
synchronous JDK APIs, and cancellation/error paths can execute on a terminal continuation. The
scope is removal of additional application scheduler/executor dispatch from the normal successful
signed `PLAIN` PutObject coordination path, not removal of Netty/JDK implementation threads.

## Decision

1. `FileSystemBucketCapacityStore` composes successful reserve, resize, commit, release, and
   capacity lookup with lazy `Mono.fromCallable` execution in the subscribing chain. Those methods
   contain no `subscribeOn`, `publishOn`, application executor, or Scheduler dispatch.
2. A quota rejection updates finite in-memory telemetry first, then publishes the durable ledger on
   the existing blocking boundary before propagating the rejection. Quota configuration remains a
   durable blocking operation. These exceptional/control-plane paths are outside the successful
   PutObject fast path.
3. `S3ObjectManifestReferenceStore` deletes `BoundedReferenceIoExecutor`. Successful replacement
   opens one `AsynchronousFileChannel` and retains one `ByteBuffer` across partial callbacks. ADR
   0094 later supplies the JDK channel provider with the named shared finite filesystem AIO executor;
   that executor is not a repository-owned dispatch boundary.
4. Reference prepare, exact-completion check, same-directory atomic replacement, process-snapshot
   update, and unpublished-temp cleanup remain one composed publisher with no executor task
   submission, Scheduler, `subscribeOn`, `publishOn`, or detached subscription. Declaring/injecting
   the shared `ExecutorService` solely for `AsynchronousFileChannel.open` is permitted.
5. `BoundedReactiveStripedLease` remains the finite cancellation-aware same-key serialization
   boundary. It parks no worker and preserves predecessor ordering when a waiter is cancelled.
   Each queued registration owns one replayable turn signal and one linked node; it does not embed
   the complete predecessor `Mono` chain. A work-in-progress guarded iterative drain hands off turns
   without recursive sink callbacks. Cancelled nodes retain a finite admission slot until the head
   reaches and unlinks them, so cancellation churn behind one active writer cannot grow an
   unbounded tombstone chain. Drained nodes clear their successor link and the idle lane clears its
   head/tail history.
6. Reference deletion remains outside this successful replacement slice and retains Reactor's
   blocking boundary. At this decision point security audit append, payload/manifest JDK AIO,
   background artifact retirement, GET readers, multipart, EC, and cluster workers were unchanged;
   ADR 0092 subsequently removes the application audit Scheduler.
7. Repository close no longer owns a latest-reference executor. Each reactive resource scope still
   closes its channel on completion, error, or cancellation.
8. Atomic visibility and normal restart remain the declared durability level. No file/directory
   force or sudden-power-loss claim is introduced.

## Validation

Requirements-first RED evidence observed every successful capacity signal on `boundedElastic-*`
and rejected the existing latest-reference `ExecutorService`/`ThreadPoolExecutor` declarations.
GREEN evidence passes:

- exact current revision `f798390b` refreshes the shared-provider distinction: repository 52/52,
  complete static Phase 3 25 selected / 67 filtered, and Phase 1/2 Web/AWS 9/9 plus 7/4 selected
  pass. Static inspection proves `asyncFileExecutor` is passed to `AsynchronousFileChannel.open`
  and never receives `execute`/`submit`; no broad unrelated Phase 3 green claim is made;

- capacity store: 6/6, including subscriber-thread identity, exact concurrent accounting,
  unchanged successful-path ledger bytes, restart reconstruction, and durable rejection telemetry;
- latest-reference stack-safe lease, lifecycle, and concurrency: 17/17 focused, including a deterministic 1,600-registration synchronous drain, cancelled-waiter FIFO order, and retained finite admission while a cancelled tombstone is still queued;
- exact clean revision `cbec6351`: complete repository infrastructure module 48/48 in five consecutive runs;
- Phase 3 static architecture: 24 applicable scenarios, zero failures;
- shared WebTestClient upload/filesystem modes: 9 + 7 applicable scenarios;
- shared AWS CLI upload/filesystem modes: 9 + 4 applicable scenarios; and
- capacity WebTestClient/AWS CLI modes: 3 + 3 applicable scenarios.

The `REQ-PERF-043` correction followed one exact-revision aggregate repository attempt that exposed
`StackOverflowError` in `MonoIgnoreThen` / `SinkEmptyMulticast` while 16 callers each completed 100
same-key increments. The predecessor implementation recursively embedded every prior gate in each
new gate; continuous registrations could therefore make stack depth depend on operation history
rather than the finite active count. The isolated predecessor test and an immediate aggregate rerun
passed, demonstrating timing sensitivity rather than disproving the defect. The new deterministic
1,600-queued-turn test fails that recursive shape and validates the iterative correction. The
selected `REQ-PERF-043` Cucumber scenario passes 1 selected / 91 filtered. The complete Phase 3
static runner is not claimed: exact predecessor `06ccb614` already failed the same six unrelated
stale scenarios retained in the evidence packet.

Checksummed final/predecessor logs, selected Cucumber JSON, environment, source identities, and scope
are preserved at `/home/paperboy/workspace/.tmp/objectstorage-cbec6351-health-stack-evidence`;
evidence-manifest and compressed-packet SHA-256 are
`42866552a13becc5ce9f7fd2652af1ccd1c25adfef8b2cf43dfeae22cfe374a3` and
`a68ad33e145fc9a7d0bb758af7e982b250a21e98b1c88aa2f8f15f5fbb65d5c5`.

A MinIO-first matched run was attempted only on the authorized host `pop@192.168.5.161`. It passed
its two applicable semantic/evidence scenarios, but the host simultaneously ran an unrelated
`llama-server` process consuming about 180% CPU and 19.6% memory. The packet is therefore rejected
as contaminated and is not accepted as quantitative performance evidence. No throughput, p99,
CPU-cost, allocation, parity, or causal improvement claim follows. A clean-host repetition remains
required before publishing comparative numbers.

A later 185-second profiling-only recording at exact revision
`bb8616074c921d0fadfbc92a19bad6f60c85698f` re-audited thread placement after ADR 0092. It
started 33 unnamed JDK default-AIO workers and sampled 1,535 `pwrite0`, 23 `pread0`, 35 `open0`,
27 `rename0`, and one `mkdir0` on them, with no sampled filesystem native method on a
`reactor-http-*` event-loop thread. The only thresholded `FileForce` source was detached artifact
retirement: 196 events, 10.759 seconds total, 74.552 ms maximum. Sampling supports placement, not
operation counts or proof that every fast syscall is absent. The host remained contaminated, the
profiling runner was ineligible for comparison publication by design, and the raw JFR was deleted
after aggregate extraction; no quantitative performance conclusion follows.

## Consequences

- A successful local signed `PLAIN` PutObject no longer performs three global scheduler handoffs for
  process-local capacity transitions or enters a dedicated latest-reference thread pool.
- Latest-reference exact-byte, atomic-publication, restart, same-key concurrency, terminal cleanup,
  finite cancellation admission, and stack-safe long-history drain semantics remain covered.
- Four `s3-reference-io-*` workers, their 256-task queue, saturation mode, and shutdown path are
  removed.
- At this decision revision the JDK asynchronous-file provider owned reference byte workers. This
  removed an application queue but also removed its explicit worker/queue bound; ADR 0094
  subsequently supplies the channel with one shared bounded filesystem executor.
- Synchronous namespace calls are still synchronous. Current profiling sampled them on JDK AIO
  continuation workers rather than Netty, but this ADR must not be cited as proof of a fully
  non-blocking filesystem or a guarantee for differently composed callers.
- Audit, rejection/configuration persistence, deletion, retirement, GET, multipart, EC, and cluster
  executor policies remain separate requirements and are not silently weakened here.
