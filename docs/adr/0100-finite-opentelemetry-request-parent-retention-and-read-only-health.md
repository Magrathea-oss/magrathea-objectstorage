# ADR 0100: Finite OpenTelemetry request-parent retention and read-only health

- Status: Accepted
- Date: 2026-09-01
- Requirements: focused `REQ-HEALTH-003`; preserves `REQ-OBS-004`
- Refines: ADR 0078 decision 5 and ADR 0099's observability-retention boundary

## Context

`OpenTelemetryStorageEventListener` retained one request-level `Span` in a
`ConcurrentHashMap` for every correlation observed at stage start. Normal PutObject and GetObject
terminal stages removed those entries, but an abandoned or malformed lifecycle could grow the map
without a hard limit. The map retained both correlation identities and live SDK span handles, so
bounding finished exporter storage alone would not solve this listener-owned state.

Health observation must not receive the tracer or SDK objects. Giving a maintenance task access to
`Tracer`, `Span`, processors, samplers, or exporters would accidentally grant span completion,
flush, shutdown, or export authority. Automatic age-based completion would also invent timeout
semantics for requests without a signed or durable lifecycle requirement.

## Decision

1. `OpenTelemetryStorageEventListener` hard-admits at most 256 request-parent spans retained between
   stage-start and terminal events. Admission uses one immutable CAS-updated count state; it cannot
   overshoot under concurrent distinct correlations.
2. A stage start offered at capacity increments saturating blocked-admission and generation counters
   but retains neither the rejected correlation nor a parent span. Its later stage events still
   finish as standalone spans with no retained request parent. Existing admitted parents remain
   usable.
3. A terminal success, failure, or cancellation removes and ends an admitted request parent exactly
   once, increments the saturating completed count, and frees one slot. A terminal event for a
   non-admitted correlation creates no hidden retained parent. Failed request-span construction ends
   any started span and releases its reservation; terminal release remains in an outer `finally` even
   when stage-span creation or attribute publication fails.
4. `StorageTraceRetentionSource.RetentionObservation` is the only health boundary. Its immutable
   `AtomicReference` snapshot contains a safe source category, active/maximum counts, cumulative
   blocked admissions, cumulative completed admitted parents, and generation. It contains no
   correlation, request, trace, span, stage, resource, attribute, sampler, processor, exporter, or
   credential identity.
5. `local-storage-trace-retention-health` is a timer-free `SystemHealthTask` at order 69. Spring
   composes it only when an actual `Tracer` exists and the configured OpenTelemetry listener
   implements the aggregate source. One calendar due reads one atomic source, reports one scan and
   zero inspected bytes, owns no cursor, and maps blocked admissions into a sanitized finding.
6. The task receives no OpenTelemetry API or SDK object. It cannot end, evict, expire, sample, flush,
   shut down, or export spans. Storage events and status reads cannot invoke, enqueue, wake, retry,
   or wait for it.
7. This decision bounds only request-parent handles retained by one storage listener across events.
   ADR 0101 separately bounds the explicitly enabled in-memory `StorageSpanRecorder`; finished-span
   exporter queues/backends, batch processors, other recorders, sampling, transport/backoff,
   automatic age expiry, durable replay, cross-node aggregation, readiness policy, and Admin
   end-to-end findings remain separate requirements. An admitted abandoned parent may remain until
   terminal delivery or process shutdown, but retained listener state stays finite.

## Validation

Requirement revision `4ba6e575` and RED revision `911768cf` precede production. Exact
authorized-host revision `536105e2b659e510056e8c7d86a12609f65a0f17` (tree
`ec97e8995049266277112511a402ab5654526c08`) passes:

- two focused `REQ-HEALTH-003` scenarios / 28 steps in three real-calendar repetitions;
- exact sequential evidence: 257 starts retain 256 request parents and block one; admitted
  `trace-000` completes once while blocked `trace-256` finishes a standalone terminal stage; one
  later start reuses the freed slot without another block;
- exact concurrency evidence: 512 starts and 512 terminal stages through 16 callers retain at most
  256, block exactly 256, complete exactly 256 admitted parents, and return active retention to zero;
  256 later starts are all admitted;
- a reconstructed task observes the unchanged listener without mutation, while a fresh
  tracer/exporter/listener/task process truthfully reports zero without cursor or replay;
- eight observability mechanisms, five selected current Phase-4 integration/fault tests, application
  16/16, storage infrastructure 141/141, repository 56/56, 35 selected health/Admin/context results,
  Admin 14/14, Phase 3 static 25, EP-6 7, EP-4 13, security WebTestClient/AWS CLI 15+15, multipart
  Web/restart 33 and AWS CLI 14, physical deletion 1, cluster health 10, control/lease 26, and data
  plane 5;
- real PutObject/GetObject integration, proving their request parents finish with zero active or
  blocked retention;
- static and RefactorKit checks proving the health task owns no OpenTelemetry object or execution
  resource.

Checksummed evidence is
`/home/paperboy/workspace/.tmp/objectstorage-536105e2-health-trace-evidence`; evidence-manifest and
packet SHA-256 are
`7d8f42e9c0f229026db8b107f83fb7e637bd7494a3b7e96ddc062c894258ee30` and
`a57bef5d82d5e8c60ddbd618a93c865470924608e0c5a141bbd11251e90ab99c`.

The excluded stale Phase-4 corrupted-artifact status test fails identically at exact pre-slice
`b01b7b6b` and candidate `536105e2`: expected HTTP 200, actual HTTP 500. Both runs are recorded as
nonaccepted controls and do not indicate a trace-retention regression.

## Consequences

- Listener-owned cross-event OpenTelemetry state has a fixed maximum of 256 correlation/span pairs.
- Saturation loses request-parent grouping for non-admitted correlations but preserves finite,
  redacted standalone stage spans and visible aggregate pressure.
- A completed admitted request immediately restores one slot; health has no role in that foreground
  lifecycle transition.
- Persistent blocked-admission totals make saturation visible after active pressure subsides without
  retaining rejected identities.
- ADR 0101 separately bounds the optional in-memory completed-span recorder without changing this
  live request-parent contract.
- No claim follows for exporter memory, delivery reliability, trace durability, automatic abandoned
  span recovery, cross-node policy, readiness, performance, packaging, sizing, or production
  readiness.
