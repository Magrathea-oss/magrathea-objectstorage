# ADR 0101: Finite optional storage span recorder and read-only health

- Status: Accepted
- Date: 2026-09-01
- Requirements: focused `REQ-HEALTH-003`; preserves `REQ-OBS-003/006`
- Refines: ADR 0078's configured `StorageSpanRecorder` boundary and ADR 0100's excluded-recorder scope

## Context

`InMemoryStorageSpanRecorder` retained every completed `StorageSpan` in an unbounded
`CopyOnWriteArrayList`. The production default did not create that optional recorder, but any
explicitly configured deployment or fixture could retain process-lifetime span records without a
hard limit. Adding a count cache beside the list would not bound the actual retained records.

Health must not receive `StorageSpanRecorder`, call `spans()`, or inspect span names and attributes.
It also must not gain eviction, deletion, export, expiry, or replay authority. Provider absence must
remain truthful rather than being reported as a fabricated zero-valued recorder.

## Decision

1. The canonical opt-in is
   `storage.observability.in-memory-span-recorder.enabled=true`. The property defaults to `false`.
   Missing or false creates neither `InMemoryStorageSpanRecorder` nor
   `local-storage-span-recorder-health`; the existing no-recorder storage tracing listener remains a
   no-op.
2. The optional recorder retains the first 256 completed immutable `StorageSpan` records in one
   CAS-published immutable state. A later offer increments saturating blocked-offer and generation
   counters and is discarded without evicting or overwriting an admitted record. Concurrent offers
   cannot overshoot 256.
3. Saturation does not fail foreground storage events, enqueue work, or signal maintenance. The
   recorder owns no timer, executor, thread, queue, subscription, listener, retry, or expiry policy.
4. `StorageSpanRecorderRetentionSource.RetentionObservation` contains only source category,
   retained/maximum counts, cumulative blocked offers, and generation. The recorder returns a
   separate projection implementing that interface; it exposes no `StorageSpan` or recorder method.
5. `local-storage-span-recorder-health` is a timer-free `SystemHealthTask` at order 66. It is composed
   with the recorder only when the opt-in property is true. One calendar due reads one count source,
   reports one scan and zero inspected bytes, owns no cursor, and maps blocked offers to a sanitized
   finding.
6. The health task cannot enumerate, evict, overwrite, clear, export, delete, or expire span records.
   Status and task-source reads cannot invoke or wake it. A new process starts at zero without cursor
   or replay; reconstruction around one recorder preserves that recorder's process-local state.
7. This decision does not bound OpenTelemetry SDK exporter queues, batch processors, sampling,
   transport, backoff, shutdown durability, or external backends. It creates no durable/cross-node
   telemetry, automatic age expiry, Admin trace report, readiness policy, or production-default
   diagnostic recorder.

## Validation

Requirement revision `c9d35254` and RED revision `fca256df` precede production. Implementation
revision `bee40c3b` is followed by the explicit property binding at exact accepted revision
`c3bf9a228c04c83e4f5477f7d24fab49f5eafaad` (tree
`5e43c6da4a6941c70ee0414c6a57046d4f932153`). On authorized host `.157` it passes:

- two focused `REQ-HEALTH-003` scenarios / 26 steps in three real-calendar repetitions;
- sequential evidence: 514 distinct completed span offers retain exactly 256, block 258, publish
  generation 514, preserve the first admitted record, and retain neither checked blocked record;
- concurrency evidence: 512 distinct terminal events through 16 callers retain at most 256 and
  block exactly 256 without overwrite or duplicate record;
- one count-source read per due, unchanged recorder records/counts across task/coordinator
  reconstruction, truthful zero from a fresh process, and missing-property application-context
  evidence with no recorder-backed listener or health task;
- full 19-project test compilation; eight observability mechanisms; five selected current Phase-4
  behaviors; application 16/16; storage infrastructure 141/141; repository 56/56; 37 selected
  health/Admin/context results; Admin 14/14; Phase 3 static 25; EP-6 7; EP-4 13; security
  WebTestClient/AWS CLI 15+15; multipart Web/restart 33 and AWS CLI 14; physical deletion 1; cluster
  health 10; control/lease 26; and data plane 5;
- static and RefactorKit inspection showing no task payload/mutation API or provider-owned execution
  resource. RefactorKit retains known generated-source/module resolution diagnostics; exact Maven
  compilation is authoritative.

The exact source archive SHA-256 is
`d3f5c5dd79dcb1cebd614ae0a4fac7157e4c3139e5f8610bde5fd65f7880b665`.
Checksummed evidence is
`/home/paperboy/workspace/.tmp/objectstorage-c3bf9a22-health-span-recorder-evidence`; evidence-manifest
and packet SHA-256 are
`c1135e21fe4e1c7c3c234a394179cd0101744be181724fb3c97ce30e7c2377f4` and
`a37525458763875b7553f43e6e22c965bc23dab36d58915a0639cf7b063f7da9`.

The excluded stale Phase-4 corrupted-artifact status test fails identically at exact pre-slice
`7ab749a5` and candidate `c3bf9a22`: expected HTTP 200, actual HTTP 500. Both are nonaccepted
controls and do not indicate a recorder-retention regression.

## Consequences

- Explicit diagnostic span recording now has a finite 256-record process-local prefix.
- Saturation favors retention stability over recency: later records are counted and dropped rather
  than replacing earlier evidence.
- The production default preserves ADR 0078's absent-sink allocation short circuit.
- Calendar health exposes bounded pressure without receiving payload or retention authority.
- No claim follows for exporter memory/delivery, trace durability, automatic retention cleanup,
  cross-node policy, readiness, performance, packaging, sizing, or production readiness.
