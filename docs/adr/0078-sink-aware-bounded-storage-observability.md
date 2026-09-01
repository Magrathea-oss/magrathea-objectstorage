# ADR 0078: Sink-aware bounded storage observability

- Status: Accepted
- Date: 2026-08-10
- Requirement: `REQ-PERF-024`

## Context

Storage pipeline stage events always installed a `StorageTracingEventListener`, even when no
`StorageSpanRecorder` bean existed. Configuration supplied `StorageSpanRecorder.noop`, but the
listener still allocated a `StorageSpan`, built a safe-field map, and SHA-256 hashed bucket and
object key for every completed stage before discarding the result.

The profiling-only matched run before ADR 0077 attributed 0.645 GiB sampled allocation weight to
`StorageObservabilityFields.safeFields`, 0.256 GiB to its SHA-256 helper, and another 0.528 GiB to
the tracing listener path. Micrometer also rebuilt and registered timer/counter builders for the
same finite operation/stage/outcome tag identities on every event. Metrics and safe configured
traces are requirements; work for an absent sink and repeated instrument construction are not.

## Decision

1. `StorageEngineObservabilityConfig` resolves `StorageSpanRecorder` once. If absent, it installs a
   listener returning `Mono.empty()` and never constructs a tracing listener, span, safe-field map,
   or bucket/key hash.
2. A configured recorder retains the existing `StorageTracingEventListener` and
   `StorageObservabilityFields` contract: bucket and object key are SHA-256 hashes, raw resource
   values/body/metadata are excluded, and correlation/operation/stage/outcome remain available.
   **ADR 0101 later hard-bounds the optional in-memory implementation** at 256 completed records and
   binds its creation to an explicit disabled-by-default property.
3. `MicrometerStorageEventListener` caches timers and counters by low-cardinality immutable keys.
   Keys contain only metric name where applicable, operation, stage, outcome, optional failure
   classification, or the fixed direction tag. They never contain bucket, key, manifest,
   correlation ID, or failure text.
4. Timer and counter caches each admit at most 256 identities. At this revision, existing registry
   semantics remained the fallback after the cache bound; production stage/tag values were
   code-defined rather than request-controlled. **ADR 0099 supersedes only this fallback**: unseen
   identities after either hard bound now reuse one fixed overflow instrument instead of registering
   another original identity.
5. OpenTelemetry's existing no-tracer short circuit and operational failure logging remain
   unchanged. ADR 0100 later hard-bounds the configured OpenTelemetry listener's retained cross-event
   request parents at 256 without giving health tracer/exporter authority. ADR 0101 separately bounds
   the explicitly enabled in-memory `StorageSpanRecorder` without making it the production default.
   None of these decisions removes a configured metric, trace, or safe-field security guarantee.

## Validation

- `StorageObservabilityAdaptersTest`: 4/4 pass. Tests retain safe configured trace fields and
  failure redaction, prove an absent recorder returns a non-tracing no-op listener, and prove 100
  repeated events reuse one timer and four counters while recording all 100 samples.
- Static Phase 3 Cucumber passes 17 applicable scenarios (81 discovered / 64 skipped), including
  the sink short circuit, bounded keys, low-cardinality contract, and focused evidence.
- Storage-engine infrastructure passes 92/92 tests with the combined ADR 0078/0079 tree.
- Clean revision `343d3a6` passes 234 applicable WebTestClient, 9 Phase 1 AWS CLI, 4 Phase 2
  AWS CLI, and 3+3 capacity scenarios with zero failures.
- Two consecutive clean matched runs at the same revision pass with zero request/integrity
  failures, OOMs, or restarts and exact 11-ms convergence. Run 1 recorded 213,482 Magrathea /
  295,200 MinIO operations and PUT ratios 2.066–3.490; run 2 recorded 234,832 / 282,836 and
  ratios 1.321–2.740. The wide same-revision movement establishes no isolated performance
  magnitude for ADR 0078/0079.
- Run-1 result/evidence-manifest SHA-256:
  `2ef5d15f5366354d7ac441b8aa4d13a1c5967906ff32f1b5c85190d211da6d62` /
  `474f98177c5290abda3b374e3408539b7adaaa011bad23b1245a6a63a5d36f5f`; run 2:
  `08e198c83e6d0efd66ac1cc6cde2dd56204f5089af1b91281ace28b83dba3517` /
  `79633c75c2e59f30ffc48a45f5451fe4683f78580749c978ebe5eea0af085e6d`.

`REQ-PERF-024` is `implemented-and-validated`; no throughput claim is attached.

## Consequences

- Deployments without a span recorder pay no per-stage span hashing/map cost while retaining
  Micrometer and operational failure behavior.
- Deployments with a recorder intentionally retain trace cost and safe resource hashes. Exact
  `c3bf9a22` bounds the optional in-memory recorder at a stable 256-record prefix; other recorder or
  exporter implementations require their own finite-retention contracts.
- Meter lookup still allocates a small immutable key per measured event; instrument builders and
  registrations are reused. ADR 0099 later makes retained registry identity finite at 514 managed
  meters, ADR 0100 bounds listener-retained OpenTelemetry request parents at 256, and ADR 0101 bounds
  the optional in-memory completed-span recorder at 256; all add calendar-only aggregate health
  observation without payload authority. Further allocation work requires new evidence rather than
  removing observability.
