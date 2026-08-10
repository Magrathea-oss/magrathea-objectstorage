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
3. `MicrometerStorageEventListener` caches timers and counters by low-cardinality immutable keys.
   Keys contain only metric name where applicable, operation, stage, outcome, optional failure
   classification, or the fixed direction tag. They never contain bucket, key, manifest,
   correlation ID, or failure text.
4. Timer and counter caches each admit at most 256 identities. Existing registry semantics remain
   the fallback after the cache bound; production stage/tag values are code-defined rather than
   request-controlled.
5. OpenTelemetry's existing no-tracer short circuit and operational failure logging remain
   unchanged. The change removes no configured metric, trace, or safe-field security guarantee.

## Validation

- `StorageObservabilityAdaptersTest`: 4/4 pass. Tests retain safe configured trace fields and
  failure redaction, prove an absent recorder returns a non-tracing no-op listener, and prove 100
  repeated events reuse one timer and four counters while recording all 100 samples.
- Static Phase 3 Cucumber passes 17 applicable scenarios (81 discovered / 64 skipped), including
  the sink short circuit, bounded keys, low-cardinality contract, and focused evidence.
- Storage-engine infrastructure passes 92/92 tests with the combined ADR 0078/0079 tree.
- Clean S3/restart and matched performance reruns are pending. `REQ-PERF-024` remains `partial`;
  sampled historical allocation does not predict a throughput magnitude.

## Consequences

- Deployments without a span recorder pay no per-stage span hashing/map cost while retaining
  Micrometer and operational failure behavior.
- Deployments with a recorder intentionally retain trace cost and safe resource hashes.
- Meter lookup still allocates a small immutable key per measured event; instrument builders and
  registrations are reused. Further allocation work requires new evidence rather than removing
  observability.
