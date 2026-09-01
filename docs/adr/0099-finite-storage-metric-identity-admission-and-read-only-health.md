# ADR 0099: Finite storage metric-identity admission and read-only health

- Status: Accepted
- Date: 2026-09-01
- Requirements: focused `REQ-HEALTH-003`; refines `REQ-PERF-024`
- Supersedes: ADR 0078 decision 4 only (registry fallback after the listener cache bound)

## Context

ADR 0078 stopped repeated construction of known Micrometer instruments and bounded the listener's
timer and counter caches to 256 keys each. Its overflow behavior still registered an unseen original
identity with the `MeterRegistry`, however. The cache was finite, but a process receiving an
unbounded sequence of internal stage/tag combinations could leave an unbounded number of identities
in the registry. The health calendar also had no constant-time evidence for that retained state.

Storage stage identities are produced by code rather than request metadata, but this does not make
an unbounded fallback a production retention policy. Health observation must not enumerate the
registry, acquire the listener's cache-miss monitors, delete admitted metrics, contact an exporter,
or turn storage events into maintenance notifications.

## Decision

1. `MicrometerStorageEventListener` admits at most 256 original timer keys and 256 original counter
   keys. Registration happens only while the corresponding retained count is below its hard bound.
2. An unseen timer key after saturation records into one fixed
   `magrathea.storage.observability.identity.overflow.duration` timer. An unseen counter key records
   into one fixed `magrathea.storage.observability.identity.overflow` counter. The original unseen
   identity is not registered. Already-admitted keys continue to use and increment their original
   instruments.
3. The listener publishes an immutable `StorageObservabilityRegistrySource.RegistryObservation`
   through `AtomicReference`. It contains only the fixed source category, retained/capacity counts,
   overflow-instrument presence, a saturating blocked-offer count, and a saturating generation. It
   contains no metric name, tag, stage, correlation/request ID, bucket, key, manifest, credential,
   exporter endpoint, or telemetry payload. Reading it is constant-time and performs no registry
   enumeration.
4. `local-storage-metrics-registry-health` is a timer-free `SystemHealthTask` at order 68. Spring
   composes it only when an actual `MeterRegistry` exists and the configured storage listener
   implements the aggregate source. One calendar due reads one atomic source and maps blocked offers
   into aggregate finding status. Status reads and storage events cannot invoke, enqueue, wake,
   retry, or wait for the task.
5. Health receives no `MeterRegistry`. It cannot enumerate, evict, clear, close, export, compact, or
   delete metric state. It owns no cursor. A new process-local registry starts with zero retained
   identities and no fabricated prior-process backlog; no durable telemetry replay is implied.
6. This decision covers only storage-pipeline Micrometer identities in one process. ADR 0100 later
   bounds listener-retained OpenTelemetry request parents, and ADR 0101 separately bounds only the
   explicitly enabled in-memory `StorageSpanRecorder`; external exporter queues/backends, other
   recorders, logs, durable telemetry, cross-node aggregation, automatic age expiry, readiness policy,
   and Admin end-to-end findings remain separate requirements.

## Validation

Requirement revision `12cbefeb` and RED revision `d77ac1af` precede production. Exact authorized-host
revision `220346c919361a1edb4459075ed4a81b1f76a137` (tree
`430f7f75506cfaca7172a3539e4caa00f48b2d2f`) passes:

- two focused `REQ-HEALTH-003` scenarios / 25 steps in three real-calendar repetitions;
- exact sequential evidence: 257 identity pairs retain 256 timers + 256 counters + two fixed
  overflow instruments and block two offers; 257 later unseen pairs retain no additional meter and
  raise the cumulative blocked count to 516;
- exact concurrency evidence: 512 distinct events through 16 callers complete, retain exactly 514
  managed meters, and block exactly 512 offers without overshoot; an admitted identity remains
  usable after saturation;
- six observability mechanisms, five selected current Phase-4 integration/fault tests, application
  16/16, storage infrastructure 139/139, repository 56/56, Admin 14/14, and the declared health,
  static, capacity, space, security, multipart, deletion, cluster-control, lease, and data-plane
  regressions;
- default and Phase-4 Spring contexts, proving composition against an actual registry;
- static checks proving the health task has no registry enumeration/mutation/export or execution
  resource.

Checksummed evidence is
`/home/paperboy/workspace/.tmp/objectstorage-220346c9-health-metrics-evidence`; evidence-manifest and
packet SHA-256 are
`a54018b72945b88fa88c17b4d12e766bf4fb3512d71a832c02c0eef2fadda76a` and
`355d083ec782ae9db58c8c02bd6731d460a5084f07cf9c8298f6c35e8b5d9bb9`.

The excluded Phase-4 corrupted-artifact status expectation already fails at exact pre-slice
`4f367ece` with expected HTTP 200 / actual HTTP 500. It is recorded as a pre-existing stale test and
is not used as accepted evidence.

## Consequences

- The storage listener retains at most 514 managed meter identities: 256 original timers, 256
  original counters, and at most two fixed overflow instruments.
- Cardinality pressure remains visible without retaining the rejected identity or exposing it in
  health status.
- Once a category is saturated, diagnostics for a previously unseen identity are intentionally
  aggregated into the fixed overflow instrument. This is a finite-admission trade-off, not silent
  eviction of admitted metrics.
- The steady path for an admitted identity still uses its cached instrument; the immutable health
  snapshot changes only when identity admission or overflow evidence changes.
- ADR 0100 separately bounds listener-retained OpenTelemetry request parents and ADR 0101 bounds the
  optional in-memory completed-span recorder without changing this registry contract. No performance,
  allocation reduction, external exporter reliability, durability, cluster-wide policy, packaging,
  sizing, or production-readiness claim follows.
