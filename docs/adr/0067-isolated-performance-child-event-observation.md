# ADR 0067: Isolated performance-child event observation

- Status: Accepted
- Date: 2026-08-09
- Requirement: `REQ-PERF-017`
- Supersedes: performance and memory interpretation of every pre-ADR 0067 `REQ-PERF-014` packet

## Context

The signed no-EC runner launches the shared `RequirementsTestApp` so it can exercise the
real S3 and storage-engine composition over loopback TCP. That test application
unconditionally installed `Phase3StorageEventRecorder` as a `ReadPipelineObserver`.
Although its storage-event callback was dormant until a scenario selected a storage root,
its read callbacks retained every downstream-demand and chunk event in
`CopyOnWriteArrayList` instances.

A bounded 210-second diagnostic JFR recording identified the test fixture—not production
GetObject—as the dominant allocation source. Sample-weighted allocation attributed 74.25%
to object arrays; 62.39% reached the first project frame at
`Phase3StorageEventRecorder.downstreamRequested`, with the other read callbacks adding
further copy-on-write retention. The recording observed 10,930 garbage collections. Raw JFR
was not published because recordings can capture process arguments and environment values.

This made every earlier cache-hot GET, aggregate-operation, heap, RSS, and cross-run
performance interpretation unsuitable as product evidence. The historical packets remain
traceability records, but cannot be used as competitive, causal, sizing, or product
throughput baselines.

## Decision

1. `Phase3StorageEventRecorder` is conditional on
   `test.phase3.storage-event-recorder.enabled=true`; missing configuration means disabled.
2. The in-process requirements context enables the recorder explicitly. The no-EC real
   process explicitly sets the property to `false` and records
   `scenarioEventRecorderEnabled=false` in `result.json`.
3. An inactive recorder drops read-demand and chunk callbacks. Active scenario capture uses
   `ConcurrentLinkedQueue`, not a copy-on-write collection.
4. `REQ-PERF-017` validates the composition boundary, and focused tests validate both dormant
   and explicitly active recorder behavior.
5. The first clean isolated packet becomes the first valid no-EC characterization baseline. No
   numerical product improvement is calculated against the contaminated packets.

## Validation

Clean revision `b7ce6857a9715a948a81fef59a47d7c78475a970` passed the signed
`REQ-PERF-014` process scenario in 212.4 seconds. It completed 277,872 measured one-MiB
operations / 271.359 GiB with zero unexpected responses, timeouts, admission rejections, or
corruptions. It checksum-verified 263,728 GET bodies including warm-up and 248 acknowledged
PUT slots, retained exact 249-manifest whole-object representation, and removed credentials,
key material, audit, payload root, and the empty runtime directory.

Observed heap reached 174,401,536 bytes (32.48% of `-Xmx512m`) and returned to 28,805,120
bytes; sampled RSS reached 813,576,192 bytes without a cgroup limit. These are finite
observations, not memory sizing or headroom evidence. The result is bound by SHA-256
`6f1244481591a85db1aab5ca0181c6ed3b6bbffffeb0327c9f7d9413b4b122a2`.

The component Ability passes 5 applicable scenarios, including `REQ-PERF-017`; its focused
recorder tests pass 2/2. Phase 3 WebTestClient regression remains green with 8 applicable
executions.

## Consequences

- Earlier pre-ADR 0067 no-EC numbers may be quoted only as contaminated historical
  observations, not product performance evidence.
- Earlier implementation and semantic tests remain valid; their prior performance
  attribution is withdrawn.
- The current cache-hot loopback values are still not saturation, cold-read, disk-media,
  production-sizing, statistical, causal, or comparative evidence.
- Corrected profiling exposed one 64-KiB filesystem byte array and one response conversion
  copy as the next dominant sampled GET allocation boundary. ADR 0068 removes the response
  conversion copy; ADR 0069 removes the intermediate filesystem array.
