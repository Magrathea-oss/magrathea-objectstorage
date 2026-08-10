# ADR 0080: Reversible matched order and phase cgroup telemetry

- Status: Accepted
- Date: 2026-08-10
- Requirement: `REQ-PERF-026`
- Refines: ADR 0074 matched comparison evidence

## Context

Two consecutive clean matched runs at revision `343d3a6` both passed integrity and resource gates,
but Magrathea's total operation count differed by 10.0% and individual PUT ratios ranged from
1.321 to 3.490. Both runs executed Magrathea before MinIO. Aggregate peak CPU/memory observations
cannot show whether one phase spent CPU, experienced cgroup throttling, or issued physical block
I/O, and repeated fixed ordering cannot expose product-order bias.

The comparison needs more explanatory evidence before another hot-path change can receive a causal
performance interpretation. Telemetry must remain product-neutral, numerical, low-overhead, and
free of request/credential data.

## Decision

1. The matched runner accepts `-Dmatched.product.order=magrathea-first` (default) or
   `minio-first`. Any other value fails before either product starts. Roots, port, credentials,
   workload, resource limits, integrity checks, cleanup, and comparison logic remain shared.
2. The recorded `productOrder` reflects actual execution. A MinIO-first run is a reversed pair,
   not statistical parity; repeated ABBA/randomized trials remain future evidence.
3. Immediately outside every timed measured phase, the host runner reads the product container's
   cgroup-v2 `cpu.stat`, `io.stat`, `memory.current`, and `pids.current` files. It does not invoke a
   command inside the measured container.
4. Each product/phase records deltas for CPU usage, throttled microseconds/periods, block-read and
   block-write bytes/operations, plus boundary memory/PID observations and boundary elapsed time.
   Phase identity remains operation/repetition/concurrency-specific.
5. Cgroup telemetry includes all product-container activity during the boundary, including
   background publication/retirement. It excludes the host-side signed client and is not a
   per-method attribution, allocation profile, disk-latency histogram, or causal proof.
6. Only numerical counters are persisted. Cgroup paths/container IDs, credentials, headers,
   request bodies, buckets, and keys are excluded from the result schema.

## Validation

- Clean revision `f60520f` runs MinIO then Magrathea and passes 14 Cucumber steps/scenarios
  (12 skipped), all 32 product/phase resource records, zero request/integrity failures, no OOM or
  restart, exact Magrathea convergence, cleanup/redaction, and checksum validation.
- It records 190,642 Magrathea and 305,137 MinIO operations. PUT phase ratios are 1.861–2.556;
  GET phase ratios are 1.211–1.788. This reversed pair remains finite characterization.
- Across PUT phases, Magrathea records 7,645 CPU µs and 47.99 block-write operations per success;
  MinIO records 3,605 CPU µs and 22.10 writes per success. Cgroup-throttled time is similar at
  1,262 versus 1,244 µs per success, and neither product throttles in its concurrency-1 PUT phases.
  Boundary accounting may move delayed filesystem writes into later phases, so these are whole-run
  explanatory correlations, not method-level causal magnitudes.
- Result SHA-256:
  `724e7f6c052dfd35462b9c1d4dc7d39d284b4e371eecba966007782f919d31af`;
  evidence-manifest SHA-256:
  `953de1b3a0eb5d1d261aacbde6bdae53d1ee2620124f508051b5df5582ef429d`.

`REQ-PERF-026` is `implemented-and-validated`; ABBA/randomized repetitions remain separate work.

## Consequences

- Future packets can distinguish CPU work, throttling, and block-I/O movement by exact phase rather
  than inferring it from aggregate peaks.
- Direct cgroup reads add two small host-side snapshots outside each timed phase.
- The implementation currently requires Linux cgroup v2 for this opt-in evidence profile and fails
  closed when its files are unavailable.
