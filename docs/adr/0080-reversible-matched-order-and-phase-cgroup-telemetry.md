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

- Compilation and source-level Gherkin integration pass.
- A clean MinIO-first matched run with all 32 product/phase resource records is pending;
  `REQ-PERF-026` remains `partial` until that run and evidence checksum validation pass.

## Consequences

- Future packets can distinguish CPU work, throttling, and block-I/O movement by exact phase rather
  than inferring it from aggregate peaks.
- Direct cgroup reads add two small host-side snapshots outside each timed phase.
- The implementation currently requires Linux cgroup v2 for this opt-in evidence profile and fails
  closed when its files are unavailable.
