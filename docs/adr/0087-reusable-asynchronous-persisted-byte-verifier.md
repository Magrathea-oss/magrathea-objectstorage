# ADR 0087: Reusable asynchronous persisted-byte verifier

- Status: Accepted; clean comparative and allocation confirmation pending
- Date: 2026-08-10
- Requirement: `REQ-PERF-033`
- Refines: ADR 0086 Spring-owned asynchronous payload write completion

## Context

The first clean ADR 0086 packet validated the intended Spring write-completion contract at source
revision `0d5ff5af4810d2a15cd5fcded9843e3ab532dd8b`. It completed with zero request, integrity,
OOM, or restart failures, but it did not improve the measured PUT gap:

- Magrathea / MinIO operations: 274,336 / 326,248;
- phase-specific MinIO/Magrathea PUT ratios: 2.151–5.340;
- phase-specific GET ratios: 0.865–1.196;
- Magrathea PUT p99: 353–773 ms;
- average PUT-correlated CPU: 7,640 / 3,592 microseconds per operation;
- average PUT-correlated block-write operations: 35.68 / 21.65 per operation.

The packet is one cache-hot ordered pair, not a causal or statistical result. Compared with ADR 0085,
Magrathea performed more total operations because GET phases improved, while every PUT phase did not
improve and several high-concurrency PUT phases regressed materially.

A profiling-only run then identified the mechanism introduced by ADR 0086's first implementation:
`DataBufferUtils.readAsynchronousFileChannel` allocated one new 64 KiB heap `DataBuffer` for every
persisted block reread. The 185-second JFR sampled 66.330 GiB of allocation weight, of which
`java.nio.HeapByteBuffer.<init>` represented 21.528 GiB / 32.46%. This is directional profiling,
not an exact allocation total or throughput attribution. The raw JFR is not evidence and is deleted
after sanitized analysis.

The integrity contract requires one incremental post-write reread, but it does not require allocating
one wrapper and byte buffer per block.

## Decision

1. Keep ADR 0086 unchanged for payload and checksum writes: caller-owned
   `AsynchronousFileChannel`, composed `DataBufferUtils.write`, no application `subscribe` or
   `subscribeOn`, explicit DataBuffer release, and no payload/checksum force.
2. Replace the Spring per-block verification reader with one caller-owned JDK
   `AsynchronousFileChannel` composed through `Mono.using`.
3. Allocate exactly one 64 KiB `ByteBuffer` for an artifact verification. Each completion callback
   flips it, updates the persisted SHA-256 and byte count, clears the same buffer, and submits the
   next positional read.
4. Completion returns one immutable byte-count/checksum result. Exact length and SHA-256 comparison
   still precede checksum publication and checksum-first/data-last atomic visibility.
5. Error or cancellation terminates the reader and closes the channel through the owning publisher.
   No detached subscription, Reactor scheduler, whole-file materialization, or unbounded pool is
   introduced.
6. This allocation change does not alter the explicit absence of a power-loss durability claim.

## Validation

- Focused multi-block plus partial-tail readback passes through production persistence.
- Storage infrastructure 103/103, focused write/fault/pooled lifecycle 13/13, static architecture
  20 applicable, broad WebTestClient 234+9+7 applicable, signed AWS CLI 9+4, repository 40/40,
  and normal restart 1/1 remain green.
- A clean same-order matched packet must record phase throughput, p99, integrity, representation,
  cgroup resources, and cleanup without assigning a causal magnitude.
- A later profiling-only run may confirm removal of the per-block `HeapByteBuffer` signature; raw JFR
  must be deleted.

## Consequences

- Verification retains one bounded 64 KiB allocation per active artifact rather than one allocation
  per persisted block.
- The default asynchronous channel group still executes the underlying reads. Executor isolation or
  further callback reduction requires separate evidence if it remains material.
- `REQ-PERF-033` remains `partial` until clean matched evidence is observed. ADR 0086 /
  `REQ-PERF-032` is implemented and validated for its declared Spring write-completion contract,
  including the first clean matched packet; that status is not a claim that performance improved.
