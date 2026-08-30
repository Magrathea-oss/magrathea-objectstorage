# ADR 0088: Asynchronous immutable-manifest publication

- Status: Accepted and validated for the declared immutable-manifest publication slice
- Date: 2026-08-10
- Requirement: `REQ-PERF-034`
- Follows: ADR 0087 reusable asynchronous persisted-byte verifier

## Context

ADR 0086 and ADR 0087 made local payload/checksum persistence publisher-owned and asynchronous,
but `FileSystemManifestRepository.save` still wraps synchronous metadata work with
`BlockingFileSystemOperation`: it writes and forces a complete temporary manifest through a
`FileChannel`, atomically renames it, and forces the manifest directory before completion.
Scheduler-wrapped synchronous file I/O is not asynchronous file I/O.

The final ADR 0087 profiling-only recording observed 547 `jdk.FileForce` events. The manifest
directory was the largest aggregated path in that recording at 147 events / 3.951 seconds. Whole-
object retirement and latest-reference publication also remain visible and are separate follow-up
boundaries. These observations are directional profiling, not exact request attribution or a causal
performance magnitude.

Manifest bytes are already materialized as one deterministic UTF-8 representation with an embedded
SHA-256 trailer. The current product contract promises complete atomic visibility, checksum
integrity, and normal-restart readback. It does not promise stable-media or power-loss survival.

## Decision

1. `FileSystemManifestRepository.save` owns one `AsynchronousFileChannel` for a uniquely named
   same-directory temporary manifest and composes its lifecycle through `Mono.using`.
2. One `ByteBuffer` wraps the complete deterministic checksum-bearing byte array. Partial write
   completions advance that same buffer and resubmit at the exact position until all bytes complete.
3. Completion validates the exact persisted byte count before invoking the existing manifest fault
   boundary, performing a strict same-directory atomic rename, or installing the parsed manifest in
   the bounded verified cache.
4. Completion, asynchronous error, synchronous submission error, and cancellation close the channel.
   Error/cancellation cleanup retains the existing fault-injection rule for intentionally preserved
   temporary artifacts.
5. Request-time manifest publication performs no temporary-file force and no parent-directory force.
   Atomic rename remains a runtime visibility boundary, not stable-media evidence.
6. Startup directory creation, manifest reads, latest-reference publication, capacity metadata,
   multipart metadata, and background artifact retirement are outside this slice. Their synchronous
   or forced behavior must not be reported as removed by this decision.

## Validation

- Manifest atomic/integrity/lifecycle tests pass 12/12, including controlled partial writes through
  one buffer and cancellation/error channel closure. Full storage infrastructure passes 106/106.
- Static Phase 3 passes 21 applicable scenarios and rejects request-time manifest file/directory
  force and scheduler-wrapped byte writes while preserving exact completion, atomic rename, and
  cache ordering.
- Broad WebTestClient passes 234+9+7 applicable scenarios; signed AWS CLI passes 9+4; repository
  infrastructure passes 40/40; packaged normal restart passes 1/1.
- Clean MinIO-first revision `988327b` passes with zero request/integrity/OOM/restart failures,
  exact 249-reference/manifest/payload convergence in 7 ms, and complete cleanup/redaction. It
  records 279,428 / 328,562 operations, PUT ratios 1.964–4.425, GET ratios 0.865–1.169, and
  Magrathea PUT p99 257–673 ms. Average PUT-correlated CPU is 7,295 / 3,573 microseconds per
  operation and block-write operations are 29.59 / 21.45 for Magrathea/MinIO.
- Versus ADR 0087, seven Magrathea PUT phases move +12.3% to +39.6%, one moves -32.7%, and GET
  moves +0.2% to +4.1%. PUT-correlated CPU moves +6.2%, block-write operations -9.4%, and
  throttled time +92.8%. This mixed one-pair movement supports no causal performance/resource
  magnitude or general improvement claim.
- Result SHA-256 is
  `29b26196e126ed192dbc159553a13dfcad21d2f0f8b51ca9461365bfefaa445a`;
  evidence-manifest SHA-256 is
  `ae39db5d44f45e0f52ca453dd99f2ae9312cfb099b0d85981f58d06b8d8114d6`.
- A separate 185-second profiling-only run is blocked from publication by design. Manifest temp
  files disappear from the reported top 60 force paths, but total `jdk.FileForce` events rise
  547→764 and manifest-directory events rise 147→184 under other-force/run variation. Sampled
  allocation weight and GC also rise from 46,526,275,328 bytes / 1,341 events to
  50,082,981,240 / 1,443. The targeted source boundary is absent, but no aggregate force,
  allocation, or causal throughput reduction is claimed. The raw JFR is deleted.

## 2026-08-30 descriptor-aware validation

Exact revision `f798390b` refreshes this lifecycle against the current four-argument manifest save.
The one deterministic checksum-bearing byte sequence includes optional COMPRESS and CRYPT inverse
descriptors plus policy identity; exact completion still precedes fault injection, atomic rename, and
installation of the aggregate `CommittedManifestSnapshot` cache entry. Storage infrastructure
133/133 and complete static Phase 3 25 selected / 67 filtered pass. This current evidence does not
revive file/directory force or establish an allocation/throughput magnitude.

## Consequences

- Synchronous manifest byte write, temporary-file force, and parent-directory force leave the
  request path; the same-directory atomic move remains a synchronous namespace operation.
- A crash or power loss can still lose an acknowledged manifest or its directory entry; that risk was
  already outside the validated baseline and remains explicit.
- Latest-reference publication and retirement can still dominate or contend on metadata force. This
  ADR does not claim the whole PutObject metadata path is asynchronous.
- `REQ-PERF-034` is `implemented-and-validated` for its declared asynchronous immutable-manifest
  publication contract. Latest-reference and retirement force remain separate follow-up scopes.
