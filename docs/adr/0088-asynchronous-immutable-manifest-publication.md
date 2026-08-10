# ADR 0088: Asynchronous immutable-manifest publication

- Status: Accepted; clean comparative confirmation pending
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
- A clean MinIO-first matched packet and optional profiling-only confirmation remain pending. Any
  result must report phase-specific movement and force signatures without assigning a causal
  magnitude.

## Consequences

- Synchronous manifest byte write, temporary-file force, and parent-directory force leave the
  request path; the same-directory atomic move remains a synchronous namespace operation.
- A crash or power loss can still lose an acknowledged manifest or its directory entry; that risk was
  already outside the validated baseline and remains explicit.
- Latest-reference publication and retirement can still dominate or contend on metadata force. This
  ADR does not claim the whole PutObject metadata path is asynchronous.
- `REQ-PERF-034` remains `partial` until the implementation and agreed validation complete.
