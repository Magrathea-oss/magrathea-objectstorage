# ADR 0081: One-descriptor temporary-file force

- Status: Accepted
- Date: 2026-08-10
- Requirement: `REQ-PERF-027`
- Refines: ADR 0070 strict local filesystem publication durability

## Context

ADR 0080's first MinIO-first packet records 7,645 CPU µs and 47.99 block-write operations per
successful Magrathea PUT versus 3,605 µs and 22.10 writes for MinIO. The counters are
whole-container correlations and do not identify individual methods, but source review found a
concrete avoidable pattern at three mandatory Magrathea publication files:

1. write the checksum sidecar, immutable manifest, or latest reference through a convenience API;
2. close that writer;
3. reopen the same temporary file with `FileChannel`; and
4. call `force(true)` before atomic publication.

The reopen does not strengthen durability. The owned writer can issue the same mandatory force
before it closes. This decision does not remove or coalesce a force barrier and therefore does not
claim to explain the observed block-I/O ratio.

## Decision

1. `FileSystemDurability.writeAndForceNew` opens a new temporary file once, loops until every byte
   is written, calls `FileChannel.force(true)`, and only then closes the channel.
2. Artifact checksum sidecars and immutable manifests use that primitive. Manifest UTF-8 bytes are
   encoded once and reused for the forced write, fault context length, and capacity-error context.
3. `DurableFileCommit.writeAndForce` truncates an already owned `Files.createTempFile` path, writes
   every byte, forces the same channel, then closes it. Latest-reference and `DurableJson`
   publication use this primitive.
4. `S3ObjectManifestReferenceStore.ReferenceDurability` retains a default write-then-`forceFile`
   method so fault-injection fixtures can preserve their force-failure seam. Its production strict
   implementation overrides the method with the one-descriptor primitive.
5. The payload temp still retains its existing streamed write, mandatory file force, and persisted
   SHA-256 reread. Checksum/manifest/reference file force, sidecar-first/data-last atomic rename,
   parent-directory force, latest-reference locking, commit-uncertain authoritative reread, and
   predecessor preservation are unchanged.
6. Capacity control-plane persistence, multipart persistence, legacy marker recovery, and other
   paths outside plain PutObject are not performance evidence for this decision and are not used to
   inflate its scope.

## Validation

- `FileSystemDurabilityTest`, `FileSystemStorageNodeAtomicWriteTest`, and
  `FileSystemManifestRepositoryAtomicWriteTest`: 18/18 pass.
- `DurableFileCommitTest` and `S3ObjectManifestReferenceStoreConcurrencyTest`: 10/10 pass,
  including visible commit-uncertainty reconciliation through the retained injection seam.
- Static Phase 3 Cucumber passes 18 applicable scenarios (82 discovered / 64 skipped), including
  exact `FileChannel.force(true)` ordering and retained publication barriers.
- Broad S3/restart and clean matched evidence remain pending. `REQ-PERF-027` is `partial`; no
  throughput, CPU, or block-I/O magnitude is attributed.

## Consequences

- Plain PutObject eliminates three close/reopen descriptor cycles and duplicate manifest UTF-8
  encodings while preserving the same number and ordering of durability barriers.
- The helpers explicitly loop for partial channel writes.
- Any measured movement must be interpreted against ADR 0080 phase telemetry and repeated order
  variation; syscall removal alone is not evidence of a competitive or causal magnitude.
