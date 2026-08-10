# ADR 0081: One-descriptor temporary-file force

- Status: Historical; strict force mode deferred by ADR 0086
- Date: 2026-08-10
- Current requirement status: `REQ-PERF-027` is `not-implemented`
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
- Clean revision `5b2cb12` passes 234 applicable WebTestClient, 9 Phase 1 AWS CLI, 4 Phase 2
  AWS CLI, and 3+3 capacity scenarios with zero failures.
- Its clean MinIO-first matched packet passes 14 Cucumber steps/scenarios (12 skipped), all 32
  phase-resource records, zero request/integrity failures, no OOM/restart, exact convergence, and
  cleanup/checksum gates. It records 233,917 Magrathea / 313,218 MinIO operations, PUT ratios
  1.724–3.938, and GET ratios 0.901–1.841.
- Versus the preceding MinIO-first packet, aggregate Magrathea PUT CPU changes from 7,645 to 7,482
  µs/success (-2.1%), but writes change from 47.99 to 51.66/success and the two repetitions move in
  opposite directions. No throughput, CPU, or block-I/O magnitude is attributed.
- Result SHA-256:
  `7531b1ab56a8ec518a7b9b0b4717a338700303f2dc3ed79d2fb140b0d12ee646`;
  evidence-manifest SHA-256:
  `975f1da7e213720ab94d58ae8a88cd08b9fe200b327fb9b2fde4b915086173bc`.

`REQ-PERF-027` is `implemented-and-validated`; descriptor removal is not a parity claim.

## Consequences

- Plain PutObject eliminates three close/reopen descriptor cycles and duplicate manifest UTF-8
  encodings while preserving the same number and ordering of durability barriers.
- The helpers explicitly loop for partial channel writes.
- Any measured movement must be interpreted against ADR 0080 phase telemetry and repeated order
  variation; syscall removal alone is not evidence of a competitive or causal magnitude.
