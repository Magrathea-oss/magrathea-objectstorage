# ADR 0135: PARANOID_MODE v2 Windowed Transform Composition, Mid-Pipeline Rollback, Concurrent Dedup GC Fence, and Distributed Cluster Parity

## Status

Accepted — 2026-12-27

## Context

Following Wave 2 (`ADR 0134`), four storage-engine and distributed-cluster gaps remained before reaching full single-node and multi-node functional parity:

1. **4-step `PARANOID_MODE` v2 (`DEDUP + COMPRESS + CRYPT + ERASURE_CODING`) and pre-read contradiction validation:**
   - `paranoid-mode-v1` (`COMPRESS,CRYPT,ERASURE_CODING`, Schema-3) applied whole-object compression, AES-256-GCM encryption, and Reed-Solomon erasure coding, whereas `FixedWindowDedupStep` emitted `ChunkUnit` instances that bypassed downstream whole-object `COMPRESS`, `CRYPT`, and `ERASURE_CODING` steps.
   - `REQ-TRANSFORM-002`, `REQ-TRANSFORM-004`, `REQ-TRANSFORM-005`, and `REQ-TRANSFORM-008` require composing `DEDUP` as the first forward step (`DEDUP,COMPRESS,CRYPT,ERASURE_CODING` -> inverse `EC_REASSEMBLY,DECRYPT,DECOMPRESS,DEDUP_REASSEMBLY`) with workflow-scoped reuse, Schema-3 backward read compatibility across `v1 -> v2` catalog upgrades, and fail-closed pre-read manifest contradiction checks.
2. **Mid-pipeline partial shard rollback and concurrent Dedup vs Garbage Collection TOCTOU:**
   - If a multi-shard or multi-window pipeline write failed or was cancelled after persisting early shards/chunks, uncommitted artifacts needed deterministic mid-pipeline deletion (`StorePort.deleteUncommitted`) plus per-trace typed artifact cleanup.
   - Under concurrent deduplicated uploads and `FileSystemArtifactGarbageCollector`, an in-flight upload matching a content-address entry whose previous owning manifest had just become obsolete needed a lock-free pin fence so GC cannot delete the shared physical artifact before the new manifest commits.
3. **Distributed `cluster` profile S3 functional parity:**
   - `ClusterReactiveBucketRepository` previously ignored bucket versioning, object lock, and `BucketConfig` attributes and threw `UnsupportedOperationException` on `delete(Bucket)`.
   - `ClusterReactiveS3ObjectRepository` previously lacked `ConditionalS3ObjectWriteRepository` (`If-Match` / `If-None-Match`), `S3ObjectVersionRepository` (object version history, delete markers, versioned reads, `ListObjectVersions`, version tags), metadata/tagging/legal-hold/retention/lock/encryption/restore updates, and `renameObject`.
4. **Dynamic voter membership transitions and terminal repair history compaction:**
   - `ClusterControlStateMachine` previously held an immutable bootstrap `MembershipSnapshot` (`voters.size() == 3`) without consensus-committed join/decommission/remove/replace transitions advancing `topologyEpoch`, and retained terminal (`SUCCEEDED`/`OBSOLETE`) `RepairJob` and `RepairCommandResult` entries indefinitely across snapshots (arc42 §11 Risks #17 and #23).

## Decision

1. **`PARANOID_MODE` v2 Windowed Transform Pipeline, Schema-4 Manifests & Fail-Closed Contradiction Validator:**
   - When `DEDUP` is combined with `COMPRESS`, `CRYPT`, and/or `ERASURE_CODING`, `ReactiveStorageOrchestrator` segments the upload stream into bounded `dedup.chunkSize` windows, computes each window's plaintext SHA-256 `Fingerprint`, and derives a deterministic `workflowCompatibilityKey` binding `policyId@version`, `deviceHash`, dedup algorithm/size/scope, compression algorithm/level, encryption algorithm/keyId/active key generation, and EC `k+m` geometry (`REQ-TRANSFORM-008`).
   - Intra-upload and cross-object hits under an identical `workflowCompatibilityKey` reuse committed transformed artifacts (`ContentAddressIndex.findTransformedWindow` / `recordTransformedWindow`) without re-running `COMPRESS`, `CRYPT`, or `ERASURE_CODING`. Cache misses run the window sub-pipeline with deterministic window AAD binding (`TransformBoundaryEvidence.forDedupWindow`) and commit self-describing `DedupTransformWindowDescriptor` slices in Schema-4 manifests (`FileSystemManifestRepository`, `WINDOWED_TRANSFORM_SCHEMA_VERSION = 4`), while Schema 0..3 manifests (`paranoid-mode-v1`) remain readable unchanged.
   - `ManifestTransformPlanValidator` derives forward/inverse step chains for any subset of the 4 steps (`REQ-TRANSFORM-004`) and fails closed prior to payload streaming across all contradiction classes (`TRANSFORM_ORDER_INVALID`, `COMPRESSION_DESCRIPTOR_INCOMPLETE`, `ENCRYPTION_DESCRIPTOR_INCOMPLETE`, `ENCRYPTION_FRAME_LAYOUT_INVALID`, `TRANSFORM_LENGTH_INVALID`, `TRANSFORM_CHECKSUM_CHAIN_BROKEN`, `EC_LAYOUT_CONTRADICTORY` per `REQ-TRANSFORM-005`).

2. **Mid-Pipeline Uncommitted Artifact Rollback & Concurrent `DedupArtifactPinRegistry` Fence:**
   - `DataProcessingPipeline` tracks every newly written trace and invokes `StorePort.deleteUncommitted(StorageTrace)` automatically on mid-pipeline error or subscriber cancellation; `ReactiveStorageOrchestrator` cleans up failed write traces by exact per-trace `StorageArtifactKind` (`WHOLE_OBJECT`, `DEDUP_CHUNK`, `EC_DATA_SHARD`, `EC_PARITY_SHARD`, `MULTIPART_PART`).
   - `DedupArtifactPinRegistry` provides a shared `WritePinScope` bound to each `ReactiveStorageOrchestrator.store` lifecycle. Both `FixedWindowDedupStep` and `persistWindowedTransformChunks` pin matched artifact UUIDs first, immediately verify physical artifact metadata on disk (`validateMetadata`), fall back to writing fresh bytes if a stale entry was already reclaimed prior to pinning, and hold the pin until manifest commit completes. `FileSystemArtifactGarbageCollector` checks `pinRegistry.isPinned(id)` under `manifestLifecycle.writeLock()` (including shareable Schema-4 `WHOLE_OBJECT` windows) and defers reclamation of any obsolete manifest with pinned in-flight artifacts.

3. **Distributed Cluster Consensus Parity, Dynamic Membership & Repair History Compaction (`SNAPSHOT_VERSION_11`):**
   - Extends `ClusterControlPlanePort`, `ControlPlaneCodec` (opcodes `80..92`), `RatisControlPlaneAdapter`, and `ClusterControlStateMachine` with backward-compatible `SNAPSHOT_VERSION_11` persistence (keeping `SNAPSHOT_VERSION_1..10` byte-for-byte unchanged when Wave-3 features are unused):
     - Full `BucketNamespace` config persistence (`saveBucket`) and empty-checked `deleteBucket` (`BUCKET_NOT_EMPTY`) wired into `ClusterReactiveBucketRepository`.
     - Linearizable Raft consensus conditional CAS (`ClusterWritePrecondition` for `If-Match` and `If-None-Match` -> `PRECONDITION_FAILED` -> HTTP `412 PreconditionFailed`), replicated object version stacks & delete markers (`ClusterObjectVersionRecord`), consensus metadata/tagging/per-object lock/retention/legal-hold/encryption/restore updates (`updateObjectMetadata` preserving physical artifact length for `VerifiedReader`), cursor-paginated `findByBucketPage`, and `renameObject` wired into `ClusterReactiveS3ObjectRepository`.
     - Consensus dynamic voter membership reconfiguration (`proposeMembershipChange`: `JOIN_VOTER`, `DECOMMISSION_VOTER`, `REMOVE_VOTER`, `REPLACE_VOTER`) enforcing a minimum 3-active-voter quorum, excluding decommissioning voters from new `N=3` placements, and atomically advancing `topologyEpoch`.
     - Consensus terminal repair history compaction (`compactRepairHistory`) pruning terminal `SUCCEEDED`/`OBSOLETE` jobs and associated `RepairCommandResult` replay entries updated on or before a cutoff timestamp beyond `maxRetainedTerminalJobs`, while leaving active/blocked obligations untouched.

## Consequences

- **Positive:**
  - `PARANOID_MODE` v2 executes all four physical steps (`DEDUP`, `COMPRESS`, `CRYPT`, `ERASURE_CODING`) in bounded per-window memory without breaking `paranoid-mode-v1` Schema-3 manifests or default `PLAIN` hot-path performance (`ADR 0109`).
  - Concurrent deduplicated uploads and garbage collection cannot race into dangling artifact references, and mid-pipeline shard failures leave zero orphan files.
  - Distributed `storage-engine,cluster` deployments gain linearizable conditional writes, S3 Bucket/Object Versioning, per-object governance metadata, dynamic voter topology transitions, and bounded repair snapshot growth.
- **Boundaries & Verification:**
  - Verified by `ParanoidModeV2DedupGcAndRollbackTest`, `ClusterParityVersioningCasMembershipCompactionTest` (real 3-voter mTLS Ratis quorum), and `Wave3ParanoidAndClusterParityAcceptanceTest` (`REQ-WAVE3-001..004`), alongside the existing Storage Engine and EP-10 regression suites. Long-duration multi-node P3 saturation soak and operational PKI enrollment remain governed by their respective arc42 §11 boundaries.
