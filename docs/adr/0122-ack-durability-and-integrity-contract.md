# ADR 0122: G06 ACK, Durability Boundaries, Streaming Integrity, and Maintenance Separation Contract

- **Status:** Accepted (2026-12-26, G06)
- **Extends:** ADR 0070, ADR 0084, ADR 0086, ADR 0121

## Context

Magrathea Object Storage serves as the common durable object foundation for S3 HTTP, future WebDAV (G10), and future Samba VFS gRPC gateway (G11) adapters. Before expanding ingress protocols, the exact meaning of a successful write acknowledgment (ACK) must be stated unambiguously and reconciled with the actual code paths so visibility, process restart survival, and stable-media power-loss safety are never conflated.

## Decision

### 1. Three Distinct Durability & ACK Boundaries (Truthful Classification)

1. **Visibility / Spring Write Completion (Active Single-Node Payload Baseline — ADR 0086/0087/0088)**:
   - Incoming object bytes stream through `DataBufferUtils.write` onto a caller-owned `AsynchronousFileChannel` into a temporary file, computing size and SHA-256 incrementally during the single source subscription.
   - Before publication, the completed temporary payload is asynchronously re-read and SHA-256 verified against the incoming digest (`REQ-PIPELINE-016` / ADR 0087 bounded reusable buffer).
   - Publication follows strict ordering: checksum sidecar -> atomic rename of checksum -> atomic rename of payload (`AtomicChunkWriteProtocol`) -> immutable manifest write -> atomic latest-object reference swap.
   - Because payload/checksum publication intentionally omits `FileChannel.force` and parent-directory `fsync` (ADR 0086), this boundary guarantees **atomic reader visibility** and **persisted-byte integrity verification**, NOT power-loss durability.
2. **Process Restart Survival & Forced Metadata Boundaries (`DurableFileCommit`, `S3ObjectManifestReferenceStore`, `S3MultipartPartStore`)**:
   - Authoritative latest-object references, durable bucket/JSON metadata, capacity ledgers, and multipart part commits force the temporary file (`channel.force(true)`), perform same-directory `ATOMIC_MOVE`, and force the parent directory (`DirectoryForceBatcher`).
   - Post-move directory-force failure is treated as explicitly *commit-uncertain*: state and live-manifest indices are reconciled without destructive rollback and the caller receives a retryable S3 error.
   - Surviving an application/JVM restart (`StorageEngineRestartSafetyTest`, signed G06 restart suite) proves **process-restart survival** on the host OS page cache/filesystem, NOT sudden power-loss safety.
3. **Stable-Media / Sudden Power-Loss Safety (Explicitly Unclaimed Locally)**:
   - Neither `ATOMIC_MOVE`, JVM kill/restart tests, nor isolated Java `FileChannel.force` tests constitute proof of hardware/controller power-loss safety.
   - Sudden power-loss durability remains explicitly unclaimed until qualified with controlled block-layer fault injection (for example `dm-flakey` / power-cut simulation) on target storage media.

### 2. Streaming Bounds & Integrity Across Transforms

- Single-object and multipart payloads, SigV4 payload hashing, and storage-policy transforms (compression, encryption, erasure coding) remain streaming with bounded buffers; any whole-document reads (such as byte-native manifest verification per ADR 0084) are bounded strictly to small metadata documents.
- Denied requests, lost responses, ENOSPC failures, corrupted bytes, aborted multipart uploads, and deletions must never expose partial publications or dangling latest references.

### 3. Traffic & Diagnostics Decoupled from Maintenance

- Request traffic (S3 GET/PUT/HEAD/DELETE) and diagnostic/health reads never trigger synchronous cleanup, scrub, or physical retirement.
- Background retirement and health maintenance run exclusively through `SystemHealthMaintenanceCoordinator` on bounded schedulers with explicit budgets, observable progress, and clean shutdown disposal.

## Consequences

- Every future ingress (WebDAV in G10, Samba VFS gateway in G11) inherits this exact ACK classification and cannot weaken publication ordering, integrity verification, or failure isolation.
- All G06 verification evidence explicitly distinguishes atomic visibility, process restart survival, and unclaimed power-loss durability.
