# ADR 0133: Cursor-Paginated Listings, Streaming S3 Select, Off-Callback gRPC Repair Writes, and Opt-In Policy Durability Profiles

- **Status:** Accepted (2026-12-27)
- **Extends:** ADR 0069, ADR 0076, ADR 0086, ADR 0088, ADR 0089, ADR 0109, ADR 0122, ADR 0132

## Context

Following ADR 0132 (64-KiB streaming SSE-S3, zero-copy multipart manifest stitching, physical ZSTD/LZ4 codecs, and 5-TiB scale profiles), four residual core-hardening items remained across the reactive data plane and storage engine (`arc42 §11` Risks #3, #18, and #29A):

1. **Unbounded Bucket & Version Listing Materializations:**
   - `ListObjects` (v1, `GET /{bucket}`) scanned and buffered the entire bucket via `findByBucket(bucket).collectList()`, ignoring `prefix`, `marker`, and `max-keys`.
   - `ListObjectVersions` (`GET /{bucket}?versions`) loaded all version histories (`ConcurrentHashMap`) and all current references in memory before sorting.
   - `LocalS3VersionedLifecycleTask`, WebDAV `PROPFIND`, and Samba VFS `stat` / `listDir` similarly collected full-bucket streams instead of bounded cursor pages.
2. **Whole-Object Buffering in `SelectObjectContent`:**
   - `S3ObjectOperationsHandler.selectObjectContent` materialized the entire object payload into heap via `DataBufferUtils.join(..., 16 MiB)`, failing on objects larger than 16 MiB and violating the no-`DataBufferUtils.join` streaming rule.
3. **Synchronous Disk Writes in `GrpcReplicaClient.read` Receive Callback (Risk #18):**
   - `GrpcReplicaClient.read` invoked `RepairSink.accept` (`FileChannel.write`) and `RepairSink.verify` (`FileChannel.force`) synchronously inside the grpc-java Netty receive callback before calling `call.request(1)`, risking Netty event-loop stalls under slow storage media.
4. **Opt-In Filesystem Synchronization Profiles Without Fast-Path Regression (Risk #29A / ADR 0122):**
   - The default `PLAIN` / `STANDARD` asynchronous write-completion baseline (ADR 0086/0088/0089) intentionally omits request-time `FileChannel.force` to achieve its `1.72x–3.38x` throughput advantage over MinIO (ADR 0109), while WORM, regulated, and compliance workloads need an opt-in per-policy `fsync` synchronization mode without slowing down default storage classes.

## Decision

### 1. Bounded Cursor Pagination Across S3, Lifecycle, WebDAV, and Samba VFS (`REQ-HARDEN-001`)

- **`ListObjects` v1 (`ListObjectsQuery.page` & `S3BucketOperationsHandler.listObjectsXml`):** Evaluates `prefix`, `marker`, and `max-keys` (`0..1000`, `400 InvalidArgument` on malformed bounds) over `findByBucketPage`, retaining at most `maxKeys + 1` entries in a bounded heap and emitting `IsTruncated`, `NextMarker`, and committed object `ETag`s.
- **`ListObjectVersions` (`S3ObjectVersionStore`, `S3ObjectVersionPageQuery`, `ListVersionsQuery.fromPage`):**
  - Migrates `S3ObjectVersionStore`'s in-memory index to a UTF-8 byte-ordered `ConcurrentSkipListMap` (`S3ObjectKeyOrder`).
  - `StorageEngineReactiveS3ObjectRepository.listVersionsPage` executes a two-cursor sorted merge-join over `versionStore.tailHistories(...)` and bounded `referenceStore.findByBucketPage(...)` slices, honoring `prefix`, `key-marker`, `version-id-marker`, and `max-keys` in `O(maxKeys)` memory and rejecting `version-id-marker` without `key-marker` (`400 InvalidArgument`).
  - `LocalS3VersionedLifecycleTask` streams version pages and flushes key-by-key on key transitions (`O(versions-of-one-key)` memory).
- **WebDAV `PROPFIND` & Samba VFS `stat` / `listDir`:** Use `findByBucketPage` (`limit=1` for virtual-directory `stat`) and dynamically append discovered child directory prefixes to `excludedKeyPrefixes`, allowing `S3ObjectManifestReferenceStore` to jump over arbitrarily large subdirectories in `O(log N)` via `S3ObjectKeyOrder.prefixSuccessor`.

### 2. Streaming Bounded-Memory `SelectObjectContent` (`S3SelectStreamingEvaluator`, `REQ-HARDEN-002`)

- Replaces `DataBufferUtils.join` in `S3ObjectOperationsHandler.selectObjectContent` with `S3SelectStreamingEvaluator`:
  - Compiles and validates SQL expressions (`SELECT <projection> FROM S3Object [WHERE ...] [LIMIT N]`) before committing HTTP response headers (`400 InvalidExpression` on syntax errors).
  - Consumes `S3StreamingBody.bounded(content)` chunk-by-chunk, releasing every `DataBuffer` immediately, enforcing a 1-MiB single-record line cap, and short-circuiting upstream reads via `takeUntil` as soon as `LIMIT N` is satisfied.
  - Supports CSV (positional `_1.._N` and `FileHeaderInfo=USE` header-named columns), JSON Lines (`<JSON><Type>LINES</Type></JSON>`), and incremental RFC-1952 `GZIP` input decompression across arbitrary chunk boundaries.
  - Streams CRC32-framed binary AWS EventStream `Records` frames in bounded 64-KiB flushes followed by `Stats` and `End`.

### 3. Finite Off-Callback Disk Repair Writer in `GrpcReplicaClient` (Risk #18)

- `GrpcReplicaClient` owns a dedicated finite single-worker platform executor (`replica-repair-writer-0`, `ArrayBlockingQueue(64)`, `AbortPolicy`, shut down in `close()`).
- `GrpcReplicaClient.read` preserves `disableAutoRequestWithInitial(1)` manual backpressure: `onNext` validates frame size (`<= 64 KiB`) and hands payload bytes to `repairWriter`; `sink.accept` executes off the gRPC callback thread, and `call.request(1)` is issued strictly after disk acceptance succeeds. `onCompleted` (`sink.verify()`) and terminal `sink.abort()` cleanup are serialized through the same single-worker queue so `RepairSink` is never accessed concurrently and sibling RPCs (`health`, `probe`, `attestTime`) remain non-blocked during slow disk writes.

### 4. Opt-In Per-Policy `DurabilityProfile` Without Regressing the `PLAIN` Fast-Path (`REQ-HARDEN-003`)

- Introduces pure-domain `DurabilityProfile` on `StoragePolicy`, `EffectiveStoragePolicy`, `StorageUnitInfo`, `StoredObject`, and YAML policy definitions (`durabilityProfile:`):
  1. `ASYNC_VERIFIED` (**default** when omitted): zero-allocation no-op in `PolicyDurabilityEnforcer`; preserves the exact ADR 0086/0087/0088/0089/0109 fast-path (`0` request-time `FileChannel.force` calls).
  2. `GROUP_COMMIT_FSYNC` (**opt-in**): forces temporary payload, checksum sidecar, manifest, and latest-reference files with data-only `fdatasync` (`FileChannel.force(false)`) on `storageEngineAsyncFileExecutor` and coalesces concurrent parent-directory `fsync`s into ordered generations via `DirectoryForceBatcher`.
  3. `STRICT_FSYNC` (**opt-in**): synchronously forces payload, checksum sidecar, chunk directory, manifest (`durability.profile=STRICT_FSYNC`), manifest directory, latest reference, and reference directory with `FileChannel.force(true)` on `storageEngineAsyncFileExecutor` before returning `200 OK`, failing closed with `FileSystemCommitUncertainException` / `DurableCommitUncertainException` if any directory sync fails after atomic move.
- **Truthful Scope Boundary (ADR 0122 retained):** `GROUP_COMMIT_FSYNC` and `STRICT_FSYNC` enforce OS/filesystem `fsync`/`fdatasync` barriers from the JVM and survive process restarts, while physical sudden power-loss qualification (`REQ-FS-007/008`) still requires controlled block-device/controller fault injection (`dm-flakey` / VM power-cut) on target deployment hardware before claiming hardware power-loss certification.

## Consequences

- Bucket, version, WebDAV, and Samba directory listings scale in `O(maxKeys)` memory regardless of total bucket cardinality, and `SelectObjectContent` streams arbitrarily large CSV, JSONL, and GZIP objects past the former 16-MiB ceiling without `DataBufferUtils.join`.
- Slow replica repair disks cannot stall gRPC Netty event-loop callbacks or health/time-attestation probes.
- Default `PLAIN` and `STANDARD` policies retain 100% of their ADR 0109 zero-force throughput, while regulated/WORM buckets can opt into `GROUP_COMMIT_FSYNC` or `STRICT_FSYNC` per storage policy.
