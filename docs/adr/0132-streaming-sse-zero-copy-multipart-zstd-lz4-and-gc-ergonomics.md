# ADR 0132: Streaming 64 KiB SSE-S3, Zero-Copy Multipart Manifest Stitching, Physical ZSTD/LZ4 Codecs, and Container GC Ergonomics

- **Status:** Accepted (2026-12-27)
- **Extends:** ADR 0074, ADR 0086, ADR 0095, ADR 0098, ADR 0109, ADR 0122, ADR 0131
- **Requirements:** `REQ-FASTPATH-001`, `REQ-FASTPATH-002`, `REQ-FASTPATH-003`

## Context

Under `REQ-PERF-042` / `REQ-PERF-044` (ADR 0109), Magrathea Object Storage already leads pinned MinIO across all tested concurrencies (`1.72x–3.38x`) on the single-object `PLAIN` `PutObject` fast path. However, four real-world production paths previously exited or constrained that fast path:

1. **Whole-object heap buffering in `S3ServerSideEncryptionWebFilter`:** SSE-S3 `PutObject` and `GetObject` buffered the complete plaintext and ciphertext payloads in JVM heap (`byte[]`), causing `OutOfMemoryError` on multi-hundred-MiB or multi-GiB encrypted uploads.
2. **Full-object byte rewrite in `CompleteMultipartUpload` and 256 MiB preview caps:** `CompleteMultipartUpload` re-read and re-wrote all uploaded part bytes even on untransformed `PLAIN` policies, failed to preserve composite `"<md5>-<N>"` ETags on subsequent `HeadObject`/`GetObject` reads in the storage-engine repository, and lacked `production`/`developer` profiles unlocking AWS S3's 5 GiB single-PUT / 5 GiB part / 5 TiB assembled-multipart limits.
3. **Unimplemented `ZSTD` and `LZ4` storage-policy codecs:** `CompressionAlgorithm.ZSTD` and `LZ4` were declared in the domain model, but `DataProcessingPipelineFactory` routed every compression policy exclusively to `GzipCompressionStep`.
4. **Constrained-container GC ergonomics and 21-module Dockerfiles:** `docker-compose.yml` omitted an explicit collector flag under its 2-CPU / 768 MiB ceiling (causing HotSpot to select single-threaded `Serial GC`), and `Dockerfile` / `Dockerfile.native` omitted the three multiprotocol modules (`webdav-reactive-api-adapter`, `samba-vfs-gateway-protocol`, `samba-vfs-gateway-grpc-adapter`).

## Decision

1. **Bounded 64 KiB Framed Streaming SSE-S3 (`MAGSSE1\0STRM1` / `MAGSSE2\0STRM1`):**
   - `LocalS3KeyManagementService` adds `encryptObjectStream`, `decryptObjectStream`, and `encryptedStreamLength`, framing plaintext in 64 KiB AES-256-GCM authenticated frames bound to a 96-bit per-stream random ID, bucket/key identity, 0-based frame ordinal, and frame-finality flag (preventing reordering, cross-upload splicing, and truncation while retaining `"MAGSSE1"` / `"MAGSSE2"` header prefixes and backward-compatible decoding of historical single-envelope objects).
   - `S3ServerSideEncryptionWebFilter` computes plaintext length and MD5 incrementally during streaming and propagates exact deterministic `Content-Length` without whole-object heap allocation.
2. **Zero-Copy Multipart Manifest Stitching (`PartUnit` / `MULTIPART_PART`) & AWS S3 5 TiB Scale Profiles:**
   - `S3MultipartPartStore` computes MD5 and SHA-256 in one streaming pass during `UploadPart` without creating extra files in the upload directory (preserving exact calendar cleanup deletion budgets).
   - For untransformed storage policies (e.g., `PLAIN`), `ReactiveStorageOrchestrator.tryStitchMultipartParts` links committed part files directly into `nodes/<node>/chunks/<uuid>` (`StorageArtifactKind.MULTIPART_PART`) via POSIX hard links (`0` payload bytes copied) and commits the `MULTIPART` manifest in `O(parts)` metadata operations; transformed policies (`STANDARD` EC 4+2, `ZSTD`, `LZ4`, `CRYPT`, `DEDUP`) fall back lazily one part at a time while preserving the composite `"<md5>-<partCount>"` ETag across `HeadObject` and `GetObject`.
   - `application-production.properties` and `application-developer.properties` unlock the AWS S3 5 GiB single-PUT, 5 GiB part, and 5 TiB assembled-multipart limits while keeping the default `EP-6` preview bounds intact when neither profile is active.
3. **Physical Bounded 64 KiB `ZSTD` (RFC-8878) and `LZ4` Frame Codecs:**
   - `ZstdCompressionStep` (`com.github.luben:zstd-jni`, XXHash64 content checksums, configurable levels `1..22` with `0 -> 3`) and `Lz4CompressionStep` (`org.apache.commons:commons-compress` official LZ4 Frame Format with XXHash32 block and content checksums) encode bounded 64 KiB frames, while `CompositeCompressionDecoder` verifies wire magic against the committed manifest's `CompressionAlgorithm` fail-closed.
4. **Constrained-Container `G1GC` Ergonomics & 21-Module Dockerfile Parity:**
   - `docker-compose.yml` configures `-XX:+UseG1GC -XX:MaxGCPauseMillis=100 -XX:+UseStringDeduplication` by default for its 2-CPU / 768 MiB container envelope (leaving `deploy/ha3/docker-compose.host-validation.yml` unset per ADR 0108/0109), and both `Dockerfile` and `Dockerfile.native` copy all 21 reactor modules.

## Consequences

- Large encrypted objects, multi-gigabyte/terabyte multipart uploads, and high-speed `ZSTD`/`LZ4` compressed storage classes execute with bounded 64 KiB frame memory without regressing the ADR 0086–0098 `PLAIN` hot path.
- Existing `EP-1`, `EP-6`, `ADR 0098` health-calendar deletion budgets, and `GZIP` transform suites remain backward-compatible.
