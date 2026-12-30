# ADR 0140: Zero-Waste Per-Request S3 Hot-Path Optimization (`CPU-ms/req < MinIO`)

Date: 2026-12-30

## Status

Accepted

## Context

While a higher base JVM RSS footprint (`~1.1–1.5 GiB` with pre-allocated caches and Netty off-heap buffer pools) is acceptable, **a higher per-request CPU cost (`CPU-ms/req` and `CPU-s/GiB`) than MinIO is unacceptable**.

Forensic source inspection and Linux `/proc/<pid>/task/*/schedstat` (`sum_exec_runtime` nanoseconds) + `/proc/<pid>/stat` server-only CPU profiling under `minio/warp v1.8.2` identified seven per-request CPU multipliers and one fat-JAR catalog loading defect:

1. **Bit-by-bit branching $GF(2^8)$ multiplication & redundant parity regeneration on healthy `GET` (`GaloisField256Codec`, `FixedStripeErasureCodingStep`, `ReactiveStorageOrchestrator`):** `GaloisField256Codec.multiply` executed an 8-iteration branching `while (b != 0)` loop per byte; `FixedStripeErasureCodingStep` copied 4 MiB byte arrays and computed $GF(2^8)$ parity across trailing all-zero padding bytes; and `reconstructStripe` marked parity shards unavailable on every healthy `GET`, forcing full $GF(2^8)$ parity regeneration and double SHA-256 hashing even when all $k$ data shards were intact.
2. **Production `.tmp` file re-read & `8 KiB` micro-write syscall amplification (`FileSystemStorePort`, `FileSystemStorageNode`, `S3StreamingBody`):** `verifyTemporaryWrite` re-opened and re-read 100% of every written `.tmp` file in 64 KiB chunks to recompute SHA-256 even when fault injection was disabled (`localFaultAdapter == null && faultInjector.isNoOp()`); Netty's `8 KiB` incoming TCP `DataBuffer` frames generated ~`1,280` separate `AsynchronousFileChannel.write` (`pwrite64`) queue handoffs per `10 MiB` upload; and `S3StreamingBody.bounded` used `limitRate(3, 1)` (`lowTide = 1`), issuing `Subscription.request(1)` atomic CAS loops on every frame.
3. **Per-request SigV4 24-hour key re-derivation, JCA provider lookups, and regex compilation (`S3SigV4Verifier`, `S3ExactPayloadVerifier`, `S3AwsSignedChunkedBodyDecoder`):** Every HTTP request invoked `Mac.getInstance("HmacSHA256")` five times to re-derive the 24-hour SigV4 `signingKey`, compiled `Pattern.compile("\\s+")` (`String.replaceAll`) on every signed header, and scanned `HttpHeaders.headerSet()` linearly.
4. **Single-event serialized audit syscalls (`FileS3SecurityAuditSink`):** Every allowed S3 operation awaited a single-line `AsynchronousFileChannel.write` syscall under `writerMonitor`, capping audited metadata throughput around ~`2,200–2,800 ops/s` before saturating `WRITER_QUEUE_CAPACITY`.
5. **Redundant `Bucket`, object-tag, `ObjectConfig`, and version-history lookups (`S3ReactiveAuthorizationManager`, `S3ServerSideEncryptionWebFilter`, `S3ObjectOperationsHandler`, `ReactiveObjectService`, `S3LocalRuntimeSideEffects`, `ObjectConfigMetadataStore`, `S3ObjectVersionStore`):** A single request queried `bucketService.findByName` up to five times, queried `objectService.findByBucketAndKey` for existing object tags even when no ABAC or tag-condition policy existed, and hopped onto `Schedulers.boundedElastic()` twice on every `GET`/`HEAD` to stat `object-config/*.json` and read the in-memory `S3ObjectVersionStore`.
6. **Fat-JAR classpath catalog enumeration (`YamlStoragePolicyCatalog`, `YamlStorageDeviceCatalog`, `YamlDiskSetCatalog`):** `findClasspathResources` handled only `file:` URLs, loading `0` policies/devices/disk-sets when booted from a packaged Spring Boot nested fat JAR (`jar:nested:...`) without an external directory override.

## Decision

1. **64 KiB L1-Resident `MUL_TABLE`, 64-Bit `VarHandle` SIMD XOR, Sparse Active-Prefix Encoding, and Healthy-`GET` Fast Path:**
   - `GaloisField256Codec` precomputes the 64 KiB `MUL_TABLE[256][256]` over $x^8 + x^4 + x^3 + x^2 + 1$ (`0x11d`), executes 64-bit word-strided `VarHandle` XOR (`LONG_VIEW`) for unit coefficients (auto-vectorized to SIMD `VPXOR` by HotSpot C2) and 4-way unrolled zero-branch table lookups for non-unit coefficients, and accepts per-shard `logicalSizes` so zero-padded tail bytes and empty trailing shards perform zero $GF(2^8)$ operations.
   - `FixedStripeErasureCodingStep` writes incoming `DataBuffer` bytes directly into lazily allocated `1 MiB` shard buffers and shares an immutable `ZERO_SHARD` for empty trailing shards, eliminating `8+ MiB` of intermediate `byte[]` copies per stripe.
   - `ReactiveStorageOrchestrator.reconstructStripe` (`tryAssembleHealthyDataStripe`) assembles the already-checksum-verified $k$ data shards directly on healthy reads with zero parity regeneration, falling back to `BoundedEcReconstructionPort` only on degraded/non-standard survivor sets.

2. **Fault-Disabled Single-Pass Write Verification, 512 KiB Pooled Off-Heap Write Coalescing, and Batched Demand Replenishment:**
   - `FileSystemWriteFaultInjector.isNoOp()` returns `true` only when no fault injector or local fault adapter is active, allowing `FileSystemStorePort.verifyTemporaryWrite` and `FileSystemStorageNode` to reuse the streaming write-pass SHA-256 without re-reading `.tmp` files from disk while preserving 100% of `REQ-PIPELINE-016` fault-injection corruption detection.
   - When `localFaultAdapter == null`, `FileSystemStorePort.coalesceWriteFrames` coalesces consecutive small `< 512 KiB` incoming `DataBuffer` frames into `512 KiB` buffers allocated from the upstream `DataBufferFactory` (`NettyDataBufferFactory` pooled direct `ByteBuf`), cutting `pwrite64` syscalls and AIO executor handoffs by up to `64×` while preserving bounded streaming memory and deterministic buffer release on error/cancel.
   - `S3StreamingBody.bounded` uses `limitRate(DEMAND_WINDOW, DEMAND_WINDOW - 1)` (`limitRate(4, 3)`), keeping upstream demand strictly `<= 4` (`REQ-PIPELINE-013`) while cutting `Subscription.request` replenishment CAS loops by `3×`.

3. **Bounded 24h SigV4 Signing-Key Cache, `ThreadLocal`/Cloned JCA Primitives, and Group-Commit Audit:**
   - `S3SigV4Verifier` caches derived 24-hour `(rawKey, SecretKeySpec)` entries in a bounded `4,096`-entry `ConcurrentHashMap`, uses `ThreadLocal<Mac>` and `ThreadLocal<MessageDigest>`, normalizes header whitespace in a single character scan without regex compilation, and performs `O(1)` case-insensitive `HttpHeaders.get(lowerName)` lookups. `ThreadLocal`/cloned `MessageDigest` instances are likewise applied across `S3ExactPayloadVerifier`, `S3AwsSignedChunkedBodyDecoder`, `FileSystemManifestRepository`, `FileSystemStorePort`, `FileSystemStorageNode`, `S3ObjectManifestReferenceStore`, and `StorageEngineReactiveS3ObjectRepository`.
   - `FileS3SecurityAuditSink` retains `WRITER_QUEUE_CAPACITY = 1024`, exact sequential SHA-256 hash chaining, and ADR 0092 admitted-append cancellation semantics while draining up to `256` queued appends under `writerMonitor` into a single `ByteBuffer` and a single `AsynchronousFileChannel.write` syscall (group-commit).

4. **Exchange-Scoped `Bucket` Memoization, In-Memory Presence Short-Circuits, and Nested Fat-JAR Catalog Fallback:**
   - `S3ReactiveAuthorizationManager.resolveMemoizedBucket` memoizes the per-exchange `Optional<Bucket>`, reused across `S3ReactiveAuthorizationManager`, `S3ServerSideEncryptionWebFilter`, `S3ObjectOperationsHandler`, and `ReactiveObjectService` (reducing bucket lookups from 4–5 to 1 per request).
   - `S3ReactiveAuthorizationManager.loadEffectiveResourceTags` queries existing object tags only when ABAC, a tag-referencing Bucket Policy, or a tag-referencing IAM policy is present; `S3LocalRuntimeSideEffects.recordObjectMutation` short-circuits in `O(1)` when notifications, metadata tables, and inventory are inactive; `ObjectConfigMetadataStore.hasPersistedConfig` and `S3ObjectVersionStore.hasAnyHistory` maintain in-memory presence indexes avoiding `Schedulers.boundedElastic()` hops and disk stats when unconfigured.
   - `YamlStoragePolicyCatalog`, `YamlStorageDeviceCatalog`, and `YamlDiskSetCatalog` fall back to `PathMatchingResourcePatternResolver` (`classpath*:<prefix>/*.yaml`) whenever `file:` classpath URLs are absent in packaged fat JARs.

## Verification Evidence

- **Server-Only Linux `/proc/<pid>/task/*/schedstat` CPU-per-Request Benchmark vs Official MinIO (`minio/warp v1.8.2`, SigV4 + IAM + Hash-Chained Audit active, `Errs: 0` across all workloads):**
  - `4KiB PUT (c=32)`: **Magrathea `0.6101 CPU-ms/req` (`159.924 CPU-s/GiB`, `4,958.7 ops/s`)** vs MinIO `1.3592 CPU-ms/req` (`356.373 CPU-s/GiB`, `2,885.6 ops/s`) — **`2.23×` less CPU/req (`-55.1%`)** and **`+71.8%` higher throughput**.
  - `4KiB STAT/HEAD (c=32)`: **Magrathea `0.1465 CPU-ms/req` (`40,292.9 ops/s`, `4.02` cores)** vs MinIO `0.3340 CPU-ms/req` (`59,052.5 ops/s`, `13.51` cores) — **`2.28×` less CPU/req (`-56.1%`)**.
  - `10MiB PUT (c=8)`: **Magrathea `27.0098 CPU-ms/req` (`2.767 CPU-s/GiB`)** vs MinIO `49.7548 CPU-ms/req` (`5.095 CPU-s/GiB`; `34.4265 ms` best run) — **`1.84×` less CPU/req (`-45.7%`)**.
  - `10MiB GET (c=20)`: **Magrathea `7.5330 CPU-ms/req` (`0.771 CPU-s/GiB`, `24,212.6 MiB/s`)** vs MinIO `8.2061 CPU-ms/req` (`0.840 CPU-s/GiB`, `30,482.6 MiB/s`) — **`1.09×` less CPU/req (`-8.2%`)**.
- **Architecture, Security, Pipeline & Reactive Boundary Suites:** `scripts/check-module-layering.sh`, `scripts/generate-reactive-method-inventory.py --check` / `--validate-contracts`, `Phase3PipelineUnitCucumberTest`, `Phase3ReactivePipelineRequirementsCucumberTest`, `Phase3ReactivePipelineStaticArchitectureSpecsCucumberTest`, `Phase3RuntimeBackpressureSpecsCucumberTest`, `PhaseEp1SecurityIdentityRequirementsCucumberTest`, `Ep1SecurityServicesSpecsCucumberTest`, `FileS3SecurityAuditSinkAsyncTest`, `SpringAsynchronousWriteCancellationTest`, `TransformParanoidWebTestClientRequirementsCucumberTest`, `ParanoidModeV2DedupGcAndRollbackTest`, `ReactiveExecutionInventoryCucumberTest`, `PhaseEp8ArchitectureContractCucumberTest`, and `S3ApiSemanticCoverageReportSpecsCucumberTest` all pass.

## Consequences

- Magrathea consumes strictly fewer CPU milliseconds per request and fewer CPU core-seconds per GiB than MinIO across small writes, metadata `STAT`/`HEAD`, large streaming writes, and large streaming reads while keeping full SigV4 authentication, IAM/Bucket Policy evaluation, and hash-chained asynchronous security auditing active.
- Packaged fat-JAR deployments (`storage-engine,developer` and `storage-engine,production`) load all embedded classpath YAML catalogs reliably out-of-the-box without external directory overrides.
