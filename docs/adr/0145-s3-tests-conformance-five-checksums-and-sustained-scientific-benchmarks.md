# ADR 0145: Wave 6 (`KA-2` & `KA-6`) S3 Conformance Matrix (`ceph/s3-tests` Categories), Fail-Closed 5-Algorithm Checksums, and Scientific Multi-Regime Benchmark Harness

- **Status:** Accepted
- **Date:** 2026-12-30
- **Requirements:** `REQ-COMPAT-001..005`, `REQ-PROOF-001..005`

## Context

To eliminate any external technical objection regarding S3 protocol conformance, flexible checksum integrity, or short-burst benchmark validity when comparing Magrathea Object Storage against MinIO (`AIStor`), Ceph RGW, SeaweedFS, RustFS, and GarageHQ, Wave 6 requires:
1. **External S3 Conformance & 5-Checksum Certification (`KA-2`):**
   - Reproducible verification across `ceph/s3-tests` functional categories (`bucket_lifecycle`, `object_crud_ranges`, `conditional_writes`, `checksums_5_algorithms`, `multipart_upload`, `versioning_delete_markers`, `worm_object_lock`, `sse_encryption`, `presigned_tagging_cors`, `iam_public_access_block`), official **AWS SDK for Java v2 (`S3Client`)**, `curl`, unified `magrathea` CLI, **Apache Iceberg REST Catalog v1 (`/iceberg/v1`)**, **WebDAV RFC 4918**, and **Magrathea Drive (`/sync/v1`)**.
   - Strict fail-closed incremental verification on `PutObject` and `UploadPart` for all **5 AWS S3 flexible checksum algorithms** (`CRC32`, `CRC32C`, `SHA-1`, `SHA-256`, `CRC64NVME`) plus `Content-MD5` with zero hot-path overhead (`0 ns`) when no checksum header is present.
   - Automatic generation of `docs/conformance-matrix.md` recording exact category pass-rates, verified multi-protocol clients, and transparent known limitations (`14/111` AWS-cloud-only `config-only` operations).
2. **Scientific Multi-Regime Benchmark Harness & Provenance (`KA-6`):**
   - Complementing MinIO's official `warp` baseline profiles with a multi-regime scientific suite (`scripts/benchmarks/run-sustained-suite.sh` + `scripts/benchmarks/sustained_scientific_runner.py` + `scripts/ka6_host_interference_sampler.py`) recording SHA-256 hardware/kernel/JVM provenance across 5 regimes:
     1. Multi-window steady-state throughput (`MiB/s`, `ops/s`), tail latency (`P50 / P95 / P99 / P99.9`), RSS RAM, and per-request CPU (`CPU-ms/req` & `CPU-s/GiB` from `/proc/<pid>/stat` ticks).
     2. Uncached cold-disk NVMe read (`fsync` + `POSIX_FADV_DONTNEED` OS page-cache eviction) vs hot page-cache read.
     3. High-cardinality bucket scaling over `OrderedDiskReferenceIndex` (`O(1)` bounded heap RAM + `< 20 ms` indexed secondary search `GET /{bucket}?search`).
     4. Modular Storage Pipeline & Post-Quantum `PARANOID_MODE` matrix (`PLAIN`, `STANDARD` `Reed-Solomon EC 4+2`, `ZSTD`, `AES_GCM`, and Post-Quantum `PARANOID_MODE` `DEDUP + ZSTD + ML-KEM-1024/AES-256-GCM/ML-DSA-87 + Reed-Solomon EC 4+2`).
     5. Multi-node UUID-bound mTLS Ratis HA3 cluster live voter failure (`W=2` zero-loss quorum continuity) and restart Raft log convergence.

## Decision

1. **Zero-Overhead-When-Absent Streaming 5-Checksum Validator (`S3DeclaredChecksumStreamValidator`):**
   - Validates Base64 formatting and exact digest length (`4`B `CRC32`/`CRC32C`, `8`B `CRC64NVME`, `16`B `MD5`, `20`B `SHA-1`, `32`B `SHA-256`) up front (`400 InvalidDigest`) and incrementally accumulates hardware/table-driven digests across `DataBuffer.readableByteBuffers()` on `PutObject` and `UploadPart`, rejecting single-bit tampering fail-closed with `400 BadDigest` before commit and exposing `<Checksum>` attributes on `GetObjectAttributes`.
2. **Reproducible Conformance & Multi-Regime Benchmark Tooling:**
   - `scripts/conformance/run-s3-conformance-suite.sh` & `scripts/conformance/s3_tests_conformance_probe.py` generate `docs/conformance-matrix.md` and run upstream `pytest s3tests_boto3/functional` whenever `S3TESTS_DIR` is mounted.
   - `scripts/benchmarks/run-sustained-suite.sh` & `scripts/benchmarks/sustained_scientific_runner.py` orchestrate `scripts/ka6_host_interference_sampler.py` (`--profile verify` for CI/Cucumber gates; `--profile full` for `15–30 min` multi-competitor soak) and publish SHA-256-signed results in `docs/benchmarks/sustained-benchmark-manifest.json` and `docs/benchmarks/sustained-benchmark-report.md`.

## Consequences

- Every public conformance and performance claim is backed by executable Cucumber BDD gates (`PhaseKa2AcceptanceTest`, `PhaseKa6AcceptanceTest`), reproducible CLI harnesses, host-interference TSV logs, and SHA-256 hardware/software provenance manifests.
