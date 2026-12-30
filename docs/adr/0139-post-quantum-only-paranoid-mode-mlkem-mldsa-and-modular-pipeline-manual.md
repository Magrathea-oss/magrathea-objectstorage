# ADR 0139: Post-Quantum-Only `PARANOID_MODE` (`ML-KEM-1024`/`ML-KEM-768` + `ML-DSA-87`/`ML-DSA-65` over `AES-256-GCM`) and Modular Storage Pipeline User Manual

Date: 2026-12-30

## Status

Accepted

## Context

Under [ADR 0095](0095-manifest-authoritative-reversible-storage-transform-composition.md), [ADR 0132](0132-streaming-sse-zero-copy-multipart-zstd-lz4-and-gc-ergonomics.md), and [ADR 0135](0135-paranoid-mode-v2-concurrent-dedup-gc-and-distributed-cluster-parity.md), Magrathea ObjectStore executes a manifest-authoritative, reversible 4-stage storage pipeline (`DEDUP → COMPRESS [ZSTD/LZ4/GZIP] → CRYPT → ERASURE_CODING [Reed-Solomon GF(2^8) k+m]`), where `PARANOID_MODE` is the reserved maximum-assurance storage profile enabling every physical transformation stage.

Two product and security gaps needed closure:

1. **Quantum-safe invariant on `PARANOID_MODE`:** Classical symmetric-only or pre-quantum key wrapping does not enforce NIST Post-Quantum Cryptography (PQC) encapsulation and lattice signature authenticity against *"harvest-now, decrypt-later"* adversaries or forged envelope headers. By explicit product rule, **`PARANOID_MODE` must strictly reject every non-Post-Quantum encryption algorithm** (`NONE`, `AES_GCM`, `SSE_S3`, `SSE_KMS`, `SSE_C`) and fail closed at domain construction, YAML catalog loading, Admin API validation (`/admin/storage-policies/validate`), request-time policy resolution, and manifest deserialization.
2. **User-facing documentation of the Modular Storage Pipeline:** Although all 8 transform subsets (`PLAIN`, `COMPRESS`, `CRYPT`, `EC_4_2`, `COMPRESS_CRYPT`, `COMPRESS_EC`, `CRYPT_EC`, `PARANOID_MODE` v1/v2) were implemented and validated across WebTestClient, AWS CLI, Ratis cluster parity, and multi-protocol ingress, the multilingual User Manual (`docs/usermanual/{en,it,es,de,cn}/index.adoc`) and online portal lacked a dedicated guide explaining the composable 4-stage pipeline, Reed-Solomon $GF(2^8)$ (`k+m`) efficiency after deduplication and compression, Schema-4 self-describing manifests, and `/admin/storage-policies` + `/admin/storage-policies/validate`.

## Decision

1. **Domain-Enforced Post-Quantum-Only `PARANOID_MODE` Invariant (Zero BouncyCastle Leakage into Domain):**
   - `storage-engine-domain` extends `EncryptionAlgorithm` with `ML_KEM_768_AES_256_GCM` and `ML_KEM_1024_AES_256_GCM` (`isPostQuantum()`, `isStoragePolicyCrypt()`), keeping zero external dependencies in `storage-engine-domain`.
   - `StoragePolicy` and `EffectiveStoragePolicy` fail closed with `IllegalArgumentException` whenever `storageClassId` equals `PARANOID_MODE` (case-insensitive) unless an `EncryptionPolicy` is present with `algorithm.isPostQuantum() == true` and a non-blank `KeyReference`.
   - `EffectivePolicyResolver` and `ReactiveStorageOrchestrator` preserve all `isStoragePolicyCrypt()` algorithms when `EncryptionMode.NONE` is requested and reject any S3 request-level SSE (`SSE_S3`, `SSE_KMS`, `SSE_C`) override against `PARANOID_MODE` or any storage-policy `CRYPT` class.
   - `YamlStoragePolicyCatalog`, `FileSystemManifestRepository`, and `FileSystemStoredObjectRepository` enforce and preserve the exact committed `EncryptionAlgorithm` (`ML_KEM_1024_AES_256_GCM` / `ML_KEM_768_AES_256_GCM`) across restarts and catalog evolution (`REQ-TRANSFORM-002`).

2. **Pure-Java NIST FIPS 203 (`ML-KEM`) + FIPS 204 (`ML-DSA`) Streaming Envelope (`MAGPQC01`, `envelopeVersion = 2`):**
   - `storage-engine-reactive-infrastructure` manages `org.bouncycastle:bcprov-jdk18on:1.85` (zero JNI/C modules, reflection-free pure Java, GraalVM native-image compatible).
   - `PostQuantumKemSealSupport` deterministically derives and caches `(ML-KEM-768 + ML-DSA-65)` or `(ML-KEM-1024 + ML-DSA-87)` key pairs in memory from the 32-byte `(keyId, generation)` seed supplied by `KeyProvider` via domain-separated `HKDF-SHA384`, preserving drop-in compatibility with existing key rings and additive key rotation (`ADR 0061`).
   - On write (`AesGcmEncryptionStep`), Frame 1 (`MAGPQC01`, `envelopeVersion = 2`) encapsulates a fresh ephemeral `ML-KEM` shared secret (`1,088` bytes for `ML-KEM-768`; `1,568` bytes for `ML-KEM-1024`), mixes it with the 32-byte symmetric master seed via `HKDF-SHA384` to derive the per-stream 256-bit `AES-256-GCM` DEK (hybrid quantum + classical security), signs `(magic || algId || kemCiphertext || nonce || aad)` with `ML-DSA-65` (`3,309` bytes) or `ML-DSA-87` (`4,627` bytes), and encrypts bounded 64 KiB frames (`MAGPQCFN` for frames `2..N`) under monotonic nonces and frame-ordinal AAD.
   - On read (`AesGcmEncryptionDecoder`), Frame 1 verifies the `ML-DSA` lattice signature in full **before** `ML-KEM` decapsulation or `AES-256-GCM` decryption; any 1-bit tamper in the KEM ciphertext, ML-DSA signature, AAD, or GCM tag aborts closed with zero emitted plaintext bytes. Classical `AES_GCM` (`MAGCRYP1`, `envelopeVersion = 1`) remains fully supported for non-paranoid `CRYPT` storage classes.

3. **Modular Storage Pipeline Documentation & Visual Evidence:**
   - All 5 localized User Manuals (`docs/usermanual/{en,it,es,de,cn}/index.adoc`) now document the 4-stage reversible saving pipeline (`DEDUP → COMPRESS → CRYPT → Reed-Solomon GF(2^8) k+m`), space-efficiency comparison (`1.5×` Reed-Solomon `4+2` *after* dedup + ZSTD/LZ4 compression vs `3×` whole-block CAS replication or dedup-less Reed-Solomon), Schema-4 manifest immutability, Post-Quantum-only `PARANOID_MODE`, and read-only inspection/validation on `/admin/storage-policies` & `/admin/storage-policies/validate` illustrated with live Dark-mode screenshot `10-admin-storage-policies.png`.

## Verification Evidence

- **Unit & Domain Fail-Closed Proofs (`PostQuantumParanoidModePolicyAndCryptoTest`, `StoragePolicyTest`, `EffectivePolicyResolverTest`, `AdminRouterTest`):** Verify rejection of `NONE`, `AES_GCM`, `SSE_S3`, `SSE_KMS`, and request-level SSE overrides on `PARANOID_MODE` across domain objects, YAML loading, and `/admin/storage-policies/validate`; verify 4-frame `200 KiB` `ML-KEM-1024 + ML-DSA-87` and `ML-KEM-768 + ML-DSA-65` round-trip encryption/decryption, randomized KEM encapsulation across identical plaintexts, and 0-byte fail-closed rejection on 1-bit `kemCt` and `mldsaSig` tampering.
- **End-to-End Transform, Dedup GC, Cluster Ratis & 4-Protocol Verification (`BUILD SUCCESS`, `0` failures/errors):**
  - `ParanoidModeV2DedupGcAndRollbackTest` (4/4): Schema-4 `PARANOID_MODE` v2 (`DEDUP → COMPRESS → ML_KEM_1024_AES_256_GCM → EC 4+2`) round-trip, key rotation, v1→v2 upgrade, mid-pipeline shard rollback, and concurrent `DedupArtifactPinRegistry` GC fencing.
  - `StoragePolicyTransformCompositionSpecsCucumberTest`, `TransformPerformancePreflightSpecsCucumberTest`, `TransformParanoidWebTestClientRequirementsCucumberTest`, `TransformParanoidAwsCliRequirementsCucumberTest`, `TransformPolicyHistoryWebTestClientRequirementsCucumberTest`, `TransformPolicyHistoryAwsCliRequirementsCucumberTest`, and `TransformFailureWebTestClientRequirementsCucumberTest` (all green across WebTestClient and real AWS CLI).
  - `Wave3ParanoidAndClusterParityAcceptanceTest` (4/4) and `Wave4TimeMachineAndPeerAdaptersAcceptanceTest` (8/8), plus `ReactiveExecutionInventoryCucumberTest`, `PhaseEp8ArchitectureContractCucumberTest`, `S3ApiSemanticCoverageReportSpecsCucumberTest`, and `ReqSupply001ApplicationSbomCucumberIT` (21-module CycloneDX SBOM including `bcprov-jdk18on:1.85`).

## Consequences

- `PARANOID_MODE` is strictly quantum-safe across every configuration surface and persisted manifest, while non-paranoid policies (`PLAIN`, `STANDARD`, `TRANSFORM_CRYPT`, etc.) retain zero-overhead or classical `AES-256-GCM` flexibility.
- Follow-up track **Wave 1.5** targets foreground per-request CPU hot-path optimization (`GF(2^8)` L1 lookup/SIMD + skipping parity regeneration on healthy `GET`, single-pass streaming digests, 24h SigV4 signing-key caching, batched audit group-commit, and immutable manifest LRU caching).
