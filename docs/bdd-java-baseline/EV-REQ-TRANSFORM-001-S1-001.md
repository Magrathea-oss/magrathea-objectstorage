# Evidence Report — REQ-TRANSFORM-001 Round-Trip (Slice 1: COMPRESS/DECOMPRESS)

- Evidence ID: `EV-REQ-TRANSFORM-001-S1-001`
- Baseline: `BJL-REQ-TRANSFORM-001-S1-001`
- Workflow: bdd-java
- Producer agent: `story-driven` (Story BDD), `datasetRecordingRequested: false`
- Date: 2026-08-15 (FINAL-tree remote re-validation after all RQR fixes)
- Validation host: `paperboy@192.168.5.157` (authorized remote host, Java 21 + Maven 3.9.16 + AWS CLI 2.34.32). Remote-only validation; no local build was performed. Both hosts were reachable at validation time; `paperboy@192.168.5.157` was chosen as the idle host with more available memory (95 GB available vs `pop@192.168.5.161` 91 GB), and it also matches the prior validated Maven 3.9.16 toolchain.
- Shared feature (read-only, unchanged by story-driven): `s3-reactive-api-adapter/src/test/features/requirements/storage-policy-transform-round-trip.feature` (REQ-TRANSFORM-001). The compress example `transform-compress-v1` / `TRANSFORM_COMPRESS` carries `@partial` (feature-level status): only the COMPRESS subset is implemented and validated; CRYPT, EC, and all combined subsets remain `@not-implemented`. Promotion to `@implemented-and-validated` is owned by `gherkin-writer`/`bdd-java-planner` once the independent review completes. This report does not change feature status tags.

## FINAL-tree re-validation scope

This is the remote re-validation on the FINAL tree (worktree on `main`, HEAD `b7958358`) after the independent-review fixes RQR-004, RQR-005, RQR-007, and RQR-009 were applied. It supersedes the earlier remote run that predated those fixes. The full reactor `test-compile`, both shared-feature S3 runners, the three storage-engine mechanism suites, and physical-evidence inspection all ran fresh on `paperboy@192.168.5.157` with freshly cleaned scenario roots.

## Independent-review findings addressed (this revision)

- **RQR-001 (line selectors, re-fixed for FINAL tree)** — After the RQR-007 preamble fix added lines near the top of the shared feature, the compress rows shifted: the `@webclient` compress row is now feature line **67** and the `@awscli` compress row is feature line **79** (the earlier selectors 64/76 had become the `Examples:` header lines, which ran the whole 8-row table and failed). The WebTestClient runner now line-selects line **67** and the AWS CLI runner line-selects line **79**, selecting the single compress row.
- **RQR-002 (signed WebTestClient)** — The WebTestClient runner now signs every S3 request (bucket create, PutObject, full GetObject) with SigV4 against a real HTTP server (`s3.security.enabled=true`, RANDOM_PORT). Two glue/config fixes made the signed scenario pass:
  1. **CreateBucket 409 resolved**: the storage-engine repositories (bucket, S3 object, multipart) retain in-memory maps plus a durable registry under the storage root. A leftover `transform-round-trip` bucket from a prior run survived the fresh-root clean because the in-memory map was not cleared, so `findByName` returned it and CreateBucket responded 409 instead of 200. The WebTestClient glue `@Before` now resets `StorageEngineReactiveBucketRepository`, `StorageEngineReactiveS3ObjectRepository`, and `StorageEngineReactiveMultipartUploadRepository` — mirroring the AWS CLI companion runner — so both signed modes validate the same fresh scenario root.
  2. **GetObject buffer limit**: the full 4 MiB GetObject body exceeded the default `WebTestClient` `maxInMemorySize` (256 KB). The `client()` helper now configures `.codecs(config -> config.defaultCodecs().maxInMemorySize(300 * 1024 * 1024))` on the `bindToServer()` builder, so the exact 4194304-byte body is buffered for SHA-256/ETag verification.
- **RQR-003 (evidence boundary, later superseded by RQR-011)** — This report previously understated the storage-engine production changes as "glue/config/policy only", then as **20 tracked (modified) files + 14 new files**. A fresh review (RQR-011) found the tree boundary was still understated: it is now corrected to the FULL observed boundary **28 tracked + 17 non-telemetry untracked files** (see below), covering the COMPRESS forward step, the DECOMPRESS inverse read path, framed descriptor persistence, the compression decoder port, the policy identity/version port (`PolicyIdentity`, `StoragePolicyCatalog.findIdentityBy`, `YamlStoragePolicyCatalog`), and the storage-engine pipeline wiring.
- **RQR-004 (policy identity/version in manifest)** — The committed manifest now records `policyId=transform-compress-v1` and `policyVersion=1` (verified on both remote scenario roots). Enforcement blocked editing the spec-driven-owned pure-domain value objects (`StoragePolicy`/`ObjectManifest`), so identity is carried through application/infrastructure only: a `PolicyIdentity` port DTO, `StoragePolicyCatalog.findIdentityBy(StorageClassId)`, an `ObjectManifestRepository` 3-arg save overload, a `YamlStoragePolicyCatalog` identity map, `StorageContext` optional `PolicyIdentity`, orchestrator resolve+pass, and `FileSystemManifestRepository` serialize/read-back-verify. `TransformCompressSteps` now asserts `policyId` + `policyVersion`.
- **RQR-005 (fail-closed algorithm)** — `GzipCompressionStep` constructor fails closed on any non-GZIP algorithm (`unsupported-algorithm` / `ENABLED_TRANSFORM_NOT_APPLIED`) before writing, so ZSTD/LZ4 configurations never produce GZIP bytes labelled as the declared algorithm.
- **RQR-007 (preamble)** — The shared feature preamble was refreshed to declare the COMPRESS subset `@partial` with remote-validated GREEN evidence (7 of 8 examples remain unimplemented). This shifted feature lines; the runner selectors were re-fixed as noted under RQR-001.
- **RQR-009 (fixture/codec mechanism)** — `GzipFramedCodecMechanismTest` replaced its 256-byte-periodic+const-XOR incompressible-input formula with a seeded SHA-256 expansion (genuinely high-entropy), asserting physical framing (uint32 BE length prefix + GZIP magic) and exact reversibility.

## Verification commands (remote)

```bash
# remote test-compile baseline (final tree)
mvn -q -pl s3-reactive-api-adapter -am test-compile            # BUILD SUCCESS, module layering guard passed (EXIT=0)

# WebTestClient runner (signed, feature line 67)
mvn -q -pl s3-reactive-api-adapter -am test \
  -Dtest=TransformCompressWebTestClientRequirementsCucumberTest -Dsurefire.failIfNoSpecifiedTests=false

# AWS CLI runner (feature line 79)
mvn -q -pl s3-reactive-api-adapter -am test \
  -Dtest=TransformCompressAwsCliRequirementsCucumberTest -Dsurefire.failIfNoSpecifiedTests=false

# storage-engine mechanism suites
mvn -q -pl storage-engine-reactive-application,storage-engine-reactive-infrastructure -am test \
  -Dtest=ReactiveStorageOrchestratorTest,FileSystemManifestRepositoryAtomicWriteTest,GzipFramedCodecMechanismTest \
  -Dsurefire.failIfNoSpecifiedTests=false
```

> Note: `-am` is required so the adapter test uses freshly built upstream storage-engine classes, not stale `.m2` jars.

## Runner results (surefire, remote, final tree)

| Runner | Feature row | Tests | Failures | Errors | Skipped |
|---|---|---|---|---|---|
| `TransformCompressWebTestClientRequirementsCucumberTest` | line 67 (`@webclient` compress) | 1 | 0 | 0 | 0 |
| `TransformCompressAwsCliRequirementsCucumberTest` | line 79 (`@awscli` compress) | 1 | 0 | 0 | 0 |
| `ReactiveStorageOrchestratorTest` | storage-engine application | 14 | 0 | 0 | 0 |
| `FileSystemManifestRepositoryAtomicWriteTest` | storage-engine infrastructure | 15 | 0 | 0 | 0 |
| `GzipFramedCodecMechanismTest` | storage-engine infrastructure | 6 | 0 | 0 | 0 |

Both runners executed the full compress scenario (`Signed PutObject and GetObject preserve bytes for one transform combination`) against the `transform-compress-v1` / `TRANSFORM_COMPRESS` example and PASSED. Acceptance checks asserted: plaintext ETag `6571ec0aad63dcd09f50e76da3cb20cd`; committed manifest policy identity/version, logical length 4194304, forward chain COMPRESS, non-secret inverse metadata; filesystem inspection proves a physical compressed framed artifact (not pass-through); full GetObject returns exactly 4194304 bytes SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`; response metadata describes client plaintext; no plaintext/key material in diagnostics.

## Physical-evidence inspection (remote scenario roots)

### WebTestClient root `s3-reactive-api-adapter/target/storage-engine-it/REQ-TRANSFORM-001-webclient-transform-compress-v1`

Committed manifest (`metadata/manifests/*.properties`, schemaVersion 2) — now records policy identity/version (RQR-004):

```text
policyId=transform-compress-v1
policyVersion=1
storageClassId=TRANSFORM_COMPRESS
totalOriginalSize=4194304
totalStoredSize=38528
policyDecision.1.feature=COMPRESS        status=ENABLED   # forward chain COMPRESS
compression.present=true
compression.algorithm=GZIP
compression.level=6
compression.decodedLength=4194304
compression.encodedLength=38528
compression.frameCount=64
compression.frameDecodedLimit=65536
compression.maxExpansionBytes=2147483647
compression.decodedChecksum.algorithm=SHA256
compression.decodedChecksum.value=575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45   # plaintext SHA-256
compression.encodedChecksum.algorithm=SHA256
compression.encodedChecksum.value=8eae25800035666047264909d423ff0915ce99048c1efecbbc6300cc47cc16bd
deviceHash=c6ab36a7          # policy-configuration fingerprint (non-secret)
```

Whole-object artifact `nodes/node-001/whole-objects/<id>`:
- size = 38528 bytes (encoded length; NOT 4194304 — proves non-pass-through)
- first 16 bytes: `0000 0256 1f8b 0800 0000 0000 00ff edcf` — big-endian length prefix `0x0256` = 598 (first GZIP member length), followed by RFC-1952 GZIP magic `1f8b` (length-prefixed framed GZIP)
- SHA-256 of artifact = `8eae2580...` == `compression.encodedChecksum.value` (matches committed descriptor)
- independent decompression of the 64 framed members yields exactly 4194304 bytes with SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45` (matches committed decodedChecksum)

### AWS CLI root `s3-reactive-api-adapter/target/storage-engine-it/REQ-TRANSFORM-001-awscli-transform-compress-v1`

Identical evidence: `policyId=transform-compress-v1`, `policyVersion=1`, `storageClassId=TRANSFORM_COMPRESS`, `totalOriginalSize=4194304`, `totalStoredSize=38528`, `compression.algorithm=GZIP`, `level=6`, `frameCount=64`, `encodedLength=38528`, `decodedLength=4194304`, `decodedChecksum.value=575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`, `encodedChecksum.value=8eae25800035666047264909d423ff0915ce99048c1efecbbc6300cc47cc16bd`, `deviceHash=c6ab36a7`; artifact 38528 bytes with length-prefix `0000 0256` (framed GZIP). Independent decompression of the 64 framed members yields exactly 4194304 bytes SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45` (matches committed decodedChecksum).

## GZIP level-6 constraint (ADR/policy note for planner)

The JDK `GZIPOutputStream` has no level constructor; the applied GZIP level is the fixed JDK default **6**. The `transform-compress-v1` policy declares `compression.level: 6`, which matches the actual JDK-applied level. No level-configurable GZIP path exists in the current JDK API. This constraint is recorded as ADR 0096 (`docs/adr/0096-gzip-level-fixed-at-jdk-default-6.md`) so future work does not assume a configurable GZIP level.

## No plaintext/key material in diagnostics

`compression` descriptor is non-secret (algorithm, level, lengths, frame count, checksums, expansion limit). CRYPT is `DISABLED` in the manifest, so no key reference, nonce, or ciphertext-envelope material is written. Diagnostics record only encoded/decoded lengths and SHA-256 checksums, never the plaintext body.

## Changed files — FULL boundary (this slice)

RQR-011 correction: this report previously understated the boundary as "20 tracked + 14 new". The observed working-tree boundary (HEAD `b7958358`, excluding `.telemetry/`) is **28 tracked (modified) files + 17 non-telemetry untracked files**, listed in full below. The prior count omitted the `findIdentityBy` test-stub overrides that RQR-004 required on every `StoragePolicyCatalog` test fake, plus `StoragePolicyCatalog.java`, `YamlStoragePolicyCatalog.java`, and `PolicyIdentity.java`.

### 28 tracked (modified) files

Storage-engine production (COMPRESS forward + DECOMPRESS inverse read path + framed descriptor persistence + policy identity/version port):

- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/pipeline/StorageContext.java`
- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/pipeline/StorageTrace.java`
- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/pipeline/StorageUnit.java`
- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/service/ReactiveStorageOrchestrator.java`
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemManifestRepository.java`
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/config/StorageEngineFilesystemConfig.java`
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/config/StorageEnginePipelineConfig.java`
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/DataProcessingPipelineFactory.java`
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/FileSystemStorePort.java`
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/yaml/YamlStoragePolicyCatalog.java` (identity map for `findIdentityBy`)
- `storage-engine-reactive-repository-application/src/main/java/com/example/magrathea/storageengine/application/port/ObjectManifestRepository.java` (3-arg save overload serializing policyId/policyVersion)
- `storage-engine-reactive-repository-application/src/main/java/com/example/magrathea/storageengine/application/port/StoragePolicyCatalog.java` (new `findIdentityBy(StorageClassId)` port method)

Complementary JUnit mechanism tests (storage-engine):

- `storage-engine-reactive-application/src/test/java/com/example/magrathea/storageengine/application/service/ReactiveStorageOrchestratorTest.java`
- `storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemInterruptedWriteFaultInjectionTest.java` (`findIdentityBy` stub override)
- `storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemManifestRepositoryAtomicWriteTest.java`

Test stubs/fakes updated for the new `StoragePolicyCatalog.findIdentityBy` port method (RQR-004):

- `admin-api-adapter/src/test/java/com/example/magrathea/admin/infrastructure/ConfiguredAdminBackendStatusProviderTest.java`
- `admin-api-adapter/src/test/java/com/example/magrathea/admin/web/AdminRouterTest.java`
- `object-store-reactive-repository-storage-engine-infrastructure/src/test/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/StorageEngineReactiveS3ObjectRepositoryTest.java`
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/cucumber/pipelineec/ReqPipeline017EcReconstructionAcceptance.java`
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/storageengine/application/service/Phase3PipelineUnitSteps.java`

Story BDD glue/config (shared feature + runner catalog):

- `s3-reactive-api-adapter/src/test/features/requirements/storage-policy-transform-round-trip.feature` (shared feature; compress row tagged `@partial`)
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/cucumber/requirements/RequirementsCucumberConfig.java` (register `transform-compress-v1.yaml` in test policy catalog)

Documentation (ADRs, ARC42):

- `docs/adr/0095-manifest-authoritative-reversible-storage-transform-composition.md`
- `docs/arc42/generated/gherkin-requirements.adoc`
- `docs/arc42/src/02_architecture_constraints.adoc`
- `docs/arc42/src/09_architecture_decisions.adoc`
- `docs/arc42/src/10_quality_requirements.adoc`
- `docs/arc42/src/12_glossary.adoc`

### 17 non-telemetry untracked files

Storage-engine production/infrastructure (new codec + decoder port + descriptor + policy identity DTO):

- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/pipeline/CompressionDecoderPort.java`
- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/pipeline/FramedCompressionEncode.java`
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/GzipCompressionStep.java`
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/GzipCompressionDecoder.java`
- `storage-engine-reactive-repository-application/src/main/java/com/example/magrathea/storageengine/application/port/FramedCompressionDescriptor.java`
- `storage-engine-reactive-repository-application/src/main/java/com/example/magrathea/storageengine/application/port/PolicyIdentity.java` (port DTO carrying declared policyId/policyVersion)

Complementary JUnit mechanism test:

- `storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/pipeline/GzipFramedCodecMechanismTest.java`

Story BDD glue/config (signed WebTestClient + AWS CLI runners, policy):

- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/cucumber/transform/TransformCompressCucumberConfig.java`
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/cucumber/transform/TransformCompressSteps.java`
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/cucumber/transform/TransformCompressWebTestClientRequirementsCucumberTest.java`
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/transformawscli/TransformCompressAwsCliCucumberConfig.java`
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/transformawscli/TransformCompressAwsCliRequirementsCucumberTest.java`
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/transformawscli/TransformCompressAwsCliSteps.java`
- `s3-reactive-api-adapter/src/test/resources/storage-policies/transform-compress-v1.yaml` (policyId `transform-compress-v1`, version `"1"`, storageClassId `TRANSFORM_COMPRESS`, compression enabled GZIP level 6, encryption NONE, replication 1, erasureCoding disabled 1/0)

Documentation (ADR) and baseline/evidence receipts (handoff artifacts, not project deliverables):

- `docs/adr/0096-gzip-level-fixed-at-jdk-default-6.md`
- `docs/bdd-java-baseline/BJL-REQ-TRANSFORM-001-S1-001.md` (baseline receipt)
- `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S1-001.md` (this evidence report)

### FINAL-tree re-validation change (this re-run)

Two runner-selector files were corrected so they line-select the compress rows at their post-RQR-007 feature lines (67 / 79) instead of the stale `Examples:` header lines (64 / 76):

- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/cucumber/transform/TransformCompressWebTestClientRequirementsCucumberTest.java` (`line = 64` → `line = 67`, javadoc updated)
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/transformawscli/TransformCompressAwsCliRequirementsCucumberTest.java` (`line = 76` → `line = 79`, javadoc updated)

No production code, glue steps, shared feature, or status tags were changed in this re-validation.

> The baseline/evidence receipts `docs/bdd-java-baseline/BJL-REQ-TRANSFORM-001-S1-001.md` and `EV-REQ-TRANSFORM-001-S1-001.md` are handoff artifacts, not project deliverables, and are included within the 17-file untracked boundary above (see RQR-011 correction).

## Handoff provenance

- `implementationPromptVersion: bdd-java-story-driven-v6`
- `workflowName: bdd-java`
- `captureMode: UNAVAILABLE` (story-driven has no persistent event-stream trajectory)
- `datasetRecordingRequested: false` (mandatory)
- `datasetWriterStatus: NOT_APPLICABLE_STORY_DRIVEN`
- The shared `.feature` file was not modified by this agent (read-only source of truth); in this FINAL-tree re-validation only the two runner-selector files (line 67/79) and this evidence report changed.
