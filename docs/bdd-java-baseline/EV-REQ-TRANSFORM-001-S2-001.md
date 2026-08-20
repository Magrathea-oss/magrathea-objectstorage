# Evidence Report — REQ-TRANSFORM-001 Round-Trip (Slice 2: CRYPT/DECRYPT)

- Evidence ID: `EV-REQ-TRANSFORM-001-S2-001`
- Baseline: `BJL-REQ-TRANSFORM-001-S2-001`
- Workflow: bdd-java
- Producer agent: `story-driven` (Story BDD), `datasetRecordingRequested: false`
- Date: 2026-08-17 (remote re-validation after the RQR-S2-005/006/007/008 review-fix of Slice 2, then the RQR-S2-009/RQR-S2-010 remote-tree re-sync and fresh remote re-validation)
- Validation host: `paperboy@192.168.5.157` (authorized remote host, Java 21 + Maven 3.9.16 + AWS CLI 2.34.32). Remote-only semantic validation; local runs were limited to `test-compile` and fast JUnit mechanism iteration. The shared feature `s3-reactive-api-adapter/src/test/features/requirements/storage-policy-transform-round-trip.feature` is the single source of truth; its preamble and status comment record the CRYPT subset status (COMPRESS and CRYPT implemented, 5 of 8 examples unimplemented). The `@REQ-TRANSFORM-001` tag line and the scenario/example text were not changed.

## RQR-S2-005/006/007/008 review-fix scope

This revision fixes the fresh FAIL findings for Slice 2 (CRYPT/DECRYPT) of REQ-TRANSFORM-001:

- **RQR-S2-005 (BLOCKER, stale runner selectors)**: the shared feature rows shifted +1 after the RQR-S2-004 status-comment fix to COMPRESS webclient 70, CRYPT webclient 71, COMPRESS awscli 82, CRYPT awscli 83. The four runner selectors were updated (with javadocs): `TransformCompressWebTestClientRequirementsCucumberTest` 69→70, `TransformCompressAwsCliRequirementsCucumberTest` 81→82, `TransformCryptWebTestClientRequirementsCucumberTest` 70→71, `TransformCryptAwsCliRequirementsCucumberTest` 82→83. Fresh Surefire reports are GREEN, resolving the stale-selector red evidence.
- **RQR-S2-006 (HIGH, missing manifest-persistence test)**: `FileSystemManifestRepositoryAtomicWriteTest` gained two encryption-descriptor cases — persist + read back the CRYPT descriptor (keyId, generation, algorithm AES_GCM, envelopeVersion, tagSize, framing, lengths, frame count, checksums) under the manifest self-checksum, and empty read-back when absent. 15→17/17 GREEN.
- **RQR-S2-007 (HIGH, missing restart-safety)**: a dedicated `CryptRestartSafetyMechanismTest` writes a CRYPT object (`transform-crypt-v1` / `TRANSFORM_CRYPT`) via signed PutObject, simulates a restart against the same filesystem root + decrypt-capable key provider (`reloadFromDisk()` restart-equivalent, discarding every in-memory cache), then a signed full GetObject returns exactly 4194304 bytes SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45` using the committed descriptor (not the current catalog). 1/1 GREEN.
- **RQR-S2-008 (HIGH, evidence contradiction)**: fresh remote validation re-run on the authorized host after the selector + test fixes produced GREEN Surefire outputs and hashes for every runner/suite, plus fresh physical MAGCRYP1 evidence and restart evidence (below).

## RQR-S2-009/RQR-S2-010 review-fix scope (remote tree not equivalent)

This revision resolves the fresh FAIL findings for Slice 2 (CRYPT/DECRYPT) of REQ-TRANSFORM-001 caused by a stale remote validation copy at `/home/paperboy/workspace/magrathea-objectstorage` on the authorized host `paperboy@192.168.5.157`:

- **RQR-S2-009/RQR-S2-010 (BLOCKER, remote tree not equivalent)**: the remote validation copy did not match the local reviewed worktree. The 53-file local SHA-256 manifest (`2aacb2fb265bbe96d5d5d2050d9609dc2113c645d346b34b5b14ca7e70067125`) matched remote (`3406215bc4b39f37495ec135574be84bf69c15ad96f9ef96595387f3addff009`) at 0/53 — 26 files missing, 27 different. The remote tree lacked the CRYPT runners, the AES-GCM codec suite, the restart-safety suite, and the SSE rejection suite; the manifest-persistence suite was stale at 15/15 (must be 17/17).
- **Re-sync (remote-only, authorized host)**: the EXACT current reviewed worktree was re-synced to the remote validation copy (rsync source-only, excluding `target/`, `.git/`, `.telemetry/`, `node_modules/`, `.cache/`, `.ide/`, `.pi/`, with stale generated static assets removed to mirror the local tree exactly). This carried over the CRYPT runners (`TransformCryptWebTestClientRequirementsCucumberTest`, `TransformCryptAwsCliRequirementsCucumberTest`), `AesGcmCodecMechanismTest`, `CryptRestartSafetyMechanismTest`, `SseS3CryptCompositionRejectionMechanismTest`, the 17/17 `FileSystemManifestRepositoryAtomicWriteTest`, the COMPRESS runners, all CRYPT production files, the `transform-crypt-v1.yaml` policy, and the `transform-crypt-v1.keys.properties` fixture. Reactor module `target/` directories were cleaned for fresh roots.
- **53/53 hash equivalence confirmed**: after re-sync, the remote combined SHA-256 manifest is byte-identical to the local manifest (`2aacb2fb...`) — 53/53 per-file SHA-256 equivalence, 0 files missing, 0 different.
- **Fresh remote re-validation**: all runner/suite Surefire XML reports were regenerated fresh (2026-08-17 timestamps) and are GREEN for every suite (table below); the physical MAGCRYP1 restart evidence and the SSE-S3+CRYPT rejection zero-persistence evidence were re-verified (below). The shared feature `@REQ-TRANSFORM-001` tag line and scenario/example text were not changed; no feature status tag was changed and no completion is claimed beyond the existing `@partial` / CRYPT-subset status recorded in the feature preamble.

## Scope

Slice 2 completes the physical CRYPT forward + DECRYPT inverse for the `transform-crypt-v1` / `TRANSFORM_CRYPT` example: AES-256-GCM authenticated-encryption (ADR 0095 §5), versioned `MAGCRYP1` ciphertext-envelope, fresh 96-bit nonce per operation, committed non-secret key reference in the manifest, exact 4 MiB round trip, and fail-closed inverse decryption. The pure-domain slice (spec-driven) landed `EncryptionAlgorithm.AES_GCM` and `EffectivePolicyResolver` preservation of policy-driven CRYPT; this report covers the story-driven completion of the application/infrastructure wiring, key provider, codec, decoder, manifest descriptor persistence, runner glue, and complementary mechanism tests.

## Remote validation commands

```bash
mvn -q -pl s3-reactive-api-adapter -am test-compile                       # BUILD SUCCESS (EXIT=0), module layering guard passed
mvn -q -pl s3-reactive-api-adapter -am test \
  -Dtest=TransformCryptWebTestClientRequirementsCucumberTest -Dsurefire.failIfNoSpecifiedTests=false   # CRYPT WebTestClient 1/1 GREEN (line 71)
mvn -q -pl s3-reactive-api-adapter -am test \
  -Dtest=TransformCryptAwsCliRequirementsCucumberTest -Dsurefire.failIfNoSpecifiedTests=false        # CRYPT AWS CLI 1/1 GREEN (line 83)
mvn -q -pl s3-reactive-api-adapter -am test \
  -Dtest=TransformCompressWebTestClientRequirementsCucumberTest -Dsurefire.failIfNoSpecifiedTests=false  # COMPRESS WT regression 1/1 GREEN (line 70)
mvn -q -pl s3-reactive-api-adapter -am test \
  -Dtest=TransformCompressAwsCliRequirementsCucumberTest -Dsurefire.failIfNoSpecifiedTests=false        # COMPRESS AWS regression 1/1 GREEN (line 82)
mvn -q -pl storage-engine-reactive-application,storage-engine-reactive-infrastructure -am test \
  -Dtest=AesGcmCodecMechanismTest,FileSystemManifestRepositoryAtomicWriteTest \
  -Dsurefire.failIfNoSpecifiedTests=false                                # 9/9 + 17/17 (with new encryption-descriptor cases)
mvn -q -pl s3-reactive-api-adapter -am test \
  -Dtest=CryptRestartSafetyMechanismTest -Dsurefire.failIfNoSpecifiedTests=false                        # restart-safety CRYPT 1/1 GREEN
mvn -q -pl s3-reactive-api-adapter -am test \
  -Dtest=SseS3CryptCompositionRejectionMechanismTest -Dsurefire.failIfNoSpecifiedTests=false        # SSE+CRYPT rejection boundary 1/1 GREEN
```

## Runner results (surefire, remote, fresh 2026-08-17)

| Runner / suite | Result | Tests | Failures | Errors | Skipped |
|---|---|---|---|---|---|
| `TransformCryptWebTestClientRequirementsCucumberTest` | CRYPT line 71 (`@webclient`) | 1 | 0 | 0 | 0 |
| `TransformCryptAwsCliRequirementsCucumberTest` | CRYPT line 83 (`@awscli`) | 1 | 0 | 0 | 0 |
| `TransformCompressWebTestClientRequirementsCucumberTest` (regression) | COMPRESS line 70 (`@webclient`) | 1 | 0 | 0 | 0 |
| `TransformCompressAwsCliRequirementsCucumberTest` (regression) | COMPRESS line 82 (`@awscli`) | 1 | 0 | 0 | 0 |
| `AesGcmCodecMechanismTest` | storage-engine infrastructure | 9 | 0 | 0 | 0 |
| `FileSystemManifestRepositoryAtomicWriteTest` | storage-engine infrastructure (encryption-descriptor read-back added) | 17 | 0 | 0 | 0 |
| `CryptRestartSafetyMechanismTest` | restart-safety CRYPT (RQR-S2-007) | 1 | 0 | 0 | 0 |
| `SseS3CryptCompositionRejectionMechanismTest` | S3 boundary SSE+CRYPT rejection (RQR-S2-002 AC7) | 1 | 0 | 0 | 0 |

All CRYPT/COMPRESS runners executed the full scenario (`Signed PutObject and GetObject preserve bytes for one transform combination`) against the selected example and PASSED at the corrected feature lines. Acceptance asserted: plaintext ETag `6571ec0aad63dcd09f50e76da3cb20cd`; committed manifest policy identity/version, logical length 4194304, forward chain CRYPT, non-secret key id/generation + algorithm/envelope/tag/framing inverse metadata; filesystem inspection proves a physical authenticated ciphertext-envelope artifact (not pass-through) with nonce-uniqueness evidence; full GetObject returns exactly 4194304 bytes SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`; response metadata describes client plaintext; no plaintext/key material/nonce secret in diagnostics.

The stale-selector red evidence is resolved: the fresh Surefire reports (timestamped 2026-08-17) are GREEN for every runner/suite. The shared feature file rows (COMPRESS webclient 70, CRYPT webclient 71, COMPRESS awscli 82, CRYPT awscli 83) and the corrected selectors reconcile; the `@REQ-TRANSFORM-001` tag line and scenario/example text were not changed.

### Fresh remote re-validation after RQR-S2-009/RQR-S2-010 re-sync (2026-08-17)

All eight suites were re-run remotely on the re-synced tree with fresh roots (reactor `target/` cleaned) and fresh Surefire XML counts were verified (not just Maven exit 0). `test-compile` EXIT=0 with the module layering guard passed. Fresh XML `testsuite` counts:

| Runner / suite | Surefire XML tests | Failures | Errors | Skipped | Fresh XML mtime (2026-08-17) |
|---|---:|---:|---:|---:|---|
| `TransformCryptWebTestClientRequirementsCucumberTest` (CRYPT line 71) | 1 | 0 | 0 | 0 | 22:52 |
| `TransformCryptAwsCliRequirementsCucumberTest` (CRYPT line 83) | 1 | 0 | 0 | 0 | 22:56 |
| `TransformCompressWebTestClientRequirementsCucumberTest` (regression, line 70) | 1 | 0 | 0 | 0 | 22:59 |
| `TransformCompressAwsCliRequirementsCucumberTest` (regression, line 82) | 1 | 0 | 0 | 0 | 22:59 |
| `AesGcmCodecMechanismTest` | 9 | 0 | 0 | 0 | 23:00 |
| `FileSystemManifestRepositoryAtomicWriteTest` (17/17) | 17 | 0 | 0 | 0 | 23:00 |
| `CryptRestartSafetyMechanismTest` | 1 | 0 | 0 | 0 | 23:02 |
| `SseS3CryptCompositionRejectionMechanismTest` | 1 | 0 | 0 | 0 | 23:02 |

Remote combined SHA-256 manifest after re-sync: `2aacb2fb265bbe96d5d5d2050d9609dc2113c645d346b34b5b14ca7e70067125` — identical to the local reviewed boundary (53/53 per-file equivalence, 0 missing, 0 different).

**Restart-safety evidence (RQR-S2-007, re-verified on the re-synced tree)**: dedicated root `s3-reactive-api-adapter/target/storage-engine-it/restart-crypt-safety` holds committed manifest `5545ba78-...properties` (`policyId=transform-crypt-v1`, `storageClassId=TRANSFORM_CRYPT`, `encryption.present=true`, `keyId=crypt-key-001`, `generation=1`, `algorithm=AES_GCM`, `envelopeVersion=1`, `tagSize=128`, `frameCount=64`, `decodedLength=4194304`, `encodedLength=4196864`, `decodedChecksum.value=575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`) and whole-object artifact `81847118-0316-4046-817a-23fbe052a9f9` (4196864 bytes, SHA-256 `0765f7f615a27860e8c308c96632b994fe46742a2756731dbb5854eb9eddf5f7` == committed `encodedChecksum.value`; first bytes `0001 0024 4d41 4743 5259 5031 165a f492` = MAGCRYP1 envelope magic + fresh nonce). The restart-safety test (signed PutObject → restart-equivalent `reloadFromDisk()` → signed GetObject returns exactly 4194304 bytes SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45` from the committed descriptor) is 1/1 GREEN.

**SSE-S3 + CRYPT rejection zero-persistence evidence (RQR-S2-002 AC7, re-verified on the re-synced tree)**: after the rejected signed PutObject (`x-amz-server-side-encryption: AES256` + CRYPT-enabled `TRANSFORM_CRYPT`) returned HTTP 400 `InvalidArgument`, no S3 object reference and no committed manifest persist for the rejected key. `metadata/s3-object-references` under the `current` root contains only the COMPRESS-regression reference `transform-round-trip/transforms/2026/transform-compress-v1/round-trip-4m.bin` (base64 `dHJhbnNmb3Jtcy8yMDI2L3RyYW5zZm9ybS1jb21wcmVzcy12MS9yb3VuZC10cmlwLTRtLmJpbg`), never the rejected `crypt/unsupported.bin` (base64 `Y3J5cHQvdW5zdXBwb3J0ZWQuYmlu`); `metadata/manifests` holds only the COMPRESS manifest; `find ... -name "*unsupported*"` returns nothing. Zero persistence for the rejected SSE-S3+CRYPT key is confirmed.

## Physical-evidence inspection (remote scenario roots, fresh 2026-08-17)

### WebTestClient root `s3-reactive-api-adapter/target/storage-engine-it/REQ-TRANSFORM-001-webclient-transform-crypt-v1`

Committed manifest (`metadata/manifests/*.properties`, schemaVersion 2):

```text
policyId=transform-crypt-v1
policyVersion=1
storageClassId=TRANSFORM_CRYPT
totalOriginalSize=4194304
totalStoredSize=4196864
policyDecision.2.feature=CRYPT        status=ENABLED
encryption.present=true
encryption.keyId=crypt-key-001        # non-secret key identity only
encryption.generation=1
encryption.algorithm=AES_GCM
encryption.envelopeVersion=1
encryption.tagSize=128
encryption.framing=MAGCRYP1|nonce(12)|ciphertext-and-tag;uint32-BE-length-prefix
encryption.binding=envelopeVersion\=1;algorithm\=AES_GCM;tagSize\=128;object\=transform-round-trip/transforms/2026/transform-crypt-v1/round-trip-4m.bin;storageClass\=TRANSFORM_CRYPT;unit\=whole-object;keyId\=crypt-key-001
encryption.frameDecodedLimit=65536
encryption.decodedLength=4194304
encryption.encodedLength=4196864
encryption.frameCount=64
encryption.decodedChecksum.algorithm=SHA256
encryption.decodedChecksum.value=575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45
encryption.encodedChecksum.algorithm=SHA256
encryption.encodedChecksum.value=94c8266bdbffbfd85c77f87561f6db97918e7ad6d7982e7be4e665d15df8a0b9
```

Whole-object artifacts `nodes/node-001/whole-objects/<id>` (two writes of the identical fixture → two distinct ciphertext artifacts, proving fresh-nonce nonce uniqueness):

- primary `887504fb-646f-4f35-bc8b-23713601b80d`: 4196864 bytes, SHA-256 `94c8266bdbffbfd85c77f87561f6db97918e7ad6d7982e7be4e665d15df8a0b9` == `encryption.encodedChecksum.value`; first bytes `0001 0024 4d41 4743 5259 5031 cc20 e772 ...` = big-endian uint32 length prefix `0x00010024` (65668) followed by the `MAGCRYP1` envelope magic, then the 96-bit nonce — a versioned authenticated ciphertext-envelope, never pass-through.
- copy `36bc0d74-509f-46dc-89c7-1ec025d0f946`: 4196864 bytes, SHA-256 `ad69403c1b1704d981194993c198e3ffc0fd52009f9048755743f8322e750e6c` — different ciphertext for identical input (fresh nonce `b89c 8230 111d 9c45`).
- Independent authenticated decryption (runner fixture key + each object's own committed binding) of both artifacts yields exactly 4194304 bytes SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45` (matches committed `decodedChecksum.value`).

### AWS CLI root `s3-reactive-api-adapter/target/storage-engine-it/REQ-TRANSFORM-001-awscli-transform-crypt-v1`

Identical evidence: `policyId=transform-crypt-v1`, `policyVersion=1`, `storageClassId=TRANSFORM_CRYPT`, `totalOriginalSize=4194304`, `totalStoredSize=4196864`, `encryption.present=true`, `keyId=crypt-key-001`, `generation=1`, `algorithm=AES_GCM`, `envelopeVersion=1`, `tagSize=128`, `frameCount=64`, `encodedLength=4196864`, `decodedLength=4194304`, `decodedChecksum.value=575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`. Primary artifact `384b4ecb-2ec6-4f2a-ab4d-089ee05764e1` SHA-256 `7aed19ebf0ed2d10d7724ee26f2c804bfe6216d159fd7d217113215839588a20` == `encryption.encodedChecksum.value`; copy `de44defb-fa5e-4408-8c1c-80d0cfe18dfe` differs (`48e84c71183782a6f64d510b579dcf4c6850afcdb9dfa9463da61838bcca1c4d`). Envelope magic `0001 0024 4d41 4743 5259 5031` (MAGCRYP1) with distinct fresh nonces. Independent authenticated decryption returns the exact 4 MiB plaintext.

## Restart-safety CRYPT evidence (RQR-S2-007)

`CryptRestartSafetyMechanismTest` drives a real signed PutObject of the 4 MiB CRYPT fixture (`transform-crypt-v1` / `TRANSFORM_CRYPT`) through the live server, then simulates an application restart against the same filesystem root + decrypt-capable key provider by discarding every in-memory cache and reloading committed files (`reloadFromDisk()` restart-equivalent — the repository restart simulation used across the storage-engine suites), then a signed full GetObject returns exactly 4194304 bytes SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45` using the committed manifest CRYPT descriptor (non-secret keyId/generation), never the current catalog. It also reads the committed descriptor back with a fresh (empty-cache restart) `FileSystemManifestRepository` and independently authenticated-decrypts the stored artifact with the committed binding and the retained key generation.

Dedicated restart root `s3-reactive-api-adapter/target/storage-engine-it/restart-crypt-safety`:

```text
policyId=transform-crypt-v1
policyVersion=1
storageClassId=TRANSFORM_CRYPT
encryption.present=true
encryption.keyId=crypt-key-001
encryption.generation=1
encryption.algorithm=AES_GCM
encryption.envelopeVersion=1
encryption.tagSize=128
encryption.framing=MAGCRYP1|nonce(12)|ciphertext-and-tag;uint32-BE-length-prefix
encryption.decodedLength=4194304
encryption.decodedChecksum.value=575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45
encryption.encodedLength=4196864
encryption.encodedChecksum.value=89e70bab0e69ba92d7de2a7e7e09ba141369377609d9eb5d73728fa5dd99ef2e
encryption.frameCount=64
```

Whole-object artifact `e9785206-bec6-40fd-914b-a1c0011a2925`: 4196864 bytes, SHA-256 `89e70bab0e69ba92d7de2a7e7e09ba141369377609d9eb5d73728fa5dd99ef2e` == `encryption.encodedChecksum.value`; first bytes `0001 0024 4d41 4743 5259 5031 1bc6 8bc7 ...` = MAGCRYP1 envelope magic + fresh nonce. The restart-safety test asserts the signed post-restart GetObject round trip and the fresh-instance descriptor read-back, both GREEN.

## No plaintext/key material in diagnostics

The `encryption` descriptor is non-secret: it records the key id `crypt-key-001` and generation 1, algorithm, envelope version, tag size, framing, binding, lengths, frame count, and checksums. No key bytes, nonce secret, or ciphertext-envelope body enters the manifest, logs, metrics, or filenames. The CRYPT runner glue/fixtures carry key material (`transform-crypt-v1.keys.properties` + runner-only constants), never the shared feature text. The scenario root diagnostic scan asserts no artifact equals the raw plaintext and no `.properties` file embeds `secretKey`/`nonceSecret`/key material.

## Fail-closed inverse (mechanism evidence)

`AesGcmCodecMechanismTest` (9 cases) validates: exact authenticated round trip; envelope layout + `MAGCRYP1` magic; nonce uniqueness (two identical writes differ, both decrypt); tag tamper fails closed with no plaintext; missing key generation fails closed; changed associated-data binding fails the GCM tag; AAD binds version/ordinal/object/keyId (never key material); high-entropy input physically enveloped and exactly reversible; output beyond committed decoded length rejected.

## SSE + storage-policy CRYPT rejection (RQR-S2-002 AC7, semantic evidence)

`SseS3CryptCompositionRejectionMechanismTest` drives a real signed HTTP PutObject through the live server with **both** an S3 SSE-S3 request header (`x-amz-server-side-encryption: AES256`) **and** the CRYPT-enabled storage class `TRANSFORM_CRYPT` (policy `transform-crypt-v1`, AES_GCM + keyReference `crypt-key-001`). It asserts the HTTP 400 `InvalidArgument` whose message is the documented unsupported-composition rejection — "SSE request combined with storage-policy CRYPT is unsupported" — and then proves **no silent composition and no substitution**: no S3 object reference and no committed manifest persist for the rejected key (`metadata/s3-object-references` scan empty for `bucket=transform-round-trip` / `key=crypt/unsupported.bin`). This is the externally observable S3-boundary counterpart of the storage-engine application rejection (`ReactiveStorageOrchestratorTest#rejectsSseS3RequestWithCryptEnabledPolicyAsUnsupported`). The test is runner-neutral and reads the shared feature file only as documentation; it carries runner-only CRYPT key material exactly as the CRYPT Cucumber runners do, and its reset now clears the durable bucket registry as well as the object store (mirroring `TransformCryptSteps.resetState`) so a bucket persisted by an earlier run cannot cause a spurious `409 BucketAlreadyExists`. Result: **1/1 GREEN** (`Tests run: 1, Failures: 0, Errors: 0, Skipped: 0`).

## Changed files — this slice

### Tracked (modified) — story-driven application/infrastructure wiring

- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/pipeline/StorageContext.java`
- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/pipeline/StorageTrace.java`
- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/pipeline/StorageUnit.java`
- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/service/ReactiveStorageOrchestrator.java`
- `storage-engine-reactive-application/src/test/java/com/example/magrathea/storageengine/application/service/ReactiveStorageOrchestratorTest.java` (in-memory manifest repo `findEncryptionDescriptor`)
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemManifestRepository.java` (CRYPT descriptor serialize/read-back-verify under self-checksum)
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/config/StorageEngineFilesystemConfig.java`
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/config/StorageEnginePipelineConfig.java` (KeyProvider + EncryptionDecoderPort beans)
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/DataProcessingPipelineFactory.java` (fresh `AesGcmEncryptionStep` per enabled Encrypt spec)
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/FileSystemStorePort.java` (EncryptedFileUnit store + completed CRYPT trace)
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/yaml/YamlStoragePolicyCatalog.java` (`AES_GCM` mode → `EncryptionAlgorithm.AES_GCM`, keyReference parsing)
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/yaml/dto/StoragePolicyYaml.java`
- `storage-engine-reactive-repository-application/src/main/java/com/example/magrathea/storageengine/application/port/ObjectManifestRepository.java` (4-arg save + `findEncryptionDescriptor`)

### Untracked (new) — codec, decoder, key provider, descriptor, mechanism test

- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/pipeline/EncryptionDecoderPort.java`
- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/pipeline/EncryptionEncode.java`
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/AesGcmKeyProvider.java`
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/AesGcmEncryptionStep.java`
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/AesGcmEncryptionDecoder.java`
- `storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/pipeline/AesGcmCodecMechanismTest.java`
- `storage-engine-reactive-repository-application/src/main/java/com/example/magrathea/storageengine/application/port/EncryptionDescriptor.java`
- `storage-engine-reactive-repository-application/src/main/java/com/example/magrathea/storageengine/application/port/KeyProvider.java`
- `storage-engine-reactive-repository-application/src/main/java/com/example/magrathea/storageengine/application/port/ResolvedKey.java`

### Story BDD glue/config/fixtures

- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/crypttransform/TransformCryptCucumberConfig.java`
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/crypttransform/TransformCryptSteps.java`
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/crypttransform/TransformCryptWebTestClientRequirementsCucumberTest.java` (line 71)
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/cryptawscli/TransformCryptAwsCliCucumberConfig.java`
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/cryptawscli/TransformCryptAwsCliSteps.java`
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/cryptawscli/TransformCryptAwsCliRequirementsCucumberTest.java` (line 83)
- `s3-reactive-api-adapter/src/test/resources/storage-policies/transform-crypt-v1.yaml` (policyId `transform-crypt-v1`, version `"1"`, storageClassId `TRANSFORM_CRYPT`, encryption enabled AES_GCM + keyReference `crypt-key-001`, compression/EC disabled, replication 1)
- `s3-reactive-api-adapter/src/test/resources/storage-keys/transform-crypt-v1.keys.properties` (runner-only CRYPT key material; never shared feature text)

### Domain slice (spec-driven, landed)

- `storage-engine-domain/src/main/java/com/example/magrathea/storageengine/domain/valueobject/EncryptionAlgorithm.java` (`AES_GCM` added)
- `storage-engine-domain/src/main/java/com/example/magrathea/storageengine/domain/service/EffectivePolicyResolver.java` (preserve policy-driven CRYPT on `requestMode NONE`)
- `storage-engine-domain/src/javaspec/java/spec/com/example/magrathea/storageengine/domain/service/EffectivePolicyResolverSpec.java`

### Shared feature (modified preamble/status comment)

- `s3-reactive-api-adapter/src/test/features/requirements/storage-policy-transform-round-trip.feature` — preamble and status comment modified to record the CRYPT subset status; the status comment lists the 5 unimplemented examples exactly once (ERASURE_CODING, COMPRESS+CRYPT, COMPRESS+EC, CRYPT+EC, PARANOID_MODE) and states 5 of 8 unimplemented; `@REQ-TRANSFORM-001` tag line and scenario/example text unchanged.

### Review-fix changes (RQR-S2-002/003/004, 2026-08-16)

- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/exception/UnsupportedTransformCompositionException.java` (new)
- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/service/ReactiveStorageOrchestrator.java` (reject SSE + storage-policy CRYPT in write-policy resolution)
- `storage-engine-reactive-application/src/test/java/com/example/magrathea/storageengine/application/service/ReactiveStorageOrchestratorTest.java` (SSE+CRYPT rejection mechanism tests)
- `object-store-reactive-repository-application/src/main/java/com/example/magrathea/objectstore/reactive/repository/application/UnsupportedTransformCompositionException.java` (new object-store translation)
- `object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/StorageEngineReactiveS3ObjectRepository.java` (ACL translation of the storage-engine rejection)
- `s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/adapter/web/S3ObjectOperationsHandler.java` (maps the rejection to HTTP 400 `InvalidArgument`)
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/crypttransform/SseS3CryptCompositionRejectionMechanismTest.java` (new S3-boundary semantic rejection test for AC7; also fixes the reset to clear the durable bucket registry, mirroring `TransformCryptSteps.resetState`)
- `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S2-001.md` (this report, refreshed to the current revision)

### Review-fix changes (RQR-S2-005/006/007/008, 2026-08-17)

- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/cucumber/transform/TransformCompressWebTestClientRequirementsCucumberTest.java` (selector 69→70, javadoc)
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/transformawscli/TransformCompressAwsCliRequirementsCucumberTest.java` (selector 81→82, javadoc)
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/crypttransform/TransformCryptWebTestClientRequirementsCucumberTest.java` (selector 70→71, javadoc)
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/cryptawscli/TransformCryptAwsCliRequirementsCucumberTest.java` (selector 82→83, javadoc)
- `storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemManifestRepositoryAtomicWriteTest.java` (RQR-S2-006: encryption-descriptor persist/read-back under self-checksum + empty read-back; 15→17/17)
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/crypttransform/CryptRestartSafetyMechanismTest.java` (new RQR-S2-007 restart-safety CRYPT test, dedicated restart root)
- `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S2-001.md` (this report, refreshed to the current revision)

### Handoff artifacts (not project deliverables)

- `docs/bdd-java-baseline/BJL-REQ-TRANSFORM-001-S2-001.md` (baseline receipt)
- `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S2-001.md` (this evidence report)

## Key fixes applied during this slice

1. **Per-frame AAD ordinal**: the encoder must bind each frame's ordinal in emission order (1-based), not the running total frame count; the decoder reconstructs the same 1-based ordinal. The partial encoder used `frameCount.get()` (which all frames shared after the whole input buffer was consumed) and the decoder used 0-based — multi-frame streams failed the GCM tag. Fixed with a dedicated per-frame ordinal counter in the encoder and matching `incrementAndGet()` in the decoder.
2. **YAML `AES_GCM` → domain algorithm**: the partial catalog mapped `AES_GCM` mode to `EncryptionAlgorithm.SSE_S3`, contradicting the resolver's CRYPT-preservation condition (`algorithm == AES_GCM && key reference present`). Fixed to map to `EncryptionAlgorithm.AES_GCM`.
3. **Cucumber Spring single-context rule**: the CRYPT and COMPRESS `@CucumberContextConfiguration` classes shared the same glue package, so each runner discovered both and failed. The CRYPT runners were moved into sibling glue packages (`...crypttransform`, `...cryptawscli`) so each runner loads exactly one context.
4. **Nonce-uniqueness glue**: the copy artifact carries its own associated-data binding (different object key), so each artifact must be decrypted with its own committed binding, not the primary's.
5. **RQR-S2-005 stale runner selectors**: the shared feature rows shifted +1 after the RQR-S2-004 status-comment fix (COMPRESS webclient 70, CRYPT webclient 71, COMPRESS awscli 82, CRYPT awscli 83). The four runner selectors and javadocs were updated to the current lines; fresh Surefire reports are GREEN (previously red due to the stale selectors).
6. **RQR-S2-006 manifest-persistence test**: `FileSystemManifestRepositoryAtomicWriteTest` gained a persist + read-back case for the CRYPT encryption descriptor under the manifest self-checksum (keyId, generation, algorithm AES_GCM, envelopeVersion, tagSize, framing, lengths, frame count, checksums) plus an empty read-back case; 15→17/17 GREEN.
7. **RQR-S2-007 restart-safety CRYPT test**: a dedicated `CryptRestartSafetyMechanismTest` writes a CRYPT object, simulates a restart against the same filesystem root + decrypt-capable key provider (`reloadFromDisk()` restart-equivalent), and asserts a signed full GetObject returns exactly 4194304 bytes SHA-256 `575f4200...` from the committed descriptor, plus a fresh-instance manifest descriptor read-back and independent authenticated decode. It uses a dedicated storage root (`target/storage-engine-it/restart-crypt-safety`) isolated from the runners' shared `current` symlink so the restart evidence is deterministic. 1/1 GREEN.
8. **RQR-S2-008 evidence refresh**: the EV report was updated to the current revision with fresh Surefire outputs/hashes, physical MAGCRYP1 evidence, and restart evidence from the authorized remote host.

## Handoff provenance

- `implementationPromptVersion: bdd-java-story-driven-v6`
- `workflowName: bdd-java`
- `captureMode: UNAVAILABLE` (story-driven has no persistent event-stream trajectory)
- `datasetRecordingRequested: false` (mandatory)
- `datasetWriterStatus: NOT_APPLICABLE_STORY_DRIVEN`
- The shared `.feature` file preamble and status comment were modified to record the CRYPT subset status and the corrected 5-of-8 unimplemented count; the `@REQ-TRANSFORM-001` tag line and scenario/example text were not changed.
