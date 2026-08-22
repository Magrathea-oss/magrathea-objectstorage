# Evidence Report — REQ-TRANSFORM-001 Round-Trip (Slice 3: ERASURE_CODING / EC_REASSEMBLY)

- Evidence ID: `EV-REQ-TRANSFORM-001-S3-001`
- Baseline: `BJL-REQ-TRANSFORM-001-S3-001.md`, HEAD `23743b49` on `main`
- Workflow: bdd-java
- Producer agent: `story-driven` (Story BDD), `datasetRecordingRequested: false`
- Date: 2026-08-22, ObjectStorage
- Validation host: `paperboy@192.168.5.157` (authorized remote host, Java 21.0.11 + Maven 3.9.16 + AWS CLI 2.34.32). Remote-only semantic validation; no Maven/Cucumber/AWS CLI run on the dev machine.
- Shared feature (single source of truth): `s3-reactive-api-adapter/src/test/features/requirements/storage-policy-transform-round-trip.feature`
- Feature SHA-256 (after the RQR-S3-GHERKIN-001 prose-merge fix): `95cab91afbdd014ea9f8d433990910e24d6c78c5b34f92fa8970aa28a32d2bfa`

## Re-validation record (prose-merge fix + re-aligned selectors)

A prior pass fixed the stale runner selectors (RQR-S3-001) and added the bounded-read guard (RQR-S3-003) but was BLOCKED (`REGRESSION_DETECTED`): the shared feature did not parse because the status-comment refresh introduced a free-text description line 20 starting with `@not-implemented: ...`, which Gherkin rejects as an invalid tag (`A tag may not contain whitespace`), failing discovery for EVERY `@SelectClasspathResource` runner on this feature.

This pass applies the RQR-S3-GHERKIN-001 fix: the dangling prose fragment was merged into one clean sentence on line 19 (duplicated line 20 removed), which shifted every EC/COMPRESS/CRYPT row by -1. No scenario text, examples, or scenario bodies changed; all status-tag lines kept intact. The prose merge changed the feature SHA from `ad22f6fc...` to `95cab91afbdd014ea9f8d433990910e24d6c78c5b34f92fa8970aa28a32d2bfa` and shifted the EC_4_2 rows 75/87 -> 74/86 and the COMPRESS/CRYPT rows to 72/84/73/85. All runner selectors were re-aligned to the current rows (EC_4_2 WebTestClient line 74, EC_4_2 AWS CLI line 86, COMPRESS regression lines 72/84, CRYPT regression lines 73/85) and verified by grep and by executed scenario line in the fresh runner evidence.

## Re-validation record (RQR-S3-004 + RQR-S3-EVIDENCE-001 fix, re-validated GREEN)

A fresh independent `requirements-quality-reviewer` pass returned `RQR-S3-004 (BLOCKER)` and `RQR-S3-EVIDENCE-001 (MEDIUM)` against this slice. This pass closes both:

- **RQR-S3-004 (BLOCKER, bounded read not fully enforced):** the prior guard bounded ELEMENT COUNT only. `FileSystemStorageNode.readFrom` executed `Files.readAllBytes` on each shard BEFORE `BoundedEcReconstructionAdapter` checked the committed 1-MiB size/checksum, so an oversized/corrupt shard could allocate beyond the claimed `k x 1 MiB` bound, and inconsistent layouts could retain up to `k+m` survivor arrays before adapter rejection. Fixed by enforcing the per-shard byte-size bound BEFORE allocating/reading bytes: `ReactiveStorageOrchestrator.reconstructStripe` now rejects any committed shard whose `storedSize != EcShardLayout.SHARD_SIZE_BYTES` (1 MiB) before any read, caps the survivor set to exactly `k` (rejecting more than k survivors before building survivor arrays), and `FileSystemStorageNode.readFrom` now checks the actual on-disk size against the committed bound BEFORE `Files.readAllBytes` (via `FileSystemChunkStorePort.read(artifact)` routing EC shard reads through `node.readBounded(artifact.chunkId(), artifact.storedSize())`). The read path never allocates more than the committed bounded shard size, and `Flux`/`Mono` cardinality is preserved (no `block`/`collect-unbounded` of oversized data). The pure-domain `EcShardLayout` and the S3 adapter are unchanged.
- **RQR-S3-EVIDENCE-001 (MEDIUM, evidence inventory):** the changed-file inventory omitted README.md, ADR 0095, and four ARC42 files (`02_architecture_constraints.adoc`, `08_concepts.adoc`, `10_quality_requirements.adoc`, `12_glossary.adoc`), and wrongly listed the new EC runner classes under "Tracked (modified)". This report now lists the documentation paths as documentation changes and classifies all six EC runner/glue classes (`TransformEcWebTestClientRequirementsCucumberTest`, `TransformEcAwsCliRequirementsCucumberTest`, `TransformEcCucumberConfig`, `TransformEcSteps`, `TransformEcAwsCliCucumberConfig`, `TransformEcAwsCliSteps`) as untracked (new).

Re-validation was re-run remotely on the authorized host against the exact reviewed worktree (rsync source-only, EXIT=0) with the feature SHA unchanged at `95cab91afbdd014ea9f8d433990910e24d6c78c5b34f92fa8970aa28a32d2bfa`.

## Re-validation record (RQR-S3-DOC-002 sync — arc42 10_quality_requirements.adoc fix, re-synced GREEN)

A fresh independent `requirements-quality-reviewer` pass found the remote validation tree was stale: `docs/arc42/src/10_quality_requirements.adoc` differed locally (`425f6e26...`) vs remote (`84d3ca07...`) because arc42's RQR-S3-DOC-002 fix (Scenario 35, lines 74/86) was applied locally AFTER the previous rsync, and `HO-REQ-TRANSFORM-001-S3-RQR-S3-004-S3-EVIDENCE-001.md` was missing remotely. This pass re-syncs the exact reviewed worktree to the remote validation tree and re-pins fresh evidence against the current remote tree.

- Re-rsync of the exact reviewed worktree (source-only, excluding `target/`, `.git/`, `.telemetry/`, `node_modules/`, `.cache/`, `.ide/`, `.pi/`; nested `node_modules/` under `magrathea-ui/`, `bootstrap-application/node/`, and `bootstrap-application/src/main/scripts/`, plus generated frontend assets, are outside the Java validation source inventory) to `/home/paperboy/workspace/magrathea-objectstorage` (EXIT=0). The full current source inventory is now **1769 files**.
- Per-file SHA-256 equivalence confirmed: **1769/1769** source files identical (0 missing, 0 different). `docs/arc42/src/10_quality_requirements.adoc` now matches locally and remotely at `425f6e2694a4bc94aed070c1cd99a5d29d6e8f3f8c48f415fe1263c8777d3937`; `HO-REQ-TRANSFORM-001-S3-RQR-S3-004-S3-EVIDENCE-001.md` is present remotely at `91e8a42aec824fa3ae890d8fcdad08754015a5e751baa19695a325abd3701ace`. Shared feature SHA unchanged at `95cab91afbdd014ea9f8d433990910e24d6c78c5b34f92fa8970aa28a32d2bfa`.
- `.telemetry/` is excluded from the delivery/review boundary (no trajectory capture is synced or reviewed).
- Re-run on the exact synced remote tree (fresh roots): `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0; EC_4_2 WebTestClient 1/1 GREEN (feature line 74), EC_4_2 AWS CLI 1/1 GREEN (feature line 86), COMPRESS/CRYPT regression 4/4 GREEN (feature lines 72/84/73/85). All six runners: tests=1 failures=0 errors=0 skipped=0 (surefire XML, remote, fresh).

## Scope

This slice completes the physical ERASURE_CODING forward (explicit 4 data + 2 parity 1-MiB shard set via `FixedStripeErasureCodingStep`/`GaloisField256Codec`) and the EC_REASSEMBLY inverse (reconstruction on full read) for the `transform-ec-4-2-v1` / `EC_4_2` example. The write path already recorded schema-3 EC layout (`EcShardLayout` on `StorageArtifactReferenceDescriptor`); the gap closed here was the single-node read path, which previously filtered `EC_PARITY_SHARD` and streamed `EC_DATA_SHARD` buffers directly (truncated to logical length) with only DECRYPT then DECOMPRESS applied. EC_REASSEMBLY is now wired into the read path (application orchestration), driven by the committed manifest descriptor (never the current catalog), so a committed EC artifact is reconstructed from k checksum-valid survivors before any DECRYPT/DECOMPRESS.

## Bounded-read guard (RQR-S3-003 + RQR-S3-004) — confirmed

The read path enforces the bounded-read guard BEFORE allocating/reading any bytes, so an oversized or corrupt EC shard is never read into memory beyond the committed bounded size.

- **RQR-S3-003 artifact-count gate (kept):** `ReactiveStorageOrchestrator.reconstructStripe` rejects a committed EC stripe whose descriptor set exceeds the exact `k+m` shard set (from `EcShardLayout.dataBlocks + parityBlocks`, bounded ≤32) with `IllegalStateException` before any unbounded materialization.
- **RQR-S3-004 committed per-shard size gate (new):** `reconstructStripe` rejects any committed shard whose `storedSize != EcShardLayout.SHARD_SIZE_BYTES` (1 MiB) BEFORE calling `ChunkStorePort.read`, so the read path never allocates more than the committed bounded shard size.
- **RQR-S3-004 survivor-cap gate (new):** `reconstructStripe` rejects a stripe whose data-shard survivor count is not exactly `k` BEFORE building survivor arrays, so an inconsistent layout can never retain up to `k+m` survivor arrays before decoder rejection.
- **RQR-S3-004 actual-size gate in the storage node (new):** `FileSystemStorageNode.readFrom` now checks the actual on-disk artifact size against the committed expected size BEFORE `Files.readAllBytes` when a bounded read is requested. `FileSystemChunkStorePort.read(artifact)` routes shard reads through `node.readBounded(artifact.chunkId(), artifact.storedSize())`, so an oversized/corrupt on-disk shard is rejected with `ChunkIntegrityException` (size-mismatch) before any byte allocation — the guard fires before `Files.readAllBytes` and before the decoder's `validateCommittedBytes`.

The survivors `collectList()` is therefore bounded to at most `k x 1 MiB` per stripe; non-shard artifacts were already rejected in `prepareEcChunkReading`. The read path never collects an unbounded artifact list.

## Acceptance evidence (from the shared scenario, both runners GREEN)

- Signed PutObject succeeds with plaintext ETag `6571ec0aad63dcd09f50e76da3cb20cd`.
- Committed manifest records policy identity/version (`transform-ec-4-2-v1` / `1`), storage class `EC_4_2`, logical length `4194304`, forward chain `ERASURE_CODING` (policyDecision enabled), inverse chain `EC_REASSEMBLY`, and non-secret EC geometry: artifactCount 6, each artifact an EC shard with explicit `ecLayout.dataBlocks=4`, `parityBlocks=2`, `stripeIndex=0`, `stripeLogicalLength=4194304`, shard index, parity flag, and committed shard SHA-256.
- Filesystem inspection finds the explicit 4+2 shard set: 6 × 1048576-byte shard files in `nodes/node-001/chunks/` (each with a `.sha256` sidecar whose SHA-256 equals the committed `finalChecksum.value`), and `nodes/node-001/whole-objects/` is empty — proving EC is physical (4 data shards + 2 parity shards), never a pass-through single whole-object artifact.
- Signed full GetObject returns exactly 4194304 bytes with SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`.
- Response metadata describes the client plaintext (Content-Length 4194304, plaintext MD5 ETag), never EC padding or parity bytes.
- No plaintext or key material is written to diagnostic evidence.

## Remote validation commands (authorized host, fresh roots)

```bash
mvn -q -pl s3-reactive-api-adapter -am test-compile                                                        # BUILD SUCCESS (EXIT=0)
mvn -q -pl s3-reactive-api-adapter -am test -Dtest=TransformEcWebTestClientRequirementsCucumberTest -Dsurefire.failIfNoSpecifiedTests=false   # EC WebTestClient 1/1 GREEN (line 74)
mvn -q -pl s3-reactive-api-adapter -am test -Dtest=TransformEcAwsCliRequirementsCucumberTest -Dsurefire.failIfNoSpecifiedTests=false          # EC AWS CLI 1/1 GREEN (line 86)
mvn -q -pl s3-reactive-api-adapter -am test -Dtest=TransformCompressWebTestClientRequirementsCucumberTest,TransformCompressAwsCliRequirementsCucumberTest,TransformCryptWebTestClientRequirementsCucumberTest,TransformCryptAwsCliRequirementsCucumberTest -Dsurefire.failIfNoSpecifiedTests=false  # COMPRESS/CRYPT regression 4/4 GREEN
```

## Runner / suite results (surefire XML, remote, fresh)

| Runner / suite | Result | Tests | Failures | Errors | Skipped |
|---|---|---|---|---|---|
| `TransformEcWebTestClientRequirementsCucumberTest` | EC_4_2 line 74 (`@webclient`) | 1 | 0 | 0 | 0 |
| `TransformEcAwsCliRequirementsCucumberTest` | EC_4_2 line 86 (`@awscli`) | 1 | 0 | 0 | 0 |
| `TransformCompressWebTestClientRequirementsCucumberTest` (regression) | COMPRESS line 72 | 1 | 0 | 0 | 0 |
| `TransformCompressAwsCliRequirementsCucumberTest` (regression) | COMPRESS line 84 | 1 | 0 | 0 | 0 |
| `TransformCryptWebTestClientRequirementsCucumberTest` (regression) | CRYPT line 73 | 1 | 0 | 0 | 0 |
| `TransformCryptAwsCliRequirementsCucumberTest` (regression) | CRYPT line 85 | 1 | 0 | 0 | 0 |
| `ReactiveStorageOrchestratorTest` | storage-engine application | 16 | 0 | 0 | 0 |
| `FileSystemManifestRepositoryAtomicWriteTest` | storage-engine infrastructure | 17 | 0 | 0 | 0 |
| `FileSystemStorageNodeAtomicWriteTest` | storage-engine infrastructure (bounded-read guard) | 10 | 0 | 0 | 0 |

All GREEN. The shared feature parses correctly after the RQR-S3-GHERKIN-001 prose merge; each scenario executed at its intended feature row — EC_4_2 at line 74 / line 86, COMPRESS at lines 72/84, CRYPT at lines 73/85 (confirmed via Cucumber console `feature:NN` markers and the cucumber-json scenario `line` fields), without `FeatureParserException`. The bounded per-shard size guard is exercised by the mechanism suite: `FileSystemStorageNodeAtomicWriteTest.readBoundedRejectsOversizedChunkBeforeByteAllocation` and `readBoundedRejectsShrunkChunkBeforeByteAllocation` prove an oversized/corrupt on-disk shard is rejected with a size-mismatch `ChunkIntegrityException` BEFORE `Files.readAllBytes` (the size guard fires first, before the checksum path), while `readBoundedAcceptsChunkWhoseOnDiskSizeMatchesCommittedBound` proves the bounded happy path.

## Physical-evidence inspection (remote scenario roots)

### WebTestClient root `s3-reactive-api-adapter/target/storage-engine-it/REQ-TRANSFORM-001-webclient-transform-ec-4-2-v1`

Committed manifest `metadata/manifests/<id>.properties` (schema 3):

```text
policyId=transform-ec-4-2-v1
policyVersion=1
storageClassId=EC_4_2
totalOriginalSize=4194304
totalStoredSize=6291456
artifactCount=6
artifact.0..3.kind=EC_DATA_SHARD   shardIndex=0..3 parity=false
artifact.4..5.kind=EC_PARITY_SHARD shardIndex=4..5 parity=true
each artifact: ecLayout.dataBlocks=4 parityBlocks=2 stripeIndex=0 stripeLogicalLength=4194304
data shard checksum (0..3): 042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc
parity shard checksum (4):  30e14955ebf1352266dc2ff8067e68104607e750abb9d3b36582b8af909fcb58
parity shard checksum (5):  0e6dc401441c38570f1545a76f37dc25a46846fea818d814942344996b325434
```

Shard files `nodes/node-001/chunks/<id>` (6 files, each 1048576 bytes) with `.sha256` sidecars matching the committed `finalChecksum.value`; `nodes/node-001/whole-objects/` is empty (no pass-through whole-object artifact). The 4 data shards share checksum `042d84d3...` because the fixture byte formula `(offset * 31 + 17) & 0xff` is periodic with period 256 (each 1-MiB shard is the same 256-byte pattern repeated); the 2 parity shards are distinct and prove physical EC. The data-shard reassembly and the signed GetObject both reproduce exactly 4194304 bytes SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`.

### AWS CLI root `s3-reactive-api-adapter/target/storage-engine-it/REQ-TRANSFORM-001-awscli-transform-ec-4-2-v1`

Identical evidence: `policyId=transform-ec-4-2-v1`, `policyVersion=1`, `storageClassId=EC_4_2`, `totalOriginalSize=4194304`, `totalStoredSize=6291456`, `artifactCount=6` (4 data + 2 parity), 6 × 1048576-byte shard files in `nodes/node-001/chunks/`, `nodes/node-001/whole-objects/` empty. Signed GetObject returns exactly 4194304 bytes SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`.

## Implementation (story-driven application/infrastructure wiring)

- `ReactiveStorageOrchestrator.prepareChunkReading` now branches: when the committed manifest references EC shards, `prepareEcChunkReading` groups artifacts by stripe index and, per stripe, `reconstructStripe` reads the k data shards as checksum-valid survivors (via `ChunkStorePort.read`) and passes the m parity shards as `unavailable` to `BoundedEcReconstructionPort.reconstruct`, emitting the verified logical stripe bytes before `prepareResponseStreaming` applies any DECRYPT/DECOMPRESS. Driven by the committed schema-3 manifest descriptor, never the current catalog. Non-EC reads keep the existing streaming path.
- Bounded-read guard (RQR-S3-003 + RQR-S3-004): `reconstructStripe` rejects a committed EC stripe whose descriptor set exceeds the exact `k+m` shard set BEFORE the survivors `collectList()`; it also rejects any committed shard whose `storedSize != EcShardLayout.SHARD_SIZE_BYTES` and any stripe whose data-shard survivor count is not exactly `k` BEFORE any read allocation. `FileSystemChunkStorePort.read(artifact)` routes EC shard reads through `node.readBounded(artifact.chunkId(), artifact.storedSize())`, and `FileSystemStorageNode.readFrom` checks the actual on-disk size BEFORE `Files.readAllBytes`, so an oversized/corrupt shard is rejected before any byte allocation. The read path retains at most `k x 1 MiB` per stripe and never collects an unbounded artifact list.
- Reactive discipline preserved: per-stripe bounded decode (reads only k data shards, max k×1-MiB in flight), `concatMap` concurrency 1, no `block`/`blockLast`/`Future.get`/unbounded materialization; the GF(256) loop runs on the `storage-ec-reconstruction` bounded scheduler (`newBoundedElastic(1,16)`).
- Domain purity preserved: `EcShardLayout` (pure domain value object) unchanged; `GaloisField256Codec` stays infrastructure.
- Thin adapter preserved: the S3 adapter (`StorageEngineReactiveS3ObjectRepository`) still calls `orchestrator.readBuffers`/`prepareReadBuffers`; no EC orchestration was added to the S3 handler.

## Changed files

### Tracked (modified) — story-driven application/infrastructure wiring + selectors

- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/service/ReactiveStorageOrchestrator.java` (EC_REASSEMBLY read path: `prepareEcChunkReading`, `reconstructStripe`, `isEcManifest`, `bufferForVerifiedStripe`; `BoundedEcReconstructionPort` field + constructor; RQR-S3-003 + RQR-S3-004 bounded-read guards: artifact-count, committed per-shard size, survivor-cap)
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemChunkStorePort.java` (RQR-S3-004: routes shard reads through `node.readBounded(artifact.chunkId(), artifact.storedSize())`)
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemStorageNode.java` (RQR-S3-004: `readBounded` + actual on-disk size check before `Files.readAllBytes`)
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/config/StorageEnginePipelineConfig.java` (bounded `storageEcReconstructionScheduler` + `boundedEcReconstructionPort` beans)
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/config/StorageEngineFilesystemConfig.java` (orchestrator bean wired with `BoundedEcReconstructionPort`)
- `storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemStorageNodeAtomicWriteTest.java` (RQR-S3-004 mechanism tests: `readBounded` happy path + oversized/shrunk shard rejection before read)
- `s3-reactive-api-adapter/.../cucumber/transform/TransformCompressWebTestClientRequirementsCucumberTest.java` (line 72)
- `s3-reactive-api-adapter/.../transformawscli/TransformCompressAwsCliRequirementsCucumberTest.java` (line 84)
- `s3-reactive-api-adapter/.../crypttransform/TransformCryptWebTestClientRequirementsCucumberTest.java` (line 73)
- `s3-reactive-api-adapter/.../cryptawscli/TransformCryptAwsCliRequirementsCucumberTest.java` (line 85)

### Untracked (new) — Story BDD EC runner/glue/config/fixtures

- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/ectransform/TransformEcWebTestClientRequirementsCucumberTest.java` (EC_4_2 webclient runner, line 74)
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/ecawscli/TransformEcAwsCliRequirementsCucumberTest.java` (EC_4_2 awscli runner, line 86)
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/ectransform/TransformEcCucumberConfig.java`
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/ectransform/TransformEcSteps.java`
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/ecawscli/TransformEcAwsCliCucumberConfig.java`
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/ecawscli/TransformEcAwsCliSteps.java`
- `s3-reactive-api-adapter/src/test/resources/storage-policies/transform-ec-4-2-v1.yaml` (policyId `transform-ec-4-2-v1`, version `"1"`, storageClassId `EC_4_2`, erasureCoding enabled 4+2, compression/encryption disabled, replication 1)

### Documentation changes (this slice — README + ADR 0095 + ARC42)

- `README.md` (current architecture status: REQ-TRANSFORM-001 `@partial`, ERASURE_CODING / EC_4_2 subset remote-validated GREEN, 2026-08-21)
- `docs/adr/0095-manifest-authoritative-reversible-storage-transform-composition.md` (ADR 0095 status + §6 EC read-path decision)
- `docs/arc42/src/02_architecture_constraints.adoc` (single-node transform-chain EC read-path constraint)
- `docs/arc42/src/08_concepts.adoc` (Single-node Reversible Storage-transform EC Chain concept)
- `docs/arc42/src/10_quality_requirements.adoc` (Scenario 35 Physical ERASURE_CODING Round Trip + EC_4_2 timing status)
- `docs/arc42/src/12_glossary.adoc` (ERASURE_CODING / EC_REASSEMBLY boundary, EC shard, EC reassembly, EC geometry, EC stripe terms)

### Shared feature (this pass — RQR-S3-GHERKIN-001 prose-merge fix, lines 19-20)

- `s3-reactive-api-adapter/src/test/features/requirements/storage-policy-transform-round-trip.feature`: lines 19-20 had duplicated/malformed living-documentation prose (line 19 ended with a dangling fragment `'...the remaining 4 subsets are'` and line 20 repeated `'The remaining 4 subsets remain not implemented: COMPRESS+CRYPT, COMPRESS+EC, CRYPT+EC, and PARANOID_MODE combined subsets.'`). Merged into one clean sentence on line 19; redundant line removed. No scenario text, examples, or scenario bodies changed; all status-tag lines kept intact. New feature SHA-256 `95cab91afbdd014ea9f8d433990910e24d6c78c5b34f92fa8970aa28a32d2bfa` (was `ad22f6fc7ed950191576b2795628ee68ad256c9c2cab0c39896c6dc780eb016c`). EC_4_2 rows shifted 75/87 -> 74/86 and COMPRESS/CRYPT rows to 72/84/73/85 (one line removed).

### Handoff artifacts (not project deliverables)

- `docs/bdd-java-baseline/BJL-REQ-TRANSFORM-001-S3-001.md` (baseline receipt)
- `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S3-001.md` (this evidence report)
- `docs/bdd-java-baseline/HO-REQ-TRANSFORM-001-S3-RQR-S3-001-S3-003.md` (prior handoff)
- `docs/bdd-java-baseline/HO-REQ-TRANSFORM-001-S3-RQR-S3-004-S3-EVIDENCE-001.md` (this pass handoff)

## Remote tree equivalence (RQR-S3-DOC-002 sync pass — current)

After a fresh rsync of the exact reviewed worktree (source-only, excluding `target/`, `.git/`, `.telemetry/`, `node_modules/`, `.cache/`, `.ide/`, `.pi/`; nested `node_modules/` and generated frontend assets are outside the Java validation source inventory) to `/home/paperboy/workspace/magrathea-objectstorage` (EXIT=0), the full current source inventory is SHA-256 equivalent between the local reviewed worktree and the remote validation copy: **1769/1769** source files identical (0 missing, 0 different; stale remote `target/` build artifacts are excluded from the equivalence set). `docs/arc42/src/10_quality_requirements.adoc` matches locally and remotely at `425f6e2694a4bc94aed070c1cd99a5d29d6e8f3f8c48f415fe1263c8777d3937`; `HO-REQ-TRANSFORM-001-S3-RQR-S3-004-S3-EVIDENCE-001.md` is present remotely. The shared feature matches remotely at `95cab91afbdd014ea9f8d433990910e24d6c78c5b34f92fa8970aa28a32d2bfa` (unchanged). `.telemetry/` is excluded from the delivery/review boundary.

## No plaintext/key material in diagnostics

The EC representation is a shard set, never the raw plaintext (proven by filesystem inspection: no whole-object artifact, no shard equals the fixture). The EC geometry in the manifest is non-secret (data/parity counts, stripe/shard layout, shard checksums); no key material is involved in the standalone EC example. The runner diagnostic scan asserts no diagnostic artifact contains the full 4 MiB plaintext and no `.properties` embeds secret/key material.

## Handoff provenance

- `implementationPromptVersion: bdd-java-story-driven-v6`
- `workflowName: bdd-java`
- `captureMode: UNAVAILABLE` (story-driven has no persistent event-stream trajectory)
- `verificationCommands`: rsync source-only (EXIT=0); remote per-file sha256 1769-file manifest (0 diff, 1769/1769); `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0; EC_4_2 WebTestClient 1/1 (line 74) + AWS CLI 1/1 (line 86); COMPRESS/CRYPT regression 4/4 (lines 72/84/73/85); remote surefire XML (1/0/0/0 each)
- `datasetRecordingRequested: false` (mandatory)
- `datasetWriterStatus: NOT_APPLICABLE_STORY_DRIVEN`
