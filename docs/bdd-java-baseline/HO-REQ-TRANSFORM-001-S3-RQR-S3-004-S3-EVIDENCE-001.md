# Story-driven handoff — REQ-TRANSFORM-001 S3 review-fix (RQR-S3-004 / RQR-S3-EVIDENCE-001)

- Stop type: success (re-validation GREEN)
- Target: `bdd-java-planner`
- Baseline: `BJL-REQ-TRANSFORM-001-S3-001.md`, HEAD `23743b49` on `main`
- Producer: `story-driven`, `datasetRecordingRequested: false`
- Date: 2026-08-22, ObjectStorage

## Assigned findings — fixed (sound, verified)

### RQR-S3-004 (BLOCKER — bounded read not fully enforced)

The prior guard in `ReactiveStorageOrchestrator.reconstructStripe` bounded ELEMENT COUNT only. `FileSystemStorageNode.readFrom` executed `Files.readAllBytes` on each shard BEFORE `BoundedEcReconstructionAdapter` checked the committed 1-MiB size/checksum, so an oversized/corrupt shard could allocate beyond the claimed `k x 1 MiB` bound, and inconsistent layouts could retain up to `k+m` survivor arrays before adapter rejection. Fixed by enforcing the per-shard byte-size bound BEFORE allocating/reading bytes:

1. `ReactiveStorageOrchestrator.reconstructStripe` now rejects any committed shard whose `storedSize != EcShardLayout.SHARD_SIZE_BYTES` (1 MiB) BEFORE calling `ChunkStorePort.read` — committed per-shard size gate.
2. `reconstructStripe` now rejects a stripe whose data-shard survivor count is not exactly `k` BEFORE building survivor arrays — survivor-cap gate (no up-to-`k+m` survivor arrays before decoder rejection).
3. `FileSystemStorageNode.readFrom` now checks the actual on-disk artifact size against the committed expected size BEFORE `Files.readAllBytes` when a bounded read is requested (`readBounded(ChunkId, long expectedSize)`); `FileSystemChunkStorePort.read(artifact)` routes EC shard reads through `node.readBounded(artifact.chunkId(), artifact.storedSize())` — an oversized/corrupt on-disk shard is rejected with `ChunkIntegrityException` (size-mismatch) before any byte allocation.

The read path never allocates more than the committed bounded shard size, `Flux`/`Mono` cardinality is preserved (no `block`/`collect-unbounded` of oversized data), and the pure-domain `EcShardLayout` and the S3 adapter are unchanged.

### RQR-S3-EVIDENCE-001 (MEDIUM — evidence inventory)

`EV-REQ-TRANSFORM-001-S3-001.md` now lists README.md, ADR 0095, and the four ARC42 files (`docs/arc42/src/02_architecture_constraints.adoc`, `08_concepts.adoc`, `10_quality_requirements.adoc`, `12_glossary.adoc`) as documentation changes, and classifies all six new EC runner/glue classes (`TransformEcWebTestClientRequirementsCucumberTest`, `TransformEcAwsCliRequirementsCucumberTest`, `TransformEcCucumberConfig`, `TransformEcSteps`, `TransformEcAwsCliCucumberConfig`, `TransformEcAwsCliSteps`) as untracked (new), not tracked (modified). The shared feature (single source of truth) is unchanged at SHA `95cab91afbdd014ea9f8d433990910e24d6c78c5b34f92fa8970aa28a32d2bfa`.

## Re-validation (remote-only on authorized host paperboy@192.168.5.157)

Fresh rsync of the exact reviewed worktree (source-only, excluding `target/`, `.git/`, `.telemetry/`, `node_modules/`, `.cache/`, `.ide/`, `.pi/`) to `/home/paperboy/workspace/magrathea-objectstorage` (EXIT=0). Per-file SHA-256 equivalence confirmed: 1768/1768 source files identical (0 missing, 0 different). Feature SHA unchanged remotely at `95cab91afbdd014ea9f8d433990910e24d6c78c5b34f92fa8970aa28a32d2bfa`.

```bash
mvn -q -pl s3-reactive-api-adapter -am test-compile                                                          # EXIT=0
mvn -q -pl s3-reactive-api-adapter -am test -Dtest=TransformEcWebTestClientRequirementsCucumberTest -Dsurefire.failIfNoSpecifiedTests=false   # EC_4_2 WebTestClient 1/1 GREEN (line 74)
mvn -q -pl s3-reactive-api-adapter -am test -Dtest=TransformEcAwsCliRequirementsCucumberTest -Dsurefire.failIfNoSpecifiedTests=false          # EC_4_2 AWS CLI 1/1 GREEN (line 86)
mvn -q -pl s3-reactive-api-adapter -am test -Dtest=TransformCompressWebTestClientRequirementsCucumberTest,TransformCompressAwsCliRequirementsCucumberTest,TransformCryptWebTestClientRequirementsCucumberTest,TransformCryptAwsCliRequirementsCucumberTest -Dsurefire.failIfNoSpecifiedTests=false  # COMPRESS/CRYPT regression 4/4 GREEN
mvn -q -pl storage-engine-reactive-application -am test -Dtest=ReactiveStorageOrchestratorTest -Dsurefire.failIfNoSpecifiedTests=false      # 16/16 GREEN
mvn -q -pl storage-engine-reactive-infrastructure -am test -Dtest=FileSystemManifestRepositoryAtomicWriteTest -Dsurefire.failIfNoSpecifiedTests=false  # 17/17 GREEN
mvn -q -pl storage-engine-reactive-infrastructure -am test -Dtest=FileSystemStorageNodeAtomicWriteTest -Dsurefire.failIfNoSpecifiedTests=false      # 10/10 GREEN (incl. 3 new readBounded tests)
```

Scenario lines executed (Cucumber console `feature:NN`): EC_4_2 WebTestClient line 74, EC_4_2 AWS CLI line 86, COMPRESS lines 72/84, CRYPT lines 73/85.

## Bounded per-shard size guard — exercised (mechanism evidence)

`FileSystemStorageNodeAtomicWriteTest` gained three RQR-S3-004 mechanism tests (10/10 GREEN):
- `readBoundedAcceptsChunkWhoseOnDiskSizeMatchesCommittedBound` — bounded happy path.
- `readBoundedRejectsOversizedChunkBeforeByteAllocation` — an oversized on-disk chunk is rejected with a size-mismatch `ChunkIntegrityException` BEFORE `Files.readAllBytes` (the size guard fires first, before the checksum path).
- `readBoundedRejectsShrunkChunkBeforeByteAllocation` — a truncated on-disk chunk is likewise rejected before allocation.

This proves the guard rejects an oversized/corrupt shard before any byte allocation, so the read path never allocates more than the committed bounded shard size.

## Changed files (this pass)

| File | pre SHA-256 | post SHA-256 |
|---|---|---|
| ReactiveStorageOrchestrator.java | 5291e2323f9beecfa4998db8263149aaac056ae946a9001a10864b8070560c72 | c4d9323d20afb68d41b2c2795417cda8003b9a63edc2967aeb0ae0ec28fa1402 |
| FileSystemChunkStorePort.java | d57d3f0545399dfe9c567b37b37597f51df25340b1b9400247a0cb03397bbcf4 | caa140c494b36d6026255c1918d56c58630d6b42f5051be3e19f7615aa7ccc1f |
| FileSystemStorageNode.java | 0963463d812d6a3c06aca4a25d823cb946cd8a24fc4c829ae4c31bbd5c020490 | 593487bf69459d97094952c69907b01fb5328c918339fc8ca4ce4eec1498d93a |
| FileSystemStorageNodeAtomicWriteTest.java | cb5c86dd66f1ccef4416f7519e10b4f83e666f413146a39208ea45162ad52cd7 | d66c62c8cf34e14dacdfec3ff5fb6c158e79b22b8d5e439c3e1f30de2a5fc6ee |
| EV-REQ-TRANSFORM-001-S3-001.md | (refreshed) | fabefe3b72bdc8dbd5b6c3a87bdfb68cc11469290358e7789ca87febcbeae183 |

`storage-policy-transform-round-trip.feature` — UNCHANGED, SHA `95cab91afbdd014ea9f8d433990910e24d6c78c5b34f92fa8970aa28a32d2bfa` (no Gherkin source change this pass).

## Provenance

- `implementationPromptVersion: bdd-java-story-driven-v6`
- `workflowName: bdd-java`
- `toolRegistryStatus: TOOL_REGISTRY_UNAVAILABLE` (no tool registry exposed in this session)
- `captureMode: UNAVAILABLE` (story-driven has no persistent event-stream trajectory)
- `implementationTraceId` / `rawEventStreamLocation`: UNAVAILABLE
- `baseCommit: 23743b49fc189d0e84f7413d6dc8053e0b4113eb`; `finalCommit: UNAVAILABLE` (worktree uncommitted, no commit authored this pass)
- `redEvidence`: not applicable (review-fix; no new RED authored)
- `greenEvidence`: EC_4_2 WebTestClient 1/1 + AWS CLI 1/1 GREEN; COMPRESS/CRYPT regression 4/4 GREEN; `test-compile` EXIT=0; mechanism suites 16/16, 17/17, 10/10 GREEN
- `verificationCommands`: rsync; remote per-file sha256 1768-file manifest (0 diff); `mvn ... test-compile` EXIT=0; EC + regression runners; bounded-read mechanism tests
- `datasetRecordingRequested: false`
- `datasetWriterStatus: NOT_APPLICABLE_STORY_DRIVEN`
