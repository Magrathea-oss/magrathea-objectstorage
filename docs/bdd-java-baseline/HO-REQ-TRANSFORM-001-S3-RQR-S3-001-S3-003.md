# Story-driven handoff — REQ-TRANSFORM-001 S3 review-fix (RQR-S3-001 / RQR-S3-003)

- Stop type: `REGRESSION_DETECTED` (re-validation blocked)
- Target: `bdd-java-planner`
- Baseline: `BJL-REQ-TRANSFORM-001-S3-001.md`, HEAD `23743b49fc189d0e84f7413d6dc8053e0b4113eb` on `main`
- Producer: `story-driven`, `datasetRecordingRequested: false`

## Assigned findings — fixed (sound, verified)

- **RQR-S3-001 (BLOCKER — stale runner selectors)**: EC_4_2 WebTestClient selector `line 72 -> 75` and AWS CLI selector `line 84 -> 87` (with javadocs), so both select the EC_4_2 row (`transform-ec-4-2-v1` / `EC_4_2` / `ERASURE_CODING` / `EC_REASSEMBLY` / explicit 4+2 data/parity shard set), not the PLAIN rows.
  - `s3-reactive-api-adapter/.../ectransform/TransformEcWebTestClientRequirementsCucumberTest.java`
  - `s3-reactive-api-adapter/.../ecawscli/TransformEcAwsCliRequirementsCucumberTest.java`
- **RQR-S3-003 (HIGH — unbounded read before validation)**: added a bounded artifact-count guard at the start of `ReactiveStorageOrchestrator.reconstructStripe` BEFORE the survivors `collectList()`. A committed EC stripe whose descriptor set exceeds the exact `k+m` shard set (from `EcShardLayout.dataBlocks+parityBlocks`, bounded ≤32) is rejected with `IllegalStateException` before any unbounded materialization. The read path therefore retains at most `k×1 MiB` per stripe and never collects an unbounded artifact list. Non-shard artifacts were already rejected in `prepareEcChunkReading`.
  - `storage-engine-reactive-application/.../service/ReactiveStorageOrchestrator.java`
- **COMPRESS/CRYPT selector drift (task-mandated check)**: verified selectors against shifted feature; they had drifted with the +3 status-comment shift. Fixed `line 70 -> 73` (compress webclient), `line 82 -> 85` (compress awscli), `line 71 -> 74` (crypt webclient), `line 83 -> 86` (crypt awscli), with javadocs.

## Re-validation — BLOCKED (REGRESSION_DETECTED)

Remote-only validation on authorized host `paperboy@192.168.5.157` (cachyos-x8664, Java 21.0.11, Maven 3.9.16, AWS CLI 2.34.32), remote tree `/home/paperboy/workspace/magrathea-objectstorage`.

- Rsync source-only (excluding `target/`, `.git/`, `.telemetry/`, `node_modules/`, `.cache/`, `.ide/`, `.pi/`): EXIT=0.
- Remote tree equivalence: confirmed — 15/15 per-file SHA-256 equal between local reviewed worktree and remote, including the shifted shared feature at `54c9158ae729269ffe7e6ec0fbb2ada34bb50471c7f334e3ef93109aa69390de` (matches the reviewed local feature SHA-256). 0 missing, 0 different.
- `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 (module layering guard passed).
- **EC WebTestClient runner (line 75) FAILED at discovery**: `FeatureParserException: Failed to parse resource at classpath:requirements/storage-policy-transform-round-trip.feature (20:3): A tag may not contain whitespace`. The shared feature does not parse.

## Root cause of the blocker (shared feature, gherkin-writer-owned)

The status-comment refresh in `requirements/storage-policy-transform-round-trip.feature` introduced a free-text line 20 that starts with `@not-implemented: ...`:

```text
(PLAIN), COMPRESS, CRYPT, and ERASURE_CODING are validated; the remaining 4 subsets are
@not-implemented: COMPRESS+CRYPT, COMPRESS+EC, CRYPT+EC, and PARANOID_MODE combined subsets.
```

Gherkin parses a description line starting with `@` as a tag line; `@not-implemented:` with trailing text is invalid (`A tag may not contain whitespace`). This prevents ALL runner discovery (EC, COMPRESS, CRYPT — every `@SelectClasspathResource` on this feature). The feature SHA is the reviewed value `54c9158a...`, so the reviewed worktree carries this parse regression; the RQR-S3-001 finding was a static selector-vs-lines observation and did not require a parseable feature.

story-driven must not change shared Gherkin source text (workflow ownership = gherkin-writer; task constraint "do NOT change shared feature scenario text"; feature SHA must remain `54c9158a...`).

## Requested planner action

1. Delegate to `gherkin-writer` a runner-neutral mechanical fix: reword feature line 20 so it does not start with `@not-implemented:` (e.g., `the remaining 4 subsets remain @not-implemented:` or `are @not-implemented:`), keeping scenario text untouched. Note: this changes the feature SHA from `54c9158a...`.
2. Run a fresh independent `requirements-quality-reviewer` pass against the reworded feature.
3. Re-delegate this story-driven slice to re-sync the reworded worktree to remote and re-run EC_4_2 (lines 75/87) + COMPRESS/CRYPT regression (lines 73/74/85/86) + bounded-read `test-compile`, then refresh `EV-REQ-TRANSFORM-001-S3-001.md`.

## Changed files (this pass)

- `s3-reactive-api-adapter/.../ectransform/TransformEcWebTestClientRequirementsCucumberTest.java` (line 75)
- `s3-reactive-api-adapter/.../ecawscli/TransformEcAwsCliRequirementsCucumberTest.java` (line 87)
- `s3-reactive-api-adapter/.../cucumber/transform/TransformCompressWebTestClientRequirementsCucumberTest.java` (line 73)
- `s3-reactive-api-adapter/.../transformawscli/TransformCompressAwsCliRequirementsCucumberTest.java` (line 85)
- `s3-reactive-api-adapter/.../crypttransform/TransformCryptWebTestClientRequirementsCucumberTest.java` (line 74)
- `s3-reactive-api-adapter/.../cryptawscli/TransformCryptAwsCliRequirementsCucumberTest.java` (line 86)
- `storage-engine-reactive-application/.../service/ReactiveStorageOrchestrator.java` (bounded-read guard)

## Provenance

- `implementationPromptVersion: bdd-java-story-driven-v6`
- `workflowName: bdd-java`
- `toolRegistryStatus: TOOL_REGISTRY_UNAVAILABLE` (no tool registry available; reason: not exposed in this session)
- `captureMode: UNAVAILABLE` (no raw event-stream variables supplied)
- `implementationTraceId` / `rawEventStreamLocation`: UNAVAILABLE (story-driven has no persistent event-stream trajectory)
- `baseCommit: 23743b49fc189d0e84f7413d6dc8053e0b4113eb`; `baseTree`/`finalTree`/`finalCommit`: no commit made this pass (worktree is uncommitted); `finalCommit: UNAVAILABLE` (no commit authored)
- `redEvidence`: not applicable (review-fix; no new RED authored)
- `greenEvidence`: BLOCKED — see regression above; no GREEN runner evidence produced
- `verificationCommands`: rsync; remote sha256sum 15-file manifest; `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0; `mvn ... -Dtest=TransformEcWebTestClientRequirementsCucumberTest` (failed discovery, dump inspected)
- `filesChanged` + `preEditHashes`/`postEditHashes`:

  | File | pre SHA-256 | post SHA-256 |
  |---|---|---|
  | TransformEcWebTestClientRequirementsCucumberTest.java | cb376959975e332396cd937ec28ab7117782c4ca23230281b006d2ea304f190b | 227398268d07d958689c5a03f4051b7e43d89b3ec3670c2862f75d27e6aae79d |
  | TransformEcAwsCliRequirementsCucumberTest.java | 32cd24094d0da07fb60b81e2dd25ff301609037fdbb0e3cb770f24e34bdfd1c7 | 482098b0558cba179e06c35ee73a1973ea9d7e6c4447f160a74fd46f30de561a |
  | TransformCompressWebTestClientRequirementsCucumberTest.java | 2bbe4e3d6fd883997f883028fd4d0b6e096a5eb3255cc15f094e501a1052b482 | b97b36b6a8e0597d7762c5d5f425861ec93f31a8e21ff3e384bc5962a06c51a9 |
  | TransformCompressAwsCliRequirementsCucumberTest.java | a281327784fa6c1ffb4aa9620f9d8bf67da26e3f1d1674d295cd95ea76546860 | 9a05196cc796c142b7e30f7df9e8898a2937f342216ab77b4666ec0034e26b2e |
  | TransformCryptWebTestClientRequirementsCucumberTest.java | 40728ce6e4fe754273fbad96a8c85443744659ba2a69e16578d35d9777574e0c | 4e9582cfc1d70273f6b225a72e1c60f21b88b3e32a8c75b1038989320ded5439 |
  | TransformCryptAwsCliRequirementsCucumberTest.java | e5918fb22e805b5b6f75b19bf0ee9fc844994fb3092fd09287b450e3925870c0 | 2e756e03e61e735769d527894f5024a8dfb88ba215add0228e9046829a57cba3 |
  | ReactiveStorageOrchestrator.java | 2685c0ee1705d7915ab277e552868a7b7273939c0e9201108d7e112a297a427c | 5291e2323f9beecfa4998db8263149aaac056ae946a9001a10864b8070560c72 |
  | storage-policy-transform-round-trip.feature | 54c9158ae729269ffe7e6ec0fbb2ada34bb50471c7f334e3ef93109aa69390de | 54c9158ae729269ffe7e6ec0fbb2ada34bb50471c7f334e3ef93109aa69390de (UNCHANGED) |
- `datasetRecordingRequested: false`
- `datasetWriterStatus: NOT_APPLICABLE_STORY_DRIVEN`
