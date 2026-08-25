# Handoff — REQ-TRANSFORM-001 CRYPT+EC (Slice 5) Typed Stop

- Handoff ID: `HO-REQ-TRANSFORM-001-S5-001-COMPOSITION-STOP`
- Baseline: `BJL-REQ-TRANSFORM-001-S5-001.md`, HEAD `19192263` on `main`
- Workflow: bdd-java
- Producer agent: `story-driven` (Story BDD), `datasetRecordingRequested: false`
- Date: 2026-08-24, ObjectStorage
- Stop type: `INFRASTRUCTURE_CAPABILITY_ABSENT`

## Stop decision

The CRYPT+EC (Slice 5) slice is stopped with `INFRASTRUCTURE_CAPABILITY_ABSENT` because the
composition machinery does **not** actually compose CRYPT then ERASURE_CODING, contrary to the
baseline's claim that "the composition machinery is already automatic". A change to the
composition machinery is required; the task explicitly instructed: "No new composition code
expected — report a typed stop if the composition machinery needs a change." The composition
machinery needs a change, so this slice stops and returns to `bdd-java-planner`.

## Empirical evidence (remote host paperboy@192.168.5.157, exact bidirectional tree)

A temporary probe runner (created and then removed) PutObject'd the 4 MiB fixture with storage
class `TRANSFORM_CRYPT_EC` through the `transform-crypt-ec-v1` / CRYPT+EC catalog. Observed
manifest + filesystem:

- `artifactCount=1`, `artifact.0.kind=WHOLE_OBJECT`, `artifact.0.storedSize=4196864`
- `encryption.encodedLength=4196864`, `encryption.decodedChecksum.value=575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`
  (exact plaintext SHA-256), `encryption.frameCount=64`
- `policyDecision.3.feature=ERASURE_CODING status=ENABLED` (EC is enabled in policy)
- **0 EC shards on disk** (`chunks files=0`); a single whole-object encrypted artifact
  (`whole-objects files=2`: 4196864-byte artifact + `.sha256` sidecar)

So CRYPT applies (authenticated ciphertext whole-object, 4196864 bytes), but EC does **not**
apply — there are zero erasure-coded shards. The representation is an authenticated ciphertext
whole-object artifact, not "EC shards of authenticated ciphertext".

## Root cause (code analysis)

`FixedStripeErasureCodingStep.apply` handles only `StorageUnit.FileUnit`:

```java
if (!(unit instanceof StorageUnit.FileUnit fileUnit)) {
    return Mono.just(unit);   // CompressedFileUnit / EncryptedFileUnit pass through unchanged
}
```

The CRYPT+EC pipeline is `[Encrypt, EC]`: CRYPT converts `FileUnit -> EncryptedFileUnit`
(4196864-byte MAGCRYP1 stream, 64 frames of 65576 bytes), then the EC step receives an
`EncryptedFileUnit` and passes it through unchanged. No EC shards are produced. The same gap
blocks COMPRESS+EC (EC receives `CompressedFileUnit`). `DataProcessingPipeline` chains steps via
`concatMap` (1:1 transforms, then the EC structural step), so no conversion bridge exists.

## Required change (for the planner to authorize)

`FixedStripeErasureCodingStep` must consume any whole-object unit's data stream — `FileUnit`,
`CompressedFileUnit`, and `EncryptedFileUnit` — and apply the configured 4+2 one-MiB shard set to
that stream. For CRYPT+EC the EC input is the 4196864-byte ciphertext stream (spans 2 stripes:
stripe 0 = 4194304 bytes -> 6 shards, stripe 1 = 2560 bytes -> 3 shards, total 9 EC shards). The
read path (`ReactiveStorageOrchestrator.prepareEcChunkReading` -> EC_REASSEMBLY, then DECRYPT)
already applies the correct inverse order; only the write-path EC step must consume the encrypted
output. This is infrastructure composition code (story-driven ownership), not pure domain behavior.

## Status honesty

CRYPT+EC is **not** validated, so REQ-TRANSFORM-001 stays `@partial` 5/8 with CRYPT+EC
`@not-implemented` (no overclaim). The shared feature `storage-policy-transform-round-trip.feature`
is unchanged (SHA-256 `2b6013188fabfab5ffc3f37c11f6f3339cbee30aabc02bb633ac6262fedfa749`), and all
existing runner line selectors are unchanged. No `@implemented-and-validated` status is claimed.

## Files changed

- New scaffold (kept): `s3-reactive-api-adapter/src/test/resources/storage-policies/transform-crypt-ec-v1.yaml`
  (correct CRYPT+EC policy definition; inert until composition is fixed).
- Temporary probe files (created then removed): `cryptecprobe/*` — not delivered.
- No tracked production/test/feature file changed vs HEAD `19192263`.

## Remote tree state

Remote validation tree `/home/paperboy/workspace/magrathea-objectstorage` restored to bidirectional
equivalence with local HEAD: 1779 source files identical on both sides, 0 local-missing-remotely,
0 remote-only, 0 sha-mismatch except the single generated static asset
`bootstrap-application/src/main/resources/static/docs/arc42.json` (a generated docs JSON, not
source of truth per AGENTS.md B.6). Feature SHA identical on both sides.

## Handoff provenance

- `implementationPromptVersion: bdd-java-story-driven-v6`
- `workflowName: bdd-java`
- `toolRegistryStatus: TOOL_REGISTRY_UNAVAILABLE` (no tool-registry fingerprint exposed)
- `captureMode: UNAVAILABLE` (story-driven has no persistent event-stream trajectory)
- `implementationTraceId: unavailable`; `rawEventStreamLocation: unavailable` (story-driven)
- `datasetRecordingRequested: false` (mandatory)
- `datasetWriterStatus: NOT_APPLICABLE_STORY_DRIVEN`
- `baseCommit`/`baseTree`/`finalCommit`/`finalTree`: HEAD `19192263` on `main` (no new commit; the
  slice stopped with no production change).
- `redEvidence`: not applicable — the CRYPT+EC runner was not built as a RED because the
  composition gap was discovered by a probe before full runner authoring.
- `greenEvidence`: none — CRYPT+EC validation did not pass.
- `verificationCommands`:
  - Baseline gate (remote): `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0;
    `mvn -pl s3-reactive-api-adapter -am install -DskipTests` EXIT=0; narrow semantic suite GREEN
    (8 prior shared-feature runners, tests=1 failures=0 errors=0 skipped=0 each).
  - Probe (remote): `mvn -pl s3-reactive-api-adapter surefire:test -Dtest=TransformCryptEcProbeCucumberTest`
    — observed manifest/filesystem (1 WHOLE_OBJECT encrypted artifact, 0 EC shards).
  - Bidirectional SHA-256 equivalence: 1779/1779 identical both sides except generated arc42.json.
- `filesChanged`: fixture scaffold only; probe files removed; no tracked change.
- `preEditHashes`/`postEditHashes`: feature and 8 runner test files were edited then reverted to
  HEAD; their HEAD SHA-256 values are recorded in `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S4-001.md`
  context and the feature SHA is `2b6013188fabfab5ffc3f37c11f6f3339cbee30aabc02bb633ac6262fedfa749`.

## Recommendation to planner

Authorize a composition fix slice for `FixedStripeErasureCodingStep` (consume
`EncryptedFileUnit`/`CompressedFileUnit` whole-object data streams), then re-run this CRYPT+EC
Slice 5 config + validation (fixture, CRYPT+EC runner pair, feature status 6/8, line-selector
re-pin). The fixture scaffold is in place.
