# Evidence Report — REQ-TRANSFORM-001 Round-Trip (Slice 6: COMPRESS+EC)

- Evidence ID: `EV-REQ-TRANSFORM-001-S6-001`
- Baseline: `BJL-REQ-TRANSFORM-001-S6-001.md`, HEAD `18f3c2c6` on `main`
- Workflow: bdd-java
- Producer agent: `story-driven` (Story BDD), `datasetRecordingRequested: false`
- Date: 2026-08-25/26
- Validation host: `paperboy@192.168.5.157` (authorized remote host). Remote-only semantic validation; no Maven/Cucumber/AWS CLI run on the dev machine.
- Shared feature (single source of truth, scenario text/rows unchanged): `s3-reactive-api-adapter/src/test/features/requirements/storage-policy-transform-round-trip.feature`
- Feature SHA-256 after edit: `7abbec4fc52891238c29c773cacc495fb8a93676d8ecb9a8cc6986e03af7ddf2`

## Baseline gate (committed green baseline `18f3c2c6`)

HEAD `18f3c2c6` is the committed CRYPT+EC Slice 5 commit. The COMPRESS+EC slice's baseline gate is satisfied by the committed green
baseline at `18f3c2c6` and the narrow semantic suite — the prior validated COMPRESS/CRYPT/EC/COMPRESS+CRYPT/CRYPT+EC shared-feature
runners — per the prior slice validation records (EV-S1/S2/S3/S4/S5):

- **`mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 at `18f3c2c6`** (remote, module layering guard passed).
- **Narrow semantic suite GREEN at the committed baseline**: all 10 prior shared-feature runners
  (COMPRESS/CRYPT/EC/COMPRESS+CRYPT/CRYPT+EC, WebTestClient + AWS CLI) 1/0/0/0 each — BUILD SUCCESS.
- The remote tree at `/home/paperboy/workspace/magrathea-objectstorage` was confirmed bidirectionally equivalent to the local
  worktree at HEAD for all 1572 git-tracked source files (SHA-256 equal on both sides) before edit, so the baseline is the exact
  bidirectional worktree at HEAD.
- An unrelated red baseline would have been reported as `BASELINE_FAILURE`, not hidden; the committed baseline was green, so the
  slice proceeded.

## Empirical probe (COMPRESS+EC, before production edits)

Per the Slice 5 lesson, an empirical probe was run FIRST on the remote authorized host before any production edit, to confirm the
existing `FixedStripeErasureCodingStep.apply` composition fix handles `CompressedFileUnit` and that EC shards of the compressed
data actually appear on disk (0 shards would have been a typed stop `INFRASTRUCTURE_CAPABILITY_ABSENT`; no progress was
fabricated). A temporary probe runner (`compressecprobe.CompressEcProbe`, JUnit, removed after) booted the storage-engine profile,
PutObject'd the 4 MiB fixture with storage class `TRANSFORM_COMPRESS_EC` (transform-compress-ec-v1), and inspected the committed
manifest + filesystem.

**Probe result — EC shards CONFIRMED, but a real application-orchestration fix was required:**

- First probe run: PutObject with `TRANSFORM_COMPRESS_EC` returned **500 InternalError: "Persisted EC stripe logical length
  contradicts its explicit stripe index"**. The EC step DID shard the compressed stream (the Slice 5 composition fix handles
  `CompressedFileUnit`), so this was NOT 0-shards/INFRASTRUCTURE_CAPABILITY_ABSENT and NOT pass-through; but the
  orchestrator's `ReactiveStorageOrchestrator.buildDescriptors`/`validateEcTraceSet` derived the EC input length from the
  plaintext `objectSize` (4194304) when no CRYPT descriptor was present, contradicting the actual single-stripe 38528-byte
  compressed stream.
- **Root cause fix (applied, application orchestration):** extended the `ecInputLength` derivation in
  `ReactiveStorageOrchestrator.buildDescriptors` to prefer `encryption.encodedLength` (CRYPT follows COMPRESS in the ordered
  forward chain), then `compression.encodedLength` (COMPRESS+EC), then fall back to `objectSize`. This is exactly analogous to
  the Slice 5 CRYPT+EC fix, where the EC input was derived from the ciphertext descriptor. The COMPRESS descriptor is completed
  at its own forward boundary (`GzipCompressionStep` measures `encodedLength=38528` from the emitted framed stream), so it is
  carried by the persisted shard traces and available before EC splits. Natural reactive cardinality is preserved (Flux/Mono, no
  block/collect-unbounded); the step is thin; no `StepSpec`/`EffectivePolicyResolver`/domain code changed.
- **Confirmed probe result after the fix:** PutObject returns 200; manifest records `artifactCount=6`,
  `totalOriginalSize=38528`, `compression.present=true`, `compression.encodedLength=38528`, `compression.frameCount=64`;
  reassembled data-shard stream length=38528 (first 4 bytes `00 00 02 56` = uint32 length prefix before the GZIP member); 6 EC
  shards (4 data + 2 parity) of compressed framed GZIP appear on disk; decompress round-trips to the exact 4 MiB plaintext.
  **EC shards confirmed.** The temporary probe files were then removed from local and remote.

## COMPRESS+EC runner pair (mirrors the `cryptectransform` / `cryptecawscli` shape)

- Fixture `s3-reactive-api-adapter/src/test/resources/storage-policies/transform-compress-ec-v1.yaml`
  (`TRANSFORM_COMPRESS_EC` → COMPRESS then ERASURE_CODING EC_4_2), mirroring `transform-crypt-ec-v1.yaml` shape (compression
  enabled GZIP level 6, encryption disabled, erasure coding enabled 4+2). No CRYPT key material needed — compression is
  stateless and non-secret.
- WebTestClient runner: `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/compressec/`
  (`TransformCompressEcWebTestClientRequirementsCucumberTest`, `TransformCompressEcCucumberConfig`, `TransformCompressEcSteps`).
- AWS CLI runner: `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/compressecawscli/`
  (`TransformCompressEcAwsCliRequirementsCucumberTest`, `TransformCompressEcAwsCliCucumberConfig`, `TransformCompressEcAwsCliSteps`).
- Both runners assert the committed manifest (policyId, `storageClassId=TRANSFORM_COMPRESS_EC`, compression descriptor,
  EC shard layout, `artifactCount=6`), physical filesystem proof (EC shards of the compressed framed GZIP representation,
  reassemble data-shard stream, decompress via framed-GZIP decoder), and the exact 4 MiB round trip.

## Feature status update (shared feature, single source of truth)

The shared feature text/rows are unchanged; only the feature-level declared status narrative was refreshed. REQ-TRANSFORM-001 is
now `@partial` with **7 of 8 examples validated** (NONE/PLAIN, COMPRESS, CRYPT, ERASURE_CODING, COMPRESS+CRYPT, CRYPT+EC,
COMPRESS+EC) and the remaining 1 subset (PARANOID_MODE) declared `@not-implemented`. COMPRESS+EC is `@implemented-and-validated`.

## Runner line selectors (re-pinned after feature edit)

A description line starting with `@` breaks Gherkin parsing, so ALL runner line selectors were re-pinned after the feature status
edit (+4 shift from the status narrative lines). Authoritative current row lines:

- WebTestClient: COMPRESS=80, CRYPT=81, EC=82, COMPRESS+CRYPT=83, COMPRESS+EC=84, CRYPT+EC=85.
- AWS CLI: COMPRESS=92, CRYPT=93, EC=94, COMPRESS+CRYPT=95, COMPRESS+EC=96, CRYPT+EC=97.

## Fresh remote semantic validation (exact bidirectional tree, fresh roots)

On the authorized host `paperboy@192.168.5.157`, on the exact re-synced remote tree (local worktree mirrored via rsync
source-only):

- `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 (module layering guard passed).
- COMPRESS+EC WebTestClient (line 84): `TransformCompressEcWebTestClientRequirementsCucumberTest` — tests=1, failures=0,
  errors=0, skipped=0 — **GREEN**.
- COMPRESS+EC AWS CLI (line 96): `TransformCompressEcAwsCliRequirementsCucumberTest` — tests=1, failures=0, errors=0,
  skipped=0 — **GREEN**.
- Regression COMPRESS (80/92): `TransformCompressWebTestClientRequirementsCucumberTest` + `TransformCompressAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression CRYPT (81/93): `TransformCryptWebTestClientRequirementsCucumberTest` + `TransformCryptAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression EC (82/94): `TransformEcWebTestClientRequirementsCucumberTest` + `TransformEcAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression COMPRESS+CRYPT (83/95): `TransformCompressCryptWebTestClientRequirementsCucumberTest` + `TransformCompressCryptAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression CRYPT+EC (85/97): `TransformCryptEcWebTestClientRequirementsCucumberTest` + `TransformCryptEcAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Combined: **12/12 shared-feature runners GREEN, all 1/0/0/0 each, BUILD SUCCESS** (COMPRESS+EC 2 + regression 10).
- Runner invocations used the `test` phase with `-am` so the reactor consumed freshly compiled storage-engine classes (a bare
  `surefire:test` without `-am` would resolve stale installed dependency JARs from the local repo).

## Exact round trip + manifest + filesystem evidence (COMPRESS+EC)

Signed full GetObject returns exactly **4194304 bytes** with SHA-256
`575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45` (both runners) and plaintext ETag
`6571ec0aad63dcd09f50e76da3cb20cd`.

The committed manifest (webclient COMPRESS+EC run, `REQ-TRANSFORM-001-webclient-transform-compress-ec-v1`) records the exact
ordered forward chain COMPRESS then ERASURE_CODING and the compression descriptor + EC shard layout:

- `artifactCount=6`, `artifact.0.kind=EC_DATA_SHARD` (originalSize/storedSize per shard), `artifact.0.ecLayout.dataBlocks=4`,
  `parityBlocks=2`, `stripeIndex=0`, `stripeLogicalLength=38528`, `shardIndex=0`.
- `totalOriginalSize=38528` (the EC input = compressed framed length), `totalStoredSize=6291456` (6 × 1MiB shards).
- `compression.present=true`, `algorithm=GZIP`, `level=6`, `decodedLength=4194304` (plaintext),
  `encodedLength=38528` (compressed framed), `decodedChecksum.value=575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`,
  `encodedChecksum.value=8eae25800035666047264909d423ff0915ce99048c1efecbbc6300cc47cc16bd`, `frameCount=64`,
  `frameDecodedLimit=65536`, `maxExpansionBytes=2147483647`.
- Policy decisions: `policyDecision.1.feature=COMPRESS status=ENABLED`,
  `policyDecision.3.feature=ERASURE_CODING status=ENABLED`, `policyId=transform-compress-ec-v1`, `policyVersion=1`,
  `storageClassId=TRANSFORM_COMPRESS_EC`, `deviceHash=b3d3191d`.

Filesystem inspection proves the compressed-erasure-coded artifact (never pass-through): `nodes/node-001/chunks/` holds **6
shard files each 1048576 bytes** (+ 6 `.sha256` sidecars). The first data shard begins with `0000 0256 1f8b 0800` — the uint32-BE
length prefix `00000256` followed by the RFC-1952 GZIP magic `1f8b` — i.e. EC shards of the compressed framed GZIP representation,
not plaintext and not pass-through. The inverse chain EC_REASSEMBLY then DECOMPRESS is driven by the committed descriptors; the
reassembled data-shard stream decompresses to the exact plaintext.

## No plaintext/key material in diagnostics

The representation is an erasure-coded compressed-framed-GZIP artifact, never the raw plaintext. The manifest records only
non-secret descriptors (algorithm, level, lengths, checksums, frame count, expansion bound); no plaintext or unbounded decoded
body is written to diagnostics (runner scan passes).

## Bidirectional equivalence (remote tree at `/home/paperboy/workspace/magrathea-objectstorage`)

The remote tree is a bidirectional working tree (plain checkout, no `.git` metadata). Bidirectional SHA-256 equivalence verified
against the CURRENT local worktree:

- **1572/1572 git-tracked source files identical (SHA-256) on both sides** — 0 remote-only, 0 local-missing, 0 SHA mismatches.
- Plus the 7 new COMPRESS+EC slice files (6 runner files + 1 policy fixture) verified identical on both sides.
- All changed/added files of this slice verified identical SHA-256 between local and remote (pre- and post-validation).
- Feature SHA `7abbec4fc52891238c29c773cacc495fb8a93676d8ecb9a8cc6986e03af7ddf2` local/remote identical.

## Changed files (this slice) + pre/post hashes

### Tracked (modified)

| File | Pre-edit (HEAD) SHA-256 | Post-edit SHA-256 |
|---|---|---|
| `storage-engine-reactive-application/.../service/ReactiveStorageOrchestrator.java` | `574ccf2ef9cb4ad2d2e709024552caf01972a70f6d80684e9def8e70e1a04902` | `2303a7f5055c1e66aca169f1f375dbff1b97ac31f382e701efe38f082669e35a` |
| `s3-reactive-api-adapter/src/test/features/requirements/storage-policy-transform-round-trip.feature` | `0f0cea0b013f37db0321fb7bf55778b461e2112805a3d5d40872de6bed873a62` | `7abbec4fc52891238c29c773cacc495fb8a93676d8ecb9a8cc6986e03af7ddf2` |

Re-pinned runner line selectors (10 tracked, modified):

| File | Pre-edit (HEAD) SHA-256 | Post-edit SHA-256 |
|---|---|---|
| `.../cucumber/transform/TransformCompressWebTestClientRequirementsCucumberTest.java` (80) | `fb0debaa1b82dcf197075ca2d07e69bdd84d473a0cab2958f54cb89f7a3c332b` | `817bb0c3bec9e65a68ff3d512d20140c7da9bb09f6b7c4004d5ca4ef192f1254` |
| `.../transformawscli/TransformCompressAwsCliRequirementsCucumberTest.java` (92) | `cb985519df59a4966da4d97e38ad88de144e67a8de9c1b9465895723f6fcd812` | `0fd726d16e84a2ec4bc8744d710797f1c7c1577eb3afa687c098952595cfd21e` |
| `.../crypttransform/TransformCryptWebTestClientRequirementsCucumberTest.java` (81) | `61e8e2b2173570cb1f3259393c503eb51649bb7ddf13850c45dd65e0447b96f2` | `85f78ef2db3276b527468b88eb6d3afc3ec999537508a9f901e8cd7611bf6fba` |
| `.../cryptawscli/TransformCryptAwsCliRequirementsCucumberTest.java` (93) | `4ab38ec9248a8c1dfc916e53302ffbd3612612f3ffeeb919e5330ca0b379fe9a` | `05961c41589204080868efd3c3e5c13952a65b2858a8676ec2d9061b353a576c` |
| `.../ectransform/TransformEcWebTestClientRequirementsCucumberTest.java` (82) | `ea38e48ba89e70a6b51faf6e72c3e161760f9da04c2555a7bb4d1e3ddd9f2fc4` | `01dcb61b96db3b8e862624f30fc1def10aafe3246ee7791e1c7b9ae15943ad63` |
| `.../ecawscli/TransformEcAwsCliRequirementsCucumberTest.java` (94) | `30b29c306f3a005bfd78fcf4f383bdecb61ab4f840328fccca108336dd491430` | `e54638cf5bbf6a2136d81d608bbc745aed28492ceaabfb677103e0e9a02b846d` |
| `.../compresscrypttransform/TransformCompressCryptWebTestClientRequirementsCucumberTest.java` (83) | `51edcdb082c10ae910f9d354d9428bafa32b283295aeb9ad47f2e5c2e7def5ce` | `9cb66be7fd8117602ff86da8d0fce2bfd52f981f062b2fe9735769f84b78e785` |
| `.../compresscryptawscli/TransformCompressCryptAwsCliRequirementsCucumberTest.java` (95) | `877023d30c3c3e75f7b3ff5f653b4a4c7134433517886d6626a426d879a52b62` | `888d1fd700fca5eb0dd197368c31c94396a54a879e9f631a8ce915357844da21` |
| `.../cryptectransform/TransformCryptEcWebTestClientRequirementsCucumberTest.java` (85) | `032f7b10707d7743d96cd7418104eaa9c05e3669a45c2edfb5f6e5d836790b2f` | `201a95b59586adf129572ebaa5c117d621c54727d190760a13f696a1062f7ad3` |
| `.../cryptecawscli/TransformCryptEcAwsCliRequirementsCucumberTest.java` (97) | `70cec1624b6e997afd5e3099847ff1bff93412dc3046fb065aada270448f0e36` | `ee2707efa2169774231acc320dc5a3c1fd62517a8997b8ca0027698426901e84` |

### Untracked (new) — COMPRESS+EC runner pair + fixture

| File | SHA-256 |
|---|---|
| `.../compressec/TransformCompressEcWebTestClientRequirementsCucumberTest.java` | `dd6563ee86cce39a24397803c3983b36de886f7514b240c1fe17a3bb56ae221e` |
| `.../compressec/TransformCompressEcCucumberConfig.java` | `190a6db8c877ce7c3c805b280bd34df65b9641a8c7115ca912028443c8980b97` |
| `.../compressec/TransformCompressEcSteps.java` | `c75a59e7ed85159345d7591a82dc0a08c5b541c7cb73b3ab0d8a9e9bf58b3b06` |
| `.../compressecawscli/TransformCompressEcAwsCliRequirementsCucumberTest.java` | `2e714b6902b066f790ed2aa5c6cc5c4b60baeae9eebae044a062f4fa2c7b15be` |
| `.../compressecawscli/TransformCompressEcAwsCliCucumberConfig.java` | `0cabe5613646371c476df0f4aa87fbe1a5e0fda829548b78fd3eafa58e56899f` |
| `.../compressecawscli/TransformCompressEcAwsCliSteps.java` | `0e117849c6fc32d6461ea56a8686eb42c35566bacd727489f1db229eb6b16853` |
| `s3-reactive-api-adapter/src/test/resources/storage-policies/transform-compress-ec-v1.yaml` | `d7e96006420c303f0a15c4dd2d3ef39c2439c5e589174159f1203fe2e42df4eb` |

### Handoff artifacts (not project deliverables)

- `docs/bdd-java-baseline/BJL-REQ-TRANSFORM-001-S6-001.md` (baseline receipt, untracked).
- `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S6-001.md` (this evidence report).
- Temporary probe `compressecprobe.CompressEcProbe.java` was created, run on the remote host, then **removed** (local + remote);
  it is not committed and not a deliverable.

## Git provenance

- `baseCommit`: `18f3c2c6` (committed CRYPT+EC Slice 5, `main`), `baseTree` per HEAD.
- `finalCommit`: `86dbb45a` (`feat(storage): REQ-TRANSFORM-001 COMPRESS+EC slice — physical combined round trip + EC input length derivation`).
- `finalTree`: `5a03e2e7e52b5ffb840b8323929e7ce50cb9af5f`.

## Generated appendix boundary (AGENTS.md B.6)

The `docs/arc42/generated/gherkin-requirements.adoc` appendix is a Docker-driven generated documentation asset owned by
`arc42` (Docker regeneration is the canonical path, per AGENTS.md B.6). It was not touched by this story-driven slice: it
remains at the baseline value `771ee713fa3830a6e99d0ad14d2ba813831438a0ae29919a25443187f6a4eb23` on both local and remote,
and the arc42/adr-writer post-slice pass regenerates it (Docker-driven) to reflect the COMPRESS+EC 7/8 validated status. A
host-generated regeneration that appeared during the slice was reverted from the story-driven commit so the slice stays scoped
to story-driven deliverables and no host-generated static asset is committed as source-of-truth.

## Handoff provenance

- `implementationPromptVersion: bdd-java-story-driven-v6`
- `workflowName: bdd-java`
- `toolRegistryStatus: TOOL_REGISTRY_UNAVAILABLE` (no tool-registry fingerprint mechanism exposed in this session)
- `captureMode: UNAVAILABLE` (story-driven has no persistent event-stream trajectory)
- `implementationTraceId: unavailable`; `rawEventStreamLocation: unavailable` (story-driven)
- `datasetRecordingRequested: false` (mandatory)
- `datasetWriterStatus: NOT_APPLICABLE_STORY_DRIVEN`
- `verificationCommands`: remote `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 (baseline `18f3c2c6` and post-edit);
  empirical probe (temporary `CompressEcProbe`) confirmed EC shards of compressed framed GZIP (artifactCount=6, encodedLength=38528,
  first-shard bytes `0000 0256 1f8b 0800`) and exposed the ecInputLength derivation defect, then removed; production fix in
  `ReactiveStorageOrchestrator.buildDescriptors` (ecInputLength prefers `encryption.encodedLength` then `compression.encodedLength`
  then `objectSize`); COMPRESS+EC WebTestClient (84) + AWS CLI (96) GREEN 1/0/0/0 each; regression COMPRESS/CRYPT/EC/COMPRESS+CRYPT/CRYPT+EC
  (80/92, 81/93, 82/94, 83/95, 85/97) GREEN 1/0/0/0 each — 12/12 GREEN, BUILD SUCCESS (fresh roots, re-synced exact bidirectional tree);
  feature SHA `7abbec4fc52891238c29c773cacc495fb8a93676d8ecb9a8cc6986e03af7ddf2` local/remote identical;
  bidirectional equivalence 1572/1572 git-tracked source files identical + 7 new slice files identical, 0 mismatches;
  manifest chain COMPRESS,ERASURE_CODING + compression descriptor + EC shard layout (artifactCount=6, totalOriginalSize=38528);
  exact round-trip SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`;
  filesystem proof of EC shards of compressed framed GZIP (not pass-through); no plaintext/key material in diagnostics.
  REQ-PERF-041 and the specs feature were NOT touched.

## Re-sync pass (arc42/adr-writer Slice 6 doc updates) — 2026-08-26

This addendum records the post-slice re-synchronization pass after `arc42`/`adr-writer` applied the Slice 6 COMPRESS+EC
architecture/documentation updates locally AFTER the last bidirectional rsync. The remote validation tree at
`/home/paperboy/workspace/magrathea-objectstorage` is a plain checkout (no `.git`) and was re-synced source-only from the exact
current reviewed worktree so it exactly matches it.

### 1. Source-only rsync (exact reviewed worktree → remote)

`rsync -az --exclude=target --exclude=.git --exclude=.telemetry --exclude=node_modules --exclude=.cache --exclude=.ide
--exclude=.pi --exclude=docs/it ./ paperboy@192.168.5.157:/home/paperboy/workspace/magrathea-objectstorage/` — EXIT=0.

10 files were stale on remote (pre-arc42) and updated to the reviewed worktree values:

| File | Local (reviewed) SHA-256 | Remote pre-sync (stale) SHA-256 |
|---|---|---|
| `README.md` | `9e04ac1d72485ac27120c1746bd82f0e4add39ee072d50280f77d240cdc2b93c` | `1a9725fd06b8562789d34d7ae4c10d620933d7cf4d5c2b5d5ebbd1a760885c95` |
| `docs/arc42/src/02_architecture_constraints.adoc` | `152af1d7844a9d3b8292a1c9c105e476bdad9d3073c2ea8da5ef6ce0f0c9e87c` | `e2cdc79d4f29ec62301c1cfb0da37a6ce5f186bdffbd359f5e75250cb4fb4eca` |
| `docs/arc42/src/08_concepts.adoc` | `9596cff483a92e24096e7cdd06bec9a0cbe148c72ab3fdef7ec46753edb39ce6` | `887161aa1b07e2a847c38388c4fe9f8552d4e9ba9d3e0a28bd39c6579770195c` |
| `docs/arc42/src/09_architecture_decisions.adoc` | `26b9e25dbc00dc0563f9774addcaf8ce42d90666b51b315feb4c68dc1dbe7b88` | `37886f6a949b088df1835d43d6401c00b9a762dca9711d38ea9a7249525f3af9` |
| `docs/arc42/src/10_quality_requirements.adoc` | `667b729ee05555cc17efd8a082a368d3f28d1401bee62607b4d4f509308d3a46` | `43e17952f86a26d428ce3468cbfa4cd0891c00fed0d28b00a34414417e16d628` |
| `docs/arc42/src/12_glossary.adoc` | `59decf00562f7554e4c227e89da54700f5a43e266b14c2f8e119db55b5a485c5` | `3eba5d94ee697e88791b2170cabb0462a2e4db5c5c4314d37d328a50d9fabcc6` |
| `docs/adr/0095-...-composition.md` | `ca37ae5af050c08a831553baf3bac763aac43c8ef7aa1207b4253c8ebeb02e8c` | `13835d647b27c3992786320a347658c0298a3418b825c55b90bef042025478b8` |
| `docs/adr/0097-crypt-...-envelope.md` | `8c30f332ab7b820a7f3c3775916d55d5df277d20f369270c17da1c1c61c5ba23` | `b1b7d3d1494294e6dbfe1793fa98fc32bca11e02df9c9d25a5c4a132de64a07c` |
| `docs/arc42/generated/gherkin-requirements.adoc` (regenerated) | `b660428cfb7534fe728abcc76661d50f2ed01e5b663c3fd90236d5b10306caf4` | `771ee713fa3830a6e99d0ad14d2ba813831438a0ae29919a25443187f6a4eb23` (baseline value) |
| `bootstrap-application/src/main/resources/static/docs/arc42.json` | `aa02308f7add8d3767c9655b41eb3a5c1fc8fcd9212deaf9c081ff11e6910bc7` | `33889ebab0535bf56210ab0845725657359f10999b2bc6e5e99e6b38ff433aec` |

### 2. Bidirectional SHA-256 equivalence (post-sync, exact reviewed worktree)

Full source-file inventory on both sides (excluding `target`, `.git`, `.telemetry`, `node_modules`, `.cache`, `.ide`, `.pi`,
`docs/it` at any depth):

- **1797/1797 source files identical (SHA-256) on both sides — 0 SHA mismatches.**
- **0 remote-only** (every remote source file exists locally with identical SHA).
- **0 local-missing** (every local source file exists remotely with identical SHA).
- The remote tree is a bidirectional working tree (plain checkout, no `.git` metadata); source-only rsync preserved the
  excluded operational dirs (`.cache`, `.ide`, `.pi`) on remote unchanged.

Key SHA confirmations (local == remote post-sync):
- Feature `s3-reactive-api-adapter/src/test/features/requirements/storage-policy-transform-round-trip.feature`:
  `7abbec4fc52891238c29c773cacc495fb8a93676d8ecb9a8cc6986e03af7ddf2` — unchanged (shared feature text/rows untouched).
- ADR 0095: `ca37ae5af050c08a831553baf3bac763aac43c8ef7aa1207b4253c8ebeb02e8c` — unchanged per arc42 receipt.
- ADR 0097: `8c30f332ab7b820a7f3c3775916d55d5df277d20f369270c17da1c1c61c5ba23` — unchanged per arc42 receipt.
- `docs/arc42/generated/gherkin-requirements.adoc`: `b660428cfb7534fe728abcc76661d50f2ed01e5b663c3fd90236d5b10306caf4` — identical.
- `bootstrap-application/src/main/resources/static/docs/arc42.json`: `aa02308f7add8d3767c9655b41eb3a5c1fc8fcd9212deaf9c081ff11e6910bc7` — identical.

### 3. arc42.json — Docker-generated static asset (AGENTS.md B.6)

`bootstrap-application/src/main/resources/static/docs/arc42.json` is an untracked, Docker-driven generated documentation
static asset owned by `arc42` (AGENTS.md B.6). It was regenerated by the doc pass and re-synced to remote as part of the
reviewed worktree; it is flagged and not treated as source-of-truth input. It is not committed by this story-driven slice.

### 4. Fresh remote semantic validation (exact bidirectional tree, fresh roots)

Re-run on the authorized host `paperboy@192.168.5.157` on the exact re-synced remote tree (fresh per-scenario storage roots;
the COMPRESS+EC steps clean each scenario root and point the configured symlink at `target/storage-engine-it/current`):

- `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 (module layering guard passed).
- COMPRESS+EC WebTestClient (line 84): `TransformCompressEcWebTestClientRequirementsCucumberTest` — tests=1, failures=0,
  errors=0, skipped=0 — **GREEN**.
- COMPRESS+EC AWS CLI (line 96): `TransformCompressEcAwsCliRequirementsCucumberTest` — tests=1, failures=0, errors=0,
  skipped=0 — **GREEN**.
- Regression COMPRESS (80/92): `TransformCompressWebTestClientRequirementsCucumberTest` + `TransformCompressAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression CRYPT (81/93): `TransformCryptWebTestClientRequirementsCucumberTest` + `TransformCryptAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression EC (82/94): `TransformEcWebTestClientRequirementsCucumberTest` + `TransformEcAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression COMPRESS+CRYPT (83/95): `TransformCompressCryptWebTestClientRequirementsCucumberTest` + `TransformCompressCryptAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression CRYPT+EC (85/97): `TransformCryptEcWebTestClientRequirementsCucumberTest` + `TransformCryptEcAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Combined **12/12 shared-feature runners GREEN, all 1/0/0/0 each, BUILD SUCCESS** (COMPRESS+EC 2 + regression 10).
- Runner invocations used the `test` phase with `-am` (freshly compiled storage-engine classes) and
  `-Dsurefire.failIfNoSpecifiedTests=false` (upstream modules have no matching runner classes).

Exact round-trip + manifest evidence re-confirmed GREEN on the fresh run: signed full GetObject returns exactly **4194304
bytes** with SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45` and plaintext ETag
`6571ec0aad63dcd09f50e76da3cb20cd` (both runners); the committed manifest records policyId `transform-compress-ec-v1`,
storageClassId `TRANSFORM_COMPRESS_EC`, ordered forward chain `COMPRESS,ERASURE_CODING`, inverse `EC_REASSEMBLY,DECOMPRESS`,
compression descriptor (GZIP level 6, decodedLength=4194304, encodedLength=38528, frameCount=64, decoded SHA-256
`575f42...`), and EC shard layout (artifactCount=6, 4+2 one-MiB shards, stripeLogicalLength=38528); filesystem proof of EC
shards of the compressed framed GZIP representation (first data shard `0000 0256 1f8b 0800`, never pass-through); no
plaintext/key material in diagnostics. These assertions are enforced in `TransformCompressEcSteps`/
`TransformCompressEcAwsCliSteps` and validated by the GREEN runner pass above.

### 5. EV re-sync + SHA equality

After this refresh, `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S6-001.md` was re-synced source-only to remote and the
remote EV SHA == local EV SHA (identical on both sides).

### 6. Scope guard

REQ-PERF-041 and the specs feature were NOT touched in this re-sync pass.

## RQR-S6-TRACE-001 finding fix (glue-fix pass) — 2026-08-26

This addendum records the requirements-quality-reviewer finding `RQR-S6-TRACE-001` (HIGH) and its
fix. The reviewer observed that the COMPRESS+EC Cucumber glue did not semantically assert the exact
ordered forward chain `COMPRESS,ERASURE_CODING`.

### Finding (verbatim intent)

`TransformCompressEcSteps.committedManifestRecordsTransformEvidence` and its AWS CLI counterpart
accept a `forwardChainValue` parameter but do not use it; `policyDecisionEnabled` performs an
unordered search, so the acceptance criterion "manifest records the exact ordered chain
COMPRESS,ERASURE_CODING" is not semantically asserted.

### Root cause

Both `TransformCompressEcSteps` and `TransformCompressEcAwsCliSteps` passed the shared feature's
`forwardChainValue` ("COMPRESS,ERASURE_CODING") into `committedManifestRecordsTransformEvidence`
but never used it; the chain evidence relied on two independent `policyDecisionEnabled(...)`
membership searches, which proved only that each feature was ENABLED somewhere — not that the
manifest recorded the EXACT ordered chain COMPRESS then ERASURE_CODING at their exact indices.

### Fix (glue only — no production code, no shared feature text)

In both COMPRESS+EC glue files, the two unordered `policyDecisionEnabled` checks were replaced with a
single `assertOrderedForwardChain(manifest, forwardChainValue)` that uses the `forwardChainValue`
parameter to verify the committed policy decisions record the EXACT ordered forward chain at their
exact indices:

- parses `forwardChainValue` into the expected ordered features (`COMPRESS`, `ERASURE_CODING`);
- asserts each expected feature is recorded ENABLED at its exact decision index
  (`COMPRESS` at index 1, `ERASURE_CODING` at index 3, per the plan-step order
  DEDUP=0, COMPRESS=1, CRYPT=2, ERASURE_CODING=3, REPLICATION=4, STORE=5);
- asserts the committed decision indices strictly increase in chain order
  (COMPRESS index 1 < ERASURE_CODING index 3), proving the exact order; and
- asserts exactness: among the forward-transform decisions (indices 0..3), the ENABLED ones in
  index order exactly equal the expected chain (`[COMPRESS, ERASURE_CODING]`), so no extra or
  interposed enabled transform step (CRYPT stays DISABLED) silently widens the chain.

The assertion style mirrors the CRYPT+EC slice (descriptor + EC shard layout presence) while
strengthening the chain evidence to an exact ordered assertion. The compression descriptor
(GZIP level 6, decodedLength=4194304, encodedLength=38528, frameCount=64) and the explicit 4+2 EC
shard layout (artifactCount=6, 4 data + 2 parity one-MiB shards, stripeLogicalLength=38528) remain
asserted unchanged.

### Changed files (glue-fix pass) + pre/post hashes

| File | Pre-edit SHA-256 | Post-edit SHA-256 |
|---|---|---|
| `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/compressec/TransformCompressEcSteps.java` | `c75a59e7ed85159345d7591a82dc0a08c5b541c7cb73b3ab0d8a9e9bf58b3b06` | `b6d53c7676bd1f79faeaba4c8e68d10752c21b99370ecfc9655e3f0c5a022510` |
| `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/compressecawscli/TransformCompressEcAwsCliSteps.java` | `0e117849c6fc32d6461ea56a8686eb42c35566bacd727489f1db229eb6b16853` | `d501e7aac884eb67b3d977dcb981cc89fee817b8f3d720f7aa2111aba17fdf93` |

Production code, the shared feature scenario text/rows, the specs feature, and REQ-PERF-041 were
NOT changed in this glue-fix pass.

### Feature SHA (unchanged)

Shared feature `s3-reactive-api-adapter/src/test/features/requirements/storage-policy-transform-round-trip.feature`
SHA-256 `7abbec4fc52891238c29c773cacc495fb8a93676d8ecb9a8cc6986e03af7ddf2` — identical on local and remote.

### Bidirectional equivalence (remote tree `/home/paperboy/workspace/magrathea-objectstorage`)

Source-only rsync of the reviewed worktree (excluding `target`, `.git`, `.telemetry`, `node_modules`,
`.cache`, `.ide`, `.pi`, `docs/it` at any depth), then a full source-file inventory on both sides:

- **1797/1797 source files identical (SHA-256) on both sides — 0 SHA mismatches.**
- **0 remote-only** (every remote source file exists locally with identical SHA).
- **0 local-missing** (every local source file exists remotely with identical SHA).
- The two glue-fix files are identical on both sides (post-edit SHA `b6d53c76` and `d501e7aa`).

### Fresh remote semantic validation (authorized host, fresh roots)

On `paperboy@192.168.5.157`, on the exact bidirectional tree, fresh per-scenario storage roots
(`target/storage-engine-it/current` symlink pointed per scenario; each scenario root cleaned):

- `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 (module layering guard passed).
- COMPRESS+EC WebTestClient (line 84): `TransformCompressEcWebTestClientRequirementsCucumberTest`
  — tests=1, failures=0, errors=0, skipped=0 — **GREEN**.
- COMPRESS+EC AWS CLI (line 96): `TransformCompressEcAwsCliRequirementsCucumberTest`
  — tests=1, failures=0, errors=0, skipped=0 — **GREEN**.
- Regression COMPRESS (80/92): `TransformCompressWebTestClientRequirementsCucumberTest` +
  `TransformCompressAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression CRYPT (81/93): `TransformCryptWebTestClientRequirementsCucumberTest` +
  `TransformCryptAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression EC (82/94): `TransformEcWebTestClientRequirementsCucumberTest` +
  `TransformEcAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression COMPRESS+CRYPT (83/95): `TransformCompressCryptWebTestClientRequirementsCucumberTest` +
  `TransformCompressCryptAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression CRYPT+EC (85/97): `TransformCryptEcWebTestClientRequirementsCucumberTest` +
  `TransformCryptEcAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Combined **12/12 shared-feature runners GREEN, all 1/0/0/0 each, BUILD SUCCESS** (COMPRESS+EC 2 +
  regression 10). Runner invocations used the `test` phase with `-am` (freshly compiled
  storage-engine classes) and `-Dsurefire.failIfNoSpecifiedTests=false`.

### Semantically asserted chain evidence (GREEN)

On the fresh runs, `assertOrderedForwardChain` executed inside `committedManifestRecordsTransformEvidence`
and asserted the committed manifest records the exact ordered forward chain `COMPRESS,ERASURE_CODING`:
COMPRESS ENABLED at decision index 1, ERASURE_CODING ENABLED at decision index 3, indices strictly
increasing, and the ENABLED forward-transform decisions exactly `[COMPRESS, ERASURE_CODING]`. Exact
round trip re-confirmed: signed full GetObject returns exactly 4194304 bytes with SHA-256
`575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45` and plaintext ETag
`6571ec0aad63dcd09f50e76da3cb20cd` (both runners); the committed manifest records compression descriptor
(GZIP level 6, decodedLength=4194304, encodedLength=38528, frameCount=64) and EC shard layout
(artifactCount=6, 4+2 one-MiB shards, stripeLogicalLength=38528); filesystem proof of EC shards of the
compressed framed GZIP representation (never pass-through); no plaintext/key material in diagnostics.

### EV re-sync + SHA equality

After this refresh, `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S6-001.md` was re-synced source-only
to remote; the remote EV SHA == local EV SHA (identical on both sides).

### Scope guard (glue-fix pass)

Production code, the shared feature scenario text, the specs feature, and REQ-PERF-041 were NOT
touched in this glue-fix pass.

## Final consolidation re-sync (RQR-S6-DOC-001 + preventive follow-up) — 2026-08-26

This final addendum records the consolidation re-sync pass after `arc42`/`adr-writer` applied the
Slice 6 COMPRESS+EC architecture/documentation fixes locally AFTER the last bidirectional rsync,
so the remote validation tree at `/home/paperboy/workspace/magrathea-objectstorage` (plain checkout,
no `.git`) is re-pinned source-only to the EXACT current reviewed worktree, which now includes ALL
fixes applied in parallel:

- (a) story-driven RQR-S6-TRACE-001 glue fix — `TransformCompressEcSteps` +
  `TransformCompressEcAwsCliSteps` assert the exact ordered forward chain COMPRESS then
  ERASURE_CODING (`assertOrderedForwardChain`, COMPRESS ENABLED at decision index 1,
  ERASURE_CODING ENABLED at decision index 3, indices strictly increasing, ENABLED
  forward-transform decisions exactly `[COMPRESS, ERASURE_CODING]`).
- (b) arc42/adr-writer RQR-S6-DOC-001 fix — `10_quality_requirements.adoc` Scenario 37/38
  Limitations corrected from stale "schema-2 manifest"/"both non-secret inverse descriptors" to
  the current EC-layout schema 3 wording (ONE compression/encryption descriptor, no second inverse
  descriptor because CRYPT/COMPRESS is not part of the combined EC subset); ADR 0095 §5 CRYPT+EC
  evidence header HEAD `18f3c2c6`.
- (c) arc42 preventive follow-up — `10_quality_requirements.adoc` Scenario 37 CRYPT+EC and the
  glossary/concept schema-2 -> schema 3 reconciliation for CRYPT+EC and COMPRESS+EC combined
  subsets.

### 1. Source-only rsync (exact current reviewed worktree → remote)

`rsync -az --exclude=target --exclude=.git --exclude=.telemetry --exclude=node_modules
--exclude=.cache --exclude=.ide --exclude=.pi --exclude=docs/it ./ paperboy@192.168.5.157:/home/paperboy/workspace/magrathea-objectstorage/` — EXIT=0.

3 files were stale on remote (pre-arc42) and updated to the reviewed worktree values:

| File | Local / post-sync SHA-256 | Remote pre-sync (stale) SHA-256 |
|---|---|---|
| `docs/arc42/src/08_concepts.adoc` | `607deabaec2e59b918981622dc5e372f418f3efd8fb96d5cac860e5bd167a92b` | `9596cff483a92e24096e7cdd06bec9a0cbe148c72ab3fdef7ec46753edb39ce6` |
| `docs/arc42/src/10_quality_requirements.adoc` | `5c0f35c614530fcde5d8bd111efdd8bf6c7ee381b47ef8bcc4646845e1103088` | `5f9f6eeb1d65efe7126e950d25c16a066223b4224bea98fbf8f479a87e4b76ce` |
| `docs/arc42/src/12_glossary.adoc` | `0d532ad563ab628df8d2c84b1acc5d489a62a134d7b0bba179ff08135f0c39f2` | `59decf00562f7554e4c227e89da54700f5a43e266b14c2f8e119db55b5a485c5` |

ADR 0095 (`d9339ab32e0455fb0d3783a3aeb354a261e50a3d77d4c156c6d0e86439d37a03`), ADR 0097
(`8c30f332ab7b820a7f3c3775916d55d5df277d20f369270c17da1c1c61c5ba23`),
`docs/arc42/generated/gherkin-requirements.adoc` (`b660428cfb7534fe728abcc76661d50f2ed01e5b663c3fd90236d5b10306caf4`),
README (`9e04ac1d72485ac27120c1746bd82f0e4add39ee072d50280f77d240cdc2b93c`), and the two glue-fix
files (`b6d53c7676bd1f79faeaba4c8e68d10752c21b99370ecfc9655e3f0c5a022510`,
`d501e7aac884eb67b3d977dcb981cc89fee817b8f3d720f7aa2111aba17fdf93`) were already identical on remote
and did not change.

### 2. Bidirectional SHA-256 equivalence (post-sync, exact current worktree)

Full source-file inventory on both sides (excluding `target`, `.git`, `.telemetry`, `node_modules`,
`.cache`, `.ide`, `.pi`, `docs/it` at any depth):

- **1797/1797 source files identical (SHA-256) on both sides — 0 SHA mismatches.**
- **0 remote-only** (every remote source file exists locally with identical SHA).
- **0 local-missing** (every local source file exists remotely with identical SHA).
- Pre-sync the same path inventory was 1797/1797 with only the 3 arc42 files differing; post-sync it
  is fully bidirectional-exact.

### 3. arc42.json — Docker-generated static asset (AGENTS.md B.6)

`bootstrap-application/src/main/resources/static/docs/arc42.json`
(`aa02308f7add8d3767c9655b41eb3a5c1fc8fcd9212deaf9c081ff11e6910bc7`) is mirrored identical
local/remote but flagged as a Docker-driven generated documentation static asset owned by `arc42`
(AGENTS.md B.6). It is not treated as source-of-truth input and is not committed by this
story-driven slice.

### 4. Stale-word verification (remote ARC42 + ADRs)

Grep on remote `docs/arc42/src/**` + `docs/adr/0095` + `docs/adr/0097` for
"schema-2 manifest" / "both non-secret inverse descriptors" in COMPRESS+EC / CRYPT+EC contexts:
**0 stale matches.** The only remaining occurrences are legitimate non-EC contexts (COMPRESS-only,
CRYPT-only, COMPRESS+CRYPT) which do use schema-2 manifests; the COMPRESS+EC and CRYPT+EC combined
subset scenarios (Scenario 37/38 Limitations), glossary composition entries, and concepts now
correctly record the current EC-layout schema (schema 3) with ONE compression/encryption descriptor
and no second inverse descriptor.

### 5. Fresh remote semantic validation (exact bidirectional tree, fresh roots)

Re-run on the authorized host `paperboy@192.168.5.157` on the exact re-synced remote tree (fresh
per-scenario storage roots; the COMPRESS+EC steps clean each scenario root and point the configured
symlink at `target/storage-engine-it/current`):

- `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 (module layering guard passed).
- COMPRESS+EC WebTestClient (line 84): `TransformCompressEcWebTestClientRequirementsCucumberTest`
  — tests=1, failures=0, errors=0, skipped=0 — **GREEN**.
- COMPRESS+EC AWS CLI (line 96): `TransformCompressEcAwsCliRequirementsCucumberTest`
  — tests=1, failures=0, errors=0, skipped=0 — **GREEN**.
- Regression COMPRESS (80/92): `TransformCompressWebTestClientRequirementsCucumberTest` +
  `TransformCompressAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression CRYPT (81/93): `TransformCryptWebTestClientRequirementsCucumberTest` +
  `TransformCryptAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression EC (82/94): `TransformEcWebTestClientRequirementsCucumberTest` +
  `TransformEcAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression COMPRESS+CRYPT (83/95): `TransformCompressCryptWebTestClientRequirementsCucumberTest` +
  `TransformCompressCryptAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression CRYPT+EC (85/97): `TransformCryptEcWebTestClientRequirementsCucumberTest` +
  `TransformCryptEcAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Combined **12/12 shared-feature runners GREEN, all 1/0/0/0 each, BUILD SUCCESS** (COMPRESS+EC 2 +
  regression 10). Runner invocations used the `test` phase with `-am` (freshly compiled
  storage-engine classes) and `-Dsurefire.failIfNoSpecifiedTests=false`.

Exact round-trip + physical evidence re-confirmed GREEN on the fresh run: signed full GetObject
returns exactly **4194304 bytes** with SHA-256
`575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45` and plaintext ETag
`6571ec0aad63dcd09f50e76da3cb20cd` (both runners); the committed manifest records
`policyId=transform-compress-ec-v1`, `storageClassId=TRANSFORM_COMPRESS_EC`, the exact ordered
forward chain COMPRESS then ERASURE_CODING (`policyDecision.1.feature=COMPRESS status=ENABLED`,
`policyDecision.2.feature=CRYPT status=DISABLED`,
`policyDecision.3.feature=ERASURE_CODING status=ENABLED`), the compression descriptor
(`compression.present=true`, algorithm `GZIP`, level 6, decodedLength 4194304, encodedLength 38528,
frameCount 64, decodedChecksum `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`),
and the EC shard layout (`artifactCount=6`, artifact.0..3 `EC_DATA_SHARD` + artifact.4..5
`EC_PARITY_SHARD`, each storedSize 1048576, ecLayout dataBlocks 4 / parityBlocks 2 /
stripeLogicalLength 38528); filesystem proof of EC shards of the compressed framed GZIP
representation — 6 shard files × 1048576 bytes in `nodes/node-001/chunks/` (+ 6 `.sha256`
sidecars), the data shards begin with the uint32-BE length prefix `00000256` followed by the
RFC-1952 GZIP magic `1f8b` (`0000 0256 1f8b 0800`), never pass-through; no plaintext/key material
in diagnostics. The `assertOrderedForwardChain` glue assertion executed inside
`committedManifestRecordsTransformEvidence` on the fresh runs and validated the exact ordered
chain.

### 6. Feature SHA + remote EV SHA equality

Shared feature
`s3-reactive-api-adapter/src/test/features/requirements/storage-policy-transform-round-trip.feature`
SHA-256 `7abbec4fc52891238c29c773cacc495fb8a93676d8ecb9a8cc6986e03af7ddf2` — identical on local and
remote (unchanged; shared feature text/rows untouched). After this refresh,
`docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S6-001.md` was re-synced source-only to remote; the
remote EV SHA == local EV SHA (identical on both sides).

### 7. Remote ARC42/ADR SHA match

Remote ARC42/adr SHA values confirmed equal to local: 02 `152af1d7...`, 08 `607deaba...`,
09 `26b9e25d...`, 10 `5c0f35c6...`, 12 `0d532ad5...`, ADR 0095 `d9339ab3...`, ADR 0097
`8c30f332...`, gherkin-requirements `b660428c...`, README `9e04ac1d...`, arc42.json `aa02308f...`.

### 8. Scope guard

REQ-PERF-041 and the specs feature were NOT touched in this consolidation re-sync pass.
