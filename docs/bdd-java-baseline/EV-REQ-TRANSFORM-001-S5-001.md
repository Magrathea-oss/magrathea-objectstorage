# Evidence Report — REQ-TRANSFORM-001 Round-Trip (Slice 5: CRYPT+EC composition fix)

- Evidence ID: `EV-REQ-TRANSFORM-001-S5-001`
- Baseline: `BJL-REQ-TRANSFORM-001-S5-001.md`, HEAD `19192263` on `main`
- Workflow: bdd-java
- Producer agent: `story-driven` (Story BDD), `datasetRecordingRequested: false`
- Date: 2026-08-25
- Validation host: `paperboy@192.168.5.157` (authorized remote host). Remote-only semantic validation; no Maven/Cucumber/AWS CLI run on the dev machine (192.168.5.155).
- Shared feature (single source of truth, scenario text/rows unchanged): `s3-reactive-api-adapter/src/test/features/requirements/storage-policy-transform-round-trip.feature`
- Feature SHA-256 after edit: `0f0cea0b013f37db0321fb7bf55778b461e2112805a3d5d40872de6bed873a62`

## Baseline gate (committed green baseline `19192263`)

HEAD `19192263` is the committed COMPRESS+CRYPT Slice 4 commit
(`feat(storage): REQ-TRANSFORM-001 COMPRESS+CRYPT slice — physical combined round trip + cleaner descriptor refactor`),
committed after Slice 4 validation. The CRYPT+EC composition-fix slice's baseline gate is satisfied by the committed green
baseline at `19192263` and the narrow semantic suite — the prior validated COMPRESS/CRYPT/EC/COMPRESS+CRYPT shared-feature
runners — per the prior slice validation records (EV-S1/S2/S3/S4):

- **`mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 at `19192263`** (remote, module layering guard passed).
- **Narrow semantic suite GREEN at the committed baseline** (COMPRESS/CRYPT/EC/COMPRESS+CRYPT shared-feature runners,
  per prior-slice evidence records EV-S1/S2/S3/S4 on the authorized remote host).
- The remote tree at `/home/paperboy/workspace/magrathea-objectstorage` was confirmed at HEAD for the files touched by
  this slice (SHA-256 equal to `git show HEAD:` before edit), so the baseline is the exact bidirectional worktree at HEAD.
- An unrelated red baseline would have been reported as `BASELINE_FAILURE`, not hidden; the committed baseline was green,
  so the slice proceeded.

## Composition fix (root cause confirmed by probe)

**Root cause:** `FixedStripeErasureCodingStep.apply` handled only `StorageUnit.FileUnit` and passed
`EncryptedFileUnit` (and `CompressedFileUnit`) through unchanged. For CRYPT+EC this yielded an authenticated ciphertext
whole-object with 0 EC shards (manifest `artifactCount=1`, `kind=WHOLE_OBJECT`, `storedSize=4196864`). The read path
`EC_REASSEMBLY` before `DECRYPT` was already correct.

**Fix (applied):** `FixedStripeErasureCodingStep.apply` now consumes any whole-object unit's data stream
(`FileUnit`, `CompressedFileUnit`, `EncryptedFileUnit`) and EC-shards the (possibly encrypted) stream into the committed
`EcShardLayout` (GF(256) Reed-Solomon 4+2, 1-MiB shard set) via the generic `shardWholeObject(StorageUnit)`. The inner
`StripeAccumulator` uses generic `unit.info()`. The step stays structural (never applies domain rules) and preserves the
existing EC_4_2 regression for `FileUnit`.

**Descriptor-completion fix:** The CRYPT descriptor's encoded side (encodedLength=4196864, encodedChecksum) is normally
completed by the store from written whole-object ciphertext. For CRYPT+EC there is no single whole-object write, so
`AesGcmEncryptionStep` completes the full `EncryptionDescriptor` at its own forward boundary (measuring encoded length and
encoded SHA-256 from the ciphertext stream it emits) and calls `evidence.completeEncryption(...)`. This makes the
descriptor available before EC splits the ciphertext into shards, so a CRYPT+EC manifest records it even though the store
never writes one whole-object ciphertext.

**Store thin-adapter fix:** `FileSystemStorePort.completedEncryptedTrace` now reads the completed descriptor from the
per-write `TransformBoundaryEvidence` accumulator and validates `encodedLength==storedSize` and
`encodedChecksum==fingerprint`. The EC-shard write path attaches `evidence.compressionDescriptor()` +
`evidence.encryptionDescriptor()` to each shard trace so the manifest builder's `findFirst` over traces picks up the CRYPT
descriptor.

**Application orchestration validation fix:** `ReactiveStorageOrchestrator.buildDescriptors` now derives the EC input
length from the encryption descriptor in the persisted traces
(`encryption.encodedLength`, i.e. the ciphertext 4196864) instead of the plaintext `objectSize` (4194304). The EC
stripe-count/layout validation in `validateEcTraceSet` must validate against the representation EC actually consumes,
otherwise CRYPT+EC (2 stripes over a 4196864-byte ciphertext) contradicts a plaintext-derived single-stripe expectation.
The plain EC_4_2 case falls back to `objectSize` when no CRYPT descriptor is present.

## RQR-S5-CODEDOC-001 fix (requirements-quality-reviewer finding, LOW) — stale CRYPT-descriptor Javadoc

**Finding:** `TransformBoundaryEvidence.java` and `StorageUnit.java` Javadocs still stated that
`FileSystemStorePort` completes the encryption descriptor, while the current code completes the FULL
`EncryptionDescriptor` in `AesGcmEncryptionStep` at its own forward boundary (measuring encodedLength 4196864
and encoded SHA-256 from the ciphertext stream it emits) and the store only VALIDATES it
(`encodedLength==storedSize`, `encodedChecksum==fingerprint`) — it does not reconstruct.

**Fix (applied, documentation-only, no production logic changed):** Updated the Javadocs in
`storage-engine-reactive-application/.../application/pipeline/TransformBoundaryEvidence.java` (class-level
bullet list, `recordEncryptionEncode`, `completeEncryption`, `encryptionDescriptor()`) and
`storage-engine-reactive-application/.../application/pipeline/StorageUnit.java` (`EncryptedFileUnit` record)
to state the accurate ownership: `AesGcmEncryptionStep` completes the full `EncryptionDescriptor` at its own
forward boundary; `FileSystemStorePort` reads the completed descriptor from evidence and validates it — it
does not reconstruct. Note: the finding's stated path for `TransformBoundaryEvidence.java` was stale — the file
lives in the application module (`storage-engine-reactive-application/.../application/pipeline/`), not the
infrastructure module. `git diff --check` clean; only Javadoc comment text changed; the production code
(`AesGcmEncryptionStep` completes, `FileSystemStorePort` validates) is unchanged and already matches the
accurate ownership.

**CRYPT+EC expected EC output:** the 4196864-byte authenticated ciphertext is EC-sharded into 2 stripes
(stripe0 = 4194304 bytes = 6 shards, stripe1 = 2560 bytes = 6 shards), total 12 EC shards
(4 data + 2 parity per stripe). Natural reactive cardinality is preserved (Flux/Mono, no block/collect-unbounded); the
step is thin and no `StepSpec`/`EffectivePolicyResolver`/domain code changed.

## CRYPT+EC runner pair (mirrors the `compresscrypttransform` / `compresscryptawscli` shape)

- Fixture `s3-reactive-api-adapter/src/test/resources/storage-policies/transform-crypt-ec-v1.yaml`
  (`TRANSFORM_CRYPT_EC` → CRYPT then ERASURE_CODING EC_4_2), CRYPT key material
  `transform-crypt-v1.keys.properties` (non-secret key reference, key bytes only in the runner fixture).
- WebTestClient runner: `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/cryptectransform/`
  (`TransformCryptEcWebTestClientRequirementsCucumberTest`, `TransformCryptEcCucumberConfig`, `TransformCryptEcSteps`).
- AWS CLI runner: `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/cryptecawscli/`
  (`TransformCryptEcAwsCliRequirementsCucumberTest`, `TransformCryptEcAwsCliCucumberConfig`, `TransformCryptEcAwsCliSteps`).
- Both runners assert the committed manifest (policyId, `storageClassId=TRANSFORM_CRYPT_EC`, encryption descriptor,
  EC shard layout, `artifactCount=12`), physical filesystem proof (EC shards of authenticated ciphertext, reassemble
  ciphertext, decrypt via MAGCRYP1 decoder), and the exact 4 MiB round trip.

## Feature status update (shared feature, single source of truth)

The shared feature text/rows are unchanged; only the feature-level declared status was refreshed. REQ-TRANSFORM-001 is
now `@partial` with **6 of 8 examples validated** (NONE/PLAIN, COMPRESS, CRYPT, ERASURE_CODING, COMPRESS+CRYPT, CRYPT+EC)
and the remaining 2 subsets (COMPRESS+EC, PARANOID_MODE) declared `@not-implemented`. CRYPT+EC is `@implemented-and-validated`.

## Runner line selectors (re-pinned after feature edit)

A description line starting with `@` breaks Gherkin parsing, so ALL runner line selectors were re-pinned after the feature
status edit:

- WebTestClient: COMPRESS=76, CRYPT=77, EC=78, COMPRESS+CRYPT=79, CRYPT+EC=81.
- AWS CLI: COMPRESS=88, CRYPT=89, EC=90, COMPRESS+CRYPT=91, CRYPT+EC=93.

## Arc42/adr-writer re-sync pass (Slice 5 CRYPT+EC documentation sync)

The latest `arc42`/`adr-writer` Slice 5 CRYPT+EC updates were applied locally AFTER the last bidirectional rsync and were
re-synced to the remote validation tree in this pass so the remote tree exactly matches the reviewed worktree:

- `docs/arc42/src/02_architecture_constraints.adoc` (CRYPT+EC composition constraint, Slice 5).
- `docs/arc42/src/09_architecture_decisions.adoc` (ADR 0095/0097 rows refreshed for CRYPT+EC).
- `docs/arc42/src/10_quality_requirements.adoc` (Scenario 37 CRYPT+EC round trip + CRYPT_EC timing status).
- `docs/arc42/src/12_glossary.adoc` (CRYPT+EC composition + ordered inverse EC_REASSEMBLY then DECRYPT terms).
- `docs/adr/0095-manifest-authoritative-reversible-storage-transform-composition.md` (Slice 5 implementation-informed).
- `docs/adr/0097-crypt-authenticated-encryption-codec-and-envelope.md` (CRYPT+EC validated).
- `docs/arc42/generated/gherkin-requirements.adoc` (regenerated appendix, 741 scenarios / 38 feature files).
- `README.md` (6 of 8 examples validated headline).

Remote ARC42/ADR/appendix SHA match confirmation (local == remote, exact reviewed worktree):

- `docs/arc42/src/02_architecture_constraints.adoc` = `e2cdc79d4f29ec62301c1cfb0da37a6ce5f186bdffbd359f5e75250cb4fb4eca`
- `docs/arc42/src/09_architecture_decisions.adoc` = `37886f6a949b088df1835d43d6401c00b9a762dca9711d38ea9a7249525f3af9`
- `docs/arc42/src/10_quality_requirements.adoc` = `45dab579fa06555e3f57578ae784fbb4c28d3c75f88cb0bbf6a53de1cf8ebf0b`
- `docs/arc42/src/12_glossary.adoc` = `3eba5d94ee697e88791b2170cabb0462a2e4db5c5c4314d37d328a50d9fabcc6`
- `docs/arc42/generated/gherkin-requirements.adoc` = `771ee713fa3830a6e99d0ad14d2ba813831438a0ae29919a25443187f6a4eb23`
- `README.md` = `1a9725fd06b8562789d34d7ae4c10d620933d7cf4d5c2b5d5ebbd1a760885c95`
- `docs/adr/0095...md` = `13835d647b27c3992786320a347658c0298a3418b825c55b90bef042025478b8`
- `docs/adr/0097...md` = `b1b7d3d1494294e6dbfe1793fa98fc32bca11e02df9c9d25a5c4a132de64a07c`
- `docs/arc42/src/08_concepts.adoc` = `887161aa1b07e2a847c38388c4fe9f8552d4e9ba9d3e0a28bd39c6579770195c`
- Javadoc `storage-engine-reactive-application/.../pipeline/TransformBoundaryEvidence.java` = `37406ce629a33c1d8b538f34b859f8ef3b263cf436597d3abfd7294a38cc21b1`
- Javadoc `storage-engine-reactive-application/.../pipeline/StorageUnit.java` = `27705fa768bbdf43d355be35bcbf8388a04c0a52f7d66b01cacad086029c79da`

## Bidirectional equivalence (remote tree at `/home/paperboy/workspace/magrathea-objectstorage`)

Full source inventory (excludes `target/`, `.git/`, `.telemetry/`, `node_modules/`, `.cache/`, `.ide/`, `.pi/`, `docs/it/`):

- Remote: 1788 source files; Local: 1788 source files.
- **1788/1788 common source files identical (SHA-256) on both sides** — bidirectional equivalence confirmed:
  **0 remote-only, 0 local-missing, 0 mismatched**.

RQR-S5-CODEDOC-001 re-sync pass (2026-08-25): after the Javadoc fix, re-synced the 2 Javadoc files plus the
in-scope CRYPT+EC Slice 5 documentation files (ADR 0095, ADR 0097, `02_architecture_constraints`, `08_concepts`,
`10_quality_requirements`, `12_glossary`) so the remote validation tree exactly matches the reviewed worktree.
The remote previously held the EV-pinned earlier Slice 5 doc versions; the local worktree has the newer CRYPT+EC
documentation (new glossary terms CRYPT+EC composition + Ordered inverse EC_REASSEMBLY then DECRYPT, CRYPT+EC
composition constraint, Scenario 37, CRYPT_EC timing status — which documents `REQ-PERF-041` as unchanged and
does NOT modify it). All 8 files now SHA-256-identical on both sides.
- `bootstrap-application/src/main/resources/static/docs/arc42.json` is now SHA-256-identical on both sides
  (`33889ebab0535bf56210ab0845725657359f10999b2bc6e5e99e6b38ff433aec`) because this pass mirrors the worktree; it remains a
  Docker-driven generated static asset boundary per AGENTS.md B.6 — not a source-of-truth input, and Docker regeneration is
  the canonical path (flagged, not treated as a source-of-truth change).
- All changed/added files of this slice verified identical SHA-256 between local and remote (pre- and post-validation).

## Final consolidation re-sync pass (RQR-S5-DOC-001 reconciliation + RQR-S5-CODEDOC-001 Javadoc, exact current worktree)

This is the FINAL consolidation pass for Slice 5. The remote validation tree now exactly matches the CURRENT local
worktree, which includes BOTH recent fixes applied in parallel AFTER the prior re-sync:

- **(a) arc42 `RQR-S5-DOC-001` reconciliation** — ARC42 `02_architecture_constraints`, `08_concepts`,
  `10_quality_requirements`, `12_glossary` + ADR 0095/0097 were reconciled so there is NO stale wording: no `5/8`,
  no `CRYPT+EC ... @not-implemented`, and no `EC ... not implemented` implying CRYPT+EC/EC-composition is unimplemented.
  CRYPT+EC is now stated as validated separately (Slice 5, Scenario 37); only COMPRESS+EC and PARANOID_MODE remain
  `@not-implemented`; REQ-TRANSFORM-001 is `@partial` (6/8 validated). These reconciled SHAs are the CURRENT local
  worktree values and were re-synced to remote in this pass (see Arc42/adr-writer re-sync section above).
- **(b) story-driven `RQR-S5-CODEDOC-001` Javadoc fix** — `TransformBoundaryEvidence.java` + `StorageUnit.java`
  Javadocs now state the accurate ownership: `AesGcmEncryptionStep` completes the FULL `EncryptionDescriptor` at its own
  forward boundary; `FileSystemStorePort` reads the completed descriptor from evidence and VALIDATES it — it does not
  reconstruct. Doc-only; production logic unchanged.

**Bidirectional SHA-256 equivalence (exact current worktree, source inventory excludes
`target/.git/.telemetry/node_modules/.cache/.ide/.pi/docs/it`):**

- Remote: 1788 source files; Local: 1788 source files.
- **1788/1788 common source files identical on both sides; 0 remote-only, 0 local-missing, 0 SHA mismatches**
  (verified pre- and post-validation on the exact re-synced tree).
- `arc42.json` (`bootstrap-application/src/main/resources/static/docs/arc42.json`) SHA `33889ebab0535bf56210ab0845725657359f10999b2bc6e5e99e6b38ff433aec` is
  mirrored identical but flagged as a Docker-generated static asset per AGENTS.md B.6 — not a source-of-truth input.

**Stale-word grep on remote ARC42 tree + ADRs (expect no matches):**

- `5/8` → **0 matches** in `docs/arc42/src`, `docs/arc42/generated/gherkin-requirements.adoc`, ADR 0095/0097.
- `CRYPT+EC` as the direct subject followed by `@not-implemented` / `not implemented` → **0 matches** (the 2 broad line
  hits state CRYPT+EC is validated and only COMPRESS+EC/PARANOID_MODE are `@not-implemented` — legitimate, not stale).
- `EC ... not implemented` implying CRYPT+EC/EC-composition unimplemented → **no stale hits**; the broad hits are
  REQ-CLUSTER cluster-EC context, the `transform-compress-v1`/`transform-crypt-v1` single-step policy-selector
  descriptions (which correctly disable EC/CRYPT for those policies), and correct COMPRESS+EC/PARANOID_MODE statements.
- Verdict: **no stale wording on remote**; CRYPT+EC is documented as validated separately, and only COMPRESS+EC and
  PARANOID_MODE remain `@not-implemented`.

## Fresh remote semantic validation (exact tree, fresh roots)

This pass re-ran the CRYPT+EC + regression runners on the exact re-synced remote tree (after the arc42/adr-writer
re-sync) with fresh roots (2026-08-25):

- `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 (module layering guard passed).
- CRYPT+EC WebTestClient (line 81): `TransformCryptEcWebTestClientRequirementsCucumberTest` — tests=1, failures=0,
  errors=0, skipped=0 — **GREEN**.
- CRYPT+EC AWS CLI (line 93): `TransformCryptEcAwsCliRequirementsCucumberTest` — tests=1, failures=0, errors=0,
  skipped=0 — **GREEN**.
- Regression COMPRESS (76/88): `TransformCompressWebTestClientRequirementsCucumberTest` + `TransformCompressAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression CRYPT (77/89): `TransformCryptWebTestClientRequirementsCucumberTest` + `TransformCryptAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression EC (78/90): `TransformEcWebTestClientRequirementsCucumberTest` + `TransformEcAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- Regression COMPRESS+CRYPT (79/91): `TransformCompressCryptWebTestClientRequirementsCucumberTest` + `TransformCompressCryptAwsCliRequirementsCucumberTest` — 1/0/0/0 each — **GREEN**.
- All 8 regression shared-feature runners in one surefire run: `Tests run: 8, Failures: 0, Errors: 0, Skipped: 0`,
  BUILD SUCCESS.
- Runner invocations used the `test` phase with `-am` so the reactor consumed freshly compiled storage-engine classes
  (a bare `surefire:test` without `-am` would resolve stale installed dependency JARs from the local repo).

## RQR-S5-CODEDOC-001 re-validation (doc-only Javadoc fix, exact re-synced tree, fresh roots)

Rerun after the Javadoc fix + full re-sync (2026-08-25, authorized host `paperboy@192.168.5.157`):

- `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 (module layering guard passed).
- CRYPT+EC pair (fresh roots): `TransformCryptEcWebTestClientRequirementsCucumberTest` (line 81) 1/0/0/0 **GREEN**;
  `TransformCryptEcAwsCliRequirementsCucumberTest` (line 93) 1/0/0/0 **GREEN**.
- Regression 8 runners (fresh roots): COMPRESS (76/88), CRYPT (77/89), EC (78/90), COMPRESS+CRYPT (79/91) — all
  1/0/0/0 each — **GREEN** (combined surefire `Tests run: 8, Failures: 0, Errors: 0, Skipped: 0`, BUILD SUCCESS).
- Feature SHA `0f0cea0b013f37db0321fb7bf55778b461e2112805a3d5d40872de6bed873a62` unchanged, local/remote identical.
- Bidirectional equivalence **1788/1788 identical, 0 remote-only, 0 local-missing, 0 mismatched**.

## Final consolidation pass fresh runner evidence (exact current worktree, fresh roots, 2026-08-25)

Re-ran the CRYPT+EC + regression runners on the exact re-synced remote tree (after the RQR-S5-DOC-001 reconciliation +
RQR-S5-CODEDOC-001 Javadoc re-sync) with fresh roots (authorized host `paperboy@192.168.5.157`):

- `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 (module layering guard passed).
- CRYPT+EC WebTestClient (line 81): `TransformCryptEcWebTestClientRequirementsCucumberTest` — tests=1, failures=0,
  errors=0, skipped=0 — **GREEN** (surefire XML 09:45, fresh root `REQ-TRANSFORM-001-webclient-transform-crypt-ec-v1`).
- CRYPT+EC AWS CLI (line 93): `TransformCryptEcAwsCliRequirementsCucumberTest` — tests=1, failures=0, errors=0,
  skipped=0 — **GREEN** (surefire XML 09:46, fresh root `REQ-TRANSFORM-001-awscli-transform-crypt-ec-v1`).
- Regression 8 runners in one surefire run (fresh XML 09:50, fresh roots `REQ-TRANSFORM-001-{webclient,awscli}-{compress,crypt,ec-4-2,compress-crypt}-v1`):
  COMPRESS (76/88) 1/0/0/0 each, CRYPT (77/89) 1/0/0/0 each, EC (78/90) 1/0/0/0 each, COMPRESS+CRYPT (79/91)
  1/0/0/0 each — all **GREEN**, combined `Tests run: 8, Failures: 0, Errors: 0, Skipped: 0`, BUILD SUCCESS (REGRESS_EXIT=0).
- Runner invocations used the `test` phase with `-am` (reactor consumed freshly compiled storage-engine classes) and
  `-Dsurefire.failIfNoSpecifiedTests=false`; bare `surefire:test` without `-am` would resolve stale installed JARs.
- Feature SHA `0f0cea0b013f37db0321fb7bf55778b461e2112805a3d5d40872de6bed873a62` unchanged, local/remote identical.
- Remote tree re-confirmed bidirectionally exact **1788/1788 identical, 0 remote-only, 0 local-missing, 0 mismatched**
  after validation.

## RQR-S5-BOUNDARY-001 fix (requirements-quality-reviewer finding, BLOCKER) — remote EV + 10_quality re-sync

**Finding:** the remote tree held an OLDER EV file — `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S5-001.md` differed
(local `649da4ed128f7f54a4726c74da5c3dbf9bab07313603119f300d5b14f275963c` vs remote
`fa4fc6ed8d4a889daf3b562580b6062e19591c7c357bd4bd0108fc5cb8201af9`), so bidirectional equivalence was 1787/1788 with
1 mismatch, not the claimed 1788/1788 zero-mismatch. The remote EV was not re-synced after the last local EV refresh;
the remote `10_quality_requirements.adoc` also held the pre-RQR-S5-DOC-002 value (`45dab579...` vs local `43e17952...`).

**Fix (applied, boundary-fix pass 2026-08-25):** rsync source-only (excludes `target/`, `.git/`, `.telemetry/`,
`node_modules/`, `.cache/`, `.ide/`, `.pi/`, `docs/it/`) mirrored the exact CURRENT local worktree to the remote tree
`/home/paperboy/workspace/magrathea-objectstorage` on the authorized host `paperboy@192.168.5.157`. The only 2 files
transferred were the refreshed EV (`649da4ed...`) and the arc42 `RQR-S5-DOC-002` fix to
`docs/arc42/src/10_quality_requirements.adoc` (SHA `43e17952...`), which reconciles line 672 with zero stale EC wording
(CRYPT+EC stated validated separately in Slice 5, Scenario 37; only COMPRESS+EC and PARANOID_MODE remain
`@not-implemented`). REQ-PERF-041 and the specs feature were NOT touched.

**Reconfirmed bidirectional SHA-256 equivalence (exact re-synced tree, source inventory excludes
`target/.git/.telemetry/node_modules/.cache/.ide/.pi/docs/it`):**

- Remote: 1788 source files; Local: 1788 source files.
- **1788/1788 common source files identical on both sides; 0 remote-only, 0 local-missing, 0 SHA mismatches**
  (verified pre- and post-validation on the exact re-synced tree).
- Remote EV SHA `649da4ed128f7f54a4726c74da5c3dbf9bab07313603119f300d5b14f275963c` == local EV SHA (equal after re-sync).
- Remote `10_quality_requirements.adoc` SHA `43e17952f86a26d428ce3468cbfa4cd0891c00fed0d28b00a34414417e16d628` == local.
- Feature SHA `0f0cea0b013f37db0321fb7bf55778b461e2112805a3d5d40872de6bed873a62` unchanged, local/remote identical.
- Remote ARC42/ADR SHAs match local: `02_architecture_constraints` `e2cdc79d...`, `08_concepts` `887161aa...`,
  `09_architecture_decisions` `37886f6a...`, `10_quality_requirements` `43e17952...` (reconciled RQR-S5-DOC-002),
  `12_glossary` `3eba5d94...`, generated `gherkin-requirements.adoc` `771ee713...`, README `1a9725fd...`,
  ADR 0095 `13835d64...`, ADR 0097 `b1b7d3d1...`.
- `arc42.json` (`bootstrap-application/src/main/resources/static/docs/arc42.json`) SHA `33889ebab0535bf56210ab0845725657359f10999b2bc6e5e99e6b38ff433aec` is
  mirrored identical on both sides but flagged as a Docker-generated static asset per AGENTS.md B.6 — not a
  source-of-truth input.

**Fresh remote semantic validation (exact re-synced tree, fresh roots, 2026-08-25):**

- `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 (module layering guard passed).
- CRYPT+EC WebTestClient (line 81): `TransformCryptEcWebTestClientRequirementsCucumberTest` — tests=1, failures=0,
  errors=0, skipped=0 — **GREEN** (surefire XML 13:31, fresh root `REQ-TRANSFORM-001-webclient-transform-crypt-ec-v1`).
- CRYPT+EC AWS CLI (line 93): `TransformCryptEcAwsCliRequirementsCucumberTest` — tests=1, failures=0, errors=0,
  skipped=0 — **GREEN** (surefire XML 14:05, fresh root `REQ-TRANSFORM-001-awscli-transform-crypt-ec-v1`).
- Regression 8 runners in one surefire run (fresh XML 14:20, fresh roots `REQ-TRANSFORM-001-{webclient,awscli}-{compress,crypt,ec-4-2,compress-crypt}-v1`):
  COMPRESS (76/88) 1/0/0/0 each, CRYPT (77/89) 1/0/0/0 each, EC (78/90) 1/0/0/0 each, COMPRESS+CRYPT (79/91)
  1/0/0/0 each — all **GREEN**, combined `Tests run: 8, Failures: 0, Errors: 0, Skipped: 0`, BUILD SUCCESS (REGRESS_EXIT=0).
- Runner invocations used the `test` phase with `-am` (reactor consumed freshly compiled storage-engine classes) and
  `-Dsurefire.failIfNoSpecifiedTests=false`; bare `surefire:test` without `-am` would resolve stale installed JARs.
- Remote tree re-confirmed bidirectionally exact **1788/1788 identical, 0 remote-only, 0 local-missing, 0 mismatched**
  after validation.

## Exact round trip + manifest + filesystem evidence (CRYPT+EC)

The CRYPT+EC scenario steps (both runners) assert and pass the exact round trip and committed manifest evidence. Signed
full GetObject returns exactly 4194304 bytes with SHA-256
`575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45` (both runners) and plaintext ETag
`6571ec0aad63dcd09f50e76da3cb20cd`.

The committed manifest (webclient CRYPT+EC run, `REQ-TRANSFORM-001-webclient-transform-crypt-ec-v1`) records the exact
ordered forward chain CRYPT then ERASURE_CODING and the EC shard layout:

- `artifactCount=12`, `artifact.0.kind=EC_DATA_SHARD` (originalSize=1048576, storedSize=1048576), `artifact.11.kind=EC_PARITY_SHARD`.
- `totalOriginalSize=4196864` (the EC input = ciphertext length), `totalStoredSize=12582912` (12 × 1MiB shards).
- `encryption.present=true`, `algorithm=AES_GCM`, `envelopeVersion=1`, `tagSize=128`,
  `framing=MAGCRYP1|nonce(12)|ciphertext-and-tag;uint32-BE-length-prefix`, `keyId=crypt-key-001`, `generation=1`,
  `decodedLength=4194304` (plaintext), `encodedLength=4196864` (ciphertext stream),
  `decodedChecksum.value=575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`, `frameCount=64`.
- Policy decisions: `policyDecision.2.feature=CRYPT status=ENABLED`, `policyDecision.3.feature=ERASURE_CODING status=ENABLED`,
  `policyId=transform-crypt-ec-v1`, `policyVersion=1`, `storageClassId=TRANSFORM_CRYPT_EC`.

Filesystem inspection proves the encrypted erasure-coded artifact (never pass-through): `nodes/node-001/chunks/` holds
12 shard files each 1048576 bytes (+ 12 `.sha256` sidecars); the first data shard begins with the `MAGCRYP1` authenticated
ciphertext envelope (`00 01 00 24 4d 41 47 43 52 59 50 31`), i.e. EC shards of the encrypted ciphertext, not plaintext.
The inverse chain EC_REASSEMBLY then DECRYPT is driven by the committed descriptors; the decrypted representation
reassembles the ciphertext and decryption returns the exact plaintext.

## No plaintext/key material in diagnostics

The representation is an erasure-coded authenticated-ciphertext artifact, never the raw plaintext. The manifest records
only non-secret descriptors (keyId/generation, algorithm, framing, lengths, checksums); no key material, nonce secret, or
unbounded decoded body is written to diagnostics (runner scan passes).

## Changed files (this composition-fix slice) + pre/post hashes

### Tracked (modified) — composition fix + CRYPT+EC wiring

| File | Pre-edit (HEAD) SHA-256 | Post-edit SHA-256 |
|---|---|---|
| `storage-engine-reactive-infrastructure/.../pipeline/FixedStripeErasureCodingStep.java` | `f536a5d46709f45dad77a05507f77ef2ef0fbb852f370fc0e6a322ee0abb634e` | `2c4dcc1e04bb26b4ab5ac561b32d5e6950bc23f87a3eb4820f200160bd26ce24` |
| `storage-engine-reactive-infrastructure/.../pipeline/AesGcmEncryptionStep.java` | `bedb4b947af8e215d091fd37d5f925525f83eac0c10ddfe97f6275e6a23578fa` | `4c97aeb2635316581ed3b04a5b6437923b10cf67ab2c24ad0fa65e5dce28092a` |
| `storage-engine-reactive-infrastructure/.../pipeline/FileSystemStorePort.java` | `48b42dae431d9974cbe23466cb74d87a307bbbc2823495d6d8d9f1d5ff1043fd` | `b7ff026142d6757f4c2056d2d23cfc05a4260819e74222228e7402cda191fdc3` |
| `storage-engine-reactive-application/.../service/ReactiveStorageOrchestrator.java` | `c4d9323d20afb68d41b2c2795417cda8003b9a63edc2967aeb0ae0ec28fa1402` | `574ccf2ef9cb4ad2d2e709024552caf01972a70f6d80684e9def8e70e1a04902` |
| `s3-reactive-api-adapter/src/test/features/requirements/storage-policy-transform-round-trip.feature` | `2b6013188fabfab5ffc3f37c11f6f3339cbee30aabc02bb633ac6262fedfa749` | `0f0cea0b013f37db0321fb7bf55778b461e2112805a3d5d40872de6bed873a62` |

Re-pinned runner line selectors (8 tracked, modified):

| File | Pre-edit (HEAD) SHA-256 | Post-edit SHA-256 |
|---|---|---|
| `.../cucumber/transform/TransformCompressWebTestClientRequirementsCucumberTest.java` | `c0eee42d2d35a1c6677eaaae2af79bfbda15ccae6a51be5ddc190e8469e526a0` | `fb0debaa1b82dcf197075ca2d07e69bdd84d473a0cab2958f54cb89f7a3c332b` |
| `.../transformawscli/TransformCompressAwsCliRequirementsCucumberTest.java` | `e0301394e0601834355180724c728932570fde01300f54b10d80d37945f10b87` | `cb985519df59a4966da4d97e38ad88de144e67a8de9c1b9465895723f6fcd812` |
| `.../crypttransform/TransformCryptWebTestClientRequirementsCucumberTest.java` | `4a65906c4e1ed10156eb230750ba708a0f7f919740ba28498331b51696c43ecb` | `61e8e2b2173570cb1f3259393c503eb51649bb7ddf13850c45dd65e0447b96f2` |
| `.../cryptawscli/TransformCryptAwsCliRequirementsCucumberTest.java` | `7972f0cb9cc404100c079e6aef6116e4b53d0be9a4f29fa8effe8602930c8348` | `4ab38ec9248a8c1dfc916e53302ffbd3612612f3ffeeb919e5330ca0b379fe9a` |
| `.../ectransform/TransformEcWebTestClientRequirementsCucumberTest.java` | `fc77b237a3e83b50cac14cece41c2eec6e25498ac07eced15ac1ac6cca01ca02` | `ea38e48ba89e70a6b51faf6e72c3e161760f9da04c2555a7bb4d1e3ddd9f2fc4` |
| `.../ecawscli/TransformEcAwsCliRequirementsCucumberTest.java` | `6fb73029567164737802042eab234915ec5633a47934fd6884de701db47d23b8` | `30b29c306f3a005bfd78fcf4f383bdecb61ab4f840328fccca108336dd491430` |
| `.../compresscrypttransform/TransformCompressCryptWebTestClientRequirementsCucumberTest.java` | `72fd85d78121c3e3e89636d3f158766eb712a4f9ac11189753928329f63bfa39` | `51edcdb082c10ae910f9d354d9428bafa32b283295aeb9ad47f2e5c2e7def5ce` |
| `.../compresscryptawscli/TransformCompressCryptAwsCliRequirementsCucumberTest.java` | `f7c1ecfefd605baf55a78ff8985c2644ccd632307e89df2a6ce491d3d10fc812` | `877023d30c3c3e75f7b3ff5f653b4a4c7134433517886d6626a426d879a52b62` |

### Untracked (new) — CRYPT+EC runner pair + fixture

| File | SHA-256 |
|---|---|
| `.../cryptectransform/TransformCryptEcWebTestClientRequirementsCucumberTest.java` | `032f7b10707d7743d96cd7418104eaa9c05e3669a45c2edfb5f6e5d836790b2f` |
| `.../cryptectransform/TransformCryptEcCucumberConfig.java` | `beae85bc50181d76e5144ac063b5f4673c135bc66fda592d0723d78040df00ad` |
| `.../cryptectransform/TransformCryptEcSteps.java` | `aceb2407a92540252ffecdddf43c87b4137d30564b45cb1e0910f567c784e3e3` |
| `.../cryptecawscli/TransformCryptEcAwsCliRequirementsCucumberTest.java` | `70cec1624b6e997afd5e3099847ff1bff93412dc3046fb065aada270448f0e36` |
| `.../cryptecawscli/TransformCryptEcAwsCliCucumberConfig.java` | `7a34264574a869d9f95745a6a7d7478d078dd6f7911bcfe282f0036c7f154bdb` |
| `.../cryptecawscli/TransformCryptEcAwsCliSteps.java` | `957f42af4a5f5169ba1d06dd411ce73acae251c0fd9dfa781abea945e78dd3b6` |
| `s3-reactive-api-adapter/src/test/resources/storage-policies/transform-crypt-ec-v1.yaml` | `0306c5de1903e3cb536a35f5c6be74649381a97fa0e2cf83e70d3ccaacd83af1` |

### Handoff artifacts (not project deliverables)

- `docs/bdd-java-baseline/BJL-REQ-TRANSFORM-001-S5-001.md` (baseline receipt, untracked).
- `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S5-001.md` (this evidence report).

## Handoff provenance

- `implementationPromptVersion: bdd-java-story-driven-v6`
- `workflowName: bdd-java`
- `toolRegistryStatus: TOOL_REGISTRY_UNAVAILABLE` (no tool-registry fingerprint mechanism exposed in this session)
- `captureMode: UNAVAILABLE` (story-driven has no persistent event-stream trajectory)
- `implementationTraceId: unavailable`; `rawEventStreamLocation: unavailable` (story-driven)
- `datasetRecordingRequested: false` (mandatory)
- `datasetWriterStatus: NOT_APPLICABLE_STORY_DRIVEN`
- `verificationCommands`: remote `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 (module layering guard passed);
  CRYPT+EC WebTestClient (81) + AWS CLI (93) GREEN 1/0/0/0 each; regression COMPRESS/CRYPT/EC/COMPRESS+CRYPT
  (76/88, 77/89, 78/90, 79/91) GREEN 1/0/0/0 each; combined surefire `Tests run: 8, Failures: 0, Errors: 0, Skipped: 0`,
  BUILD SUCCESS (fresh roots, re-synced exact tree); **RQR-S5-BOUNDARY-001 (BLOCKER) boundary-fix pass (2026-08-25):**
  rsync source-only (excludes `target/.git/.telemetry/node_modules/.cache/.ide/.pi/docs/it`) re-synced the exact CURRENT
  local worktree — including the refreshed EV-REQ-TRANSFORM-001-S5-001.md and the arc42 RQR-S5-DOC-002 fix to
  `10_quality_requirements.adoc` line 672 (reconciled, zero stale EC wording) — to the remote tree
  `/home/paperboy/workspace/magrathea-objectstorage` on `paperboy@192.168.5.157`. Remote EV SHA now equals local
  `649da4ed128f7f54a4726c74da5c3dbf9bab07313603119f300d5b14f275963c`; remote 10_quality equals local `43e17952...`;
  **bidirectional equivalence 1788/1788 identical source files, 0 remote-only, 0 local-missing, 0 SHA mismatches**
  (verified pre- and post-validation); `arc42.json` mirrored identical but flagged as Docker-generated static asset,
  AGENTS.md B.6); stale-word grep on remote ARC42 tree + ADRs: no `5/8`, no
  `CRYPT+EC ... @not-implemented`, no `EC ... not implemented` implying CRYPT+EC/EC-composition unimplemented (only
  legitimate COMPRESS+EC/PARANOID_MODE + REQ-CLUSTER + single-step policy-selector context);
  remote ARC42/ADR/Javadoc SHA match confirmed (02_architecture_constraints `e2cdc79d...`, 08_concepts `887161aa...`,
  09_architecture_decisions `37886f6a...`, 10_quality_requirements `43e17952...` (reconciled RQR-S5-DOC-002),
  12_glossary `3eba5d94...`, regenerated gherkin-requirements.adoc `771ee713...`, README `1a9725fd...`, ADR 0095
  `13835d64...`, ADR 0097 `b1b7d3d1...`, TransformBoundaryEvidence.java `37406ce6...`, StorageUnit.java `27705fa7...`);
  feature SHA `0f0cea0b013f37db0321fb7bf55778b461e2112805a3d5d40872de6bed873a62` local/remote identical; ADR 0095
  `13835d647b27c3992786320a347658c0298a3418b825c55b90bef042025478b8` and ADR 0097 `b1b7d3d1...` (reconciled);
  manifest chain CRYPT,ERASURE_CODING + encryption descriptor + EC shard layout (artifactCount=12);
  exact round trip SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`; filesystem proof of EC shards
  of authenticated ciphertext (MAGCRYP1), not pass-through; no plaintext/key material in diagnostics.
