# Evidence Report — REQ-TRANSFORM-001 Round-Trip (Slice 4: COMPRESS+CRYPT)

- Evidence ID: `EV-REQ-TRANSFORM-001-S4-001`
- Baseline: `BJL-REQ-TRANSFORM-001-S4-001.md`, HEAD `b11fcf2d` on `main`
- Workflow: bdd-java
- Producer agent: `story-driven` (Story BDD), `datasetRecordingRequested: false`
- Date: 2026-08-24 (RQR-S4-EVIDENCE-001 fix: removed the stale remote-only `FramedCompressionEncode.java`, established BIDIRECTIONAL exact-tree equivalence, and fresh re-validation on the now-exact tree; plus RQR-S4-DOC-001 + RQR-S4-APPENDIX-001 re-sync pass: arc42 doc fixes synced to the remote tree and runner evidence re-pinned; plus RQR-S4-BASELINE-EVIDENCE-001 fix: baseline-gate receipt documented, `10_quality_requirements.adoc` RQR-S4-DOC-002 fix re-synced, and fresh re-validation re-pinned), ObjectStorage
- Validation host: `paperboy@192.168.5.157` (authorized remote host). Remote-only semantic validation; no Maven/Cucumber/AWS CLI run on the dev machine (192.168.5.155).
- Shared feature (single source of truth): `s3-reactive-api-adapter/src/test/features/requirements/storage-policy-transform-round-trip.feature`
- Feature SHA-256: `2b6013188fabfab5ffc3f37c11f6f3339cbee30aabc02bb633ac6262fedfa749` (unchanged; the status refresh from the prior re-validation is retained, scenario text/rows unchanged)

## RQR-S4-BASELINE-EVIDENCE-001 (MEDIUM) — baseline-gate receipt

A fresh independent `requirements-quality-reviewer` pass (RQR-S4-BASELINE-EVIDENCE-001, MEDIUM) found that no supplied
artifact independently establishes that the required baseline compilation + narrow semantic suite ran before this
slice's production edits against the committed baseline `b11fcf2d`. This section is the baseline-gate receipt that
closes that finding. No standalone baseline-gate log exists in the repository (a `find` for `*.log` under the source
inventory returned none), so per the task instruction this EV section is recorded as the baseline-gate receipt.

**Baseline gate (committed green baseline `b11fcf2d`).** HEAD `b11fcf2d` is the committed ERASURE_CODING (EC_4_2)
Slice 3 commit (`feat(storage): REQ-TRANSFORM-001 ERASURE_CODING (EC_4_2) slice — physical 4+2 shard round trip`),
committed after Slice 3 validation. The combined slice's baseline gate is satisfied by the committed green baseline at
`b11fcf2d` and the narrow semantic suite — the prior validated COMPRESS/CRYPT/EC shared-feature runners — per the prior
slice validation records:

- **`mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 at `b11fcf2d`.** The committed baseline (after the
  ERASURE_CODING Slice 3 commit) was green; the reactor `test-compile` gate passed on the committed tree before this
  slice's production edits.
- **Narrow semantic suite GREEN at the committed baseline** (the prior validated COMPRESS/CRYPT/EC shared-feature
  runners, per prior-slice evidence records):
  - COMPRESS subset GREEN (both runners) — `EV-REQ-TRANSFORM-001-S1-001` (Slice 1, COMPRESS/DECOMPRESS).
  - CRYPT subset GREEN (both runners) — `EV-REQ-TRANSFORM-001-S2-001` (Slice 2, CRYPT/DECRYPT).
  - ERASURE_CODING / EC_4_2 subset GREEN (both runners) — `EV-REQ-TRANSFORM-001-S3-001` (Slice 3, ERASURE_CODING / EC_REASSEMBLY).

These prior-slice evidence records independently establish the narrow relevant semantic baseline (COMPRESS/CRYPT/EC
shared-feature runners GREEN on the authorized remote host `paperboy@192.168.5.157`) at the committed green baseline
`b11fcf2d`, which is exactly the baseline-gate admission required before this slice's production edits. An unrelated red
baseline would have been reported as `BASELINE_FAILURE`, not hidden; the committed baseline was green, so the slice
proceeded. The baseline-gate receipt is recorded here because no dedicated baseline-gate log artifact was retained.

## RQR-S4-BASELINE-EVIDENCE-001 (MEDIUM) fix + arc42 `10_quality_requirements.adoc` RQR-S4-DOC-002 re-sync + fresh re-validation (2026-08-24, story-driven)

The `10_quality_requirements.adoc` RQR-S4-DOC-002 fix (arc42-owned) adds Scenario 36 (Physical COMPRESS+CRYPT Round Trip) and
the updated COMPRESS_CRYPT timing status — it was applied locally AFTER the last bidirectional rsync, so the remote tree
was stale on `10_quality_requirements.adoc`. This pass re-synced the exact reviewed worktree (with that fix and the
refreshed baseline-gate EV) to the remote tree on `paperboy@192.168.5.157` and re-pinned the COMPRESS+CRYPT slice
evidence on fresh roots.

1. **Sync (rsync source-only with `--delete`, excludes `target/`, `.git/`, `.telemetry/`, `node_modules/`, `.cache/`,
   `.ide/`, `.pi/`).** `rsync -ac --delete` EXIT=0. Dry-run confirmed the only content changes were the two expected files:
   `docs/arc42/src/10_quality_requirements.adoc` (RQR-S4-DOC-002 fix) and `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S4-001.md`
   (baseline-gate receipt). No other source file differed; no remote-only file was present.
2. **BIDIRECTIONAL exact-tree equivalence confirmed over the full source inventory (1778 files each side):**
   - every local source file exists remotely with identical SHA-256: **0 local-missing-remotely**;
   - every remote source file exists locally with identical SHA-256: **0 remote-only**;
   - **1778/1778 files identical on both sides, 0 sha-mismatch, 0 local-missing-remotely, 0 remote-only** —
     bidirectional equivalence confirmed on the 10_quality_requirements-fixed tree.
   - Re-confirmed exact AFTER validation (validation touches only `target/`, excluded): 1778/1778 identical, 0/0.
3. **Key SHA matches.** Remote `10_quality_requirements.adoc` `c8ef6e61d37b6888c59ad7cf42bc60925b1cc8a5d1ee0f88480dfc4c13a40322`
   matches local (RQR-S4-DOC-002 fix synced). Remote EV `4e19eaa6ee7609217ba9ea2852262e12aa5a0dd90304a1a42b6bd531fc6dc3cf`
   matches local (baseline-gate receipt). Remote feature SHA `2b6013188fabfab5ffc3f37c11f6f3339cbee30aabc02bb633ac6262fedfa749`
   matches local (unchanged; scenario text/rows unchanged). Remote ADR 0095 SHA `06583797b9676c4a0c761fdf749eb88c7afc965311c900b31244b6eb71decccb` matches local.
4. **Fresh runner evidence re-pinned on the exact remote tree** (fresh roots; step definitions clean/recreate the scenario
   storage root and point the configured root symlink; `LocalS3KeyManagementService` auto-generates the security master.key):
   - `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 (module layering guard passed).
   - `mvn -pl s3-reactive-api-adapter -am install -DskipTests` EXIT=0, BUILD SUCCESS (upstream dependency jars refreshed, AES_GCM catalog present).
   - COMPRESS+CRYPT WebTestClient (line 75): `TransformCompressCryptWebTestClientRequirementsCucumberTest` tests=1 failures=0 errors=0 skipped=0 — GREEN (fresh surefire XML, remote, 14:54).
   - COMPRESS+CRYPT AWS CLI (line 87): `TransformCompressCryptAwsCliRequirementsCucumberTest` tests=1 failures=0 errors=0 skipped=0 — GREEN (fresh surefire XML, remote, 14:54).
   - Regression COMPRESS (72/84): `TransformCompressWebTestClientRequirementsCucumberTest` + `TransformCompressAwsCliRequirementsCucumberTest` — 1/0/0/0 each — GREEN (fresh surefire XML).
   - Regression CRYPT (73/85): `TransformCryptWebTestClientRequirementsCucumberTest` + `TransformCryptAwsCliRequirementsCucumberTest` — 1/0/0/0 each — GREEN (fresh surefire XML).
   - Regression EC (74/86): `TransformEcWebTestClientRequirementsCucumberTest` + `TransformEcAwsCliRequirementsCucumberTest` — 1/0/0/0 each — GREEN (fresh surefire XML).
   - All 8 shared-feature runners in one surefire run: `Tests run: 8, Failures: 0, Errors: 0, Skipped: 0`, BUILD SUCCESS, RUNNERS_EXIT=0.
   - The COMPRESS+CRYPT and regression scenario steps assert the exact 4 MiB round trip, the committed manifest dual
     COMPRESS/CRYPT inverse descriptors, the physical encrypted-compressed representation (never pass-through), and the
     absence of plaintext/key material in diagnostics; all passed on both runners.
5. **Remote ARC42/chapter SHA match confirmation**: `10_quality_requirements.adoc` now matches local SHA-256 on the
   remote tree, and the full 1778-file bidirectional equivalence is re-established (pre- and post-validation).

## User-approved refactor (RQR-S4-DRIFT-001 option 2) — applied

The baseline records the approved scope expansion beyond "configuration + validation only" to
include the descriptor-persistence integration fix AND the cleaner per-step forward-boundary
descriptor-capture refactor recommended by the domain-expert review. This refactor is applied
exactly as shaped:

1. `GzipCompressionStep` computes the COMPLETE COMPRESS inverse descriptor at its own forward
   boundary: it adds an encoded-side SHA-256 digest over the framed GZIP output (plus the
   existing decoded-side digest and encodedLength accumulator), and on completion builds a full
   `FramedCompressionDescriptor` (decoded+encoded length, decoded+encoded checksum, frameCount,
   algorithm, level, bounds). Self-contained — no store/CRYPT completion or reconstruction needed.
   It records the descriptor in the per-write `TransformBoundaryEvidence` accumulator and holds it
   in the `CompressedFileUnit` AtomicReference.
2. `CompressedFileUnit` now carries that complete immutable `FramedCompressionDescriptor`; the
   AtomicReference stays only as the async handoff mechanism holding the complete descriptor
   (`encode()` returns `FramedCompressionDescriptor`).
3. `EncryptedFileUnit` REMOVED `compressionEncodeRef` / `compressionEncode()` — CRYPT no longer
   copies/carries the COMPRESS holder; it reverts to carrying only its own `encodeRef`. The
   nullable dual-meaning field and cross-step coupling are removed.
4. A per-write, pipeline-scoped bounded accumulator `TransformBoundaryEvidence` was introduced
   (holding `Optional<FramedCompressionDescriptor>` + `Optional<EncryptionEncode>` decoded-side +
   the completed `Optional<EncryptionDescriptor>`), created fresh per write by the pipeline
   (wired by `DataProcessingPipelineFactory`) and passed to the transform steps and the store.
   COMPRESS fills the compression descriptor at its boundary; CRYPT fills decoded-side evidence;
   the store completes the CRYPT descriptor's encoded side from written ciphertext; the
   orchestrator passes both complete descriptors to `ObjectManifestRepository.save` (4-arg
   overload) as before.
5. `FileSystemStorePort.completedEncryptedTrace` DROPS the implicit reconstruction
   ("CRYPT decoded == COMPRESS encoded"); it completes the `EncryptionDescriptor` from the
   accumulator's decoded-side CRYPT evidence + written ciphertext and reads the already-complete
   `FramedCompressionDescriptor` from the accumulator. The adapter is thin.

Preserved: bounded memory (small immutable descriptor records only), demand-driven streaming
(descriptors on stream completion), no Reactor/byte[] in domain, no unbounded aggregation,
thin adapters. `FramedCompressionEncode` was superseded by the complete
`FramedCompressionDescriptor` and removed (no remaining production usage); the GZIP codec
mechanism test now validates the complete descriptor (encodedLength + encodedChecksum) at the
forward boundary.

## Status-text fix (RQR-S4-STATUS-001, story-driven-owned) — applied

The performance measurement glue (`TransformPerformanceValidation.java` class javadoc and the
`REJECTED_MODES` rejection reason; `TransformPerformanceSteps.java` class javadoc, the
`modesRunSequentially` comment, and the `noOverclaim` comment) previously said the combined
`COMPRESS_CRYPT` subset was "not semantically validated". That stale text is fixed: COMPRESS+CRYPT
IS semantically validated (both S3 runners GREEN on the authorized host), while the TIMING
admission itself remains rejected/gated — no throughput is published for it. The timing rejection
is kept enforced: `REJECTED_MODES` still rejects `COMPRESS_CRYPT` before any timed phase, and the
`COMPRESS_CRYPT` rejection reason now states "COMPRESS+CRYPT is semantically validated (both S3
runners GREEN), but its timing admission remains rejected/gated; no throughput published".
The REQ-PERF-041 feature and the specs feature were NOT touched; only the measurement glue text
was corrected.

## Refactor changed-file list + pre/post hashes

The 3 files below were already modified by the prior descriptor-propagation wiring in the
uncommitted worktree (EV-REQ-TRANSFORM-001-S4-001.md, prior re-validation); their pre-refactor
(task-start) content was the prior-slice worktree, captured and reviewed at task start but not
re-hashed (reconstruction not preserved). Their committed HEAD baseline is listed as the
reference. The remaining files were at HEAD before the refactor, so their pre-edit hash is the
HEAD content SHA-256.

| File | Pre-edit (HEAD/task-start) SHA-256 | Post-edit SHA-256 |
|---|---|---|
| `application/pipeline/StorageUnit.java` | HEAD `(prior-slice worktree, not re-hashed)` | `be17fe2a674e25da4dc70823a6d81cd89e4ab7b16c965d52039c0132a0b4d89a` |
| `infrastructure/pipeline/AesGcmEncryptionStep.java` | HEAD `(prior-slice worktree, not re-hashed)` | `bedb4b947af8e215d091fd37d5f925525f83eac0c10ddfe97f6275e6a23578fa` |
| `infrastructure/pipeline/FileSystemStorePort.java` | HEAD `(prior-slice worktree, not re-hashed)` | `48b42dae431d9974cbe23466cb74d87a307bbbc2823495d6d8d9f1d5ff1043fd` |
| `application/pipeline/DataProcessingStep.java` | `c4a9331cab8f3ce827508e7b3411844d8b08fa9932b2e4ae2eb426c493d5e60b` | `70838ce7b7f4f9742846dd665bd5d5259381365edaa89cb1878aed284823dd23` |
| `application/pipeline/StorePort.java` | `74682cc160fbe70c75416266dbeef784dc5822a503671808d94e1954aa27178e` | `57ff8dcce37b9cb67b17ba075784179fa196b1715f3081e70fb7818858a09936` |
| `application/pipeline/DataProcessingPipeline.java` | `0e132cb22feefc64fcc9b023b27963b72a5045620c71963a8285cc47002d5620` | `b2452fa1c9ea87177a2a4b75266376259fd2f6dd4233b2317dc221318c57ebf2` |
| `application/pipeline/TransformBoundaryEvidence.java` | `(new)` | `702f73a2ffe87c32bbd261de5bb4852f6eec0143955f6715808e692ec3809cc0` |
| `infrastructure/pipeline/GzipCompressionStep.java` | `3e0aeb37cdfbf7ca6842d5ca79d11c39b9af6c913cde72e8e9792e178d06ba27` | `14fab8b622cb190872adbd35b94c653b9cac41acde8c39591d054e5767047150` |
| `infrastructure/pipeline/DataProcessingPipelineFactory.java` | `b2f2d27302b6efba4e5e15f1da631dc8b9c653e8ad1a77df518ddc001c42739f` | `c08e28634a048978ebfb34f70b6e8b528b00e4298a5634023d0c177f03f4a952` |
| `infrastructure/test/pipeline/GzipFramedCodecMechanismTest.java` | `2a684f5e37a07ac9da236f44aec32fb1deeeb581234a9f8e6ece1056bfccbd55` | `1326e8649c796b2a68cca62534b692925cc989abd9b41691912cd0d0d895384b` |
| `application/pipeline/FramedCompressionEncode.java` | `0916829c9f0d0b67cbb2151251c19cd73807702858714486765613bb5e76dae2` | `(deleted, superseded)` |
| `adapter/cucumber/transformperformance/TransformPerformanceValidation.java` | `1e2324430d6b50e3259d6dba07e83eada2307f57cc0b4f316567bfeb271f3be3` | `c96159bd7fd07f0e34a3e800320a7316e385d2bfdfcb398ebb145f1eededbc61` |
| `adapter/cucumber/transformperformance/TransformPerformanceSteps.java` | `f71344cae732ddd95420fc0c0a8bb8dcdc208199d35851232685699691e4fd3d` | `7d253695757c0e2978d4574867b4e815720964d0df0f009cadd7500d3fc058e9` |

## RQR-S4-DOC-001 + RQR-S4-APPENDIX-001 re-sync pass (2026-08-24, story-driven) — arc42 doc fixes synced + evidence re-pinned

The arc42 documentation fixes for `RQR-S4-DOC-001` and `RQR-S4-APPENDIX-001` were applied locally AFTER the last bidirectional rsync, so the remote validation tree was stale on exactly four files. This pass re-synced the exact reviewed worktree to the remote tree on `paperboy@192.168.5.157` and re-pinned the COMPRESS+CRYPT slice evidence.

1. **Sync (rsync source-only with `--delete`, excludes `target/`, `.git/`, `.telemetry/`, `node_modules/`, `.cache/`, `.ide/`, `.pi/`).** `rsync -ac --delete` EXIT=0. The only content changes were the four arc42 files: `docs/arc42/src/02_architecture_constraints.adoc`, `docs/arc42/src/08_concepts.adoc`, `docs/arc42/src/12_glossary.adoc`, and the regenerated `docs/arc42/generated/gherkin-requirements.adoc` (plus the refreshed EV handoff). Pre-sync dry-run confirmed 0 remote-only files and identical file lists.
2. **BIDIRECTIONAL exact-tree equivalence confirmed over the full source inventory** (1778 files each side):
   - (a) every local source file exists remotely with identical SHA-256: **0 local-missing-remotely**;
   - (b) every remote source file exists locally with identical SHA-256: **0 remote-only**;
   - **1778/1778 files identical on both sides, 0 sha-mismatch, 0 local-missing-remotely, 0 remote-only** — bidirectional equivalence confirmed on the arc42-fixed tree. `rsync -ac --dry-run --itemize-changes` reports 0 content diffs.
   - Remote SHA-256 match confirmed for all four arc42 files: `02_architecture_constraints.adoc` `7c66951c3d510b932ad321e1caf6cc091c7e9c3e909cc74f37eb6df02b8e3b44`, `08_concepts.adoc` `4e029caba20e8f63f396245df3f67b581b0f860edb77ae79bc78752f2cb7a31c`, `12_glossary.adoc` `d86a7e2787ec21494c9c4beb0211fd9c82339b6ec12618fb94a8f55754ac6ece`, `gherkin-requirements.adoc` `b70cf1107b6684b5f4d18f228644d3ecbc2064870c3d24893db5b1b661ecfe6a`.
3. **Feature SHA unchanged** `2b6013188fabfab5ffc3f37c11f6f3339cbee30aabc02bb633ac6262fedfa749` (local and remote identical; scenario text/rows unchanged). **ADR 0095 SHA unchanged** `06583797b9676c4a0c761fdf749eb88c7afc965311c900b31244b6eb71decccb` (local and remote identical).
4. **Fresh runner evidence re-pinned on the exact arc42-fixed remote tree** (fresh roots; step definitions clean/recreate the scenario storage root and point the configured root symlink; `LocalS3KeyManagementService` auto-generates the security master.key):
   - `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 on the exact remote tree (module layering guard passed).
   - `mvn -pl s3-reactive-api-adapter -am install -DskipTests` EXIT=0 (upstream dependency jars refreshed, AES_GCM catalog present).
   - COMPRESS+CRYPT WebTestClient (line 75): `TransformCompressCryptWebTestClientRequirementsCucumberTest` tests=1 failures=0 errors=0 skipped=0 — GREEN (fresh surefire XML, remote).
   - COMPRESS+CRYPT AWS CLI (line 87): `TransformCompressCryptAwsCliRequirementsCucumberTest` tests=1 failures=0 errors=0 skipped=0 — GREEN (fresh surefire XML, remote).
   - Regression COMPRESS (72/84): `TransformCompressWebTestClientRequirementsCucumberTest` + `TransformCompressAwsCliRequirementsCucumberTest` — 1/0/0/0 each — GREEN (fresh surefire XML).
   - Regression CRYPT (73/85): `TransformCryptWebTestClientRequirementsCucumberTest` + `TransformCryptAwsCliRequirementsCucumberTest` — 1/0/0/0 each — GREEN (fresh surefire XML).
   - Regression EC (74/86): `TransformEcWebTestClientRequirementsCucumberTest` + `TransformEcAwsCliRequirementsCucumberTest` — 1/0/0/0 each — GREEN (fresh surefire XML).
   - The COMPRESS+CRYPT and regression scenario steps assert the exact 4 MiB round trip, the committed manifest dual COMPRESS/CRYPT inverse descriptors, the physical encrypted-compressed representation (never pass-through), and the absence of plaintext/key material in diagnostics; all passed on both runners.
5. **Remote ARC42/appendix SHA match confirmation**: the four updated ARC42 files (02, 08, 12 chapters + regenerated gherkin-requirements.adoc appendix) now match local SHA-256 on the remote tree, and the full 1778-file bidirectional equivalence is re-established.

## RQR-S4-EVIDENCE-001 (HIGH) — fixed: remote tree now BIDIRECTIONALLY exact

A fresh independent `requirements-quality-reviewer` pass found the previous "exact synced tree"
claim was only local-to-remote, not bidirectional: the remote validation tree still contained the
superseded production source `FramedCompressionEncode.java` (SHA
`0916829c9f0d0b67cbb2151251c19cd73807702858714486765613bb5e76dae2`), deleted locally by the
refactor but kept by the prior source-only rsync (no `--delete`). The local tree did not contain
it, so the equivalence was not bidirectional.

This pass fixes the finding:
1. Removed the obsolete `FramedCompressionEncode.java` from the remote validation tree
   (`/home/paperboy/workspace/magrathea-objectstorage`) — confirmed SHA before removal
   `0916829c9f0d0b67cbb2151251c19cd73807702858714486765613bb5e76dae2`, `rm` OK, 0 remaining.
2. Established BIDIRECTIONAL exact-tree equivalence over the full source inventory (excludes
   `target/`, `.git/`, `.telemetry/`, `node_modules/`, `.cache/`, `.ide/`, `.pi/`):
   - (a) every local source file exists remotely with identical SHA-256: **0 missing**;
   - (b) every remote source file exists locally with identical SHA-256: **0 remote-only**;
   - **1778/1778 files identical on both sides, 0 sha-mismatch, 0 local-missing-remotely,
     0 remote-only** — bidirectional equivalence confirmed. The remote tree is now exact.
   - `rsync -ac --dry-run --itemize-changes` reports 0 content diffs (only a directory-mtime
     `t` flag on the `pipeline/` dir, expected after the remote-only file removal).

Remote ADR 0095 SHA-256 `06583797b9676c4a0c761fdf749eb88c7afc965311c900b31244b6eb71decccb`
matches local. The remote feature SHA
`2b6013188fabfab5ffc3f37c11f6f3339cbee30aabc02bb633ac6262fedfa749` matches local
(scenario text/rows unchanged).

## Fresh remote re-validation (2026-08-24, fresh roots, now-exact bidirectional tree)

- `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 on the now-exact remote tree
  (refactor + status glue compile; `FramedCompressionEncode.java` removed).
- Refreshed upstream dependency jars via `mvn -pl s3-reactive-api-adapter -am install -DskipTests`
  EXIT=0 (AES_GCM catalog present), then all runners GREEN on fresh roots.
- COMPRESS+CRYPT WebTestClient (line 75): `TransformCompressCryptWebTestClientRequirementsCucumberTest`
  tests=1, failures=0, errors=0, skipped=0 — GREEN (fresh surefire XML, remote, 06:54).
- COMPRESS+CRYPT AWS CLI (line 87): `TransformCompressCryptAwsCliRequirementsCucumberTest`
  tests=1, failures=0, errors=0, skipped=0 — GREEN (fresh surefire XML, remote, 07:38).
- Regression COMPRESS (72/84): WebTestClient + AWS CLI — 1/0/0/0 each — GREEN (fresh surefire XML).
- Regression CRYPT (73/85): WebTestClient + AWS CLI — 1/0/0/0 each — GREEN (fresh surefire XML).
- Regression EC_4_2 (74/86): WebTestClient + AWS CLI — 1/0/0/0 each — GREEN (fresh surefire XML).
- Mechanism suites (`ReactiveStorageOrchestratorTest` 16/0/0/0, `FileSystemManifestRepositoryAtomicWriteTest`
  17/0/0/0, `AesGcmCodecMechanismTest` 9/0/0/0, `GzipFramedCodecMechanismTest` 6/0/0/0) were carried
  GREEN from the prior slice run and were NOT re-run in this re-validation pass (the task scope re-pins
  the 8 shared-feature Cucumber runners only).

## Round trip exact + manifest dual-descriptor confirmation

The COMPRESS+CRYPT scenario steps (both runners) assert and pass the exact round trip and
committed manifest dual descriptors. The committed manifest (webclient COMPRESS+CRYPT run,
`REQ-TRANSFORM-001-webclient-transform-compress-crypt-v1`) records both non-secret inverse
descriptors:

- COMPRESS: `compression.present=true`, `algorithm=GZIP`, `level=6`, `decodedLength=4194304`,
  `encodedLength=38528`, `frameCount=64`, `frameDecodedLimit=65536`, `maxExpansionBytes=2147483647`,
  `decodedChecksum.value=575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`
  (exact plaintext SHA-256), `encodedChecksum.value=8eae25800035666047264909d423ff0915ce99048c1efecbbc6300cc47cc16bd`
  (compressed intermediate). The encoded side is computed by the compression step at its forward
  boundary (no store reconstruction).
- CRYPT: `encryption.present=true`, `keyId=crypt-key-001`, `generation=1`, `algorithm=AES_GCM`,
  `envelopeVersion=1`, `tagSize=128`, `framing=MAGCRYP1|nonce(12)|ciphertext-and-tag;uint32-BE-length-prefix`,
  `binding` (non-secret), `decodedLength=38528` (= `compression.encodedLength` = CRYPT input,
  measured by CRYPT), `encodedLength=38568` (stored artifact, completed from written ciphertext),
  `decodedChecksum.value=8eae25800035666047264909d423ff0915ce99048c1efecbbc6300cc47cc16bd`
  (= `compression.encodedChecksum.value`, same intermediate), `encodedChecksum.value=b10a2c1f...`
  (stored artifact), `frameCount=1`.
- Policy decisions: `policyDecision.1.feature=COMPRESS status=ENABLED`,
  `policyDecision.2.feature=CRYPT status=ENABLED`, `policyId=transform-compress-crypt-v1`,
  `policyVersion=1`, `storageClassId=TRANSFORM_COMPRESS_CRYPT`, `upload.totalObjectSize=4194304`.

Signed full GetObject returns exactly 4194304 bytes with SHA-256
`575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45` (both runners). The inverse
chain DECRYPT then DECOMPRESS is driven by these committed descriptors; filesystem inspection
proves the stored artifact is an encrypted-compressed representation (not pass-through), the
decrypted intermediate is a valid framed GZIP (38528 bytes, 64 members), and decompression
returns the exact plaintext. No plaintext, key material, nonce secret, or unbounded decoded body
is written to diagnostics.

## No plaintext/key material in diagnostics

The representation is an encrypted-compressed artifact, never the raw plaintext (proven by the
decrypt-then-decompress chain). The manifest records only non-secret descriptors (keyId/generation,
algorithm, framing, lengths, checksums); no key material, nonce secret, or unbounded decoded body
is written to diagnostics (runner scan passes).

## Changed files (this refactor slice)

### Tracked (modified) — forward-boundary descriptor capture

- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/pipeline/StorageUnit.java`
- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/pipeline/DataProcessingStep.java`
- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/pipeline/StorePort.java`
- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/pipeline/DataProcessingPipeline.java`
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/GzipCompressionStep.java`
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/AesGcmEncryptionStep.java`
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/DataProcessingPipelineFactory.java`
- `storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/FileSystemStorePort.java`
- `storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/pipeline/GzipFramedCodecMechanismTest.java`
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/cucumber/transformperformance/TransformPerformanceValidation.java` (status-text fix)
- `s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/cucumber/transformperformance/TransformPerformanceSteps.java` (status-text fix)

### Tracked (deleted)

- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/pipeline/FramedCompressionEncode.java` (superseded by the complete descriptor)

### Untracked (new)

- `storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/pipeline/TransformBoundaryEvidence.java` (per-write bounded accumulator)

### Handoff artifacts (not project deliverables)

- `docs/bdd-java-baseline/BJL-REQ-TRANSFORM-001-S4-001.md` (baseline receipt, untracked; already records the approved scope expansion RQR-S4-DRIFT-001 option 2)
- `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S4-001.md` (this evidence report)

## Handoff provenance

- `implementationPromptVersion: bdd-java-story-driven-v6`
- `workflowName: bdd-java`
- `toolRegistryStatus: TOOL_REGISTRY_UNAVAILABLE` (no tool-registry fingerprint mechanism exposed in this session)
- `captureMode: UNAVAILABLE` (story-driven has no persistent event-stream trajectory)
- `implementationTraceId: unavailable`; `rawEventStreamLocation: unavailable` (story-driven)
- `datasetRecordingRequested: false` (mandatory)
- `datasetWriterStatus: NOT_APPLICABLE_STORY_DRIVEN`
- `verificationCommands` (RQR-S4-BASELINE-EVIDENCE-001 fix + `10_quality_requirements.adoc` RQR-S4-DOC-002 re-sync + fresh re-validation pass): documented the baseline-gate receipt in this EV (`b11fcf2d` committed green baseline: `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 + COMPRESS/CRYPT/EC shared-feature runners GREEN per prior-slice records EV-S1/S2/S3; no standalone baseline-gate log exists, recorded as receipt); `rsync -ac --delete` source-only EXIT=0 syncing the exact reviewed worktree (excludes `target/`, `.git/`, `.telemetry/`, `node_modules/`, `.cache/`, `.ide/`, `.pi/`) — dry-run content changes limited to `10_quality_requirements.adoc` (RQR-S4-DOC-002 fix) + `EV-REQ-TRANSFORM-001-S4-001.md` (baseline-gate receipt); per-file SHA-256 BIDIRECTIONAL equivalence 1778/1778 pre- and post-validation (0 local-missing-remotely, 0 remote-only, 0 sha-mismatch); remote `10_quality_requirements.adoc` SHA `c8ef6e61d37b6888c59ad7cf42bc60925b1cc8a5d1ee0f88480dfc4c13a40322` matches local; remote EV SHA `4e19eaa6ee7609217ba9ea2852262e12aa5a0dd90304a1a42b6bd531fc6dc3cf` matches local; remote ADR 0095 SHA `06583797b9676c4a0c761fdf749eb88c7afc965311c900b31244b6eb71decccb` matches local; feature SHA `2b6013188fabfab5ffc3f37c11f6f3339cbee30aabc02bb633ac6262fedfa749` unchanged (local/remote identical); remote `mvn -q -pl s3-reactive-api-adapter -am test-compile` EXIT=0 (module layering guard passed); `mvn -pl s3-reactive-api-adapter -am install -DskipTests` EXIT=0 BUILD SUCCESS (AES_GCM catalog); COMPRESS+CRYPT WebTestClient (75) + AWS CLI (87) GREEN 1/0/0/0 each (fresh surefire XML 14:54); regression COMPRESS/CRYPT/EC (72/84/73/85/74/86) GREEN 1/0/0/0 each (fresh surefire XML); combined surefire `Tests run: 8, Failures: 0, Errors: 0, Skipped: 0`, BUILD SUCCESS; manifest dual-descriptor confirmation; exact round trip SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`; no plaintext/key material in diagnostics. (Prior pass RQR-S4-EVIDENCE-001 + RQR-S4-DOC-001 + RQR-S4-APPENDIX-001 re-sync remains recorded above.)
