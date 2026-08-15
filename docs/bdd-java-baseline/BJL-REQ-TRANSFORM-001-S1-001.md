# BDD-Java Baseline Receipt — REQ-TRANSFORM-001 Round-Trip (Slice 1: COMPRESS/DECOMPRESS)

- Baseline ID: `BJL-REQ-TRANSFORM-001-S1-001`
- Workflow: bdd-java
- Session recovery: 2026-08-11, ObjectStorage, HEAD `b7958358` on `main`, clean worktree
- Producer agent: `story-driven` (Story BDD), `datasetRecordingRequested: false`
- Status tags: source of truth is the shared Gherkin; all REQ-TRANSFORM-* scenarios remain `@not-implemented` until semantic validation passes in both runners.

## Initial user intent

Implement the S3-visible reversible storage-policy transformation round trip per the shared Gherkin
`requirements/storage-policy-transform-round-trip.feature`, following Story BDD. The domain pipeline
model is already tracked (`StepSpec`/`DataProcessingSpec`/`DataProcessingPipeline`/`ReadPipelineObserver`),
so no new pure-domain transform types and no javaspec are introduced. Complementary mechanism tests use
JUnit. Work happens directly in the project modules, never in `.tmp` forks.

## Requirement / acceptance-criterion IDs (this slice)

- `REQ-TRANSFORM-001` (`Business Need`, `@functional-requirement @non-functional-requirement`,
  `@webclient-required @awscli-required @filesystem-inspection-required`, `@not-implemented`)
- Slice scope: the `transform-compress-v1` / `TRANSFORM_COMPRESS` example — physical COMPRESS forward
  and DECOMPRESS inverse, exact 4 MiB round trip, committed manifest descriptor.
- Acceptance criteria (from the scenario): signed PutObject succeeds with plaintext ETag
  `6571ec0aad63dcd09f50e76da3cb20cd`; the manifest records policy identity/version, logical length
  4194304, forward chain `COMPRESS`, inverse chain `DECOMPRESS`, and non-secret compression descriptor;
  filesystem inspection proves a physical framed artifact, not pass-through; signed full GetObject
  returns exactly 4194304 bytes SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`;
  response metadata describes client plaintext, not compressed bytes; no plaintext/key material written
  to diagnostic evidence.

## Quality constraints

- Physical, not pass-through: a real framed codec (per ADR 0095 §4, exact algorithm + pinned library
  version + supply-chain validation); JDK Deflater output must not be labelled ZSTD; an enabled
  compressor returning unframed unchanged bytes fails with `ENABLED_TRANSFORM_NOT_APPLIED`.
- Reversible and restart-safe: inverse DECOMPRESS enforces committed logical length, per-frame limit,
  and configured maximum expansion; reads use the committed manifest, not the current catalog.
- Bounded/demand-driven: no object-sized aggregation; framed codec workspace bounded.
- Thin adapters (`extract -> delegate -> response`); no domain rules in adapters.
- No fake completion: route/handler/DTO/enum/class-name presence is not completion evidence.
- Both agreed validation modes reuse the shared feature: WebTestClient + AWS CLI runners, plus
  complementary JUnit mechanism tests for the framing/codec boundary.

## Exclusions (ADR 0095 §10 scope boundaries)

CRYPT, EC composition with compression, DEDUP/PARANOID_MODE version 2, ranged GET, multipart/CopyObject
transformation, S3 SSE double-encryption semantics, distributed EC, power-loss durability, and any
performance claim. These remain separate slices/requirements.

## Approved scope and user-approved changes

- Approved scope: Slice 1 = physical COMPRESS + DECOMPRESS round trip for the compress example only.
- User-approved changes: no javaspec (domain already tracked); use JUnit for complementary mechanism
  tests; always follow Gherkin as Story BDD source of truth; work in the project tree (no `.tmp` forks).
- Baseline gate: `test-compile` on storage-engine-domain, storage-engine-reactive-application,
  storage-engine-reactive-infrastructure, s3-reactive-api-adapter passed (EXIT=0), module layering guard OK.

## Producer handoff contract

After the slice, `story-driven` returns: changed files, `test-compile` + relevant Cucumber runner output
(WebTestClient and AWS CLI where run), physical-evidence report, and a compact acceptance handoff.
`datasetWriterStatus: NOT_APPLICABLE_STORY_DRIVEN`; no persistent event-stream trajectory is produced.
The planner then delegates documentation refresh to `arc42` and a separate final review to
`requirements-quality-reviewer` before reporting completion.
