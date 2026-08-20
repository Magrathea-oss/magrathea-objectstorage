# BDD-Java Baseline Receipt — REQ-TRANSFORM-001 Round-Trip (Slice 2: CRYPT/DECRYPT)

- Baseline ID: `BJL-REQ-TRANSFORM-001-S2-001`
- Workflow: bdd-java
- Session: 2026-08-15, ObjectStorage, HEAD `0eb12390` on `main` (after committed COMPRESS Slice 1)
- Producer agent: `story-driven` (Story BDD), `datasetRecordingRequested: false`
- Status tags: source of truth is the shared Gherkin; REQ-TRANSFORM-001 stays `@partial` (COMPRESS subset validated); CRYPT subset remains `@not-implemented` until semantic validation passes in both runners.

## Initial user intent

Implement the S3-visible reversible storage-policy CRYPT round trip per the shared Gherkin
`requirements/storage-policy-transform-round-trip.feature`, following Story BDD. This is Slice 2:
the `transform-crypt-v1` / `TRANSFORM_CRYPT` example — physical authenticated-encryption CRYPT
forward and DECRYPT inverse, exact 4 MiB round trip, committed manifest descriptor with non-secret
key reference. The domain pipeline model is already tracked (`StepSpec`/`DataProcessingSpec`/
`DataProcessingPipeline`/`ReadPipelineObserver`; `EncryptionStep` marker port exists); the CRYPT
step replaces the pass-through `NoOpEncryptionStep` for the enabled case. Complementary mechanism
tests use JUnit. Work happens directly in the project modules, never in `.tmp` forks.

## Requirement / acceptance-criterion IDs (this slice)

- `REQ-TRANSFORM-001` (`Business Need`, `@functional-requirement @non-functional-requirement`,
  `@webclient-required @awscli-required @filesystem-inspection-required`, `@partial`)
- Slice scope: the `transform-crypt-v1` / `TRANSFORM_CRYPT` example — physical CRYPT forward and
  DECRYPT inverse, exact 4 MiB round trip, committed manifest descriptor with non-secret key
  identity/generation.
- Acceptance criteria (from the scenario): signed PutObject succeeds with plaintext ETag
  `6571ec0aad63dcd09f50e76da3cb20cd`; the manifest records policy identity/version, logical length
  4194304, forward chain `CRYPT`, inverse chain `DECRYPT`, the encryption algorithm and non-secret
  key reference; filesystem inspection proves an authenticated ciphertext-envelope artifact, not
  pass-through; signed full GetObject returns exactly 4194304 bytes SHA-256
  `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`; response metadata describes
  client plaintext, not ciphertext-envelope bytes; no plaintext, key material, nonce secret, or
  unbounded decoded body written to diagnostic evidence.

## Quality constraints

- Physical, not pass-through: a real authenticated-encryption codec per ADR 0095 §5 (AES-256-GCM,
  versioned envelope, 96-bit nonce, 128-bit tag) and ADR 0060 security properties; an enabled
  encryptor returning unchanged bytes fails with `ENABLED_TRANSFORM_NOT_APPLIED`.
- Reversible and restart-safe: inverse DECRYPT verifies the envelope version, associated-data
  binding, and authentication tag before releasing any plaintext frame; reads use the committed
  manifest (non-secret key identity/generation), not the current catalog.
- Key management: a key provider returns a non-secret key identifier/generation and retains old
  generations for historical decrypt; keys never enter manifests, logs, metrics, test packets, or
  filenames. Two writes of identical input produce different valid ciphertext via unique nonce
  evidence, both decryptable after restart.
- Bounded/demand-driven: no object-sized aggregation; each AEAD frame is authenticated before its
  plaintext is released downstream; bounded frame workspace.
- Thin adapters (`extract -> delegate -> response`); no domain rules in adapters.
- No fake completion: route/handler/DTO/enum/class-name presence is not completion evidence.
- Both agreed validation modes reuse the shared feature: WebTestClient + AWS CLI runners, plus
  complementary JUnit mechanism tests for the authenticated-encryption/envelope boundary.
- CRYPT must not silently compose with the separate S3 SSE filter (ADR 0095 §5); a request applying
  both SSE-S3 and storage-policy CRYPT is unsupported unless an explicit external requirement allows it.

## Exclusions (ADR 0095 §10 scope boundaries)

EC composition with CRYPT, COMPRESS+CRYPT and PARANOID_MODE combined subsets, CRYPT+EC, DEDUP/
PARANOID_MODE version 2, ranged GET, multipart/CopyObject transformation, S3 SSE-S3 double
encryption, distributed EC, power-loss durability, key rotation beyond retained generations, and any
performance claim. These remain separate slices/requirements.

## Approved scope and user-approved changes

- Approved scope: Slice 2 = physical CRYPT + DECRYPT round trip for the crypt example only.
- User-approved changes: use JUnit for complementary mechanism tests; always follow Gherkin as Story
  BDD source of truth; work in the project tree (no `.tmp` forks). Key material lives in
  runner-specific glue/fixtures, not duplicated feature text.
- Domain slice authorization (added 2026-08-16 after story-driven typed stop
  MISSING_DOMAIN_BEHAVIOR): the CRYPT round trip requires a pure-domain change that is
  enforcement-blocked for story-driven. Authorize a `spec-driven` javaspec domain slice:
  1. add `AES_GCM` to `EncryptionAlgorithm`; and
  2. change `EffectivePolicyResolver` to preserve policy-driven CRYPT (an encryption policy carrying
     a key reference) even when `requestMode == NONE`, distinguishing storage-policy CRYPT from
     S3 SSE request semantics (ADR 0095 §5, ADR 0060).
  These are continuation slices on tracked pure-domain subjects; spec-driven applies javaspec
  RED-GREEN discipline. Story-driven partial infra/application work (EncryptionDescriptor,
  KeyProvider, AesGcmEncryptionStep/Decoder, manifest descriptor serialization) resumes after the
  domain slice lands.
- Baseline gate: `test-compile` on storage-engine-domain, storage-engine-reactive-application,
  storage-engine-reactive-infrastructure, s3-reactive-api-adapter passed (EXIT=0) at committed HEAD
  `0eb12390`; module layering guard OK.

## Producer handoff contract

After the slice, `story-driven` returns: changed files, `test-compile` + relevant Cucumber runner
output (WebTestClient and AWS CLI where run), physical-evidence report, and a compact acceptance
handoff. `datasetWriterStatus: NOT_APPLICABLE_STORY_DRIVEN`; no persistent event-stream trajectory is
produced. The planner then delegates documentation refresh to `arc42` and a separate final review to
`requirements-quality-reviewer` before reporting completion.
