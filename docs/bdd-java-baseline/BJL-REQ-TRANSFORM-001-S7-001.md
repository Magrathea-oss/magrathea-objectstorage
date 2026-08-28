# BDD-Java Baseline Receipt — REQ-TRANSFORM-001 Round-Trip (Slice 7: PARANOID_MODE)

- Baseline ID: `BJL-REQ-TRANSFORM-001-S7-001`
- Workflow: bdd-java
- Session: 2026-08-26, ObjectStorage, HEAD `52804016` on `main` (after committed COMPRESS+EC Slice 6)
- Producer agent: `story-driven` (Story BDD), `datasetRecordingRequested: false`
- Status tags: source of truth is the shared Gherkin; REQ-TRANSFORM-001 stays `@partial` (NONE, COMPRESS, CRYPT, ERASURE_CODING, COMPRESS+CRYPT, CRYPT+EC, COMPRESS+EC subsets validated); the PARANOID_MODE subset remains `@not-implemented` until semantic validation passes in both runners.

## Initial user intent

Implement the S3-visible reversible PARANOID_MODE round trip per the shared Gherkin
`requirements/storage-policy-transform-round-trip.feature`, following Story BDD. This is Slice 7:
the `paranoid-mode-v1` / `PARANOID_MODE` example — physical COMPRESS forward (GZIP level 6) THEN
CRYPT forward (AES-256-GCM MAGCRYP1 envelope) THEN ERASURE_CODING forward (GF(256) Reed-Solomon,
explicit 4+2 1-MiB shard set), and the exact committed inverse order EC_REASSEMBLY then DECRYPT then
DECOMPRESS, exact 4 MiB round trip, committed manifest descriptor recording the ordered forward chain
`COMPRESS,CRYPT,ERASURE_CODING` and sufficient non-secret inverse metadata.

## User design intent (2026-08-26)

The user confirmed PARANOID_MODE is the all-encompassing product profile: it is the mode that
encloses ALL functionality. It currently comprises COMPRESS, CRYPT, ERASURE_CODING (the feature's
8th example). DEDUP is a future stage that "at the end of the application" will be folded into
PARANOID_MODE (forward order DEDUP,COMPRESS,CRYPT,ERASURE_CODING per REQ-TRANSFORM-008, which
remains a separate `@not-implemented` future policy-evolution requirement); any future stage added
later will also go into PARANOID_MODE. DEDUP is therefore NOT part of this slice — it is a future
stage, captured separately in the specs feature (REQ-TRANSFORM-008). The immediate slice implements
the PARANOID_MODE round trip exactly as the shared feature's 8th example declares
(COMPRESS,CRYPT,ERASURE_CODING, inverse EC_REASSEMBLY,DECRYPT,DECOMPRESS).

## Requirement / acceptance-criterion IDs (this slice)

- `REQ-TRANSFORM-001` (`Business Need`, `@functional-requirement @non-functional-requirement`,
  `@webclient-required @awscli-required @filesystem-inspection-required`, `@partial`)
- Slice scope: the `paranoid-mode-v1` / `PARANOID_MODE` example — physical COMPRESS+CRYPT+EC forward
  (COMPRESS then CRYPT then EC) and EC_REASSEMBLY then DECRYPT then DECOMPRESS inverse, exact 4 MiB
  round trip, committed manifest descriptor with the ordered forward chain
  `COMPRESS,CRYPT,ERASURE_CODING` and non-secret inverse metadata (compression descriptor +
  encryption descriptor + EC shard layout), and filesystem inspection proving the representation is
  an EC-sharded authenticated-compressed artifact (not pass-through).
- Acceptance criteria (from the scenario): signed PutObject succeeds with plaintext ETag
  `6571ec0aad63dcd09f50e76da3cb20cd`; the manifest records policy identity/version, logical length
  4194304, the exact ordered forward chain `COMPRESS,CRYPT,ERASURE_CODING`, and sufficient non-secret
  inverse metadata; filesystem inspection proves every enabled step is physical (EC shards of
  authenticated compressed representation); signed full GetObject returns exactly 4194304 bytes with
  SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`; response metadata
  describes client plaintext, not compressed/ciphertext/shard bytes; no plaintext or key material
  written to diagnostic evidence.

## Quality constraints

- Two-runner validation on an authorized host: WebTestClient (signed SigV4) and AWS CLI against the
  shared feature (single source of truth, line-selected PARANOID_MODE row). No local
  Maven/Cucumber/AWS CLI run on the dev machine.
- The inverse EC_REASSEMBLY then DECRYPT then DECOMPRESS boundary is driven by the committed manifest
  descriptors, never the current policy catalog.
- Natural reactive cardinality: `Mono<T>` for 0..1, `Flux<T>` for 0..N; no `block`/`blockLast`/
  `Future.get`/unbounded materialization.
- Domain purity: `StepSpec` sealed hierarchy, `EffectivePolicyResolver`, and value objects unchanged;
  codecs stay infrastructure.
- No fabricated throughput or capacity claims; this is a round-trip slice, not performance timing.

## Exclusions (approved scope)

- DEDUP is NOT part of this slice: it is a future stage folded into PARANOID_MODE eventually
  (REQ-TRANSFORM-008, `@not-implemented`, separate policy-evolution requirement). No DEDUP
  implementation in this slice.
- Ranged GET, CopyObject, multipart transformation, distributed EC placement/healing, power-loss
  durability, and silent S3 SSE composition remain out of scope (already excluded in the feature).
- Performance timing for PARANOID_MODE remains gated/rejected (REQ-PERF-041 admission: PARANOID_MODE
  rejected before timing until the combined subset is semantically validated); no throughput
  published.
- REQ-TRANSFORM-002/003 (policy evolution, inverse failure handling) remain `@not-implemented`.

## Baseline gate

Before production edits, `story-driven` runs `test-compile` and the narrow relevant semantic suite on
the authorized host against the committed baseline `52804016`. An unrelated red baseline must be
reported as `BASELINE_FAILURE`, not hidden. The remote validation tree must be SHA-256-equivalent to
the reviewed worktree before validation.

## Approved user changes

- **DEFERRED (2026-08-27, user directive: "cmq puoi aspettare di fare la paranoic_mode")**: the
  PARANOID_MODE implementation slice is DEFERRED — the user asked to wait on it and to start the
  frontend graphics revision instead. This baseline records the deferred PARANOID_MODE slice and is
  NOT part of any delivered commit until the user resumes it. When resumed, it implements the final
  REQ-TRANSFORM-001 combined subset (PARANOID_MODE = COMPRESS,CRYPT,ERASURE_CODING); the user
  confirmed PARANOID_MODE is the all-encompassing mode and DEDUP is a future stage to be folded in
  eventually, not part of this slice. The EC composition fix (Slice 5) + ecInputLength derivation
  (Slice 6) already handle EncryptedFileUnit/CompressedFileUnit; empirical probe is required before
  declaring config-only.
