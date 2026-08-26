# BDD-Java Baseline Receipt — REQ-TRANSFORM-001 Round-Trip (Slice 6: COMPRESS+EC)

- Baseline ID: `BJL-REQ-TRANSFORM-001-S6-001`
- Workflow: bdd-java
- Session: 2026-08-25, ObjectStorage, HEAD `18f3c2c6` on `main` (after committed CRYPT+EC Slice 5)
- Producer agent: `story-driven` (Story BDD), `datasetRecordingRequested: false`
- Status tags: source of truth is the shared Gherkin; REQ-TRANSFORM-001 stays `@partial` (NONE, COMPRESS, CRYPT, ERASURE_CODING, COMPRESS+CRYPT, CRYPT+EC subsets validated); the COMPRESS+EC subset remains `@not-implemented` until semantic validation passes in both runners.

## Initial user intent

Implement the S3-visible reversible COMPRESS+EC round trip per the shared Gherkin
`requirements/storage-policy-transform-round-trip.feature`, following Story BDD. This is Slice 6:
the `transform-compress-ec-v1` / `TRANSFORM_COMPRESS_EC` example — physical COMPRESS forward (GZIP
level 6) THEN ERASURE_CODING forward (GF(256) Reed-Solomon, explicit 4+2 1-MiB shard set), and the
exact committed inverse order EC_REASSEMBLY then DECOMPRESS, exact 4 MiB round trip, committed
manifest descriptor recording the ordered forward chain `COMPRESS,EC` and sufficient non-secret
inverse metadata.

The user confirmed the pipeline order is COMPRESS -> CRYPT -> EC, so COMPRESS+EC means COMPRESS then
EC, inverse EC_REASSEMBLY then DECOMPRESS. The read path already inverts correctly: EC_REASSEMBLY
(reconstructStripe, exactly-k survivor cap, bounded per-shard read) precedes any DECRYPT/DECOMPRESS,
then DECOMPRESS applies on read. The EC composition fix from Slice 5
(`FixedStripeErasureCodingStep.apply` consumes any whole-object unit's data stream) already handles
`CompressedFileUnit`, so the write path EC-shards the compressed stream without new composition code.
This slice is therefore configuration + validation: a combined policy fixture enabling COMPRESS then
EC, line-selected runners, and two-runner round-trip validation. Complementary mechanism tests use
JUnit. Work happens directly in the project modules, never in `.tmp` forks.

## Requirement / acceptance-criterion IDs (this slice)

- `REQ-TRANSFORM-001` (`Business Need`, `@functional-requirement @non-functional-requirement`,
  `@webclient-required @awscli-required @filesystem-inspection-required`, `@partial`)
- Slice scope: the `transform-compress-ec-v1` / `TRANSFORM_COMPRESS_EC` example — physical COMPRESS+EC
  forward (COMPRESS then EC) and EC_REASSEMBLY then DECOMPRESS inverse, exact 4 MiB round trip,
  committed manifest descriptor with the ordered forward chain `COMPRESS,EC` and non-secret inverse
  metadata (compression descriptor + EC shard layout), and filesystem inspection proving the
  representation is a compressed erasure-coded artifact (not pass-through).
- Acceptance criteria (from the scenario): signed PutObject succeeds with plaintext ETag; the
  manifest records policy identity/version, logical length 4194304, the exact ordered forward chain
  `COMPRESS,EC`, and sufficient non-secret inverse metadata (compression descriptor + EC shard
  layout); filesystem inspection proves every enabled step is physical (compressed erasure-coded
  representation, shards on disk); signed full GetObject returns exactly 4194304 bytes with the
  exact plaintext SHA-256; response metadata describes client plaintext, not compressed or shard
  bytes; no plaintext or key material written to diagnostic evidence.

## Quality constraints

- Two-runner validation on an authorized host: WebTestClient (signed SigV4) and AWS CLI against the
  shared feature (single source of truth, line-selected COMPRESS+EC row). No local Maven/Cucumber/AWS
  CLI run on the dev machine.
- The inverse EC_REASSEMBLY then DECOMPRESS boundary is driven by the committed manifest descriptors,
  never the current policy catalog.
- Natural reactive cardinality: `Mono<T>` for 0..1, `Flux<T>` for 0..N; no `block`/`blockLast`/
  `Future.get`/unbounded materialization.
- Domain purity: `StepSpec` sealed hierarchy, `EffectivePolicyResolver`, and value objects unchanged;
  codecs stay infrastructure.
- No fabricated throughput or capacity claims; this is a round-trip slice, not performance timing.

## Exclusions (approved scope)

- Remaining combined subset PARANOID_MODE remains `@not-implemented`; this slice implements only the
  COMPRESS+EC example.
- Ranged GET, CopyObject, multipart transformation, distributed EC placement/healing, power-loss
  durability, and silent S3 SSE composition remain out of scope (already excluded in the feature).
- Performance timing for COMPRESS+EC remains gated/rejected (REQ-PERF-041 admission: COMPRESS_EC
  rejected before timing until the combined subset is semantically validated); no throughput
  published.
- REQ-TRANSFORM-002/003 (policy evolution, inverse failure handling) remain `@not-implemented`.

## Baseline gate

Before production edits, `story-driven` runs `test-compile` and the narrow relevant semantic suite on
the authorized host against the committed baseline `18f3c2c6`. An unrelated red baseline must be
reported as `BASELINE_FAILURE`, not hidden. The remote validation tree must be SHA-256-equivalent to
the reviewed worktree before validation.

## Approved user changes

- Continue implementing the next REQ-TRANSFORM-001 combined subset (COMPRESS+EC); the user confirmed
  the pipeline order is COMPRESS -> CRYPT -> EC (so COMPRESS+EC means COMPRESS then EC, inverse
  EC_REASSEMBLY then DECOMPRESS). No new user-approved scope change beyond the shared feature. The
  EC composition fix from Slice 5 already handles CompressedFileUnit, so no new composition code is
  expected; a typed stop is required if empirical validation shows otherwise.
