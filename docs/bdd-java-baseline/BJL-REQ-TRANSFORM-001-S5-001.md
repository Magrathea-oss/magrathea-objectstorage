# BDD-Java Baseline Receipt — REQ-TRANSFORM-001 Round-Trip (Slice 5: CRYPT+EC)

- Baseline ID: `BJL-REQ-TRANSFORM-001-S5-001`
- Workflow: bdd-java
- Session: 2026-08-24, ObjectStorage, HEAD `19192263` on `main` (after committed COMPRESS+CRYPT Slice 4)
- Producer agent: `story-driven` (Story BDD), `datasetRecordingRequested: false`
- Status tags: source of truth is the shared Gherkin; REQ-TRANSFORM-001 stays `@partial` (NONE, COMPRESS, CRYPT, ERASURE_CODING, COMPRESS+CRYPT subsets validated); the CRYPT+EC subset remains `@not-implemented` until semantic validation passes in both runners.

## Initial user intent

Implement the S3-visible reversible CRYPT+EC round trip per the shared Gherkin
`requirements/storage-policy-transform-round-trip.feature`, following Story BDD. This is Slice 5:
the `transform-crypt-ec-v1` / `TRANSFORM_CRYPT_EC` example — physical CRYPT forward (AES-256-GCM
MAGCRYP1 envelope) THEN ERASURE_CODING forward (GF(256) Reed-Solomon, explicit 4+2 1-MiB shard set),
and the exact committed inverse order EC_REASSEMBLY then DECRYPT, exact 4 MiB round trip, committed
manifest descriptor recording the ordered forward chain `CRYPT,EC` and sufficient non-secret inverse
metadata.

EMPIRICAL FINDING (2026-08-24, probe on the exact remote tree): the write-path composition is NOT
automatic for CRYPT+EC. `FixedStripeErasureCodingStep.apply` handles only `StorageUnit.FileUnit` and
passes `EncryptedFileUnit` (and `CompressedFileUnit`) through unchanged — a probe PutObject with
TRANSFORM_CRYPT_EC produced artifactCount=1 whole-object encrypted artifact (4196864-byte MAGCRYP1
ciphertext, encryption.encodedLength=4196864, encryption.frameCount=64) and 0 EC shards on disk, with
EC status ENABLED in the policy decision. So CRYPT applies but EC does not; the representation is an
authenticated ciphertext whole-object, not "EC shards of authenticated ciphertext". The read path is
already correct (EC_REASSEMBLY before DECRYPT). The required production change is an infrastructure
composition fix owned by story-driven: `FixedStripeErasureCodingStep` must consume any whole-object
unit's data stream (FileUnit/CompressedFileUnit/EncryptedFileUnit) so EC shards the ciphertext. This is
implementation of the already-scoped CRYPT+EC requirement (in the shared feature), not a new
requirement; the earlier "composition already automatic" claim was an incorrect assumption and is
superseded. This is a composition-fix slice (story-driven infrastructure code), validated by the
CRYPT+EC two-runner round trip.

Pipeline order context: COMPRESS -> CRYPT -> EC, so CRYPT+EC means CRYPT then EC, inverse
EC_REASSEMBLY then DECRYPT. The read path already inverts correctly: `prepareEcChunkReading` applies
EC_REASSEMBLY (reconstructStripe, exactly-k survivor cap, bounded per-shard read) before any
DECRYPT/DECOMPRESS, then `prepareResponseStreaming` applies DECRYPT (authenticated AES-GCM decrypt).
Complementary mechanism tests use JUnit. Work happens directly in the project modules, never in `.tmp`
forks.

## Requirement / acceptance-criterion IDs (this slice)

- `REQ-TRANSFORM-001` (`Business Need`, `@functional-requirement @non-functional-requirement`,
  `@webclient-required @awscli-required @filesystem-inspection-required`, `@partial`)
- Slice scope: the `transform-crypt-ec-v1` / `TRANSFORM_CRYPT_EC` example — physical CRYPT+EC forward
  (CRYPT then EC) and EC_REASSEMBLY then DECRYPT inverse, exact 4 MiB round trip, committed manifest
  descriptor with the ordered forward chain `CRYPT,EC` and non-secret inverse metadata (encryption
  descriptor + EC shard layout), and filesystem inspection proving the representation is an
  encrypted erasure-coded artifact (not pass-through).
- Acceptance criteria (from the scenario): signed PutObject succeeds with plaintext ETag; the
  manifest records policy identity/version, logical length 4194304, the exact ordered forward chain
  `CRYPT,EC`, and sufficient non-secret inverse metadata (encryption descriptor + EC shard layout);
  filesystem inspection proves every enabled step is physical (encrypted erasure-coded
  representation, shards on disk); signed full GetObject returns exactly 4194304 bytes with the
  exact plaintext SHA-256; response metadata describes client plaintext, not ciphertext or shard
  bytes; no plaintext or key material written to diagnostic evidence.

## Quality constraints

- Two-runner validation on an authorized host: WebTestClient (signed SigV4) and AWS CLI against the
  shared feature (single source of truth, line-selected CRYPT+EC row). No local Maven/Cucumber/AWS
  CLI run on the dev machine.
- The inverse EC_REASSEMBLY then DECRYPT boundary is driven by the committed manifest descriptors,
  never the current policy catalog.
- Natural reactive cardinality: `Mono<T>` for 0..1, `Flux<T>` for 0..N; no `block`/`blockLast`/
  `Future.get`/unbounded materialization.
- Domain purity: `StepSpec` sealed hierarchy, `EffectivePolicyResolver`, and value objects unchanged;
  codecs stay infrastructure.
- No fabricated throughput or capacity claims; this is a round-trip slice, not performance timing.

## Exclusions (approved scope)

- Remaining combined subsets COMPRESS+EC and PARANOID_MODE remain `@not-implemented`; this slice
  implements only the CRYPT+EC example.
- Ranged GET, CopyObject, multipart transformation, distributed EC placement/healing, power-loss
  durability, and silent S3 SSE composition remain out of scope (already excluded in the feature).
- Performance timing for CRYPT+EC remains gated/rejected (REQ-PERF-041 admission: CRYPT_EC rejected
  before timing until the combined subset is semantically validated); no throughput published.
- REQ-TRANSFORM-002/003 (policy evolution, inverse failure handling) remain `@not-implemented`.

## Baseline gate

Before production edits, `story-driven` runs `test-compile` and the narrow relevant semantic suite on
the authorized host against the committed baseline `19192263`. An unrelated red baseline must be
reported as `BASELINE_FAILURE`, not hidden. The remote validation tree must be SHA-256-equivalent to
the reviewed worktree before validation.

## Approved user changes

- Continue implementing the next REQ-TRANSFORM-001 combined subset (CRYPT+EC); the user confirmed
  the natural next slice is CRYPT+EC and the pipeline order is COMPRESS -> CRYPT -> EC (so CRYPT+EC
  means CRYPT then EC, inverse EC_REASSEMBLY then DECRYPT). No new user-approved scope change beyond
  the shared feature. The user confirmed the concatenation management is already automatic and must
  not be rebuilt from scratch.
