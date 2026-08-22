# BDD-Java Baseline Receipt — REQ-TRANSFORM-001 Round-Trip (Slice 3: ERASURE_CODING / EC_REASSEMBLY)

- Baseline ID: `BJL-REQ-TRANSFORM-001-S3-001`
- Workflow: bdd-java
- Session: 2026-08-20, ObjectStorage, HEAD `23743b49` on `main` (after committed CRYPT Slice 2 + measurement infra)
- Producer agent: `story-driven` (Story BDD), `datasetRecordingRequested: false`
- Status tags: source of truth is the shared Gherkin; REQ-TRANSFORM-001 stays `@partial` (COMPRESS + CRYPT subsets validated); the ERASURE_CODING subset remains `@not-implemented` until semantic validation passes in both runners.

## Initial user intent

Implement the S3-visible reversible single-node ERASURE_CODING round trip per the shared Gherkin
`requirements/storage-policy-transform-round-trip.feature`, following Story BDD. This is Slice 3:
the `transform-ec-4-2-v1` / `EC_4_2` example — physical ERASURE_CODING forward (explicit 4 data +
2 parity 1-MiB shard set) and EC_REASSEMBLY inverse (reconstruction on full read), exact 4 MiB
round trip, committed manifest descriptor recording the explicit EC geometry (data/parity count,
stripe/shard layout, shard checksums). The EC codec and reconstruction math already exist in
infrastructure (`FixedStripeErasureCodingStep` forward via `GaloisField256Codec`, `BoundedEcReconstructionAdapter`
inverse, domain `EcShardLayout` per REQ-PIPELINE-017); the slice wires the single-node transform
chain so a committed EC artifact is reconstructed on read (currently the read path filters
`EC_PARITY_SHARD` and applies only DECRYPT/DECOMPRESS, so EC_REASSEMBLY is not executed) and the
manifest records schema-3 EC layout. Complementary mechanism tests use JUnit. Work happens
directly in the project modules, never in `.tmp` forks.

## Requirement / acceptance-criterion IDs (this slice)

- `REQ-TRANSFORM-001` (`Business Need`, `@functional-requirement @non-functional-requirement`,
  `@webclient-required @awscli-required @filesystem-inspection-required`, `@partial`)
- Slice scope: the `transform-ec-4-2-v1` / `EC_4_2` example — physical ERASURE_CODING forward and
  EC_REASSEMBLY inverse, exact 4 MiB round trip, committed manifest descriptor with explicit EC
  geometry (4+2 data/parity shard set), and filesystem inspection proving the representation is an
  explicit 4+2 shard set rather than a pass-through single artifact.
- Acceptance criteria (from the scenario): signed PutObject succeeds with plaintext ETag
  `6571ec0aad63dcd09f50e76da3cb20cd`; the manifest records policy identity/version, logical length
  4194304, forward chain `ERASURE_CODING`, inverse chain `EC_REASSEMBLY`, and non-secret EC geometry
  (data blocks, parity blocks, stripe/shard layout, shard checksums); filesystem inspection finds the
  explicit 4+2 shard set and proves EC is physical (not pass-through); signed full GetObject returns
  exactly 4194304 bytes with SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`;
  response metadata describes client plaintext, not EC padding/parity bytes; no plaintext or key
  material is written to diagnostic evidence.

## Quality constraints

- Two-runner validation on an authorized host: WebTestClient (signed SigV4) and AWS CLI against the
  shared feature (single source of truth, line-selected EC row). No local Maven/Cucumber/AWS CLI run
  on the dev machine.
- The inverse EC_REASSEMBLY boundary is driven by the committed manifest descriptor, never the
  current policy catalog or filename/artifact order.
- Natural reactive cardinality: `Mono<T>` for 0..1, `Flux<T>` for 0..N; no `block`/`blockLast`/
  `Future.get`/unbounded materialization in the production read path.
- Domain purity: EC shard math (`GaloisField256Codec`) stays infrastructure; the pure-domain
  `EcShardLayout` invariants (stripe/shard/k/m/parity/logical-length) are unchanged by this slice.
- No fabricated throughput or capacity claims; EC geometry in the manifest is non-secret and
  observable.

## Exclusions (approved scope)

- Combined subsets (COMPRESS+CRYPT, COMPRESS+EC, CRYPT+EC, PARANOID_MODE) remain `@not-implemented`;
  this slice implements only the standalone ERASURE_CODING (EC_4_2) example.
- Ranged GET, CopyObject, multipart transformation, distributed EC placement/healing, power-loss
  durability, and silent S3 SSE composition remain out of scope (already excluded in the feature).
- Performance timing for EC remains gated/rejected (REQ-PERF-041 admission: EC_4_2 rejected before
  timing); no EC throughput is published by this slice.
- REQ-TRANSFORM-002/003 (policy evolution, inverse failure handling) remain `@not-implemented` and are
  not part of this slice.

## Baseline gate

Before production edits, `story-driven` runs `test-compile` and the narrow relevant semantic suite on
the authorized host against the committed baseline `23743b49`. An unrelated red baseline must be
reported as `BASELINE_FAILURE`, not hidden by tag filters or `-DskipTests`. The remote validation tree
must be SHA-256-equivalent to the reviewed worktree before validation.

## Approved user changes

- Continue implementing the next REQ-TRANSFORM-001 mode (ERASURE_CODING) after the CRYPT slice;
  no new user-approved scope change beyond the shared feature.
