# BDD-Java Baseline Receipt — REQ-TRANSFORM-001 Round-Trip (Slice 4: COMPRESS+CRYPT)

- Baseline ID: `BJL-REQ-TRANSFORM-001-S4-001`
- Workflow: bdd-java
- Session: 2026-08-22, ObjectStorage, HEAD `b11fcf2d` on `main` (after committed ERASURE_CODING Slice 3)
- Producer agent: `story-driven` (Story BDD), `datasetRecordingRequested: false`
- Status tags: source of truth is the shared Gherkin; REQ-TRANSFORM-001 stays `@partial` (COMPRESS, CRYPT, ERASURE_CODING subsets validated); the COMPRESS+CRYPT subset remains `@not-implemented` until semantic validation passes in both runners.

## Initial user intent

Implement the S3-visible reversible COMPRESS+CRYPT round trip per the shared Gherkin
`requirements/storage-policy-transform-round-trip.feature`, following Story BDD. This is Slice 4:
the `transform-compress-crypt-v1` / `TRANSFORM_COMPRESS_CRYPT` example — physical COMPRESS forward
(GZIP level 6) THEN CRYPT forward (AES-256-GCM MAGCRYP1 envelope), and the exact committed inverse
order DECRYPT then DECOMPRESS, exact 4 MiB round trip, committed manifest descriptor recording the
ordered forward chain `COMPRESS,CRYPT` and sufficient non-secret inverse metadata. The composition
machinery is already automatic: `DataProcessingPipelineFactory.build()` iterates `spec.steps()`
(Compress -> Encrypt -> EC) in order, `EffectivePolicyResolver` resolves each optional step
independently, and `ReactiveStorageOrchestrator.prepareResponseStreaming` applies DECRYPT then
DECOMPRESS in order. The slice is therefore configuration + validation, not new composition code:
a combined policy fixture enabling both steps, line-selected runners, and two-runner round-trip
validation. Complementary mechanism tests use JUnit. Work happens directly in the project modules,
never in `.tmp` forks.

## User-approved scope expansion (2026-08-23, RQR-S4-DRIFT-001)

The user approved (option 2) expanding the slice scope beyond "configuration + validation only"
to include the descriptor-persistence integration fix AND the cleaner per-step forward-boundary
descriptor-capture refactor recommended by the domain-expert review: `GzipCompressionStep`
computes the complete COMPRESS inverse descriptor at its own forward boundary (adding an
encoded-side SHA-256 digest); `CompressedFileUnit` carries the complete immutable
`FramedCompressionDescriptor`; `EncryptedFileUnit` removes the nullable `compressionEncodeRef`
cross-step coupling; a pipeline-scoped bounded accumulator (`TransformBoundaryEvidence` with
`Optional<FramedCompressionDescriptor>` + `Optional<EncryptionDescriptor>`) carries per-write
boundary evidence; `FileSystemStorePort.completedEncryptedTrace` drops the implicit
reconstruction and reads the already-complete descriptor from the accumulator, restoring a thin
adapter. This refactor is a user-approved change and supersedes the earlier
"configuration + validation only" statement.

## Requirement / acceptance-criterion IDs (this slice)

- `REQ-TRANSFORM-001` (`Business Need`, `@functional-requirement @non-functional-requirement`,
  `@webclient-required @awscli-required @filesystem-inspection-required`, `@partial`)
- Slice scope: the `transform-compress-crypt-v1` / `TRANSFORM_COMPRESS_CRYPT` example — physical
  COMPRESS+CRYPT forward (COMPRESS then CRYPT) and DECRYPT then DECOMPRESS inverse, exact 4 MiB
  round trip, committed manifest descriptor with the ordered forward chain `COMPRESS,CRYPT` and
  non-secret inverse metadata (compression descriptor + encryption descriptor), and filesystem
  inspection proving the representation is an encrypted-compressed artifact (not pass-through).
- Acceptance criteria (from the scenario): signed PutObject succeeds with plaintext ETag
  `6571ec0aad63dcd09f50e76da3cb20cd`; the manifest records policy identity/version, logical length
  4194304, the exact ordered forward chain `COMPRESS,CRYPT`, and sufficient non-secret inverse
  metadata; filesystem inspection proves every enabled step is physical (encrypted compressed
  representation); signed full GetObject returns exactly 4194304 bytes with SHA-256
  `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`; response metadata describes
  client plaintext, not compressed bytes or ciphertext-envelope bytes; no plaintext or key material
  written to diagnostic evidence.

## Quality constraints

- Two-runner validation on an authorized host: WebTestClient (signed SigV4) and AWS CLI against the
  shared feature (single source of truth, line-selected COMPRESS+CRYPT row). No local Maven/Cucumber/AWS
  CLI run on the dev machine.
- The inverse DECRYPT then DECOMPRESS boundary is driven by the committed manifest descriptors, never
  the current policy catalog.
- Natural reactive cardinality: `Mono<T>` for 0..1, `Flux<T>` for 0..N; no `block`/`blockLast`/
  `Future.get`/unbounded materialization.
- Domain purity: `StepSpec` sealed hierarchy, `EffectivePolicyResolver`, and value objects unchanged;
  codecs stay infrastructure.
- No fabricated throughput or capacity claims; this is a round-trip slice, not performance timing.

## Exclusions (approved scope)

- Remaining combined subsets COMPRESS+EC, CRYPT+EC, PARANOID_MODE remain `@not-implemented`; this slice
  implements only the COMPRESS+CRYPT example.
- Ranged GET, CopyObject, multipart transformation, distributed EC placement/healing, power-loss
  durability, and silent S3 SSE composition remain out of scope (already excluded in the feature).
- Performance timing for COMPRESS+CRYPT remains gated/rejected (REQ-PERF-041 admission: COMPRESS_CRYPT
  rejected before timing until the combined subset is semantically validated); no throughput published.
- REQ-TRANSFORM-002/003 (policy evolution, inverse failure handling) remain `@not-implemented`.

## Baseline gate

Before production edits, `story-driven` runs `test-compile` and the narrow relevant semantic suite on
the authorized host against the committed baseline `b11fcf2d`. An unrelated red baseline must be
reported as `BASELINE_FAILURE`, not hidden. The remote validation tree must be SHA-256-equivalent to
the reviewed worktree before validation.

## Approved user changes

- Continue implementing the next REQ-TRANSFORM-001 combined subset (COMPRESS+CRYPT); no new
  user-approved scope change beyond the shared feature. The user confirmed the concatenation
  management is already automatic and must not be rebuilt from scratch.
