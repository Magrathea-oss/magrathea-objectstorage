# ADR 0077: Manifest-authoritative object-index elision

- Status: Accepted; manifest publication lifecycle refined by ADR 0088
- Date: 2026-08-10
- Requirements: `REQ-PIPELINE-001`, `REQ-PERF-023`

## Context

The storage pipeline persisted three metadata representations for every local plain PutObject:

1. at that revision, an immutable, forced and atomically published manifest containing object ID, version ID,
   policy decisions, checksums, and artifact references;
2. the forced and atomically published S3 latest-reference record used by every production
   read, overwrite, delete, restart, capacity reconstruction, and liveness decision; and
3. `metadata/objects/<object-id>/<version-id>.json` written by
   `FileSystemStoredObjectRepository` during `object-index-persistence`.

Repository-wide definition/reference analysis found no production `findBy` consumer for the third
representation. `ReactiveStorageOrchestrator` only called `save`; S3 visibility and restart never
read those files. Each overwrite nevertheless created a unique unforced JSON file, so a bounded
249-key workload accumulated one file per successful PUT without reclamation. This projection was
neither an authority nor a valid durability boundary.

The ADR 0076 matched run further exposed strong phase-order variation: concurrency-4 PUT reached
258.73 MiB/s / 21 ms p99 early in repetition 1 but 146.60 MiB/s / 650 ms late in repetition 2.
That observation does not prove causation, but it makes an unbounded unused per-version namespace
ineligible for the production hot path.

## Decision

1. The immutable manifest remains storage-engine authority for object/version identity and the
   exact artifact plan. The S3 latest-reference record remains the sole local visibility, key
   lookup, restart, liveness, and committed-capacity authority.
2. The `object-index-persistence` stage remains after `manifest-persistence` for policy-required
   optimization indexes. When dedup is enabled, it still publishes content-address entries only
   after the owning manifest has committed.
3. The stage no longer calls `StoredObjectRepository.save`. Plain no-dedup PutObject therefore
   creates no `metadata/objects/.../<version>.json` file. The stage decision explicitly records
   manifest authority and conditional content-address publication.
4. The constructor port is retained temporarily for source compatibility with existing wiring and
   focused fixtures, but is never invoked; legacy focused fixtures may continue passing null. A later API cleanup may remove
   the unused port and bean after callers migrate; this ADR does not delete the type or its
   compatibility read method.
5. `REQ-PIPELINE-001` is corrected: storage stages publish payload, manifest, then optional
   optimization index. The outer S3 repository publishes the authoritative latest reference only
   after the orchestrator returns the committed manifest identity.
6. At this decision revision, payload/checksum SHA-256 reread, file force, atomic publication,
   parent-directory force, generation-batched force, reference commit uncertainty,
   retirement/restart recovery, SigV4, audit, and security were unchanged. ADRs 0086 and 0088 later
   refine payload and manifest publication without changing this manifest-authority decision.

## Validation

- `ReactiveStorageOrchestratorTest`: 14/14 pass; both non-dedup duplicate storage and required
  stage-order cases now prove the injected reconstructible repository remains empty.
- `FileSystemInterruptedWriteFaultInjectionTest`: 3/3 pass, including eight successful plain
  versions, eight readable manifests, exact latest-manifest bytes, and zero files under
  `metadata/objects`.
- Phase 3 WebTestClient Cucumber: 8 applicable scenarios pass (79 discovered / 71 skipped), with
  exact S3 bytes, one latest reference, one manifest for the scenario, and zero duplicate object
  files.
- Phase 3 pipeline-unit Cucumber: 14 applicable pass (79 / 65); static architecture: 15 applicable
  pass (79 / 64), including `REQ-PERF-023` and the corrected stage authority.
- Clean S3/restart regression passes: WebTestClient 234 applicable scenarios (260 / 26 skipped),
  Phase 1 AWS CLI 9 applicable (28 / 19), and Phase 2 AWS CLI 4 applicable (11 / 7), all with zero
  failures.
- Clean revision `1cb00f0` passed the matched gate in 428 seconds with zero request/integrity
  failures, OOMs, or restarts. Magrathea completed 236,816 operations / 231.266 GiB and MinIO
  300,850 / 293.799 GiB. Magrathea converged to exactly 249 references, manifests, and payloads,
  zero duplicate object-index files, zero markers/temp files, in 10 ms.
- All concurrency-4/8/16 Magrathea PUT observations were 250.22–392.99 MiB/s with 21–510 ms p99.
  Versus the initial `f84ffdc` matched baseline, throughput increased 12.9–57.9% and p99 decreased
  22.0–91.5% in all six of those phases. Versus ADR 0076, seven of eight PUT rates increased
  except early concurrency 4 (-3.3%); the late concurrency-4 phase increased 74.9% and fell from
  650 to 21 ms p99. This is coherent directional evidence, not a causal/statistical magnitude.
- Current MinIO/Magrathea ratios are PUT 1.817–2.809 and GET 0.724–1.449. Result SHA-256:
  `f390ff57ff818e89b9002aa753ecebf9755c85eec067050178aa702e0a5896df`; evidence-manifest
  SHA-256: `b17b479a8e51c51d681a94d917b131e2a91edb555aca8ee8b84809d0716b156d`.

`REQ-PERF-023` is `implemented-and-validated` for the declared local plain-object scope.

## Consequences

- Local plain overwrites stop accumulating an unused per-version file and its create/write/close,
  serialization, inode, dentry, and later namespace costs.
- Historical `metadata/objects` files remain harmless reconstructible residue. The change does not
  add foreground cleanup; operators may remove historical files only through a separately
  validated migration/maintenance procedure.
- Storage-engine clients that someday require version lookup must define a real authority and
  retention contract rather than silently reviving this unused projection.
- The matched harness requires `storedObjectIndexFiles=0` at exact convergence, so a regression
  cannot hide behind unchanged reference/manifest/payload counts.
