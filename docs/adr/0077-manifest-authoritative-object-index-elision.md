# ADR 0077: Manifest-authoritative object-index elision

- Status: Accepted
- Date: 2026-08-10
- Requirements: `REQ-PIPELINE-001`, `REQ-PERF-023`

## Context

The storage pipeline persisted three metadata representations for every local plain PutObject:

1. an immutable, forced and atomically published manifest containing object ID, version ID,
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
   focused fixtures, but is validated non-null and never invoked. A later API cleanup may remove
   the unused port and bean after callers migrate; this ADR does not delete the type or its
   compatibility read method.
5. `REQ-PIPELINE-001` is corrected: storage stages publish payload, manifest, then optional
   optimization index. The outer S3 repository publishes the authoritative latest reference only
   after the orchestrator returns the committed manifest identity.
6. Payload/checksum SHA-256 reread, file force, atomic publication, parent-directory force,
   generation-batched force, reference commit uncertainty, retirement/restart recovery, SigV4,
   audit, and security are unchanged. No durability barrier is traded for performance.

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
- Clean restart/AWS CLI and matched performance reruns are pending. `REQ-PERF-023` remains
  `partial`; no performance movement is attributed yet.

## Consequences

- Local plain overwrites stop accumulating an unused per-version file and its create/write/close,
  serialization, inode, dentry, and later namespace costs.
- Historical `metadata/objects` files remain harmless reconstructible residue. The change does not
  add foreground cleanup; operators may remove historical files only through a separately
  validated migration/maintenance procedure.
- Storage-engine clients that someday require version lookup must define a real authority and
  retention contract rather than silently reviving this unused projection.
- The matched harness now requires `storedObjectIndexFiles=0` at exact convergence, so a regression
  cannot hide behind unchanged reference/manifest/payload counts.
