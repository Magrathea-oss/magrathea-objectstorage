# ADR 0064: Startup reachability index and bounded whole-object reclamation

- Status: Accepted
- Date: 2026-08-09
- Requirements: `REQ-GC-001`, `REQ-GC-005`, `REQ-PERF-014`
- Extends: ADR 0063

## Context

The direct replication-1/no-EC PutObject path publishes a new immutable manifest and then
reclaims the replaced generation. The reclamation implementation previously did two complete
namespace operations before deleting that generation:

1. it walked every S3 object reference to discover live manifest identifiers; and
2. it resumed every persisted pending-reclamation marker on every overwrite.

The collector then walked every manifest again to protect potentially shared artifacts. That
cross-manifest check is necessary for deduplicated or legacy artifacts whose ownership may be
shared or ambiguous, but it adds no safety for a `WHOLE_OBJECT` artifact. A plain, non-dedup,
non-EC upload gives that artifact a fresh identifier and exactly one owning manifest.

Moving deletion to an untracked fire-and-forget task or removing the pending marker would
weaken the existing restart-safe reclamation contract. Replacing the scans therefore requires
an authoritative reachability lifecycle rather than merely changing schedulers.

## Decision

1. `S3ObjectManifestReferenceStore` reconstructs a counted, in-memory live-manifest index by
   scanning durable S3 references during startup. Invalid reference state continues to fail
   initialization rather than producing a partial index.
2. A successful atomic reference publication updates that index before the serialized commit
   completes. Replacing a manifest decrements the previous identifier and increments the new
   identifier; metadata-only rewrites retaining the same manifest do not change the count.
   Process failure between durable publication and the in-memory update is repaired by the
   startup rebuild.
3. `StorageEngineReactiveS3ObjectRepository` resumes persisted pending-reclamation markers
   once, after startup index construction. It does not rescan all markers for every PUT or
   DELETE.
4. Request-time reclamation asks the index whether the one obsolete manifest is still live.
   It neither walks reference files nor copies the complete live-manifest namespace.
5. `FileSystemArtifactGarbageCollector` skips cross-manifest reachability scanning only when
   every artifact in the obsolete manifest is `WHOLE_OBJECT`. Non-whole-object manifests,
   including dedup and legacy layouts, retain the conservative cross-manifest scan.
6. The durable pending marker, its existing synchronization barrier, atomic reference
   publication, artifact/checksum deletion, and manifest deletion remain unchanged. This
   decision does not move reclamation after the S3 response and does not claim power-loss
   semantics beyond the existing requirements.

## Validation

- `REQ-GC-005` checks the production source lifecycle: one startup index rebuild, one startup
  pending-marker resume, per-commit index maintenance, exact-manifest request lookup, the
  whole-object fast path, and the retained shared-artifact scan.
- `S3ObjectManifestReferenceStoreConcurrencyTest` verifies that replacement updates the live
  index and that exact reachability remains available when the reference directory is made
  unavailable after publication; the physical control scan then observes no files.
- `FileSystemArtifactGarbageCollectorReachabilityTest` proves a whole object can be reclaimed
  despite an unrelated malformed manifest, while a dedup artifact fails closed and remains
  present when cross-manifest reachability cannot be established.
- `StorageEngineReactiveS3ObjectRepositoryTest` simulates a durable pending marker plus loss of
  its owning reference and verifies that constructing the restarted repository removes the
  obsolete manifest, whole-object payload, and marker.
- Existing repository, filesystem-concurrency, `REQ-GC-001..004`, and scrub scenarios remain
  regression gates.
- Clean revision `93055dea370f434608acc1290c30507bc3646ce6` passes `REQ-PERF-014`:
  34,335 measured one-MiB operations / 33.530 GiB, zero request or integrity failures,
  exact no-EC representation, and complete runtime cleanup. Against the immediately preceding
  ADR 0063 observation, all eight matched PUT rates improved by 10.6% to 96.7% and all PUT
  p99 values decreased; GET moved between -21.5% and +6.9%. This one ordered before/after pair
  supports removal of namespace amplification but is not statistical or causal proof.

## Consequences

- Plain overwrite reclamation is independent of the number of object-reference and manifest
  files in the namespace; it performs exact index lookup plus work for the obsolete manifest
  and its uniquely owned artifact.
- Startup performs the full reference rebuild and pending-marker recovery before serving the
  repository. Startup cost and invalid-state failure are explicit rather than hidden in later
  requests.
- The in-memory index is derived state, not a new authority. Durable atomic references remain
  authoritative and reconstruct it after restart.
- Non-whole-object cleanup remains conservative and may still incur namespace-wide manifest
  scans. Background retirement, bounded cleanup admission, and shared-artifact indexing are
  future decisions.
- The foreground marker synchronization and artifact deletion can still dominate PUT latency;
  this slice removes namespace amplification without claiming to remove all synchronous
  reclamation work.
- The observed PUT movement is material enough to retain as regression evidence, but it is not
  a MinIO comparison, saturation result, or production-sizing basis.
