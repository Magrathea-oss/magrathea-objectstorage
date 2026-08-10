# ADR 0075: Manifest-backed unmarked artifact retirement

- Status: Accepted
- Date: 2026-08-09
- Requirements: `REQ-GC-006`, `REQ-GC-007`, `REQ-FS-007`
- Supersedes: the new-marker portion of ADR 0073; retains its legacy-marker recovery
- Refines: ADR 0070 reclamation ordering after reference-authoritative background retirement

## Context

ADR 0073 moved physical retirement after S3 acknowledgement and made the durable latest-reference
namespace authoritative. Queue loss and process restart are already recovered by scanning durable
manifests for identities absent from the reconstructed live-reference index. Despite that recovery
model, each background retirement still created and forced a pending marker, forced the marker
directory, deleted and forced payload/checksum and manifest directories, then deleted the marker
and forced its directory again.

The marker therefore duplicated the obsolete manifest's retry information. Under the matched
4-CPU workload, every overwrite caused one marker file force and two extra marker-directory forces
on the same filesystem while foreground PUTs were forcing payload, manifest, and latest-reference
publication. The clean ADR 0074 baseline measured Magrathea PUT p99 of 186–672 ms at concurrency
4–16 and MinIO/Magrathea throughput ratios of 1.553–2.999. Removing durability barriers from an
acknowledged object is prohibited; removing a redundant post-acknowledgement transaction is not.

## Decision

1. A routine retirement of a manifest already absent from the authoritative latest-reference
   index does not create a new `.pending` marker.
2. The obsolete manifest remains the durable retry record. Retirement keeps this strict order:
   delete payload and checksum, force their parent directory, then delete the obsolete manifest
   and force the manifest directory.
3. The crash cases are closed without a new marker:
   - before payload-directory force, the manifest remains and restart retries any visible or
     rolled-back deletion;
   - after payload-directory force but before manifest-directory force, the manifest remains and
     restart idempotently retries missing payload/sidecar deletion before removing the manifest;
   - after manifest-directory force, payload/sidecar deletion was already forced, so retirement is
     complete.
4. Latest-reference liveness checks, manifest retirement fencing, prepared/active read leases,
   finite queueing, saturation retry, publication-idle orphan scans, and graceful shutdown remain
   unchanged.
5. `prepare`, `resume`, and marker deletion remain for upgrade compatibility. Startup still resumes
   markers created by older releases before reconciling unmarked orphans. No migration deletes a
   marker without running its idempotent retirement.
6. Foreground payload/checksum SHA-256 reread, payload and metadata file force, strict same-directory
   atomic replacement, parent-directory force, latest-reference authority, capacity semantics,
   SigV4 verification, and security audit behavior are unchanged.

## Validation

- `FileSystemArtifactGarbageCollectorReachabilityTest`: 5/5 pass, including a filesystem watcher
  proving routine retirement creates neither a temporary nor final pending marker, restart after
  payload deletion, and legacy-marker resume.
- `FileSystemArtifactRetirementServiceTest`: 2/2 pass for bounded saturation recovery and graceful
  drain.
- `PhaseEp4SpaceManagementSpecsCucumberTest`: 11 applicable scenarios pass (13 discovered, 2
  skipped), including the new `REQ-GC-007` architecture and restart-order contract.
- Clean revision `800e017` passed the matched ADR 0074 gate in 430 seconds with zero
  failures/corruptions/OOMs/restarts and exact 249-object convergence in 76 ms. Magrathea completed
  241,983 operations and MinIO 330,537; PUT ratios were 1.817–3.978 and GET 0.907–1.769. Movement
  versus `f84ffdc` was inconsistent, so no causal magnitude is attributed. Result SHA-256:
  `269aceed8e262701d11a12407ade58f584762707899b23564799a5070e41e5ff`.
- Clean revision `1cb00f0` subsequently passes 234 applicable WebTestClient, 9 Phase 1 AWS CLI,
  and 4 Phase 2 AWS CLI scenarios plus exact matched physical convergence with zero pending markers.
  `REQ-GC-007` is `implemented-and-validated` for the declared local background-retirement scope.

## Consequences

- One marker file force and two marker-directory forces disappear per routine obsolete generation;
  the two ordered payload/manifest directory forces needed for exact crash-recoverable cleanup
  remain.
- The change removes background fsync work, but the clean matched rerun did not show consistent
  throughput or p99 improvement. ADR 0076 addresses the separately profiled concurrent force storm.
- Operators may continue to observe `.pending` files after upgrade when an older process created
  them. New steady-state retirements should converge with zero such files.
- A future batched deleter may amortize directory forces only if it preserves the same crash-order
  proof and bounded convergence; this ADR does not authorize force elision.
