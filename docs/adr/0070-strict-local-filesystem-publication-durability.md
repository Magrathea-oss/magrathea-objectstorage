# ADR 0070: Strict local filesystem publication durability

- Status: Accepted
- Date: 2026-08-09
- Requirement: `REQ-FS-007`
- Extends: ADR 0064 and ADR 0069

## Context

The local storage path forced temporary payload, checksum, manifest, and capacity-ledger
files before atomic rename, but it did not force the destination directory. The latest-object
reference and durable JSON stores renamed temporary files without first forcing them and
fell back to a weaker non-atomic move when `ATOMIC_MOVE` was unavailable. Multipart part
bodies were renamed without a file or directory force.

A successful file `fsync` does not make a later directory-entry rename power-loss durable.
Returning S3 success at that boundary could therefore acknowledge bytes, a manifest, or the
latest authoritative reference whose final name was not persisted. Atomic rename prevents a
torn reader view but is not, by itself, a complete crash-durability protocol.

`REQ-PIPELINE-016` separately requires re-reading the forced temporary payload and comparing
its SHA-256 with the incoming-stream digest before publication. Directory durability does not
replace that integrity barrier.

## Decision

1. The supported production contract is a Linux filesystem provider that implements
   same-directory `ATOMIC_MOVE` and permits a directory `FileChannel` to be forced. There is
   no acknowledged non-atomic or best-effort directory-force fallback.
2. Newly created directory entries are created from the nearest existing ancestor and both
   the new directory and its parent are forced. Directory-force capability preflight is
   retained in a bounded 256-entry cache; every completed publication still forces its parent.
3. Payload/checksum publication keeps the existing ordering: force payload temp, verify its
   persisted bytes, force checksum temp, atomically rename checksum, atomically rename payload
   as the commit point, then force the shared parent directory before returning.
4. Manifest, latest-object-reference, durable JSON metadata, capacity-ledger, and multipart
   part publication force the completed temporary file, perform a same-directory atomic
   replacement, and force the destination parent before returning.
5. Reclamation markers are forced and directory-forced before an object reference is replaced
   or removed. Physical artifact, sidecar, content-address, manifest, and marker deletions
   force each changed directory before reclamation completes. This remains synchronous and
   does not create a background-retirement/fencing contract.
6. Failure before atomic replacement is an ordinary failed commit. Failure while forcing the
   directory after replacement is explicitly *commit-uncertain*: the visible reference is
   re-read under the same per-key/lifecycle lock, the derived live-manifest index is reconciled,
   and both payload generations are preserved. If the replacement/delete is visible, logical
   capacity is reconciled before the request returns a retryable S3 `InternalError`. No internal
   filesystem path is included in that error message.
7. The reference durability boundary is injectable only inside its infrastructure package so
   tests can deterministically fail after atomic move and prove liveness reconciliation. The
   production implementation remains the strict filesystem primitive.
8. File-backed security audit remains governed by ADR 0062. This decision does not add per-event
   audit fsync. Local key-ring publication, cluster/Ratis storage, scrub quarantine, recovery
   moves, and legacy in-memory-profile stores are separate durability scopes.

## Validation

- `REQ-FS-007` statically checks ordering across the payload/checksum protocol, manifest,
  latest reference, durable JSON metadata, capacity ledger, and multipart part store, and
  rejects fallback source patterns.
- `FileSystemDurabilityTest` passes 3/3 against the real Linux filesystem provider, including
  nested durable directory creation, force/atomic-replace/delete, cross-directory rejection,
  and checksum+payload commit.
- `DurableFileCommitTest` passes 2/2 for durable JSON replacement/deletion and cross-directory
  rejection. `S3ObjectManifestReferenceStoreConcurrencyTest` passes 6/6, including injected
  post-move directory-force failure that leaves the exact replacement visible, reconciles the
  live-manifest index, and marks the outcome uncertain.
- The sequential affected-module gate passes: storage-engine filesystem 83/83 and repository
  adapter 26/26, including atomic-write, interruption, recovery, metadata restart, repository,
  reachability, and concurrency tests.
- The shared semantic gate passes: static Phase 3 11 applicable scenarios, Phase 3 WebTestClient
  8 applicable, single-node WebTestClient 234 applicable, Phase 2 filesystem WebTestClient/AWS
  CLI 7/4 applicable, EP-4 space management 11/11, and runtime backpressure 1/1.
- Module layering and whitespace guards pass.
- No controlled power-loss/dm-flakey or equivalent storage-cache crash rehearsal has yet run.
  `REQ-FS-007` is therefore `implemented-not-e2e-validated`, not
  `implemented-and-validated`.

## Consequences

- Local acknowledged publication now includes final directory-entry durability rather than
  only complete-file and atomic-reader semantics.
- A provider lacking the required primitives fails the affected operation. Portability to a
  weaker provider is not silently exchanged for a false durability claim.
- PUT, metadata mutation, multipart part, capacity, and foreground reclamation can incur
  additional filesystem synchronization. This cost protects the declared crash boundary and
  must not be removed as a hot-path optimization. ADR 0069 performance evidence predates this
  change; current PUT performance must be recharacterized before cross-revision interpretation.
- A post-move force failure is not rolled back destructively. Clients receive an error and may
  retry; visible authoritative state, liveness, and capacity are reconciled so a retry cannot
  race cleanup of its referenced payload.
- Actual media/controller guarantees still depend on filesystem, mount, kernel, virtual block
  device, and hardware cache behavior. A controlled power-loss rehearsal remains required for
  end-to-end validation and production-readiness closure.
