# ADR 0073: Fenced background local artifact retirement

- Status: Accepted
- Date: 2026-08-09
- Requirement: `REQ-GC-006`
- Extends: ADRs 0064, 0070, and 0072

## Context

A successful overwrite or delete previously wrote a forced pending-GC marker and synchronously
reclaimed the obsolete payload, checksum, manifest, and marker before returning the S3 response.
`FileSystemArtifactGarbageCollector` is intentionally serialized, so concurrent one-MiB PUTs
queued behind global physical deletion and several parent-directory forces even though the new
latest reference was already durable.

Moving deletion after acknowledgement without a contract would be unsafe. A process can stop
before enqueuing work, an in-flight GET can hold a prepared plan for the old generation, a finite
queue can reject work, and a broad orphan scan can mistake a newly written manifest for an orphan
in the interval before its latest reference is published.

## Decision

1. The durable latest-reference namespace remains visibility authority. Successful overwrite or
   delete no longer writes a reclamation marker or deletes obsolete bytes on the acknowledgement
   path. It performs an O(1) offer of the obsolete manifest ID after reference and process-local
   capacity commit.
2. Four lifecycle-owned `storage-artifact-retirer-*` workers share one `ArrayBlockingQueue`
   whose packaged default is 256. Whole-object generations use striped manifest locks and a
   shared lifecycle read lock, so different immutable generations retire concurrently; shared-
   capable layouts take the lifecycle write lock and retain conservative serialized reachability.
   Every worker retains strict deletion ordering: it rechecks liveness, deletes and
   directory-forces artifact/checksum files, then deletes and directory-forces the manifest last.
   ADR 0075 removes new pending-marker publication because the obsolete manifest is already the
   durable retry record; startup still resumes markers written by older releases.
3. `ManifestAccessFence` grants process-local read leases. Retirement becomes exclusive only when
   a generation has no prepared or active reader. A reader that encounters a retiring generation
   discards its stale cache entry and resolves the current latest reference again. Prepared body
   streams release their lease on completion, error, or cancellation.
4. Runtime fallback orphan scans run only while the global manifest-publication count is zero.
   This closes the manifest-write/latest-reference gap: a broad scan can never delete a manifest
   belonging to an active PutObject. Known obsolete IDs may be retired directly because their
   reference replacement/delete already completed.
5. Queue rejection creates no unbounded fallback collection. It increments a bounded status
   counter and requests a 250-ms retry. One named retry trigger submits a batch of at most 64
   unreferenced manifests to the same finite worker pool. Active readers or failures leave the durable
   manifest discoverable and reschedule bounded reconciliation.
6. Startup first rebuilds exact latest-reference liveness, resumes legacy pending markers, and
   reconciles every unmarked orphan manifest before constructing the runtime retirement worker.
   A stop after reference publication but before queue offer is therefore recoverable.
7. A visible commit-uncertain replacement still schedules neither generation; both are preserved
   for reconciliation. Ordinary pre-publication failure offers the unreferenced new manifest for
   retirement.
8. Spring owns shutdown through `DisposableBean`/`AutoCloseable`. Accepted queue entries drain for
   up to 30 seconds; remaining durable manifests are recovered at next startup.
9. The local no-EC performance harness records queue capacity and waits outside measured phases
   for exact reference/manifest/payload convergence with zero pending marker before inspecting and
   deleting evidence storage.

## Validation

- Repository-infrastructure tests pass 31/31. Focused coverage includes finite-queue saturation,
  publication-idle scan fencing, prepared-read overlap, unmarked restart recovery, legacy marker
  recovery, overwrite/delete convergence, and graceful accepted-task drain.
- The storage-engine infrastructure dependency gate passes 87/87. Phase 3 WebTestClient passes
  8/8 applicable scenarios; Phase 3 static architecture passes 13 applicable scenarios; shared
  single-node WebTestClient passes 234 applicable scenarios.
- EP-4 space-management passes 11/11. Filesystem WebTestClient/AWS CLI pass 7/4 applicable;
  EP-4 capacity WebTestClient/AWS CLI pass 3/3 each; EP-2 metadata durability passes 3/3.
- The initial one-retirer candidate was rejected: after the 180-second post-phase deadline it
  still had 5,189 manifests/payloads for 249 references and one pending marker. Four workers plus
  striped whole-object retirement then passed cleanly.
- Clean revision `ad44f5d22392bcea7904cacb544dfa9ee61bb673` passes the exact signed
  real-process no-EC gate: 260,478 measured one-MiB operations / 254.373 GiB, zero unexpected
  responses, timeouts, admission rejections, or corruptions; 237,488 checksum-verified GET bodies
  including warm-up; 248 sampled PUT slots; and exact 249-reference/manifest/payload convergence
  with zero pending markers 22,166 ms after measured phases. Heap reached 99,910,656 bytes and
  returned to 30,487,552 bytes; sampled RSS reached 701,161,472 bytes without a cgroup limit.
  Result SHA-256 is
  `a078da46259f2a71d996e40d234c3d969a1274432aa91331c1e7a6955be97405`.
- Versus ADR 0072, all eight PUT observations moved +9.7% to +313.5%, GET moved -25.9% to
  +66.8%, and aggregate operations +8.1%. This single ordered run is consistent with removing
  acknowledgement-time serialization but does not establish a causal magnitude or distribution.

## Consequences

- S3 acknowledgement no longer waits for globally serialized physical deletion or marker
  publication. Visibility, payload/manifest/reference durability, capacity correctness, and
  strict physical deletion are preserved.
- Physical space can temporarily exceed logical space. Queue depth, rejection, failure, and
  post-phase convergence are operational facts; capacity sizing must include bounded retirement
  lag and cannot treat acknowledged deletion as immediate byte release.
- A prepared stream that is never subscribed conservatively holds its generation until request
  teardown or process restart. This favors read correctness over eager deletion and remains
  bounded by request admission in the HTTP path.
- Startup may take longer because it reconciles all unreferenced manifests. This replaces a lost
  in-memory task with deterministic durable-state recovery.
- This decision is local-filesystem-only. Cluster tombstone/replica retirement retains its own
  consensus fencing contract.
- The clean run now records consistent PUT-direction movement and finite retirement lag, but one
  run does not establish causal magnitude. It is not MinIO parity evidence; a competitive ratio
  requires the pinned, matched same-host KA-6 harness.
