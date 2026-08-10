# ADR 0076: Generation-batched directory force

- Status: Historical; superseded for current payload publication by ADR 0086
- Date: 2026-08-10
- Current requirement status: `REQ-FS-008` is `not-implemented`
- Requirement: `REQ-FS-008`
- Refines: ADR 0070 strict parent-directory durability and ADR 0075 ordered retirement

## Context

ADR 0074 measured Magrathea PUT p99 of 186–672 ms at concurrency 4–16 under the matched
4-CPU cgroup. ADR 0075 removed redundant pending-marker forces, but its clean matched rerun moved
inconsistently: some phases improved while others regressed, and PUT distance remained
1.817–3.978 in that one run. The removed transaction is still architecturally redundant, but the
single-run movement does not establish it as the dominant cause.

A 185-second profiling-only matched Magrathea run at revision `d4909df` found 1,228 JFR
`FileForce` events crossing the profile threshold. Slow manifest-directory forces accumulated
10.700 seconds, slow payload-directory forces 10.678 seconds, and native samples spent 16.34% in
`force0`; 354 slow force observations ran on the four retirement workers. The cgroup reported
40.4 seconds throttled across the recording. Multiple concurrent callers were independently
forcing the same directory after their own already-completed atomic rename or deletion.

Removing a parent-directory force would violate ADR 0070 and `REQ-FS-007`. A database-style
generation barrier can instead let concurrent namespace mutations share one force only when the
force begins after every included mutation.

## Decision

1. Storage-engine filesystem publication and repository-local metadata publication each own a
   module-local `DirectoryForceBatcher`. Module locality preserves the dependency boundary that
   prevents the repository adapter from depending on storage-engine filesystem infrastructure.
2. After its atomic rename or destructive namespace change, a caller registers against the
   normalized parent directory. If no force is active, all callers registered before one leader
   claims the generation share that generation.
3. Once a leader claims generation `N`, any later registration is assigned to `N+1`. The leader
   performs the ordinary strict `FileChannel.force(true)` exactly once and then completes every
   registered caller in `N`. No caller in `N+1` can observe `N` as its durability outcome.
4. A force failure is stored on the generation and delivered to every member. Existing payload,
   manifest, JSON, capacity, multipart, and latest-reference wrappers continue converting a
   post-rename failure into commit uncertainty. A failed generation never returns success even if
   a later generation happens to persist its namespace mutation.
5. Waiting is deliberately uninterruptible until the visible namespace mutation has a durability
   outcome; the interrupt flag is restored before return. The batcher uses the calling thread as
   leader and creates no executor or background task.
6. At most 1,024 callers may wait per directory. Saturation after a visible rename fails as commit
   uncertainty. Idle directory gates are removed from the concurrent registry, bounding retained
   directory identities.
7. Coalescing applies to payload/checksum commit, manifest/metadata publication, latest-reference
   publication, durable deletion, and retirement directory force. It does not remove file force,
   SHA-256 reread, atomic rename, liveness/read fences, security, or restart reconciliation.
8. Directory-force capability preflight remains direct and strict. Providers without atomic move
   or directory force still fail rather than downgrade.

## Validation

- Both module-local `DirectoryForceBatcherTest` suites pass 2/2. A blocked generation admits 15
  (storage module) or 8 (repository module) concurrent followers and proves they share exactly one
  later force; injected failure is fanned out to every member of that generation.
- Storage-engine infrastructure passes 89/89 tests; repository storage-engine infrastructure
  passes 36/36 tests, including strict commit uncertainty, same-key concurrency, retirement,
  restart metadata, and durability mechanisms.
- Static Phase 3 Cucumber passes 14 applicable scenarios (78 discovered / 64 skipped), including
  `REQ-FS-008`; EP-4 space-management Cucumber passes 11 applicable scenarios (13 discovered / 2
  skipped).
- Clean revision `6669cb6` passed the matched gate in 435 seconds with zero failures,
  corruptions, OOMs, or restarts and exact 249-reference/manifest/payload convergence in 105 ms.
  Magrathea completed 237,999 operations and MinIO 268,705. PUT ratios were 1.547–3.480 and GET
  0.781–1.189. Both concurrency-8 Magrathea PUT phases improved (321.32/323.82 MiB/s with
  320/364 ms p99 versus 228.29/299.57 with 665/618 ms under ADR 0075), but concurrency-4/16 and
  aggregate movement remained mixed. Result SHA-256:
  `3d8f1b12f87528f7346240c32594f4cd189eab17acab5921d5237069b9ffcb6c`; evidence-manifest
  SHA-256: `c272b66e59db2532c7d465e799001057b1153544282032e87febe0f6081aadd4`.
- Clean revision `1cb00f0` subsequently passes 234 applicable WebTestClient, 9 Phase 1 AWS CLI,
  and 4 Phase 2 AWS CLI scenarios. The next matched run also remains exact and failure-free.
  `REQ-FS-008` is `implemented-and-validated` for the Java-level generation-coordination scope;
  controlled power-loss evidence remains separately pending under `REQ-FS-007`.

## Consequences

- Concurrent same-directory mutations can turn `N` force syscalls into one force for the current
  registered generation plus one for arrivals during it. A single caller still performs one
  ordinary force and receives no durability weakening.
- The mechanism reduced both concurrency-8 p99 observations in one clean pair, but other phases
  remained variable. File forces and the three ordered payload/manifest/reference publication
  boundaries remain; it cannot promise MinIO parity.
- Generation state is process-local synchronization only. Durable files, atomic renames, directory
  forces, latest references, manifests, and restart scans remain the authorities.
- Controlled power-loss evidence for `REQ-FS-007` is still required; concurrency mechanism tests
  do not substitute for a storage-cache/power-cut rehearsal.
