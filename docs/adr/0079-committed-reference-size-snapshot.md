# ADR 0079: Committed latest-reference size snapshot

- Status: Accepted
- Date: 2026-08-10
- Requirement: `REQ-PERF-025`
- Refines: ADR 0072 reference-derived committed capacity

## Context

Every local PutObject previously parsed the current latest-reference file twice:

1. `withCapacityReservation` called `referenceStore.find` to obtain the replaced logical size;
2. after payload and manifest publication, `commitLatest` reread the same authoritative file under
   its per-key lock before composing and durably replacing the reference.

The first read was only a reservation-size hint. It was not serialized with the later commit and
therefore already had the ordinary concurrent-overwrite race window. Startup already parses every
reference to build exact live-manifest reachability, and every durable commit/delete already
updates that process-local index. A second bounded field can serve reservation sizing without a
second filesystem read, Properties parse, bounded-elastic task, or allocation burst.

## Decision

1. `S3ObjectManifestReferenceStore` owns a process-local `committedSizesByKey` map alongside the
   existing live-manifest reference counts.
2. One startup `scanReferenceIndex` fully parses each durable reference and returns both immutable
   liveness counts and bucket/key committed sizes. Both process maps are cleared and rebuilt from
   that same snapshot before requests are admitted.
3. Under the existing lifecycle and striped per-key locks, successful reference replacement
   updates size and liveness only after strict durable publication; successful delete removes both.
4. If directory force fails after a visible rename, the store rereads the authoritative reference
   and passes the observed value through the same reconciliation method. A visible replacement
   therefore updates both liveness and committed size before commit uncertainty propagates.
5. `withCapacityReservation` reads `committedSize(bucket,key)` synchronously from the snapshot and
   no longer calls `referenceStore.find`. `commitLatest` still rereads the durable reference under
   lock and retains all atomic composition, force, uncertainty, and predecessor-preservation
   behavior.
6. The snapshot is not a new durable authority. Latest-reference files remain authoritative;
   restart reconstructs the map, and external mutation of a live storage root remains unsupported.

## Validation

- `S3ObjectManifestReferenceStoreConcurrencyTest`: 7/7 pass. New coverage proves startup rebuild,
  replacement, delete, concurrent serialized increments, offline-directory snapshot use, and
  visible commit-uncertainty reconciliation.
- `StorageEngineReactiveS3ObjectRepositoryTest`: 10/10 pass after removing the duplicate admission
  read; full repository infrastructure passes 37/37 with the combined ADR 0078/0079 tree.
- Static Phase 3 Cucumber passes 17 applicable scenarios (81 / 64), including explicit source
  checks that reservation uses `committedSize` and not `referenceStore.find`.
- Clean revision `343d3a6` passes 234 applicable WebTestClient, 9 Phase 1 AWS CLI, 4 Phase 2
  AWS CLI, and 3+3 capacity scenarios with zero failures.
- Two consecutive clean matched runs pass with exact 11-ms physical convergence and no failures.
  Their Magrathea totals differ by 10.0% and individual PUT ratios span 1.321–3.490 across the
  pair, so no isolated throughput magnitude is assigned to the removed read. Exact run hashes are
  recorded in ADR 0078 and the performance runbook.

`REQ-PERF-025` is `implemented-and-validated`; durable reference authority remains unchanged.

## Consequences

- Successful PutObject admission removes one filesystem open/read/close, Properties parse, and
  bounded-elastic scheduling boundary.
- Map space is O(latest object keys), matching the already required live-reference index. Obsolete
  generations are not retained in it.
- Concurrent same-key reservations retain the pre-existing hint race; authoritative capacity and
  reference commit behavior are unchanged. Closing admission races more strictly would require a
  separate per-key reservation design, not a return to duplicate filesystem reads.
