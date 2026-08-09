# ADR 0071: Process-local capacity reservations

- Status: Accepted
- Date: 2026-08-09
- Requirement: `REQ-PERF-020`
- Extends: ADR 0070
- Superseded for committed `usedBytes` authority by: ADR 0072

## Context

`FileSystemBucketCapacityStore` declares that in-flight reservations have no authority after
process restart, but successful `reserve`, `resize`, and `release` still rewrote the capacity
ledger. Under ADR 0070 each rewrite correctly requires a forced temp file, strict atomic
replacement, and parent-directory force. A successful PutObject therefore performed three
capacity-ledger commits—initial reservation, measured-size resize, and committed usage—even
though the first two records were intentionally discarded during restart.

Persisting transient reservation bytes added synchronous filesystem durability work without a
durability guarantee. It also created an avoidable commit-uncertain boundary before the caller
received a reservation handle.

## Decision

1. Reservation identities and `reservedBytes` are process-local admission state. Successful
   `reserve`, `resize`, and `release` mutate only the in-memory maps/counters and perform no
   ledger publication.
2. At this decision point, a successful capacity `commit` consumed the reservation, updated
   committed `usedBytes`, and published the ledger through ADR 0070. ADR 0072 now makes durable
   latest references authoritative and keeps successful commit process-local.
3. Configured quota, rejected-reservation count, and last-rejected byte count remain durable.
   Rejection paths still publish these operator-visible facts.
4. New ledger writers always serialize `reservedBytes=0`. On restart, schema-compatible legacy
   files with non-zero reserved bytes are still accepted, cleared, and rewritten. No in-flight
   request or reservation is recovered.
5. Quota evaluation during a process lifetime continues to include the in-memory sum of other
   active reservations. Removing ledger writes does not weaken concurrent admission control.
6. Latest-reference commit uncertainty remains governed by ADR 0070: when a replacement is
   visible, committed capacity is reconciled before the request returns an error.

## Validation

- `REQ-PERF-020` statically proves the success suffixes of `reserve` and `resize`, plus all of
  `release`, contain no `persist()` call; commit/quota/rejection paths retain it; and new ledger
  serialization writes zero transient reserved bytes.
- `FileSystemBucketCapacityStoreTest` passes 3/3 against a real filesystem: reserve/resize/release
  leave exact ledger bytes unchanged; restart drops an abandoned reservation but retains
  committed usage; and rejection counters survive without persisting another active reservation.
- Static Phase 3 passes 12 applicable scenarios. EP-4 WebTestClient/AWS CLI capacity modes pass
  3/3 applicable each; storage-migration specs pass 7/7; single-node WebTestClient passes 234
  applicable scenarios; and packaged bootstrap capacity protection passes 1/1.
- The existing strict ADR 0070 capacity-ledger publication and filesystem utility tests remain
  unchanged. Module layering and whitespace guards pass.
- Clean revision `73c64dd100b99de28c2733c823577c8f2ded8919` passes the exact signed
  no-EC process gate: 267,741 measured one-MiB operations / 261.466 GiB, zero unexpected
  responses, timeouts, admission rejections, or corruptions; 263,040 checksum-verified GET
  bodies including warm-up; 248 sampled PUT slots; and exact 249-manifest whole-object
  representation. Heap reached 105,190,400 bytes and returned to 29,031,424 bytes; sampled
  RSS reached 706,859,008 bytes without a cgroup limit. Result SHA-256 is
  `731b9f0d6fbda007c85840d6c15b72a0615cbf965dfdfeb9a1b729450fb1e124`.
- Versus ADR 0070, all eight PUT observations moved +19.6% to +44.5% with lower p99, GET moved
  -18.5% to +7.6%, and aggregate operations moved -2.8%. This one ordered observation is
  consistent with removing two forced ledger publications, but it does not establish a causal
  throughput magnitude or distribution.

## Consequences

- At this decision point, successful PutObject performed one capacity-ledger publication instead
  of three. ADR 0072 subsequently removes that final request-time ledger publication and rebuilds
  committed usage from authoritative latest references.
- Process crash releases all reservations by construction. The durable ledger describes
  committed logical usage and configuration, not in-flight intent.
- Operators retain durable quota-rejection telemetry. A rejection can publish while other
  requests hold reservations, but restart correctly reads `reservedBytes=0` because those
  request lifetimes ended with the process.
- Removing non-authoritative writes is a deterministic work correction, not a throughput claim.
  The first post-change observation now records uniformly higher PUT rates/lower p99, but remains
  subject to the ordered single-run caveats in the performance runbook.
