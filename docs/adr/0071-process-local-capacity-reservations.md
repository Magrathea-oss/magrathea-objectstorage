# ADR 0071: Process-local capacity reservations

- Status: Accepted
- Date: 2026-08-09
- Requirement: `REQ-PERF-020`
- Extends: ADR 0070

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
2. A successful capacity `commit` remains authoritative: it consumes the reservation, updates
   committed `usedBytes`, and publishes the ledger through the complete ADR 0070 protocol.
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

## Consequences

- Successful PutObject performs one authoritative capacity-ledger publication instead of three.
  It still pays the required payload, manifest, latest-reference, committed-capacity, and any
  reclamation durability costs.
- Process crash releases all reservations by construction. The durable ledger describes
  committed logical usage and configuration, not in-flight intent.
- Operators retain durable quota-rejection telemetry. A rejection can publish while other
  requests hold reservations, but restart correctly reads `reservedBytes=0` because those
  request lifetimes ended with the process.
- Removing non-authoritative writes is a deterministic work correction, not a throughput claim.
  Current performance requires a clean post-change characterization and remains subject to the
  ordered single-run caveats in the performance runbook.
