# ADR 0072: Reference-derived committed capacity

- Status: Accepted
- Date: 2026-08-09
- Requirement: `REQ-PERF-021`
- Supersedes: ADR 0071 for committed `usedBytes` authority

## Context

ADR 0071 correctly made reservation IDs and reserved bytes process-local, but a successful
PutObject still published the capacity ledger after publishing the latest object reference. That
second forced-file/atomic-replace/forced-directory transaction was both redundant and unable to
provide cross-file atomicity: power loss after the reference commit and before the capacity commit
could leave a durable object whose bytes were absent from the ledger.

The latest-reference records already contain bucket, key, size, manifest identity, and version.
They are the durable visibility authority and are scanned when no capacity ledger exists. Keeping
a second authoritative used-byte total added one synchronous commit to every successful object
mutation while retaining a crash boundary between the two authorities.

## Decision

1. Durable latest-object references are the sole restart authority for committed logical used
   bytes. The capacity ledger remains authoritative for configured quota and operator-visible
   rejection count/last-rejected bytes.
2. Every `FileSystemBucketCapacityStore` startup loads and validates the ledger schema, clears
   cached `usedBytes` and all transient reservations, and scans every durable latest-reference
   record before admitting work. This scan occurs even when a ledger already exists.
3. Successful reserve, resize, commit, and release update only process-local admission state.
   Commit still consumes its exact reservation and updates in-memory used bytes atomically under
   the capacity monitor, but performs no filesystem publication.
4. Quota mutation and every quota rejection retain the complete ADR 0070 strict publication
   protocol. New ledger writes retain `reservedBytes=0`; `usedBytes` is a compatibility and
   operator snapshot that can lag between those control-plane events and is never trusted at
   restart.
5. Compatible legacy ledgers with non-zero reservations are rewritten during startup only after
   used bytes have been reconstructed from references. Unsupported or malformed schema versions
   continue to fail closed.
6. Latest-reference publication remains ordered before process-local capacity commit. A crash in
   that interval cannot undercount on restart because reference reconciliation observes the
   visible object. In-process commit-uncertain handling continues to reconcile visible capacity
   before returning the uncertainty.

## Validation

- `REQ-PERF-021` statically proves all four successful request operations avoid `persist()`, while
  quota/rejection paths retain strict forced-file and parent-directory publication.
- `FileSystemBucketCapacityStoreTest` passes 4/4 against a real filesystem. It proves exact ledger
  bytes do not change on successful commit; restart reconstructs committed usage from references;
  and a deliberately stale `usedBytes=999` snapshot is replaced in memory by the exact 145-byte
  visible reference even when process-local commit never ran.
- Phase 3 static architecture passes 13 applicable scenarios, including constructor ordering and
  the explicit crash-boundary regression. EP-5 storage migration passes 7/7.
- EP-4 WebTestClient and AWS CLI capacity modes pass 3/3 applicable scenarios each; the shared
  single-node WebTestClient runner passes 234 applicable scenarios; packaged bootstrap capacity
  protection passes 1/1.
- Module layering and whitespace guards pass.
- Clean revision `f8281243aebc57506e682e223c19329aa71109bb` passes the exact signed
  no-EC gate: 241,046 measured one-MiB operations / 235.396 GiB, zero unexpected responses,
  timeouts, admission rejections, or corruptions; 235,590 checksum-verified GET bodies including
  warm-up; 248 sampled PUT slots; and exact 249-manifest whole-object representation. Heap reached
  106,718,208 bytes and returned to 29,018,112 bytes; sampled RSS reached 656,674,816 bytes without
  a cgroup limit. Result SHA-256 is
  `d8bd3cc01102f6bd359777f700d856127b622e8c98c1aa3f2b8c7a8e03e498a0`.
- Versus ADR 0071, PUT observations moved -8.6% to +10.3%, GET -39.6% to +19.3%, and
  aggregate operations -10.0%. The deterministic filesystem transaction was removed, but this
  single run shows no consistent throughput movement and supplies no causal magnitude.

## Consequences

- A successful PutObject no longer performs a capacity-ledger filesystem transaction. Payload,
  checksum, manifest, latest-reference, and reclamation durability are unchanged.
- Restart cost includes one complete latest-reference scan. This is bounded by object count rather
  than request rate and restores one authority instead of attempting cross-file atomicity.
- The on-disk `usedBytes` field can be stale by design. Admin responses use exact process state
  after startup reconciliation; offline inspection must treat the field as a snapshot.
- Removing a redundant commit is deterministic work elimination, not proof of MinIO parity or a
  causal throughput magnitude. The first clean run showed no consistent PUT movement.
  Comparative claims require the matched same-host KA-6 harness.
