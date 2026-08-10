# ADR 0089: Asynchronous latest-reference publication

- Status: Superseded in part by ADR 0091; retained as revision-bound historical evidence
- Date: 2026-08-10
- Requirement: `REQ-PERF-035`
- Follows: ADR 0088 asynchronous immutable-manifest publication
- Superseded by: ADR 0091 for decision 5, post-move executor placement, and executor shutdown

ADR 0091 removes `BoundedReferenceIoExecutor` from the successful replacement path while retaining
this ADR's startup snapshot, reactive lease, asynchronous exact-byte, atomic-visibility, cleanup,
and restart semantics. The executor-specific validation and benchmark below describe only the
ADR 0089 revision and are not current architecture claims.

## Context

ADR 0086–0088 removed request-time payload, checksum, and immutable-manifest file/directory force
and composed their byte writes through caller-owned asynchronous channels. A successful local
PutObject still ended in `S3ObjectManifestReferenceStore`, where production code reread the current
reference file, held a `ReentrantLock`, wrote and forced a temporary file, atomically replaced the
reference, forced its parent directory, and moved the complete operation through Reactor's global
`boundedElastic` scheduler.

The store already rebuilt live-manifest and committed-size indexes from every durable latest
reference at startup. Keeping the exact current reference in the same reconstructed snapshot avoids
the request-time reread without inventing a second authority: the on-disk latest-reference namespace
remains the restart and visibility authority, while the process snapshot is updated only after the
corresponding namespace publication completes.

Java NIO has asynchronous file-byte operations but no asynchronous create-directory, atomic-rename,
or delete API. Running those namespace calls on a Netty event loop is not acceptable; routing them
through an unbounded/global scheduler is also not acceptable.

## Decision

1. Startup performs one durable latest-reference scan and reconstructs exact current-reference,
   counted-live-manifest, and committed-size snapshots from the same records.
2. A normal `find` or read-compose-write uses the process snapshot and does not reread the reference
   file. The explicit drained-restart test hook rebuilds the snapshot from disk.
3. Same-stripe mutations use `BoundedReactiveStripedLease`: 64 stripes, at most 1,024 subscribed
   registrations per stripe, no parked worker, no `ReentrantLock`, and no internal subscription.
   A cancelled waiter retains its predecessor dependency, so cancellation cannot let a successor
   overtake an active same-key mutation.
4. Each replacement serializes deterministic UTF-8 bytes once and opens one caller-owned
   `AsynchronousFileChannel`. One `ByteBuffer` is retained across partial completions; exact byte
   completion precedes atomic replacement and process-snapshot update.
5. Channel open/callback work and the JDK namespace operations with no asynchronous API use one
   lifecycle-owned `BoundedReferenceIoExecutor`: four named workers, one 256-task `ArrayBlockingQueue`,
   and `AbortPolicy`. Saturation is propagated to the owning request; work never spills onto an event
   loop or Reactor's global bounded-elastic scheduler.
6. `Mono.usingWhen` composes temporary-file and channel ownership. Completion, error, and cancellation
   close the channel, release the reactive registration, and clean an unpublished temporary file.
7. Latest-reference replacement and deletion perform no `FileChannel.force` and no parent-directory
   force. Same-filesystem atomic replacement remains the runtime visibility boundary. This is not a
   stable-media or power-loss durability claim.
8. Post-move uncertainty remains reconciled by rereading the visible file on the finite I/O executor
   before liveness and committed-size snapshots are updated and uncertainty is propagated.
9. Repository shutdown closes the retirement service and then the latest-reference executor.

## Validation

- `S3ObjectManifestReferenceStoreReactiveIoTest` passes 7/7 focused tests for one-buffer partial
  writes, cancellation/error cleanup, restart reconstruction, finite-executor saturation, bounded
  lease cancellation, and cancelled-waiter ordering.
- `S3ObjectManifestReferenceStoreConcurrencyTest` passes 7/7 real-filesystem tests for same-key
  consistency, no lost read-compose-write updates, unrelated-key concurrency, physical scan races,
  restart size reconstruction, and post-move uncertainty reconciliation.
- The complete repository infrastructure module passes 39/39 tests.
- The Phase 3 static architecture runner passes 22 applicable scenarios and proves the bounded
  reactive lease, caller-owned channel, exact ordering, no application `subscribe`/`subscribeOn`/
  `boundedElastic`, finite namespace executor, terminal cleanup, no latest-reference force, and
  truthful durability classification.
- Shared WebTestClient validation passes Phase 1 upload 9 applicable scenarios and Phase 2 filesystem
  reliability 7 applicable scenarios. The same shared features pass through AWS CLI with 9 and 4
  applicable scenarios respectively, including restart and concurrent same-key publication.
- The canonical Docker documentation gate passes with `docker build --network=host --target build-base`;
  it verifies and deterministically regenerates a fresh 722-scenario / 35-feature ARC42 appendix.
- A clean MinIO-first matched packet ran on dedicated host `192.168.5.161` against exact source tree
  `b0a33d8c5c04daab77dd357040308bbd26567bcd` (local snapshot `8a98b5e`, clean remote commit
  `d2619d5`). It passed 2 applicable Cucumber scenarios with zero request/integrity/OOM/restart
  failures, exact 249-reference/manifest/payload convergence in 17 ms, and complete cleanup/redaction.
- Magrathea/MinIO completed 122,155 / 173,135 operations. PUT ratios were 1.182–4.046, GET ratios
  0.714–1.909, and PUT p99 was 290–900 ms / 12–47 ms. Result SHA-256 is
  `952f24e7937305785c4641d1487d778c8cbe1e7cac6d00978c614160011a3398`; evidence-manifest
  SHA-256 is `77d19c64bb5d9efd4c8c8b4312a414989048fd996b2b1213f753592266776032`.
- The ADR 0088 packet ran on a different host; no cross-revision or causal performance magnitude is
  claimed. No JFR, cold-media, saturation, or statistical packet was run.

## Consequences

- The local plain PutObject payload, checksum, manifest, and latest-reference byte-publication chain
  no longer performs request-time file/directory force or uses application subscription/global
  bounded-elastic scheduling for those writes.
- Atomic runtime visibility and normal restart remain validated. Sudden power-loss survival remains
  explicitly outside the current contract under `REQ-FS-007`.
- The process snapshot does not treat unsupported out-of-band edits as live application mutations;
  restart/reload reconstructs from the durable namespace, and controlled uncertainty rereads it.
- Multipart part persistence, capacity rejection/configuration persistence, object/bucket/multipart
  JSON metadata, background retirement, cluster/Ratis calls, and legacy/dedup/EC paths remain separate
  scopes. This ADR must not be used to claim that every filesystem operation in the product is now
  asynchronous.
