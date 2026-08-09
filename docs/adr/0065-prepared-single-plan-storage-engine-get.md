# ADR 0065: Prepared single-plan storage-engine GET

- Status: Accepted
- Date: 2026-08-09
- Requirements: `REQ-PIPELINE-003`, `REQ-FS-003/004`, `REQ-PERF-016`
- Extends: ADR 0063 and ADR 0064

## Context

The local storage-engine GetObject path already streamed payload bytes once, but it planned
that stream twice. The application first called `validateContentIntegrity`, which resolved the
manifest identity, loaded and checksum-verified the committed manifest, and checked every
artifact path/checksum sidecar. After the S3 response was built, subscription to `getContent`
resolved the identity again, loaded and verified the same manifest again, and repeated artifact
metadata selection before opening the payload stream.

That duplication is not required by the integrity contract. `REQ-FS-004` requires a corrupt
manifest to fail before it guides a read. `REQ-FS-003` explicitly keeps payload delivery
single-pass and lets the client detect post-commit payload corruption through the committed
ETag/checksum; it does not authorize a complete server-side payload preflight. A correction
therefore has to reuse verified metadata without caching object bytes or weakening the
clustered single-pass corruption/repair path.

## Decision

1. `S3ObjectQueryRepository` owns a `prepareIntegrityVerifiedContent` boundary. Its default
   preserves the existing conservative validate-then-stream policy for repositories that do
   not provide an immutable read plan.
2. `ReactiveObjectService.getIntegrityVerifiedObjectWithContent` obtains the S3 object once
   and asks that repository boundary for one prepared stream. It no longer assembles content
   and invokes a separate validation pass itself.
3. `StorageEngineReactiveS3ObjectRepository` overrides the boundary. It resolves the current
   manifest identity once and invokes `ReactiveStorageOrchestrator.prepareRead` once, mapping
   the resulting deferred byte stream to DataBuffers while retaining typed integrity errors.
4. The orchestrator's existing staged read pipeline loads and checksum-verifies the committed
   manifest once. During `chunk-reading`, it prepares one bounded deferred stream handle for
   each non-parity artifact and retains only those handles/descriptors, never payload bytes.
   Response subscription concatenates those prepared handles in manifest order and does not
   repeat manifest or artifact-metadata lookup.
5. `ChunkStorePort.prepareReadStream` is the application-port contract for this preparation.
   `FileSystemChunkStorePort` selects one readable node by validating the data path and checksum
   sidecar once, then returns the selected node's deferred stream. `Files.newInputStream` remains
   inside `Flux.using`, so payload bytes are opened only on response demand and are closed on
   completion, error, or cancellation.
6. The clustered repository keeps its existing `requiresPreResponseIntegrityValidation=false`
   single-pass stream and repair semantics through the default boundary. No cluster preflight,
   retry, or payload caching is introduced.
7. The older explicit `validateContentIntegrity` methods remain available for compatibility and
   focused probes, but the production local GetObject use case no longer composes that method
   followed by a second read plan.

## Validation

- `REQ-PERF-016` statically checks the service, repository, orchestrator, port, filesystem
  selection, and deferred-open lifecycle.
- `ReactiveStorageOrchestratorTest` proves `prepareRead` performs exactly one manifest lookup,
  prepares exactly one handle per manifest artifact, opens no payload before subscription, and
  does not repeat preparation while streaming exact bytes.
- `FileSystemStorageConsistencyTest` proves filesystem preparation survives removal of the
  already-validated sidecar without a second metadata lookup and that deleting payload bytes
  before subscription still fails, demonstrating deferred payload open rather than retention.
- The Phase 3 WebTestClient runner passes its manifest-ordered, one-open-per-artifact,
  finite-demand GetObject scenarios. WebTestClient and AWS CLI `REQ-FS-003/004` continue to
  prove client-visible payload integrity metadata and pre-response manifest rejection.
- The 260-execution single-node WebTestClient requirement runner remains green, including exact
  Content-MD5 metadata and hexadecimal ETag behavior.
- Clean revision `c90e46eeaece8365a2991883557ff85276879502` passes `REQ-PERF-014`:
  33,111 measured one-MiB operations / 32.335 GiB, zero request or integrity failures,
  exact no-EC representation, and complete runtime cleanup. Compared with ADR 0064, matched
  GET rates moved from -10.5% to +34.6%, PUT from -15.3% to +0.6%, and total operations fell
  3.6%; the run therefore provides no measured throughput improvement. Heap peak was lower by
  7.9%, but one ordered sample cannot establish an allocation effect.

## Consequences

- Local GetObject performs one authoritative manifest parse/checksum verification and one
  artifact selection pass per response instead of two.
- Pre-response retained state grows with manifest artifact count, but consists only of immutable
  descriptors and deferred stream handles already represented by the manifest. Payload bytes
  remain demand-driven and bounded by the filesystem stream block.
- A file can still change between preparation and stream subscription; this time-of-check/time-
  of-use boundary already existed. Periodic scrub and client checksum/ETag validation remain the
  at-rest and payload-integrity mechanisms declared by the requirements.
- The filesystem stream still allocates fresh 64 KiB arrays and copies partial final blocks.
  Buffer pooling, zero-copy, range-aware file access, and per-stage allocation telemetry remain
  separate work.
- Removing duplicated planning is retained as a deterministic work/integrity-boundary
  correction, not as a throughput claim. The first rerun did not improve the measured curve.
- No MinIO comparison or same-order performance claim follows until the exact controlled
  comparison methodology is executed.
