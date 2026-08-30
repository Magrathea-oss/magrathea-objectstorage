# ADR 0065: Prepared single-plan storage-engine GET

- Status: Accepted
- Date: 2026-08-09
- Requirements: `REQ-PIPELINE-003`, `REQ-FS-003/004`, `REQ-UPLOAD-006`, `REQ-PERF-016`
- Extends: ADR 0063 and ADR 0064

## Context

The local storage-engine GetObject path already streamed payload bytes once, but it planned
that stream twice. The application first called `validateContentIntegrity`, which resolved the
manifest identity, loaded and checksum-verified the committed manifest, and checked every
artifact path/checksum sidecar. After the S3 response was built, subscription to `getContent`
resolved the identity again, loaded and verified the same manifest again, and repeated artifact
metadata selection before opening the payload stream.

That duplication is not required by the integrity contract. `REQ-FS-004` requires a corrupt
manifest to fail before it guides a read. Refreshed `REQ-FS-003` explicitly selects one
non-transformed, non-EC `PLAIN` whole-object representation, keeps payload delivery single-pass,
and lets the client detect post-commit payload corruption through the committed ETag/checksum; it
does not authorize a complete server-side payload preflight. EC survivor validation and typed
server-side shard failure remain separate requirements. A correction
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
5. `ChunkStorePort.prepareReadStream` established the application-port preparation contract.
   ADR 0069 extends it with `prepareReadBufferStream`: `FileSystemChunkStorePort` still selects
   one readable node after metadata validation, then fills response-native buffers from a
   deferred asynchronous channel that closes on completion, error, or cancellation.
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
  finite-demand GetObject scenarios. Refreshed `REQ-FS-003` uses the shared Phase 2 feature in
  both modes: WebTestClient receives HTTP 200 with the unchanged ETag and detects corrupt
  body/MD5 mismatch, while AWS CLI rejects the received body with expected-versus-calculated
  checksum evidence and confirms the committed ETag through `head-object`. `REQ-FS-004` retains
  pre-response manifest rejection. At exact clean revision `25bfb3f5`, focused and complete Phase 2 runners pass in both modes. `REQ-UPLOAD-006` applies the same PLAIN boundary to default, SHA-256, and Content-MD5 upload profiles; focused and complete Phase 1 runners pass all three variants in both modes. Checksummed evidence is preserved at `/home/paperboy/workspace/.tmp/objectstorage-25bfb3f5-plain-integrity-evidence` with evidence-manifest / packet SHA-256 `7bae2775b97bdde5fb94a7eef9f26686c6d68d6b41a8f68f4f5265b858c04400` / `01657b01753de0cbdfcd9550c422a8cb2cc6f93ebea00c3eb8720a37f6d2a627`.
- The 260-execution single-node WebTestClient requirement runner remains green, including exact
  Content-MD5 metadata and hexadecimal ETag behavior.
- Its clean `REQ-PERF-014` packet passed request, integrity, representation, and cleanup
  gates. ADR 0067 later proved every earlier no-EC packet contained a scenario-only
  copy-on-write read observer; the quantitative performance and memory interpretation is
  superseded while this semantic evidence remains valid.

## Consequences

- Local GetObject performs one authoritative manifest parse/checksum verification and one
  artifact selection pass per response instead of two.
- Pre-response retained state grows with manifest artifact count, but consists only of immutable
  descriptors and deferred stream handles already represented by the manifest. Payload bytes
  remain demand-driven and bounded by the filesystem stream block.
- A file can still change between preparation and stream subscription; this time-of-check/time-
  of-use boundary already existed. For PLAIN data, periodic scrub and client checksum/ETag
  validation remain the at-rest and payload-integrity mechanisms declared by `REQ-FS-003`.
  Transformed and EC reads retain their own authenticated-decoding/survivor contracts rather than
  being forced to serve corrupt bytes.
- ADR 0068/0069 remove the local full-object response conversion copy and intermediate
  filesystem array. Kernel/filesystem zero-copy, ranged-response copying, cluster adoption,
  and broader per-stage telemetry remain separate work.
- Removing duplicated planning is retained as a deterministic work/integrity-boundary
  correction, not as a throughput claim.
- No MinIO comparison or same-order performance claim follows until the exact controlled
  comparison methodology is executed.
