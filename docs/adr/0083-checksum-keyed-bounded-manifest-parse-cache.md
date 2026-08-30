# ADR 0083: Checksum-keyed bounded manifest parse cache

- Status: Accepted; manifest publication lifecycle refined by ADR 0088
- Date: 2026-08-10
- Requirement: `REQ-PERF-029`
- Preserves: manifest read-time integrity and immutable manifest authority

## Context

After ADR 0082 removed duplicate route/default-codec work, a profiling-only 185-second run sampled
54.160 GiB allocation weight and 1,557 garbage collections. `FileSystemManifestRepository` became
the largest application allocation/CPU family:

- `deserialize`: 7.226 GiB (13.34%) sampled allocation weight and 150/2,038 (7.36%) execution
  samples;
- `Properties$LineReader`: 4.810 GiB (8.88%) top-frame allocation weight;
- checksum verification/read and manifest serialization remained separately visible.

Every cache-hot GetObject and background retirement reread immutable manifest bytes, verified their
embedded checksum, and rebuilt the same domain graph through `Properties.load`. Skipping the disk
read or checksum would hide deletion/bit rot and weaken the documented read-time integrity
contract. Reusing an object only after validating the current bytes does not.

## Decision

1. Every `findBy` still requires the manifest file, reads its current bytes as UTF-8, locates the
   checksum trailer, recomputes SHA-256 over the current content, and fails before any cache lookup
   if the trailer is absent or mismatched.
2. The verified checksum helper returns the stored checksum only after equality. A cached parse is
   reusable only when both `ManifestId` and that current verified checksum match.
3. Parsed committed snapshots use a fixed 1,024-slot `AtomicReferenceArray`. Each snapshot contains the `ObjectManifest` plus optional committed COMPRESS and CRYPT inverse descriptors parsed from the same verified bytes. UUID hash bits select one slot;
   collisions replace one entry. There is no namespace map, access-order queue, executor, or
   request-controlled cardinality.
4. A successful descriptor-aware save installs its immutable aggregate snapshot only after completed atomic publication.
   At this decision revision that included temporary-file and parent-directory force; ADR 0088 later
   replaces those two barriers with exact asynchronous byte completion while preserving atomic
   visibility and cache ordering. A failed publication does not populate the cache.
5. Missing files are rejected before lookup. A post-cache byte mutation is re-read and fails
   checksum verification. A valid new checksum misses the old entry and must deserialize one current
   aggregate snapshot.
6. Aggregate cache entries are process-local accelerators. Files remain restart/integrity authority, and
   startup begins with an empty array.

## 2026-08-30 aggregate-snapshot refinement

Exact revision `f798390b` closes a later transform-induced split-read regression: `planRead` had
called `findBy`, `findCompressionDescriptor`, and `findEncryptionDescriptor` independently against
the same file. `ObjectManifestRepository.findCommittedSnapshot` now returns all three values as one
immutable observation, and the filesystem override performs one current-byte read/check/parse. The
cache therefore skips repeated Properties parsing for inverse descriptors as well as the manifest
without skipping current-file existence or checksum validation.

## Validation

- Current exact validation passes aggregate manifest+COMPRESS+CRYPT restoration, repeated snapshot
  identity, deletion/tamper behavior, storage infrastructure 133/133, and complete static Phase 3
  25 selected / 67 filtered. Exact evidence is bound to manifest / packet SHA-256
  `e1aeb653357990811b071633656e31d42b9b69ac9d213708a272d7ece4dd5363` /
  `42af91168f2a37ca6f9af1f22ba64dcd4d7a6d74aa5443cbb6eb656527700c0c`.
- `FileSystemManifestRepositoryAtomicWriteTest`: 9/9 pass. New tests prove repeated verified reads
  return one parsed object, cache count remains bounded, and a cached parse cannot hide deletion.
  The existing save-then-tamper test now also proves post-cache corruption still fails closed.
- Static Phase 3 Cucumber passes 19 applicable scenarios (83 discovered / 64 skipped), including
  read/checksum/cache ordering, ID+checksum identity, direct-map bound, and post-force insertion.
- Full storage-engine infrastructure passes 95/95. Clean revision `f4934f3` passes 234 applicable
  broad WebTestClient and Phase 1/2 AWS CLI 9+4 with zero failures.
- Its clean MinIO-first matched packet passes all 32 phase-resource records, zero request/integrity
  failures, no OOM/restart, exact convergence, cleanup/redaction, and checksums. It records 222,430
  Magrathea / 279,862 MinIO operations; PUT ratios are 1.414–3.036 and GET 0.852–1.602. Phase
  movement remains inconsistent and receives no throughput magnitude.
- A post-change profiling-only run over the same 185-second workload observes 39.967 GiB sampled
  allocation weight and 1,150 GCs versus 54.160 GiB / 1,557 immediately before (-26.2% / -26.1%).
  `FileSystemManifestRepository.deserialize` falls from 7.226 GiB / 150 execution samples to below
  the reported top-50 application allocation/execution frames. `Properties$LineReader` falls from
  4.810 to 0.789 GiB (-83.6%), with remaining use primarily in latest-reference parsing. This is
  directional profiling evidence, not an isolated throughput magnitude.
- Result SHA-256:
  `f1ede090e4fc900ac72d122bc233e4ff22c8f840324a22e685f279187ddf9c1e`;
  evidence-manifest SHA-256:
  `a53f98ca3a4dcb0cb15e2bf90e6b4522e7197aa26bbe34adf1f4dc50f1be4f69`.

`REQ-PERF-029` is `implemented-and-validated`; raw JFR recordings are deleted after sanitization.

## Consequences

- Repeated immutable-manifest reads retain file-read and SHA-256 cost but avoid repeated Properties
  parsing/domain reconstruction on cache hits.
- The cache consumes at most 1,024 references and immutable aggregate manifest/descriptor graphs; collisions reduce hit
  rate rather than increasing memory.
- Hardware or external mutation remains observable on the next read because cache access follows
  current-byte verification.
