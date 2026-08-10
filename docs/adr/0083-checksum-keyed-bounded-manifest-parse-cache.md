# ADR 0083: Checksum-keyed bounded manifest parse cache

- Status: Accepted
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
3. Parsed manifests use a fixed 1,024-slot `AtomicReferenceArray`. UUID hash bits select one slot;
   collisions replace one entry. There is no namespace map, access-order queue, executor, or
   request-controlled cardinality.
4. A successful save installs its immutable domain object only after temporary-file force, atomic
   replacement, and parent-directory force complete. A failed or commit-uncertain publication does
   not populate the cache.
5. Missing files are rejected before lookup. A post-cache byte mutation is re-read and fails
   checksum verification. A valid new checksum misses the old entry and must deserialize current
   content.
6. Cache entries are process-local accelerators. Files remain restart/integrity authority, and
   startup begins with an empty array.

## Validation

- `FileSystemManifestRepositoryAtomicWriteTest`: 9/9 pass. New tests prove repeated verified reads
  return one parsed object, cache count remains bounded, and a cached parse cannot hide deletion.
  The existing save-then-tamper test now also proves post-cache corruption still fails closed.
- Static Phase 3 Cucumber passes 19 applicable scenarios (83 discovered / 64 skipped), including
  read/checksum/cache ordering, ID+checksum identity, direct-map bound, and post-force insertion.
- Broad S3/restart and clean matched/profiling evidence remain pending. `REQ-PERF-029` is `partial`;
  sampled hotspot weight does not predict throughput or allocation magnitude.

## Consequences

- Repeated immutable-manifest reads retain file-read and SHA-256 cost but avoid repeated Properties
  parsing/domain reconstruction on cache hits.
- The cache consumes at most 1,024 references and immutable manifest graphs; collisions reduce hit
  rate rather than increasing memory.
- Hardware or external mutation remains observable on the next read because cache access follows
  current-byte verification.
