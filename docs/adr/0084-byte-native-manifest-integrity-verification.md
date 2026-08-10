# ADR 0084: Byte-native manifest integrity verification

- Status: Accepted
- Date: 2026-08-10
- Requirement: `REQ-PERF-030`
- Refines: ADR 0083 checksum-keyed bounded manifest parse cache

## Context

ADR 0083 removed repeated manifest Properties/domain parsing, but every cache hit still performed a
whole-document text round trip:

1. `Files.readString` decoded all current bytes as UTF-8;
2. checksum verification encoded the full String back to UTF-8; and
3. SHA-256 processed the reconstructed bytes.

The post-ADR-0083 profiling-only run still attributed 1.771 GiB sampled allocation weight to
`String.encodeUTF8`; manifest `sha256Hex`, `verifiedManifestChecksum`, and `findBy` together
accounted for 2.791 GiB. Integrity is defined over persisted bytes, so a decode/re-encode before
hashing is unnecessary and can be less exact for malformed input.

## Decision

1. `findBy` reads the current manifest into one byte array.
2. A byte-native reverse search locates the last ASCII `\nmanifest.checksum=` marker. Absence fails
   closed exactly as before.
3. SHA-256 consumes the byte-array prefix from offset zero through the newline immediately before
   the trailer. It does not create a whole-document String or copy the prefix.
4. Only trailing ASCII control/space bytes are trimmed from the stored checksum token. Non-ASCII
   appended bytes are not treated as whitespace and therefore cause mismatch.
5. Checksum failure occurs before parsed-cache lookup. A matching ID+checksum cache entry returns
   directly without UTF-8 whole-document decoding.
6. On a verified cache miss only, the byte array is decoded as UTF-8 and passed to the existing
   schema-compatible `Properties` parser. Save format and old manifest compatibility are unchanged.
7. Existing string checksum helpers remain for focused tests and serialization; the production
   read path uses the byte-native verifier.

## Validation

- `FileSystemManifestRepositoryAtomicWriteTest`: 9/9 pass, retaining checksum-trailer, mismatch,
  post-cache tamper, deletion, round-trip, and repeated-read coverage.
- Static Phase 3 Cucumber passes 20 applicable scenarios (84 discovered / 64 skipped), including
  exact-byte prefix hashing and proof that cache return precedes UTF-8 construction.
- Broad S3/restart and clean matched/profiling evidence remain pending. `REQ-PERF-030` is `partial`;
  the prior allocation signature does not predict a causal throughput magnitude.

## Consequences

- Verified cache hits allocate the file byte array and short checksum token but no manifest-sized
  String or second UTF-8 byte array.
- Current-byte file read and SHA-256 integrity cost remain mandatory on every read.
- The byte scan is O(manifest size) with a short fixed marker and no namespace/global state.
