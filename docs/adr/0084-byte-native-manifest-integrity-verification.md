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
- Full storage-engine infrastructure passes 95/95. Clean revision `ffada5c` passes 234 applicable
  broad WebTestClient and Phase 1/2 AWS CLI 9+4 with zero failures.
- Its clean MinIO-first matched packet passes all 32 phase-resource records, zero request/integrity
  failures, no OOM/restart, exact convergence, cleanup/redaction, and checksums. It records 222,139
  Magrathea / 291,929 MinIO operations; PUT ratios are 1.513–2.593 and GET 0.903–1.504. Phase
  movement remains inconsistent and receives no throughput magnitude.
- In the post-change profiling-only run, `String.encodeUTF8` falls from 1.771 to 0.838 GiB
  (-52.7%), and manifest checksum/find application frames fall from 2.791 to 1.296 GiB (-53.6%).
  Whole-run sampled allocation and GC move in the opposite direction, 39.967 to 44.358 GiB and
  1,150 to 1,276, confirming workload/run variability and prohibiting a total-allocation or
  throughput claim.
- Result SHA-256:
  `75dfbd491a912fe6b82975b1d000a4ec7adf13db0de8d5ca62bde701e557b106`;
  evidence-manifest SHA-256:
  `e67d31886cb2df92e296b0409307e287a9358ceedb7bdf06162cb4050c020d01`.

`REQ-PERF-030` is `implemented-and-validated`; raw JFR recordings are deleted after sanitization.

## Consequences

- Verified cache hits allocate the file byte array and short checksum token but no manifest-sized
  String or second UTF-8 byte array.
- Current-byte file read and SHA-256 integrity cost remain mandatory on every read.
- The byte scan is O(manifest size) with a short fixed marker and no namespace/global state.
