# ADR 0085: Deterministic hot-metadata Properties serialization

- Status: Accepted; manifest publication lifecycle refined by ADR 0088
- Date: 2026-08-10
- Requirement: `REQ-PERF-031`
- Preserves: manifest/latest-reference schema and Properties readers

## Context

After byte-native manifest verification, the profiling-only 185-second run identifies
`FileSystemManifestRepository.serialize` as the largest application execution frame: 106/2,144
samples (4.94%) and 1.569 GiB allocation weight. Latest-reference serialization contributes
another 0.478 GiB. `Properties.saveConvert`, `Properties.store0`, and `BufferedWriter` remain
visible because each PutObject builds a timestamped `Properties.store(Writer)` graph.

The timestamp comment is nondeterministic and carries no recovery or integrity meaning. Readers
need Java Properties escaping and schema compatibility, not the generic writer implementation or
comment. Values may contain arbitrary S3 metadata/tag UTF-8 and special characters, so an unsafe
`key + '=' + value` shortcut is prohibited.

## Decision

1. Storage-engine manifest and object-store latest-reference infrastructure each own a small
   module-local `DeterministicProperties` writer, preserving dependency direction.
2. The writer snapshots property names, sorts them lexicographically, and emits one escaped
   `key=value\n` line per property. It emits no timestamp or descriptive comment.
3. Space, backslash, tab, newline, carriage return, form feed, `=`, `:`, `#`, `!`, and remaining
   control characters are escaped with Java Properties-compatible syntax. Other Unicode
   characters remain UTF-8 when the complete result is persisted.
4. Tests load generated text through `Properties.load(Reader)` and require exact key/value equality,
   including leading spaces, separators, comment markers, backslashes, controls, Greek, Japanese,
   and Euro characters.
5. Manifest and reference readers remain unchanged and continue accepting existing timestamped,
   commented, schema-versioned, and legacy files.
6. At this decision revision, manifest/reference publication barriers remained unchanged. ADR 0088
   later replaces only request-time manifest byte write/file force/parent force with asynchronous
   completion plus atomic visibility. Manifest checksum construction and latest-reference
   force/locking/authoritative reread/commit-uncertain reconciliation remain unchanged.

## Validation

- Both `DeterministicPropertiesTest` suites pass 2/2. Manifest atomic/integrity passes 9/9 and
  reference concurrency/uncertainty passes 7/7.
- Static Phase 3 Cucumber passes 21 applicable scenarios (85 discovered / 64 skipped), including
  sorted/comment-free output, complete escaping, unchanged readers, and durability ordering.
- Full storage/repository infrastructure passes 97/97 and 40/40. Clean revision `5030305` passes
  234 applicable broad WebTestClient and Phase 1/2 AWS CLI 9+4 with zero failures.
- Its clean MinIO-first matched packet passes all 32 phase-resource records, zero request/integrity
  failures, no OOM/restart, exact convergence, cleanup/redaction, and checksums. It records 245,046
  Magrathea / 321,288 MinIO operations; PUT ratios are 1.680–2.750 and GET 0.857–1.691. Both
  products move by roughly 10% in total operations versus the prior pair, so no throughput
  magnitude is attributed.
- In the post-change profiling-only run, the former 1.569-GiB manifest serializer frame falls to
  0.186 GiB. New deterministic serialize/escape frames total 0.572 GiB, a directional 51.7%
  reduction for that family; its execution samples fall from 106 to 40 (-62.3%). `saveConvert`,
  `store0`, and `BufferedWriter` leave the reported top frames. Whole-run sampled allocation/GC
  moves 44.358 to 42.243 GiB and 1,276 to 1,217 (-4.8% / -4.6%), without establishing isolated
  causal magnitude.
- Result SHA-256:
  `f62078d211b11a4d4ecc9e92702b1b95c871ec2b5a553e37455f1642d92cd3a6`;
  evidence-manifest SHA-256:
  `cd6941a3fad000533d78b7ce7c691782b2196fe9fe53a497a3911a2399517e43`.

`REQ-PERF-031` is `implemented-and-validated`; raw JFR recordings are deleted after sanitization.
Exact current revision `f798390b` additionally validates the descriptor-aware manifest serializer:
optional COMPRESS/CRYPT inverse metadata and policy identity share the same sorted compatible output
and manifest checksum. Storage infrastructure 133/133, repository 52/52, complete static architecture
25 selected, and twelve transform client regressions pass; historical profiling remains revision-bound.

## Consequences

- Hot metadata output is stable across insertion order and no longer allocates the generic
  timestamp/comment writer path.
- New files remain readable by standard Java Properties and old files remain readable by the
  unchanged production parsers.
- The two tiny module-local writers intentionally duplicate an infrastructure primitive rather
  than introducing an application/domain dependency on a persistence format.
