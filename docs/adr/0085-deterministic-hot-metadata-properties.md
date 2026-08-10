# ADR 0085: Deterministic hot-metadata Properties serialization

- Status: Accepted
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
6. Manifest checksum construction, one-descriptor file force, atomic replacement, parent-directory
   force, latest-reference lock/authoritative reread, and commit-uncertain reconciliation remain
   unchanged.

## Validation

- Both `DeterministicPropertiesTest` suites pass 2/2. Manifest atomic/integrity passes 9/9 and
  reference concurrency/uncertainty passes 7/7.
- Static Phase 3 Cucumber passes 21 applicable scenarios (85 discovered / 64 skipped), including
  sorted/comment-free output, complete escaping, unchanged readers, and durability ordering.
- Broad S3/restart and clean matched/profiling evidence remain pending. `REQ-PERF-031` is `partial`;
  the prior serializer hotspot does not predict throughput magnitude.

## Consequences

- Hot metadata output is stable across insertion order and no longer allocates the generic
  timestamp/comment writer path.
- New files remain readable by standard Java Properties and old files remain readable by the
  unchanged production parsers.
- The two tiny module-local writers intentionally duplicate an infrastructure primitive rather
  than introducing an application/domain dependency on a persistence format.
