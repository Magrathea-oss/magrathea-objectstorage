# ADR 0096: GZIP compression level is fixed at the JDK default 6

- Status: Accepted — implementation-informed (COMPRESS subset remote-validated GREEN, Slice 1)
- Date: 2026-08-14
- Requirements: `REQ-TRANSFORM-001` (COMPRESS example, `transform-compress-v1` / `TRANSFORM_COMPRESS`)
- Relates to: ADR 0095 (manifest-authoritative reversible storage-transform composition)

## Context

The `transform-compress-v1` storage policy declares `compression.level: 6` for the physical
COMPRESS stage of REQ-TRANSFORM-001 (Slice 1). During implementation it became necessary to
confirm that a configurable GZIP level actually exists in the JDK API, because the manifest and
policy record a level value and future work might assume it can be tuned.

Verified evidence (`EV-REQ-TRANSFORM-001-S1-001`, `javap`-verified):

- The JDK `GZIPOutputStream` exposes **no level constructor**. The only public constructors accept
  an `OutputStream` and optionally a `boolean` (sync flush / `Deflater`-style); none accepts a
  compression level.
- Therefore the applied GZIP level is the **fixed JDK default 6**, not a level chosen by
  configuration.
- The `transform-compress-v1` policy declares `compression.level: 6`, which matches the actual
  JDK-applied level, so the committed descriptor is accurate but the level is not independently
  tunable.

## Decision

The GZIP compression level used by the COMPRESS stage is fixed at the JDK default **6**. The policy
and existing schema-2 manifest record `compression.level: 6` to document the actual applied level,
but this value must be treated as a fixed JDK constraint, not a configurable parameter. Schema-4
authority is @not-implemented/planned under REQ-TRANSFORM-005 and is NOT claimed for COMPRESS:
`schemaVersionFor` emits TYPED_ARTIFACT_SCHEMA_VERSION=2 for this non-EC object, and the repository
supports manifest schemas through 3 only.

- Do **not** assume a configurable GZIP level exists. There is no level constructor on
  `GZIPOutputStream` in the current JDK API.
- The committed `compression.level=6` descriptor is documentation of the actual applied level; it
  is not a knob that changes the codec output.
- If a genuinely tunable compression level is ever required, the codec must move off
  `GZIPOutputStream` to an API that accepts a level (for example a level-configurable ZSTD adapter,
  per ADR 0095's requirement that a production compression step use the algorithm and level pinned
  by the policy), and that change requires a new decision and new physical/reversible evidence.

## Consequences

- The COMPRESS stage is deterministic: every framed GZIP member is produced at level 6, so
  round-trip and physical-evidence checks are stable for the same input.
- No configuration path exists to change the compression ratio of the GZIP codec; performance
  tuning of the COMPRESS stage cannot vary the level and must not pretend otherwise.
- The committed manifest's `compression.level` is trustworthy (it matches the real applied level)
  but should be read as a recorded fact, not a runtime parameter.
- Future DEDUP compatibility keys (ADR 0095 §2) reference "compression format and level"; for GZIP
  that level is always 6, which simplifies but also fixes the compatibility dimension.

## Alternatives considered

### Treat `compression.level` as a tunable policy parameter

Rejected. `GZIPOutputStream` has no level constructor (javap-verified), so no configuration value
can change the JDK-applied level. Recording the value as tunable would create a false promise and a
manifest/policy value that cannot affect output.

### Switch to a level-configurable codec solely to enable tuning

Rejected for the initial COMPRESS subset. The physical GZIP codec is implemented and
remote-validated GREEN; introducing a new codec to gain level tuning has no requirement-backed
benefit and would invalidate the committed reversible evidence. A level-configurable codec is only
pursued if a new requirement explicitly demands tunable compression.

## Evidence

- `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S1-001.md` (2026-08-14): COMPRESS/DECOMPRESS
  remote-validated GREEN on `paperboy@192.168.5.157` (Java 21) with both runners
  (`TransformCompressWebTestClientRequirementsCucumberTest` 1/1,
  `TransformCompressAwsCliRequirementsCucumberTest` 1/1).
- Physical framed-GZIP evidence: whole-object artifact 38528 bytes with big-endian length prefix
  `0x0256` then RFC-1952 GZIP magic `1f8b`; independent decompression of 64 framed members yields
  exactly 4194304 bytes with SHA-256
  `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45` matching the committed
  `compression.decodedChecksum`.
- `javap`-verified: `GZIPOutputStream` has no level constructor; applied level is the fixed JDK
  default 6.

## Related Requirements

- `REQ-TRANSFORM-001` — shared feature
  `s3-reactive-api-adapter/src/test/features/requirements/storage-policy-transform-round-trip.feature`,
  COMPRESS example, status tag `@partial` (only the COMPRESS subset is validated; CRYPT, EC, and all
  combinations remain `@not-implemented`).

## Related ADRs

- ADR 0095 — manifest-authoritative reversible storage-transform composition (COMPRESS contract,
  schema-2-recorded COMPRESS descriptor (schema-4 authority planned/@not-implemented under
  REQ-TRANSFORM-005), DEDUP compatibility key).
