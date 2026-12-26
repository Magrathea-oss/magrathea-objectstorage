# ADR 0130: Fail-Closed Inverse Transform Damage Verification (REQ-TRANSFORM-003)

- **Status:** Accepted
- **Date:** 2026-12-27
- **Scope:** G08 (`s3-reactive-api-adapter`, `storage-engine-reactive-infrastructure`)

## Context

`REQ-TRANSFORM-003` specifies that damaged compressed frames, absent decrypt key generations, tampered AES-256-GCM authentication tags, fewer than `k` surviving EC shards, and damaged `PARANOID_MODE` shards must all fail closed on `GetObject` without returning corrupt plaintext or mutating the committed manifest, current reference, or healthy sibling objects.

## Decision

- Implement `TransformFailureWebTestClientRequirementsCucumberTest` and `TransformFailureSteps` exercising all 5 `@REQ-TRANSFORM-003` `@webclient` damage scenarios on an isolated `storage-engine` root with SigV4 authentication:
  1. `compressed-frame` (`COMPRESS` / `DECOMPRESS`)
  2. `missing-key-generation` (`CRYPT` / `DECRYPT` across real server restart with empty key provider)
  3. `modified-auth-tag` (`CRYPT` / `DECRYPT` flipping the 16-byte GCM authentication tag)
  4. `insufficient-survivors` (`ERASURE_CODING` 4+2 / `EC_REASSEMBLY` deleting 3 of 6 shards)
  5. `combined-inner-damage` (`PARANOID_MODE` / `DECRYPT` corrupting EC shards)
- Assert in every scenario that `GetObject` fails closed, emits no corrupt plaintext payload, leaves the committed manifest and S3 reference SHA-256 bit-identical, and preserves healthy sibling object reads.

## Consequences

- Closes `REQ-TRANSFORM-003` as `@implemented-and-validated` (`5/5` damage boundaries verified on live `storage-engine`).
- Leaves `REQ-TRANSFORM-002` (future `DEDUP` policy evolution) honestly `@not-implemented`.
