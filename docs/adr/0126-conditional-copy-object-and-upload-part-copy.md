# ADR 0126: Conditional CopyObject, Conditional UploadPartCopy, and Versioned Copy-Source Selection

- **Status:** Accepted
- **Date:** 2026-12-27
- **Scope:** G07 (`s3-reactive-api-adapter`, `bootstrap-application`)
- **Supersedes:** ADR 0117 (`0117-conditional-copyobject-fails-closed.md`)

## Context

ADR 0117 previously rejected `x-amz-copy-source-if-match`, `x-amz-copy-source-if-none-match`, `x-amz-copy-source-if-modified-since`, and `x-amz-copy-source-if-unmodified-since` with `501 NotImplemented` until durable object versioning and consistent source metadata existed. With ADR 0125 delivering durable multi-versioning on `storage-engine`, `CopyObject` and `UploadPartCopy` can now evaluate conditional source predicates and resolve historical `x-amz-copy-source` version selectors.

## Decision

1. **Version-Aware `x-amz-copy-source` Decoding (`S3WebSupport.decodeCopySourceWithVersion`):**
   - Parse `/bucket/key` and `/bucket/key?versionId=<v>` cleanly, URL-decoding path segments and `versionId` separately.
   - When `versionId` is supplied, resolve the exact version entry via `ReactiveObjectService.getObjectVersion` and stream its bytes via `getIntegrityVerifiedVersionWithContent`, returning `x-amz-copy-source-version-id: <v>`.
   - Reject a Delete Marker source with `400 InvalidRequest` and an absent `versionId` with `404 NoSuchVersion`.
2. **AWS S3 Conditional Copy-Source Evaluation (`S3WebSupport.evaluateCopySourceConditions`):**
   - Evaluate all four headers against the resolved source object/version ETag and LastModified timestamp before mutating the destination or multipart part:
     - `x-amz-copy-source-if-match` (overrides `if-unmodified-since` when present) -> `412 PreconditionFailed` on mismatch.
     - `x-amz-copy-source-if-unmodified-since` -> `412 PreconditionFailed` if `lastModified > since`.
     - `x-amz-copy-source-if-none-match` (overrides `if-modified-since` when present, supports `*` and ETag lists) -> `412 PreconditionFailed` on match.
     - `x-amz-copy-source-if-modified-since` -> `412 PreconditionFailed` if `lastModified <= since`.
   - Support both RFC-1123 HTTP dates and ISO-8601 instants; fail closed with `400 InvalidArgument` on malformed date headers.

## Consequences

- `CopyObject` and `UploadPartCopy` now enforce full AWS S3 conditional copy semantics and version-targeted copies without overwriting destinations or existing parts when predicates fail.
- Upgrades `CopyObject`, `UploadPartCopy`, `ListParts`, `DeleteObjects`, `ListObjectVersions`, `GetObjectAttributes`, `GetObjectTagging`, `PutObjectTagging`, `PutObjectLockConfiguration`, and `GetObjectLockConfiguration` out of `partial` in `docs/api-coverage.md`.
