# ADR 0129: Versioned S3 Bucket Lifecycle Expiration and Incomplete Multipart Upload Abort

- **Status:** Accepted
- **Date:** 2026-12-27
- **Scope:** G07 (`object-store-domain`, `s3-reactive-api-adapter`, `bootstrap-application`)

## Context

`LocalS3LifecycleExpirationTask` previously enforced date/age expiration only for current objects in unversioned buckets without Object Lock, leaving versioned lifecycle rules (`NoncurrentVersionExpiration`, current-version Delete Marker insertion, `ExpiredObjectDeleteMarker`, and `AbortIncompleteMultipartUpload`) unimplemented.

## Decision

1. **Pure Domain Lifecycle Policy Extensions (`object-store-domain`):**
   - Extend `BucketLifecycleConfiguration.Expiration` with optional `expiredObjectDeleteMarker`.
   - Extend `LifecycleExpirationPolicy` (zero framework imports) with pure UTC-midnight-aligned predicates: `isNoncurrentVersionExpired`, `isExpiredObjectDeleteMarkerRule`, and `isIncompleteMultipartUploadExpired`.
2. **S3 XML Command & Query Serialization (`s3-reactive-api-adapter`):**
   - Persist and serialize `<ExpiredObjectDeleteMarker>` alongside `<Days>`, `<Date>`, `<NoncurrentVersionExpiration>`, and `<AbortIncompleteMultipartUpload>`.
3. **Calendar-Owned Versioned Lifecycle Task (`LocalS3VersionedLifecycleTask`, order 45):**
   - On versioned buckets, current-version `Expiration` inserts a Delete Marker rather than erasing bytes.
   - `NoncurrentVersionExpiration` permanently removes noncurrent versions whose age since being superseded exceeds `NoncurrentDays`, while respecting Object Lock protections.
   - `ExpiredObjectDeleteMarker` removes Delete Markers that are the sole remaining version for a key.
   - `AbortIncompleteMultipartUpload` aborts active multipart uploads exceeding `DaysAfterInitiation` and cleans up their part artifacts.

## Consequences

- Closes versioned lifecycle enforcement and upgrades `PutBucketLifecycleConfiguration`, `GetBucketLifecycleConfiguration`, `PutBucketLifecycle`, `GetBucketLifecycle`, `DeleteBucketLifecycle`, and `ListObjectsV2` to `implemented-and-validated`.
- Retains existing `LocalS3LifecycleExpirationTask` unversioned behavior unchanged.
