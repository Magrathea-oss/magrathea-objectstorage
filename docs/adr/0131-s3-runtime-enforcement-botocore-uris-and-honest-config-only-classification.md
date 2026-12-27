# ADR 0131: S3 Runtime Enforcement, Botocore Wire Contracts, and Honest Config-Only Classification

- **Status:** Accepted
- **Date:** 2026-12-27
- **Scope:** G07 (`object-store-domain`, `storage-engine-reactive-application`, `s3-reactive-api-adapter`, `bootstrap-application`, `docs/api-coverage.md`)

## Context

An operation-by-operation audit of all 111 official AWS S3 (`botocore` `service-2.json`) operations against `S3PathRouter` and the handler layer identified three gaps between route/XML persistence and authentic AWS S3 behavior:

1. **Non-canonical HTTP verbs, query parameters, and wire framing** on several extended S3 families (`ListBucket{Analytics,Inventory,Metrics,IntelligentTiering}Configurations` requiring `?list-type` and overwriting single entries instead of canonical `?id=` multi-ID maps; S3 Metadata Tables using invented kebab-case `PUT ?metadata-config` instead of `POST/GET/DELETE ?metadataConfiguration`, `POST/GET/DELETE ?metadataTable`, `PUT ?metadataInventoryTable`, `PUT ?metadataJournalTable`; `CreateSession` lacking canonical `GET /{bucket}?session` and `<Credentials>` fields; `ListDirectoryBuckets` returning general-purpose buckets; `WriteGetObjectResponse` lacking `POST /WriteGetObjectResponse`; and `SelectObjectContent` returning plain XML instead of binary AWS EventStream frames).
2. **Local S3 capabilities persisted on `BucketConfig` without runtime enforcement** (`PutBucketEncryption` not encrypting object bytes at rest unless static security YAML `defaultSseS3` was set; `PutBucketOwnershipControls` `BucketOwnerEnforced` not rejecting `PutBucketAcl` / `PutObjectAcl` with `400 AccessControlListNotSupported`; `PutPublicAccessBlock` not enforcing `BlockPublicAcls`, `IgnorePublicAcls`, and `RestrictPublicBuckets` on ACL/read paths; `PutBucketRequestPayment` `Requester` not enforcing `x-amz-request-payer: requester`; `PutObjectLockConfiguration` default retention not automatically protecting newly uploaded objects; `GLACIER` / `DEEP_ARCHIVE` objects remaining readable via `GetObject` before `RestoreObject`; `PutBucketLogging` not writing Server Access Log objects to `TargetBucket`; and `PutBucketReplication` not replicating writes to local destination buckets).
3. **Inflated `@implemented-and-validated` tags** on 32 operations that configure external AWS Cloud managed services (CloudFront Transfer Acceleration, SNS/SQS/Lambda Event Notifications, CloudWatch Metrics, Storage Class Analysis, S3 Inventory, S3 Intelligent-Tiering cloud tiering, AWS IAM ABAC XML rules, and Amazon S3 Tables Apache Iceberg managed catalogs) where no local cloud execution engine exists.

## Decision

1. **Canonical `botocore` HTTP/URI & Binary Framing Alignment (preserving legacy route aliases where existing tests rely on them):**
   - Route `GET /{bucket}?{analytics|inventory|metrics|intelligent-tiering}` without `id` to `List*` and with `?id={id}` (or legacy `analyticsId`/`inventoryId`) to `Get*`/`Put*`/`Delete*`, backed by multi-ID maps in pure-domain `BucketConfig`.
   - Map canonical S3 Metadata Tables routes `POST/GET/DELETE /{bucket}?metadataConfiguration`, `POST/GET/DELETE /{bucket}?metadataTable`, `PUT/GET /{bucket}?metadataInventoryTable`, and `PUT/GET /{bucket}?metadataJournalTable`.
   - Map canonical `GET /{bucket}?session` (`CreateSession`) verifying bucket existence and returning `<CreateSessionResult><Credentials><SessionToken><SecretAccessKey><AccessKeyId><Expiration>`, and filter `ListDirectoryBuckets` strictly by `Bucket::directoryBucket` (detected on `CreateBucket` via `<Type>Directory</Type>` or `--x-s3` suffix) while `ListBuckets` returns general-purpose buckets.
   - Map canonical `POST /WriteGetObjectResponse` echoing `x-amz-request-route` and `x-amz-request-token` alongside computed MD5 `ETag`.
   - Encode `SelectObjectContent` responses using `AwsEventStreamEncoder` (`application/octet-stream` binary AWS EventStream frames with big-endian prelude + CRC32 and message CRC32 for `Records`, `Stats`, and `End`, supporting `SELECT` column projection, `WHERE` predicates, and `LIMIT`).
2. **Real Runtime Enforcement for Local S3 Capabilities:**
   - Wire `BucketConfig.getEncryptionConfiguration()` into `S3ServerSideEncryptionWebFilter` + `LocalS3KeyManagementService` so `PutBucketEncryption` encrypts uploaded payloads at rest on disk (`MAGSSE1`/`MAGSSE2` AES-256-GCM envelopes, zero plaintext on disk, plaintext MD5 `ETag` and `Content-Length`, transparent decryption on `GetObject` surviving restart and `DeleteBucketEncryption`).
   - Enforce `BucketOwnerEnforced` (`400 AccessControlListNotSupported` on `PutBucketAcl`, `PutObjectAcl`, and non-owner inline `PutObject` ACLs) and `PublicAccessBlock` (`BlockPublicAcls`, `IgnorePublicAcls`, `BlockPublicPolicy`, `RestrictPublicBuckets`).
   - Enforce `RequestPayment` (`Requester`) across data-plane bucket/object operations (`403 AccessDenied` without `x-amz-request-payer: requester`, `x-amz-request-charged: requester` when present).
   - Apply bucket default `BucketObjectLockConfiguration` retention automatically on `PutObject`, `CopyObject`, and `CompleteMultipartUpload`.
   - Enforce `403 InvalidObjectState` on `GetObject` for `GLACIER` and `DEEP_ARCHIVE` objects until an unexpired `RestoreObject` state exists, then emit `x-amz-restore: ongoing-request="false", expiry-date="..."` on `GetObject` and `HeadObject`.
   - Deliver real S3 Server Access Log objects into `TargetBucket`/`TargetPrefix` when `PutBucketLogging` is enabled, and replicate object writes into local destination buckets (`COMPLETED` on source, `REPLICA` on destination) when `PutBucketReplication` is enabled.
3. **Honest `@config-only` Reclassification:**
   - Split the 32 external AWS Cloud service configuration operations into dedicated `@config-only` Gherkin scenarios (`REQ-S3-G07-007` and `REQ-S3-G07-008`, plus `REQ-DUR-004` notification) so `docs/api-coverage.md` truthfully reports `74 implemented-and-validated`, `5 partial`, and `32 config-only` across the 111-operation S3 inventory.

## Consequences

- Every operation marked `implemented-and-validated` in `docs/api-coverage.md` now has real, Story-BDD-verified runtime behavior and restart durability on `storage-engine`, with zero fake runtime claims.
- Real AWS SDK / `botocore` clients can invoke extended configuration endpoints, S3 Express sessions, Object Lambda responses, and binary EventStream `SelectObjectContent` using standard AWS wire conventions.
