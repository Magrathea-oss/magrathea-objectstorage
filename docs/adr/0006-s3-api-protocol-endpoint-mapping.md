# 6. S3 API protocol endpoint mapping

Date: 2026-05-21

## Status

Accepted as a historical endpoint-mapping inventory (2026-05-21). The Phase A–E `completed`/`Implemented` labels below record route/endpoint mapping at that time; they do not establish current support, durable behavior, AWS CLI compatibility, or semantic S3 conformance. ADR 0018 supersedes any route-count completion interpretation. Use shared Gherkin plus the generated `docs/api-coverage.md` for current operation status and qualifying evidence. The implementation-rule reference to updating `PLAN.md` is historical and superseded by the current documentation authority; do not update that legacy file.

## Context

AWS S3 provides 111 REST API operations. The implementation is split into phases covering core CRUD, CLI-baseline compatibility, object metadata/tagging/ACL, bucket configuration APIs, multipart upload, analytics, and advanced operations.

## Decision

### Phase A — CLI-Baseline Compatibility (completed)

| Operation | Endpoint | Status |
|-----------|----------|--------|
| ListObjectsV2 | GET /{bucket}?list-type=2 | ✅ Implemented |
| CopyObject | PUT /{bucket}/{key} x-amz-copy-source | ✅ Implemented |
| DeleteObjects | POST /{bucket}?delete | ✅ Implemented |
| GetBucketLocation | GET /{bucket}?location | ✅ Implemented |
| GetBucketVersioning | GET /{bucket}?versioning | ✅ Implemented |
| PutBucketVersioning | PUT /{bucket}?versioning | ✅ Implemented |
| ListObjectVersions | GET /{bucket}?versions | ✅ Implemented |

### Phase B — Object Metadata, Tagging, and ACL (completed)

| Operation | Endpoint | Status |
|-----------|----------|--------|
| GetObjectAcl | GET /{bucket}/{key}?acl | ✅ Implemented |
| PutObjectAcl | PUT /{bucket}/{key}?acl | ✅ Implemented |
| GetObjectTagging | GET /{bucket}/{key}?tagging | ✅ Implemented |
| PutObjectTagging | PUT /{bucket}/{key}?tagging | ✅ Implemented |
| DeleteObjectTagging | DELETE /{bucket}/{key}?tagging | ✅ Implemented |
| GetObjectAttributes | GET /{bucket}/{key}?attributes | ✅ Implemented |
| GetBucketAcl | GET /{bucket}?acl | ✅ Implemented |
| PutBucketAcl | PUT /{bucket}?acl | ✅ Implemented |
| GetBucketTagging | GET /{bucket}?tagging | ✅ Implemented |
| PutBucketTagging | PUT /{bucket}?tagging | ✅ Implemented |
| DeleteBucketTagging | DELETE /{bucket}?tagging | ✅ Implemented |

### Phase C — Multipart Upload (completed)

| Operation | Endpoint | Status |
|-----------|----------|--------|
| CreateMultipartUpload | POST /{bucket}/{key}?uploads | ✅ Implemented |
| UploadPart | PUT /{bucket}/{key}?uploadId=...&partNumber=... | ✅ Implemented |
| UploadPartCopy | PUT /{bucket}/{key}?uploadId=...&partNumber=... + x-amz-copy-source | ✅ Implemented |
| CompleteMultipartUpload | POST /{bucket}/{key}?uploadId=... | ✅ Implemented |
| AbortMultipartUpload | DELETE /{bucket}/{key}?uploadId=... | ✅ Implemented |
| ListMultipartUploads | GET /{bucket}?uploads | ✅ Implemented |
| ListParts | GET /{bucket}/{key}?uploadId=... | ✅ Implemented |

### Phase D — Bucket Configuration APIs (completed)

| Area | Status |
|------|--------|
| CORS | ✅ GetBucketCors, PutBucketCors, DeleteBucketCors |
| Lifecycle | ✅ GetBucketLifecycle, PutBucketLifecycle, DeleteBucketLifecycle |
| Policy | ✅ GetBucketPolicy, PutBucketPolicy, DeleteBucketPolicy |
| Encryption | ✅ GetBucketEncryption, PutBucketEncryption, DeleteBucketEncryption |
| Logging | ✅ GetBucketLogging, PutBucketLogging, DeleteBucketLogging |
| Website | ✅ GetBucketWebsite, PutBucketWebsite, DeleteBucketWebsite |
| Notification | ✅ GetBucketNotification, PutBucketNotification, DeleteBucketNotification |
| Replication | ✅ GetBucketReplication, PutBucketReplication, DeleteBucketReplication |
| Ownership Controls | ✅ GetBucketOwnershipControls, PutBucketOwnershipControls, DeleteBucketOwnershipControls |
| Public Access Block | ✅ GetPublicAccessBlock, PutPublicAccessBlock, DeletePublicAccessBlock |
| Accelerate | ✅ GetBucketAccelerateConfiguration, PutBucketAccelerateConfiguration, DeleteBucketAccelerateConfiguration |
| Request Payment | ✅ GetBucketRequestPayment, PutBucketRequestPayment, DeleteBucketRequestPayment |

### Phase E — Analytics, Inventory, Metrics, Intelligent-Tiering (completed)

| Area | Operations | Status |
|---|---|---|
| Analytics | GetBucketAnalyticsConfiguration, PutBucketAnalyticsConfiguration, DeleteBucketAnalyticsConfiguration, ListBucketAnalyticsConfigurations | ✅ Implemented |
| Inventory | GetBucketInventoryConfiguration, PutBucketInventoryConfiguration, DeleteBucketInventoryConfiguration, ListBucketInventoryConfigurations | ✅ Implemented |
| Metrics | GetBucketMetricsConfiguration, PutBucketMetricsConfiguration, DeleteBucketMetricsConfiguration | ✅ Implemented |
| Intelligent-Tiering | GetBucketIntelligentTieringConfiguration, PutBucketIntelligentTieringConfiguration, DeleteBucketIntelligentTieringConfiguration | ✅ Implemented |

### Phase F — Advanced / Specialized Operations (not started)

### Implementation Rule

Per ogni nuova operazione:
1. RouterFunction route in s3-api
2. AWS S3 terminology in domain/application DTOs
3. Jackson 3 XML annotations per XML response/request records
4. Cucumber feature scenarios (success + failure)
5. AWS CLI coverage in test-aws-cli.sh
6. Update PLAN.md coverage table
7. Update ARC42 and ADRs se introduce nuove decisioni architetturali

### Domain / Application / Test Requirement

- Domain: value objects / aggregates per nuovi concetti di dati
- Application: service methods in BucketService/ObjectService, DTO records
- Tests: almeno 1 success + 1 failure scenario per operazione
- AWS CLI failure tests per ogni errore documentato

## Consequences

**Positive**: phased approach delivers working S3 API quickly, priorities based on AWS CLI common usage
**Negative**: phase 2/3 operations not available until implemented
