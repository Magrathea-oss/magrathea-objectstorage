# ADR 0146: Pipeline `parameterHash` Interchangeability, Separate All-YAML Configurations, Complete S3 Tables Governance APIs, and Strict WORM `LegalHold` Separation

- **Status:** Accepted
- **Date:** 2026-12-30
- **Bounded Contexts:** `storage-engine`, `s3-reactive-api-adapter`, `webdav-reactive-api-adapter`, `samba-vfs-gateway-grpc-adapter`, `s3tables-reactive-api-adapter`, `admin-api-adapter`, `bootstrap-application`, `magrathea-ui`
- **Related ADRs:** ADR 0014, ADR 0016, ADR 0095, ADR 0121, ADR 0123, ADR 0124, ADR 0135, ADR 0139, ADR 0142

## Context

An independent external review and direct product architecture requirements identified five concrete gaps across runtime semantics, configuration hygiene, and technical documentation:

1. **Improper Coupling Between Cooperative File Locks and Regulatory S3 `LegalHold`:** `WebDavReactiveHandler` (`LOCK` / `UNLOCK`) and `SambaVfsGatewayServiceImpl` were invoking `objectService.putObjectLegalHold(..., LegalHold.apply())` and `putObjectRetention(...)` when acquiring temporary cooperative file locks, and `LegalHold.remove(...)` upon `UNLOCK` — creating a semantic hazard where a temporary WebDAV/SMB unlock could strip a genuine regulatory WORM hold. In addition, `LegalHoldCommand` did not reject malformed `<Status>` values fail-closed (`"ON"` or `"OFF"` only), `S3ObjectMetadataHandler` did not invoke `S3WebSupport.validateDataPlaneAccess` (`s3:GetObjectLegalHold` / `s3:PutObjectLegalHold`) on `?legal-hold`, and `UserWorkspacePage.vue` exposed the Legal Hold toggle even on buckets without WORM Object Lock enabled.
2. **Pipeline Dual Identity & Parameter Interchangeability:** Storage policies were previously keyed only by `StorageClassId`, preventing the engine and operators from recognizing when two differently named Storage Classes (e.g., `ZSTD_ARCHIVE` and a tenant-named `FINANCE_ZSTD_EC42`) share identical physical pipeline parameters and are therefore interchangeable without re-transcoding stored bytes.
3. **Separate YAML File per Pipeline & All-YAML Configuration Standard:** All runtime and application configurations (`application*.yml`, ACL sidecars, developer bootstrap credential receipts) as well as every individual storage pipeline (`storage-policies/<policy-id>.yaml`) must be persisted cleanly in YAML rather than `.properties` files.
4. **Complete AWS `s3tables` Governance & Maintenance Endpoints:** `s3tables-reactive-api-adapter` needed Table Bucket resource policies (`Put/Get/DeleteTableBucketPolicy`), `RenameTable` on `/tables/.../rename`, per-table resource policies (`Put/Get/DeleteTablePolicy`), and maintenance configuration/job-status endpoints (`Put/GetTableMaintenanceConfiguration`, `GetTableMaintenanceJobStatus`) alongside its existing warehouse, namespace, table, CAS `metadata-location`, and `/iceberg/v1` REST catalog routes.
5. **Comprehensive Documentation & Interactive Pipeline YAML Builder:** Both embedded repository documentation (`docs/api-reference.adoc`, 5-language `docs/usermanual/{en,it,es,de,cn}/index.adoc`) and the public portal needed dedicated coverage of every pipeline block (`DEDUP`, `COMPRESS`, `CRYPT`, `ERASURE_CODING`) with a distinct non-background multi-color animated diagram and clickable YAML Storage Class builder, a complete AWS-style API reference for all 111 S3 operations, all 7 Canned ACLs + XML grants, all classical & Post-Quantum cryptographic choices, and the entire S3 Tables / Apache Iceberg Lakehouse block.

## Decision

1. **Strict Isolation of Regulatory S3 WORM `LegalHold` from Cooperative Leases:**
   - Removed all `putObjectLegalHold` and `putObjectRetention` calls from `WebDavReactiveHandler` and `SambaVfsGatewayServiceImpl`. Both sibling adapters now inspect regulatory S3 `LegalHold` and bucket/object WORM `Retention` **read-only** first (denying mutation/unlock when active) and store temporary cooperative leases solely in `x-amz-meta-magrathea-lock-{token,owner,expires}` metadata, keeping `object-store-reactive-application` untouched.
   - Enforced `LegalHoldCommand.isValid()` (`"ON"` or `"OFF"` only -> `400 MalformedXML` fail-closed) and `S3WebSupport.validateDataPlaneAccess` (`s3:GetObjectLegalHold` / `s3:PutObjectLegalHold`) in `S3ObjectMetadataHandler`.
   - Gated the Web UI Legal Hold toggle in `UserWorkspacePage.vue` on `bucketProfiles[currentBucket]?.objectLockEnabled` and bound mutations to `downloaded.versionId`.
2. **Deterministic Pipeline `parameterHash` (`sha256:<64-hex>`) & Separate YAML Policy Files:**
   - Added pure-Java `StoragePolicy.canonicalParameterDescriptor()`, `StoragePolicy.parameterHash()`, and `StoragePolicy.isParameterInterchangeableWith(StoragePolicy)` in zero-dependency `storage-engine-domain`.
   - Extended `StoragePolicyYaml` and `YamlStoragePolicyCatalog` with fail-closed optional `parameterHash` verification on load, `findInterchangeableWith(StorageClassId)`, and `savePolicyToSeparateYamlFile(Path, StoragePolicyId, String, StoragePolicy)`, storing each pipeline in its own `.yaml` file (`plain-streaming.yaml`, `minio-standard.yaml`, `zstd-archive.yaml`, `encrypted-aes-gcm.yaml`, `paranoid-post-quantum.yaml`) and exposing `parameterHash` and `interchangeableStorageClasses` on `/admin/storage-policies*`.
3. **All-YAML Configuration Migration:**
   - Migrated `bootstrap-application` (`application.yml`, `application-developer.yml`, `application-production.yml`) and `admin-api-adapter` (`application.yml`) from `.properties` to YAML, migrated `S3ObjectAclStore` to `.yaml` sidecars (retaining read-only `.properties` fallback for existing data directories), and migrated `S3DeveloperBootstrapInitializer` to `homelab-root-credentials.yaml` (`0600`).
4. **Complete `s3tables` Policy, Rename & Maintenance REST Routes and Full Documentation Suite:**
   - Added Table Bucket policy, Table policy, `/tables/.../rename`, and `/tables/.../maintenance[-job-status]` endpoints to `S3TablesReactiveHandler`.
   - Authored `docs/api-reference.adoc`, expanded all 5 localized User Manuals (`en`, `it`, `es`, `de`, `cn`), and published dedicated interactive Pipeline, S3 Tables, and API/ACL/Cryptography pages on `magrathea-oss.github.io`.

## Consequences

- Regulatory S3 WORM `LegalHold` can never be inadvertently applied, bypassed, or cleared by WebDAV/SMB cooperative file locks or malformed XML requests.
- Distinct Storage Classes sharing identical stage parameters produce identical `sha256:<64-hex>` `parameterHash` digests across both the Java domain engine and the browser WebCrypto YAML editor, allowing safe aliasing and interchangeability without data re-transcoding.
- Every pipeline and runtime configuration file follows a uniform YAML format while preserving zero-dependency domain purity and untouched `object-store-reactive-application` boundaries.
