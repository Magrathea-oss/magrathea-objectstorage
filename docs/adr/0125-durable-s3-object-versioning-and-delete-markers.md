# ADR 0125: Durable S3 Object Multi-Versioning, Delete Markers, and Version-Specific Tagging

- **Status:** Accepted
- **Date:** 2026-12-26
- **Scope:** G07 (`object-store-domain`, `object-store-reactive-repository-application`, `object-store-reactive-application`, `object-store-reactive-repository-storage-engine-infrastructure`, `s3-reactive-api-adapter`)

## Context

`PutBucketVersioning` previously persisted the bucket's `versioningEnabled` flag while object writes remained single-version (`@config-only`), `ListObjectVersions` returned only one unversioned entry per current key, `DeleteObjects` rejected every selected `VersionId` with `NoSuchVersion`, and version-specific object tagging returned `501 NotImplemented`.

The storage engine already produces an immutable `ManifestId` for every committed upload and never mutates prior manifests during foreground writes (ADRs 0064 and 0073). Multi-versioning can therefore be implemented with zero payload byte duplication by durably indexing version histories over immutable `ManifestId`s and integrating version reachability into the existing filesystem artifact garbage collector.

## Decision

1. **Pure Domain Model (`object-store-domain`):**
   - Introduce framework-free value objects `ObjectVersionEntry` and `DeleteObjectVersionOutcome`.
2. **Optional Reactive Repository Port (`object-store-reactive-repository-application`):**
   - Introduce `S3ObjectVersionRepository`, `NoSuchVersionException`, and `DeleteMarkerMethodNotAllowedException` alongside `ReactiveObjectService` version-aware methods.
3. **Durable Per-Key Version Store & GC Reachability (`object-store-reactive-repository-storage-engine-infrastructure`):**
   - Persist per-key ordered version histories (newest first) under `{storageRoot}/metadata/s3-object-versions/{encoded-bucket}/{encoded-key}.json` via crash-safe `DurableJson` (temp-file + fsync + atomic rename + parent directory fsync).
   - Assign UUID `versionId`s when bucket versioning is `Enabled`, preserve any pre-existing unversioned object as `"null"`, and assign/replace `"null"` when `Suspended` while retaining all historical UUID versions.
   - Maintain a live-manifest reference count index in `S3ObjectVersionStore` and union it with `S3ObjectManifestReferenceStore.liveManifestIdsSnapshot()` in `StorageEngineReactiveS3ObjectRepository.runArtifactMaintenanceNow(...)`, ensuring `FileSystemArtifactGarbageCollector` never reclaims a manifest referenced by any live historical version while still reclaiming manifests permanently removed by `DELETE ?versionId=<v>`.
   - Extend `hasObjectsInBucket` so `DeleteBucket` fails with `409 BucketNotEmpty` while any object version or Delete Marker remains.
4. **S3 HTTP Semantics (`s3-reactive-api-adapter`):**
   - Emit `x-amz-version-id` on `PutObject`, `CopyObject`, `CompleteMultipartUpload`, `GetObject`, and `HeadObject` for versioned keys (remaining absent for buckets where versioning was never enabled).
   - Support `?versionId=<v>` on `GetObject`, `HeadObject`, `DeleteObject`, `PutObjectTagging`, `GetObjectTagging`, and `DeleteObjectTagging`, returning `404 NoSuchVersion` for unknown versions and `405 MethodNotAllowed` with `x-amz-delete-marker: true` when targeting a Delete Marker.
   - Insert Delete Markers on versionless `DeleteObject` / `DeleteObjects` for versioned keys (`x-amz-delete-marker: true`, `x-amz-version-id: <dmId>`), hiding keys from `ListObjects`/`ListObjectsV2` and returning `404 NoSuchKey` + `x-amz-delete-marker: true` on unversioned `GET`/`HEAD` while preserving historical version reads.
   - Permanently remove targeted versions/Delete Markers on `DELETE ?versionId=<v>` and batch `DeleteObjects` (enforcing Object Lock protections), automatically promoting the next surviving version to current when the latest entry or Delete Marker is deleted.
   - Serialize canonical `<Version>` and `<DeleteMarker>` entries in `ListObjectVersions` (`ListVersionsQuery`).

## Consequences

- Eliminates the last `config-only` S3 operation (`PutBucketVersioning`), upgrading versioning and version-specific tagging to full durable semantics on `storage-engine`.
- Zero payload duplication across object versions; historical versions share the existing storage-engine integrity verification (`prepareReadBuffers` + `ManifestAccessFence`) and crash-safe GC reachability.
- Existing unversioned bucket semantics (`x-amz-version-id` absent, single current entry) remain 100% preserved.
- Multi-versioning persistence is currently implemented on the single-node `storage-engine` repository and test in-memory fixture; clustered multi-node Ratis replication of version histories remains a future cluster-protocol extension.
