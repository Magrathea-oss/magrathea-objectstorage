@business-need @requirement @s3-api @single-node @storage-engine @g07 @versioning
Business Need: Durable S3 object multi-versioning, delete markers, and version-specific tagging
  As an S3 client and storage operator,
  I want PutBucketVersioning, GetBucketVersioning, PutObject, GetObject, HeadObject, DeleteObject,
  DeleteObjects, ListObjectVersions, PutObjectTagging, GetObjectTagging, and DeleteObjectTagging
  to enforce full S3 object multi-versioning semantics on the durable storage-engine backend
  and survive full server restarts without payload duplication.

  @REQ-S3-G07-VER-001 @functional-requirement @non-functional-requirement @versioning @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: PutBucketVersioning Enabled assigns persistent version IDs, preserves historical bytes, and lists all versions across restart
    Given a live storage-engine Object Storage server for S3 object versioning
    When the client enables bucket versioning via PutBucketVersioning and stores two versions of "docs/report.txt" via PutObject and restarts the server
    Then GetBucketVersioning reports Enabled and current GetObject and HeadObject return version 2 with its x-amz-version-id
    And GetObject and HeadObject with versionId for version 1 return the exact version 1 bytes and metadata
    And ListObjectVersions returns both versions with IsLatest true for version 2 and false for version 1

  @REQ-S3-G07-VER-002 @functional-requirement @non-functional-requirement @versioning @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: DeleteObject inserts Delete Markers, hides current key, preserves historical versions, and restores previous version when Delete Marker is removed
    Given a live storage-engine Object Storage server for S3 object versioning
    When the client stores two versions of "docs/lifecycle.txt", executes versionless DeleteObject to create a Delete Marker, and restarts the server
    Then ListObjectsV2 hides "docs/lifecycle.txt" and unversioned GetObject and HeadObject return 404 with x-amz-delete-marker true
    And version-targeted GetObject on the Delete Marker returns 405 MethodNotAllowed while historical version reads still succeed
    And ListObjectVersions exposes the DeleteMarker as IsLatest true alongside both historical versions
    And deleting the Delete Marker by versionId restores version 2 as the current readable object across restart

  @REQ-S3-G07-VER-003 @functional-requirement @non-functional-requirement @versioning @tagging @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: PutObjectTagging, GetObjectTagging, and DeleteObjectTagging isolate tags per versionId and reject unknown versions or Delete Markers
    Given a live storage-engine Object Storage server for S3 object versioning
    When the client applies distinct tags via PutObjectTagging to version 1 and version 2 of "docs/tagged.txt" and restarts the server
    Then GetObjectTagging returns isolated tags for each versionId and DeleteObjectTagging clears only the targeted version
    And version-specific tagging fails with 404 NoSuchVersion for unknown versionIds and 405 MethodNotAllowed for Delete Markers

  @REQ-S3-G07-VER-004 @functional-requirement @non-functional-requirement @versioning @object-lock @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: Batch DeleteObjects with VersionId, Object Lock protection, Suspended versioning, and BucketNotEmpty enforcement work end-to-end across restart
    Given a live storage-engine Object Storage server for S3 object versioning
    When the client runs batch DeleteObjects with real, absent, and Legal-Hold-protected VersionIds, suspends bucket versioning, and restarts the server
    Then DeleteObjects permanently removes the unlocked version, reports NoSuchVersion for the absent version, and reports AccessDenied for the locked version
    And PutObject while versioning is Suspended assigns versionId null while preserving historical UUID versions
    And DeleteBucket rejects deletion with 409 BucketNotEmpty while any object version or Delete Marker remains
