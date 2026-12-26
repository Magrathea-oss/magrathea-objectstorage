@business-need @requirement @s3-api @single-node @storage-engine @g07 @copy
Business Need: Conditional CopyObject, conditional UploadPartCopy, and versioned copy-source selection
  As an S3 client,
  I want CopyObject and UploadPartCopy to evaluate x-amz-copy-source-if-match,
  x-amz-copy-source-if-none-match, x-amz-copy-source-if-modified-since, and
  x-amz-copy-source-if-unmodified-since per AWS S3 precedence rules and support
  copying specific historical versions via x-amz-copy-source?versionId=<v>
  with full restart durability on storage-engine.

  @REQ-S3-G07-COPY-001 @functional-requirement @non-functional-requirement @integrity @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: CopyObject enforces all four conditional copy-source headers for both failure and success outcomes across restart
    Given a live storage-engine Object Storage server for conditional copy verification
    When the client tests failing and succeeding CopyObject conditions (if-match, if-none-match, if-modified-since, if-unmodified-since, and malformed date) and restarts the server
    Then every failing condition returns 412 PreconditionFailed without modifying the destination and malformed dates return 400 InvalidArgument
    And every satisfied condition copies the exact source bytes and survives server restart

  @REQ-S3-G07-COPY-002 @functional-requirement @non-functional-requirement @multipart @integrity @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: UploadPartCopy enforces all four conditional copy-source headers and preserves existing parts on failure across restart
    Given a live storage-engine Object Storage server for conditional copy verification
    When the client tests failing and succeeding UploadPartCopy conditions, completes the multipart upload, and restarts the server
    Then failing conditions return 412 PreconditionFailed leaving the previous part intact while satisfied conditions copy the part and assemble exact bytes after restart

  @REQ-S3-G07-COPY-003 @functional-requirement @non-functional-requirement @versioning @integrity @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: CopyObject and UploadPartCopy copy a specific historical version via x-amz-copy-source?versionId and reject Delete Markers or unknown versions
    Given a live storage-engine Object Storage server for conditional copy verification
    When the client enables versioning, writes two versions and a Delete Marker, copies version 1 via CopyObject and UploadPartCopy, and restarts the server
    Then both version-targeted copies emit x-amz-copy-source-version-id and persist exact version 1 bytes across restart
    And copying a Delete Marker fails with 400 InvalidRequest while copying an unknown versionId fails with 404 NoSuchVersion
