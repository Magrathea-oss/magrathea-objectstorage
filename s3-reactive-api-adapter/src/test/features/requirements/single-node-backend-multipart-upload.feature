@requirement @single-node-backend @multipart
Business Need: Multipart upload lifecycle against the single-node in-memory backend
  As an S3-compatible client using WebTestClient or the AWS CLI against a single-node
  Magrathea deployment,
  I want CreateMultipartUpload, UploadPart, ListParts, CompleteMultipartUpload,
  AbortMultipartUpload, and ListMultipartUploads to complete a full multipart
  lifecycle against the single-node in-memory backend,
  So that multipart uploads work correctly in single-node/development mode, without
  requiring the storage-engine profile to be active.

  This feature shares the single-node-backend validation scope described in
  single-node-backend-bucket-operations.feature: per ADR-0014, "single-node" is the
  Spring-default profile intended for development and single-node/test deployments,
  not durable production storage; no "storage-engine" profile is active here, so the
  in-memory reactive multipart upload repository is used
  (InMemoryReactiveMultipartUploadRepository). The durability and restart-safety
  of multipart parts under the storage-engine backend is covered separately by
  REQ-S3-002-C in phase-5-s3-semantic-compatibility.feature.

  The AWS CLI runner exercises the full lifecycle (initiate, upload part, list parts,
  complete) as a single end-to-end scenario; the WebTestClient runner validates the
  same lifecycle as finer-grained scenarios per operation. Both cover the same
  requirement (REQ-SINGLENODE-MULTIPART-001).

  Rule: A multipart upload must be initiated, receive uploaded parts, and complete successfully

    @implemented-and-validated @REQ-SINGLENODE-MULTIPART-001 @functional-requirement @s3-api @awscli-required
    Scenario: CreateMultipartUpload, UploadPart, ListParts, and CompleteMultipartUpload form a readable lifecycle via AWS CLI
      Given the S3 API is running with the single-node in-memory backend and no storage-engine profile active
      And bucket "awscli-multipart-bucket" exists
      And an object key "awscli-multipart-key.txt"
      When a multipart upload is initiated via AWS CLI for "awscli-multipart-key.txt"
      Then the AWS CLI exit code is 0
      And the AWS CLI output contains an upload ID
      When part 1 is uploaded via AWS CLI with content "part one body"
      Then the AWS CLI exit code is 0
      And the AWS CLI output contains an ETag
      When the parts are listed via AWS CLI
      Then the AWS CLI exit code is 0
      And the AWS CLI output contains "PartNumber"
      And the AWS CLI output contains "Size"
      And the AWS CLI output contains "ETag"
      When the multipart upload is completed via AWS CLI
      Then the AWS CLI exit code is 0
      And the AWS CLI output contains an ETag
      When the object with key "awscli-multipart-key.txt" is retrieved via S3 API
      Then the response status is 200
      And the content is "part one body"

    @implemented-and-validated @REQ-SINGLENODE-MULTIPART-001 @functional-requirement @s3-api @webclient-required
    Scenario: CreateMultipartUpload returns an upload ID
      Given bucket "test-multipart-bucket" exists
      And an object key "test-key.txt"
      When a multipart upload is initiated via API
      Then the response status is 200
      And the initiate response contains an upload ID

    @implemented-and-validated @REQ-SINGLENODE-MULTIPART-001 @functional-requirement @s3-api @webclient-required
    Scenario: UploadPart returns an ETag for the uploaded part
      Given bucket "test-multipart-bucket" exists
      And an object key "test-key.txt"
      And a multipart upload is initiated for the bucket
      When a part number 1 is uploaded with content "part1 content"
      Then the response status is 200
      And the upload part response contains an ETag

    @implemented-and-validated @REQ-SINGLENODE-MULTIPART-001 @functional-requirement @s3-api @webclient-required
    Scenario: ListParts reports the uploaded part size and ETag
      Given bucket "test-multipart-bucket" exists
      And an object key "test-key.txt"
      And a multipart upload is initiated for the bucket
      And part number 1 is uploaded
      When the parts are listed
      Then the response status is 200
      And the list parts response contains 1 part
      And the list parts response reports part 1, size 12, and the uploaded ETag

    @implemented-and-validated @REQ-SINGLENODE-MULTIPART-001 @functional-requirement @s3-api @webclient-required
    Scenario: CompleteMultipartUpload publishes the exact uploaded bytes
      Given bucket "test-multipart-bucket" exists
      And an object key "test-key.txt"
      And a multipart upload is initiated for the bucket
      And part number 1 is uploaded
      When the multipart upload is completed
      Then the response status is 200
      And the complete response contains an ETag
      When the object with key "test-key.txt" is retrieved in bucket "test-multipart-bucket" via S3 API
      Then the response status is 200
      And the content is "test content"

    @REQ-SINGLENODE-MULTIPART-004 @protocol-smoke @webclient-required
    Scenario: Initiate multipart upload to nonexistent bucket
      Given a bucket name "nonexistent-bucket"
      And an object key "test-key.txt"
      When a multipart upload is initiated for nonexistent bucket
      Then the response status is 404

  Rule: CreateMultipartUpload returns an upload ID and registers the in-progress key for listing

    @implemented-and-validated @REQ-SINGLENODE-MULTIPART-007 @functional-requirement @s3-api @awscli-required
    Scenario: CreateMultipartUpload registers the initiated key in ListMultipartUploads through AWS CLI
      Given the S3 API is running with the single-node in-memory backend and no storage-engine profile active
      And bucket "create-multipart-upload-awscli-bucket" exists
      And an object key "records/awscli-created-upload.bin"
      When a multipart upload is initiated via AWS CLI for "records/awscli-created-upload.bin"
      Then the AWS CLI exit code is 0
      And the AWS CLI output contains an upload ID
      When the multipart uploads are listed via AWS CLI
      Then the AWS CLI exit code is 0
      And the AWS CLI output contains object "records/awscli-created-upload.bin"

    @implemented-and-validated @REQ-SINGLENODE-MULTIPART-007 @functional-requirement @s3-api @webclient-required
    Scenario: CreateMultipartUpload registers the initiated key in ListMultipartUploads through WebTestClient
      Given bucket "create-multipart-upload-webclient-bucket" exists
      And an object key "records/webclient-created-upload.bin"
      When a multipart upload is initiated via API
      Then the response status is 200
      And the initiate response contains an upload ID
      When the multipart uploads are listed
      Then the response status is 200
      And the list uploads response contains 1 upload
      And the list uploads response contains object key "records/webclient-created-upload.bin"

    @REQ-SINGLENODE-MULTIPART-005 @protocol-smoke @webclient-required
    Scenario: Upload part to nonexistent upload
      Given bucket "test-multipart-bucket" exists
      And an object key "test-key.txt"
      When an invalid part is uploaded with uploadId "INVALID"
      Then the response status is 404

    @REQ-SINGLENODE-MULTIPART-006 @protocol-smoke @webclient-required
    Scenario: Complete nonexistent multipart upload
      Given bucket "test-multipart-bucket" exists
      And an object key "test-key.txt"
      When a multipart upload is completed with uploadId "INVALID"
      Then the response status is 404

  Rule: AbortMultipartUpload makes an upload terminal and hides it from S3 multipart listings

    @implemented-and-validated @REQ-SINGLENODE-MULTIPART-002 @functional-requirement @s3-api @awscli-required
    Scenario: AbortMultipartUpload hides the upload and ListParts returns NoSuchUpload through AWS CLI
      Given the S3 API is running with the single-node in-memory backend and no storage-engine profile active
      And bucket "awscli-abort-bucket" exists
      And an object key "records/aborted-upload.bin"
      When a multipart upload is initiated via AWS CLI for "records/aborted-upload.bin"
      Then the AWS CLI exit code is 0
      And the AWS CLI output contains an upload ID
      When part 1 is uploaded via AWS CLI with content "retained-part-before-abort"
      Then the AWS CLI exit code is 0
      When the multipart upload is aborted via AWS CLI
      Then the AWS CLI exit code is 0
      When the parts are listed via AWS CLI
      Then the S3 error code is "NoSuchUpload"
      When the multipart uploads are listed via AWS CLI
      Then the AWS CLI exit code is 0
      And the AWS CLI output does not contain object "records/aborted-upload.bin"

    @implemented-and-validated @REQ-SINGLENODE-MULTIPART-002 @functional-requirement @s3-api @webclient-required
    Scenario: AbortMultipartUpload makes ListParts return NoSuchUpload and removes the upload from listings
      Given bucket "abort-verification-bucket" exists
      And an object key "records/aborted-upload.bin"
      And a multipart upload is initiated for the bucket
      And part number 1 is uploaded
      When the multipart upload is aborted
      Then the response status is 204
      When the parts are listed
      Then the response status is 404
      And the multipart XML error code is "NoSuchUpload"
      When the multipart uploads are listed
      Then the response status is 200
      And the list uploads response contains 0 upload

    @implemented-and-validated @REQ-SINGLENODE-MULTIPART-003 @functional-requirement @s3-api @awscli-required
    Scenario: ListMultipartUploads returns the initiated key via AWS CLI
      Given the S3 API is running with the single-node in-memory backend and no storage-engine profile active
      And bucket "awscli-list-uploads-bucket" exists
      And an object key "awscli-list-mp-key.txt"
      When a multipart upload is initiated via AWS CLI for "awscli-list-mp-key.txt"
      Then the AWS CLI exit code is 0
      When the multipart uploads are listed via AWS CLI
      Then the AWS CLI exit code is 0
      And the AWS CLI output contains object "awscli-list-mp-key.txt"

    @implemented-and-validated @REQ-SINGLENODE-MULTIPART-003 @functional-requirement @s3-api @webclient-required
    Scenario: ListMultipartUploads returns the initiated key via WebTestClient
      Given bucket "test-multipart-bucket" exists
      And an object key "list-uploads-key.txt"
      And a multipart upload is initiated for the bucket
      When the multipart uploads are listed
      Then the response status is 200
      And the list uploads response contains 1 upload
      And the list uploads response contains object key "list-uploads-key.txt"
