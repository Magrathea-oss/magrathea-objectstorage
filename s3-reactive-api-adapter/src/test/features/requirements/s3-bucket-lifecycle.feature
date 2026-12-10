@requirement @phase-5 @s3-compatibility
Business Need: DeleteBucket follows S3 empty-bucket lifecycle semantics
  As an S3-compatible client using the storage-engine backend through WebTestClient or the AWS CLI,
  I want DeleteBucket to remove an empty bucket and reject a bucket that still contains an object,
  So that bucket deletion never hides or orphans data and clients receive the documented S3 outcome.

  This shared requirement is exercised through the storage-engine profile and S3 API. The WebTestClient
  runner and AWS CLI runner select the same scenarios; runner-specific transport handling stays in glue.
  The non-empty case verifies both the BucketNotEmpty service error and that the original object remains
  readable with byte-exact content after the rejected deletion.

  Rule: DeleteBucket removes an empty bucket and rejects a bucket containing a visible object

    @implemented-and-validated @REQ-S3-008-A @functional-requirement @s3-api @bucket-lifecycle @webclient-required @awscli-required
    Scenario: DeleteBucket removes an empty bucket and HeadBucket reports it absent
      Given bucket "delete-empty-bucket" exists
      When DeleteBucket is requested for bucket "delete-empty-bucket"
      Then the response status is 204
      When HeadBucket is requested for bucket "delete-empty-bucket"
      Then the response status is 404

    @implemented-and-validated @REQ-S3-008-B @functional-requirement @s3-api @bucket-lifecycle @webclient-required @awscli-required
    Scenario: DeleteBucket rejects a non-empty bucket without losing its object
      Given bucket "delete-nonempty-bucket" exists
      And object "records/preserved.txt" is stored in bucket "delete-nonempty-bucket" with body "retain-this-object"
      When DeleteBucket is requested for bucket "delete-nonempty-bucket"
      Then the response status is 409
      And the service error code is "BucketNotEmpty"
      Then object "records/preserved.txt" in bucket "delete-nonempty-bucket" remains readable with body "retain-this-object"
