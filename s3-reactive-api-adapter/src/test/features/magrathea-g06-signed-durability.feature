@business-need @requirement @magrathea @g06 @s3-api @storage-engine @durability
Feature: G06 Signed S3 single, multipart, abort, delete, metadata, and process restart verification

  @REQ-G06-001 @functional-requirement @non-functional-requirement @implemented-and-validated
  Scenario: Real SigV4 signed client verifies single and multipart bytes, metadata, retry, abort/delete isolation, and survival across full server restart
    Given a real storage-engine Object Storage server with SigV4 security enabled on a temporary persistent root
    When a real SigV4 signed client creates a bucket, writes and retries a single object with custom metadata, completes a 2-part multipart upload, aborts a partial multipart upload, and deletes a temporary object
    Then signed reads verify exact SHA-256 bytes and metadata before restart while aborted and deleted objects return 404
    When the Object Storage server is fully stopped and restarted on the same storage root
    Then signed reads after restart verify identical SHA-256 bytes and metadata for both single and multipart objects and aborted or deleted objects remain 404
