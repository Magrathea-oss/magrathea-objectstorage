@business-need @requirement @s3-api @single-node @storage-engine @g07 @cors
Business Need: Full S3 CORS browser contract across explicit, subdomain, and wildcard origins, all five methods, and credential boundaries
  As a browser-based S3 client,
  I want PutBucketCors, GetBucketCors, DeleteBucketCors, OPTIONS preflights, and actual S3 responses
  to enforce ordered rules across explicit, subdomain wildcard, and global wildcard origins,
  all five S3 methods (GET, PUT, HEAD, POST, DELETE), multi-header S3 request headers,
  and strict credential boundaries across full server restarts on storage-engine.

  @REQ-S3-G07-CORS-001 @functional-requirement @non-functional-requirement @cors @browser-credentials @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: PutBucketCors, GetBucketCors, and browser preflight and actual exchanges enforce the complete S3 CORS contract across restart
    Given a live storage-engine Object Storage server for full S3 CORS verification
    When the client installs ordered explicit, subdomain-wildcard, and global-wildcard CORS rules covering all five S3 methods and restarts the server
    Then GetBucketCors returns the exact persisted ordered rules after restart
    And preflight and actual exchanges verify all five methods, documented multi-header S3 requests, credentialed origins, wildcard non-credentialed origins, and denied origins without leaking permission headers
