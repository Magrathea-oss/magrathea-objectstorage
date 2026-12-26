@business-need @requirement @s3-api @single-node @storage-engine @g07 @bucket-lifecycle @versioning
Business Need: Versioned S3 bucket lifecycle expiration (NoncurrentVersionExpiration, Delete Markers, ExpiredObjectDeleteMarker, and AbortIncompleteMultipartUpload)
  As an S3 operator running versioned buckets on storage-engine,
  I want scheduled lifecycle maintenance to insert Delete Markers for expired current versions,
  permanently expire due noncurrent versions while respecting Object Lock,
  clean up sole-remaining ExpiredObjectDeleteMarkers, and abort expired incomplete multipart uploads
  across full server restarts.

  @REQ-S3-G07-LIFE-001 @functional-requirement @non-functional-requirement @bucket-lifecycle @versioning @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: Versioned lifecycle maintenance expires current versions via Delete Marker, removes due noncurrent versions, cleans up sole Delete Markers, and aborts expired multipart uploads across restart
    Given a live storage-engine Object Storage server for versioned lifecycle enforcement at UTC clock "2027-01-10T12:00:00Z"
    When the client enables versioning, uploads v1 and v2 of "logs/app.log", initiates a multipart upload for "logs/stale.bin", configures lifecycle rules (Expiration Days, NoncurrentVersionExpiration, ExpiredObjectDeleteMarker, AbortIncompleteMultipartUpload), and restarts with UTC clock advanced by 3 days
    Then the first versioned lifecycle pass permanently expires v1, inserts a Delete Marker for current v2, and aborts the stale multipart upload
    And a subsequent pass after advancing 3 more days expires noncurrent v2 and then removes the sole-remaining ExpiredObjectDeleteMarker
