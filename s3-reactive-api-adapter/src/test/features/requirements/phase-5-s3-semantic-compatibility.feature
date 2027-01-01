@requirement @phase-5 @s3-compatibility
Business Need: Phase 5 S3 semantic compatibility — ETag integrity, byte-range retrieval, conditional requests and writes, ListObjectsV2 pagination, bucket/object tagging, GetObjectAttributes, and unsupported-feature classification
  As an S3-compatible client application, AWS CLI user, or developer integrating with Magrathea Object Storage,
  I want PutObject to compute and persist a correct RFC-compliant MD5 ETag, GetObject to honor Range and conditional
  request headers, conditional PutObject writes to respect current ETags and object absence, ListObjectsV2 to page through bucket contents without omissions or duplicates, CopyObject to return
  the destination ETag, bucket and object tagging to preserve their declared round-trip outcomes, reject malformed or over-limit object-tag replacements without replacing committed tags, and refuse version-specific object-tagging requests while version histories remain unsupported, GetObjectAttributes to
  report selected attributes and distinguish missing objects from missing buckets, website configuration APIs to
  preserve their nested S3 document and redirect fields, and declared partial
  or configuration-only capabilities to expose documented responses without implying full enforcement,
  So that existing S3 client libraries and AWS CLI tooling interoperate correctly without modification against
  the Magrathea S3-compatible API.

  This feature is the single source of truth for all Phase 5 S3 semantic compatibility requirements.
  It covers externally observable S3 API behaviors that go beyond basic CRUD: ETag computation and consistency,
  byte-range reads, conditional GET/HEAD semantics, conditional PutObject writes with compare-and-swap and create-if-absent behavior, bounded ListObjectsV2 pagination, multipart ETag format,
  object and bucket tagging persistence, requested GetObjectAttributes ETag/ObjectSize and StorageClass readbacks,
  NoSuchKey and NoSuchBucket outcomes, legacy lifecycle operation projections, bucket website document/redirect configuration write/read/delete,
  and explicit classification
  of unimplemented S3 features.

  Scenario status tags reflect observed validation evidence, while runner tags identify which
  shared scenarios each validation mode must execute. Keep every @REQ-S3-* requirement ID
  unchanged when implementation or validation status changes.

  Validation roles:
    - WebTestClient is a required validation mode for all requirements. The Phase-5 route suite binds
      the S3 RouterFunction and asserts HTTP responses; the separate shared REQ-S3-007-F/G/H lifecycle
      feature uses the bootstrap acceptance runner with a real storage-engine S3 listener and scheduler.
    - AWS CLI validates the shared requirements through `aws s3api` against running servers. It is
      required for multipart ETag/completion scenarios, byte-range reads, conditional requests,
      object-tag read/delete in REQ-S3-006-B/C, storage-engine bucket-tag outcomes in REQ-S3-006-E/F,
      GetObjectAttributes ETag/ObjectSize readback in REQ-S3-011, StorageClass readback in REQ-S3-012,
      missing-key and missing-bucket errors in REQ-S3-013/014, versioning state/configuration in REQ-S3-007-A/B,
      Object Lock absence/configuration readback in C,
      lifecycle absence/configuration readback in D/E, legacy lifecycle operations in REQ-S3-015/016,
      website configuration write/read/delete in REQ-S3-017,
      and lifecycle enforcement in REQ-S3-007-F/G/H, and conditional PutObject writes in REQ-S3-019-A/B/C/D.
    - REQ-S3-002-C additionally uses the dedicated storage-engine application-context restart runner.
      That runner starts the storage-engine profile on a real HTTP listener, closes and recreates its
      Spring application context with the same fresh filesystem root, then validates ListParts through
      the S3 API; it does not substitute a test-only repository for the production adapter.

  Safe identifier conventions for Phase 5 requirement scenarios:
    - ETag values are quoted lowercase 32-character MD5 hex strings for single-part objects,
      for example: "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"
    - Multipart ETags use the format "{md5-of-part-etag-bytes}-{part-count}", for example:
      "b14a7b8ce56f49a5f9aeb8c10a393b26-2"
    - Content-Range values follow RFC 7233: "bytes {first}-{last}/{total}", for example:
      "bytes 0-4/11"

  Requirement summary by capability area:
    | requirement  | capability area   | validation modes                       | tags                                        |
    | REQ-S3-001   | etag              | webclient-required                     | @functional-requirement @s3-api @etag       |
    | REQ-S3-002   | multipart-etag    | webclient-required awscli-required     | @functional-requirement @s3-api @multipart  |
    | REQ-S3-003   | range-get         | webclient-required awscli-required     | @functional-requirement @s3-api @range      |
    | REQ-S3-004   | conditional       | webclient-required awscli-required     | @functional-requirement @s3-api @conditional|
    | REQ-S3-005   | copy-etag         | webclient-required                     | @functional-requirement @s3-api @etag       |
    | REQ-S3-006   | bucket/object-tagging | webclient-required awscli-required    | @functional-requirement @s3-api @tagging    |
    | REQ-S3-007   | versioning/object-lock/lifecycle-expiration | webclient-required; awscli-required (007-A..H) | @partial @config-only @s3-api |
    | REQ-S3-010   | list-objects-v2-pagination | webclient-required awscli-required | @partial @functional-requirement @s3-api @list-objects |
    | REQ-S3-019   | conditional-put-object-write | webclient-required awscli-required | @partial @functional-requirement @s3-api @conditional-write |
    | REQ-S3-011   | object-attributes | webclient-required awscli-required | @functional-requirement @s3-api @object-attributes |
    | REQ-S3-012   | object-attributes | webclient-required awscli-required | @functional-requirement @s3-api @object-attributes @storage-class |
    | REQ-S3-017   | bucket-website-configuration | webclient-required awscli-required | @partial @functional-requirement @s3-api @website |

  Reusable fixture assignments per requirement:
    | requirement  | bucket                    | object key                | body content (ASCII)          | body length |
    | REQ-S3-001   | etag-bucket               | docs/report.pdf           | hello-etag-test               | 15 bytes    |
    | REQ-S3-002-A | multipart-etag-bucket     | uploads/video.mp4         | part-one-data                 | 13 bytes    |
    | REQ-S3-002-B | multipart-etag-bucket     | uploads/dataset.bin       | (two-part upload)             | 2 parts     |
    | REQ-S3-002-C | multipart-restart-bucket  | uploads/restart-check.mp4 | durable-part-content          | 20 bytes    |
    | REQ-S3-003   | range-bucket              | data/sample.txt           | hello world                   | 11 bytes    |
    | REQ-S3-004   | conditional-bucket        | data/config.json          | configuration-file-content    | 26 bytes    |
    | REQ-S3-019   | conditional-write-archive | reports/conditional-write.json | first-write-v1, updated-v2 | 14/10 bytes |
    | REQ-S3-005   | copy-bucket               | originals/photo.jpg       | photo-binary-content-fixture  | 29 bytes    |
    | REQ-S3-006   | tagging-bucket            | docs/report.pdf           | document-body-content         | 21 bytes    |
    | REQ-S3-006-E | tagging-engine-web / tagging-engine-awscli | (bucket-level operation) | environment=staging | n/a |
    | REQ-S3-006-F | tagging-replace-web / tagging-replace-awscli | (bucket-level operation) | environment=staging, project=magrathea | n/a |
    | REQ-S3-007   | versioning-bucket         | (bucket-level operation)  | (none)                        | n/a         |
    | REQ-S3-010   | reports-archive           | reports/2026-01.json etc. | month summary bodies         | 3 keys      |
    | REQ-S3-011   | attributes-archive         | reports/attributes.txt    | attributes test body          | 20 bytes    |
    | REQ-S3-012   | attributes-class-archive  | reports/storage-class.txt | storage class test body       | 23 bytes    |
    | REQ-S3-017   | website-config-web / website-config-awscli | (bucket-level operation) | IndexDocument/Suffix=index.html, ErrorDocument/Key=errors/404.html | n/a |


  Rule: PutObject must compute and return an RFC-compliant ETag as the MD5 hex digest of the object body, enclosed in double quotes

    @implemented-and-validated @REQ-S3-001-A @functional-requirement @s3-api @etag @webclient-required
    Scenario: PutObject of a known payload returns a structurally valid quoted MD5 hex ETag
      Given bucket "etag-bucket" exists
      And an object with key "docs/report.pdf" and content "hello-etag-test"
      When the object is stored via S3 API in bucket "etag-bucket"
      Then the response status is 200
      And the response ETag header is present and enclosed in double quotes
      And the response ETag header is 34 characters long representing 32 lowercase hex digits enclosed in double quotes

    @implemented-and-validated @REQ-S3-001-B @functional-requirement @s3-api @etag @webclient-required
    Scenario: HeadObject for a previously stored object returns the same ETag as the PutObject response
      Given bucket "etag-bucket" exists
      And an object with key "docs/report.pdf" and content "hello-etag-test"
      When the object is stored via S3 API in bucket "etag-bucket"
      Then the response status is 200
      And the response ETag header is saved as "put-object-etag"
      When HEAD request is sent for object "docs/report.pdf" in bucket "etag-bucket"
      Then the response status is 200
      And the response header "ETag" matches the saved ETag value "put-object-etag"


  Rule: Multipart upload parts must be persisted durably and CompleteMultipartUpload must return a multipart ETag in the format "{md5}-{part-count}"

    @implemented-and-validated @REQ-S3-002-A @functional-requirement @s3-api @multipart @etag @webclient-required @awscli-required
    Scenario: UploadPart returns a quoted 32-character MD5 hex ETag for the part body, not a placeholder
      Given bucket "multipart-etag-bucket" exists
      And an object key "uploads/video.mp4"
      And a multipart upload is initiated for the bucket
      When a part number 1 is uploaded with content "part-one-data"
      Then the response status is 200
      And the upload part response ETag is a quoted 32-character lowercase hex string

    @implemented-and-validated @REQ-S3-002-B @functional-requirement @s3-api @multipart @etag @webclient-required @awscli-required
    Scenario: CompleteMultipartUpload for a two-part upload returns a multipart ETag with the "-2" suffix
      Given bucket "multipart-etag-bucket" exists
      And an object key "uploads/dataset.bin"
      And a multipart upload is initiated for the bucket
      And part number 1 is uploaded with content "first-part-data-segment"
      And part number 2 is uploaded with content "second-part-data-segment"
      When the multipart upload is completed with all uploaded parts in order
      Then the response status is 200
      And the complete multipart upload ETag ends with "-2" indicating the two-part composition

    @implemented-and-validated @REQ-S3-002-D @functional-requirement @s3-api @multipart @webclient-required @awscli-required
    Scenario: CompleteMultipartUpload persists an object readable as the ordered concatenation of uploaded parts
      Given bucket "multipart-etag-bucket" exists
      And an object key "uploads/assembled-object.bin"
      And a multipart upload is initiated for the bucket
      And part number 1 is uploaded with content "first-part-data-segment"
      And part number 2 is uploaded with content "second-part-data-segment"
      When the multipart upload is completed with all uploaded parts in order
      Then the response status is 200
      When the S3 GetObject API fetches object "uploads/assembled-object.bin" from bucket "multipart-etag-bucket" without a Range header
      Then the response status is 200
      And the response body is "first-part-data-segmentsecond-part-data-segment"

    @implemented-and-validated @REQ-S3-002-F @functional-requirement @s3-api @multipart @copy @webclient-required @awscli-required
    Scenario: UploadPartCopy copies source object bytes into a multipart upload part
      Given bucket "multipart-etag-bucket" exists
      And object "source/copy-source.txt" is stored in bucket "multipart-etag-bucket" with body "copied-part-body"
      And an object key "uploads/upload-part-copy-object.bin"
      And a multipart upload is initiated for the bucket
      When part number 1 is uploaded by copying object "source/copy-source.txt" from bucket "multipart-etag-bucket"
      Then the response status is 200
      And the upload part copy response ETag is a quoted 32-character lowercase hex string
      When the multipart upload is completed with all uploaded parts in order
      Then the response status is 200
      When the S3 GetObject API fetches object "uploads/upload-part-copy-object.bin" from bucket "multipart-etag-bucket" without a Range header
      Then the response status is 200
      And the response body is "copied-part-body"

    @implemented-and-validated @REQ-S3-002-UPLOADPARTCOPY-RANGE-001 @functional-requirement @integrity @s3-api @multipart @webclient-required @awscli-required
    Scenario Outline: UploadPartCopy stores only the requested source byte range
      Given bucket "multipart-etag-bucket" exists
      And object "source/repeating-ten-byte-pattern.bin" in bucket "multipart-etag-bucket" contains 5242881 bytes of repeating ASCII "abcdefghij"
      And an object key "uploads/ranged-part.bin"
      And a multipart upload is initiated for the bucket
      When part number 1 copies source object "source/repeating-ten-byte-pattern.bin" from bucket "multipart-etag-bucket" with range "<range>"
      Then the response status is 200
      And the upload part copy response ETag equals '"<etag>"'
      When the multipart upload is completed with all uploaded parts in order
      Then the response status is 200
      When the S3 GetObject API fetches object "uploads/ranged-part.bin" from bucket "multipart-etag-bucket" without a Range header
      Then the response status is 200
      And the response body has length <length> and exact UTF-8 text "<expected>"

      Examples:
        | range             | length | expected         | etag                             |
        | bytes=3-9         | 7      | defghij          | 77d7b4cf94a7eae7c232e431f18e60ce |
        | bytes=65530-65545    | 16     | abcdefghijabcdef | 935c392be233fe4344af498a6a539990 |
        | bytes=5242879-5242880 | 2      | ja               | a78c5bf69b40d464b954ef76815c6fa0 |
        | bytes=5242880-5242880 | 1      | a                | 0cc175b9c0f1b6a831c399e269772661 |

    @implemented-and-validated @REQ-S3-002-UPLOADPARTCOPY-RANGE-002 @functional-requirement @integrity @s3-api @multipart @webclient-required @awscli-required
    Scenario Outline: UploadPartCopy rejects malformed or unsatisfiable ranges without replacing a part
      Given bucket "multipart-etag-bucket" exists
      And object "source/repeating-ten-byte-pattern.bin" in bucket "multipart-etag-bucket" contains 5242881 bytes of repeating ASCII "abcdefghij"
      And an object key "uploads/ranged-part.bin"
      And a multipart upload is initiated for the bucket
      And part number 1 is uploaded with content "previous-part-data"
      When part number 1 attempts to copy source object "source/repeating-ten-byte-pattern.bin" from bucket "multipart-etag-bucket" with range "<range>"
      Then the part copy fails with S3 error code "InvalidRange"
      When the multipart upload is completed with all uploaded parts in order
      Then the response status is 200
      When the S3 GetObject API fetches object "uploads/ranged-part.bin" from bucket "multipart-etag-bucket" without a Range header
      Then the response status is 200
      And the response body is "previous-part-data"

      Examples:
        | range                                |
        | bytes=9-3                            |
        | bytes=5242881-5242882                |
        | bytes=0-99999999999999999999999999999 |
        | bytes=0-1,3-4                        |

    @implemented-and-validated @REQ-S3-002-UPLOADPARTCOPY-RANGE-003 @functional-requirement @integrity @s3-api @multipart @webclient-required @awscli-required
    Scenario: UploadPartCopy rejects a byte range for a source that does not exceed five MiB
      Given bucket "multipart-etag-bucket" exists
      And object "source/small.txt" is stored in bucket "multipart-etag-bucket" with body "small data"
      And an object key "uploads/ranged-part.bin"
      And a multipart upload is initiated for the bucket
      And part number 1 is uploaded with content "previous-part-data"
      When part number 1 attempts to copy source object "source/small.txt" from bucket "multipart-etag-bucket" with range "bytes=0-2"
      Then the part copy fails with S3 error code "InvalidRequest"
      When the multipart upload is completed with all uploaded parts in order
      Then the response status is 200
      When the S3 GetObject API fetches object "uploads/ranged-part.bin" from bucket "multipart-etag-bucket" without a Range header
      Then the response status is 200
      And the response body is "previous-part-data"

    @implemented-and-validated @REQ-S3-002-UPLOADPARTCOPY-RANGE-004 @functional-requirement @integrity @s3-api @multipart @webclient-required @awscli-required
    Scenario: UploadPartCopy rejects a byte range at the exact five MiB source-size boundary
      Given bucket "multipart-etag-bucket" exists
      And object "source/exact-five-mib.bin" in bucket "multipart-etag-bucket" contains 5242880 bytes of repeating ASCII "abcdefghij"
      And an object key "uploads/ranged-part.bin"
      And a multipart upload is initiated for the bucket
      And part number 1 is uploaded with content "previous-part-data"
      When part number 1 attempts to copy source object "source/exact-five-mib.bin" from bucket "multipart-etag-bucket" with range "bytes=0-2"
      Then the part copy fails with S3 error code "InvalidRequest"
      When the multipart upload is completed with all uploaded parts in order
      Then the response status is 200
      When the S3 GetObject API fetches object "uploads/ranged-part.bin" from bucket "multipart-etag-bucket" without a Range header
      Then the response status is 200
      And the response body is "previous-part-data"

    @implemented-and-validated @REQ-S3-002-UPLOADPARTCOPY-CONDITION-001 @functional-requirement @integrity @s3-api @multipart @webclient-required @awscli-required
    Scenario Outline: UploadPartCopy fails with PreconditionFailed when a source condition does not hold without replacing an existing part
      Given bucket "multipart-etag-bucket" exists
      And object "source/copy-source.txt" is stored in bucket "multipart-etag-bucket" with body "new-copied-part"
      And an object key "uploads/conditional-part.bin"
      And a multipart upload is initiated for the bucket
      And part number 1 is uploaded with content "previous-part-data"
      When part number 1 is copied from object "source/copy-source.txt" in bucket "multipart-etag-bucket" with source condition "<condition>" value '<value>'
      Then the conditional part copy fails with PreconditionFailed
      When the multipart upload is completed with all uploaded parts in order
      Then the response status is 200
      When the S3 GetObject API fetches object "uploads/conditional-part.bin" from bucket "multipart-etag-bucket" without a Range header
      Then the response status is 200
      And the response body is "previous-part-data"
      When the S3 GetObject API fetches object "source/copy-source.txt" from bucket "multipart-etag-bucket" without a Range header
      Then the response status is 200
      And the response body is "new-copied-part"

      Examples:
        | condition           | value                 |
        | if-match            | "not-the-source-etag" |
        | if-none-match       | *                     |
        | if-modified-since   | 2099-01-01T00:00:00Z  |
        | if-unmodified-since | 2020-01-01T00:00:00Z  |

    @implemented-and-validated @REQ-S3-002-G @functional-requirement @s3-api @multipart @error-semantics @webclient-required
    Scenario: UploadPartCopy with a malformed copy source header returns an InvalidArgument XML error
      Given bucket "multipart-error-bucket" exists
      And an object key "uploads/malformed-copy-source.bin"
      And a multipart upload is initiated for the bucket
      When part number 1 is uploaded by copying with x-amz-copy-source header "not-a-valid-copy-source"
      Then the response status is 400
      And the XML error code is "InvalidArgument"
      And the response body contains "Invalid x-amz-copy-source header"

    @implemented-and-validated @REQ-S3-002-H @functional-requirement @s3-api @multipart @error-semantics @webclient-required
    Scenario: CompleteMultipartUpload with an unknown upload ID returns a NoSuchUpload XML error
      Given bucket "multipart-error-bucket" exists
      And an object key "uploads/missing-upload-id.bin"
      When CompleteMultipartUpload is requested with upload ID "missinguploadid0001" and body "<CompleteMultipartUpload/>"
      Then the response status is 404
      And the XML error code is "NoSuchUpload"

    @implemented-and-validated @REQ-S3-002-I @functional-requirement @s3-api @multipart @error-semantics @webclient-required
    Scenario: CompleteMultipartUpload with malformed XML returns a MalformedXML error
      Given bucket "multipart-error-bucket" exists
      And an object key "uploads/malformed-complete.bin"
      And a multipart upload is initiated for the bucket
      When CompleteMultipartUpload is requested with body "not xml"
      Then the response status is 400
      And the XML error code is "MalformedXML"

    @implemented-and-validated @REQ-S3-002-J @functional-requirement @s3-api @multipart @error-semantics @webclient-required
    Scenario: CompleteMultipartUpload that references a missing part returns an InvalidPart XML error
      Given bucket "multipart-error-bucket" exists
      And an object key "uploads/missing-part-reference.bin"
      And a multipart upload is initiated for the bucket
      And part number 1 is uploaded with content "only-part-body"
      When CompleteMultipartUpload is requested with the following XML:
        """
        <CompleteMultipartUpload><Part><PartNumber>2</PartNumber><ETag>"00000000000000000000000000000000"</ETag></Part></CompleteMultipartUpload>
        """
      Then the response status is 400
      And the XML error code is "InvalidPart"

    @implemented-and-validated @REQ-S3-002-K @functional-requirement @s3-api @multipart @error-semantics @webclient-required
    Scenario: CompleteMultipartUpload after abort returns a NoSuchUpload XML error
      Given bucket "multipart-error-bucket" exists
      And an object key "uploads/aborted-before-complete.bin"
      And a multipart upload is initiated for the bucket
      And part number 1 is uploaded with content "aborted-body"
      When the multipart upload is aborted
      Then the response status is 204
      When CompleteMultipartUpload is requested with body "<CompleteMultipartUpload/>"
      Then the response status is 404
      And the XML error code is "NoSuchUpload"

    @implemented-and-validated @REQ-S3-002-E @functional-requirement @non-functional-requirement @s3-api @multipart @durability @restart-safety @phase5-application-context-restart @application-context-restart-required
    Scenario: Uploaded part bodies survive storage-engine context restart and can be completed into a readable object
      Given the storage-engine profile is active with filesystem root "target/storage-engine-it/REQ-S3-002-E-multipart-part-bodies"
      And bucket "multipart-restart-assembly-bucket" is created through the S3 CreateBucket API
      And a multipart upload is initiated for bucket "multipart-restart-assembly-bucket" and key "uploads/restart-assembled.bin" with the upload ID recorded
      And multipart part number 1 is uploaded with body "restart-first-part-"
      And multipart part number 2 is uploaded with body "restart-second-part"
      When the Spring application context is closed and recreated with the same filesystem root
      And the recorded multipart upload is completed after restart
      Then GetObject for bucket "multipart-restart-assembly-bucket" and key "uploads/restart-assembled.bin" returns body "restart-first-part-restart-second-part"

    @implemented-and-validated @REQ-S3-002-UPLOADPARTCOPY-RANGE-RESTART-001 @functional-requirement @non-functional-requirement @s3-api @multipart @integrity @durability @restart-safety
    Scenario Outline: A ranged UploadPartCopy part survives storage-engine restart and completes with exact bytes
      Given the storage-engine profile is active with a fresh filesystem root under "target/storage-engine-it/REQ-S3-002-range-restart"
      And bucket "multipart-range-restart-bucket" is created through the S3 CreateBucket API
      And object "source/repeating-ten-byte-pattern.bin" in that bucket contains 5242881 bytes of repeating ASCII "abcdefghij"
      And a multipart upload is initiated for bucket "multipart-range-restart-bucket" and key "uploads/ranged-after-restart.bin" with the upload ID recorded
      And part number 1 is copied from "source/repeating-ten-byte-pattern.bin" with source range "bytes=65530-65545" and its ETag is recorded
      When <restart action>
      Then listing multipart uploads for bucket "multipart-range-restart-bucket" includes the recorded upload ID
      And ListParts for the recorded upload contains exactly 1 part
      And the ListParts entry for part number 1 has size 16 and the ETag returned before restart
      And the ETag returned before restart is '"935c392be233fe4344af498a6a539990"'
      When the recorded multipart upload is completed after restart
      Then GetObject for bucket "multipart-range-restart-bucket" and key "uploads/ranged-after-restart.bin" returns body "abcdefghijabcdef"
      And HEAD for bucket "multipart-range-restart-bucket" and key "source/repeating-ten-byte-pattern.bin" reports content length 5242881

      @phase5-application-context-restart @application-context-restart-required
      Examples: Spring application-context restart
        | restart action                                                              |
        | the Spring application context is closed and recreated with the same filesystem root |

      @ep2-full-process-restart
      Examples: Separate JVM process restart
        | restart action                                                              |
        | the application process is stopped and started again with the same filesystem root |

    @implemented-and-validated @REQ-S3-002-C @functional-requirement @non-functional-requirement @s3-api @multipart @durability @restart-safety @webclient-required @application-context-restart-required @phase5-application-context-restart
    Scenario: ListParts returns the persisted part number, size, and ETag after a storage-engine context restart
      Given the storage-engine profile is active with a fresh filesystem root under "target/storage-engine-it/REQ-S3-002-C-multipart-listparts"
      And bucket "multipart-restart-bucket" is created through the S3 CreateBucket API
      And a multipart upload is initiated for bucket "multipart-restart-bucket" and key "uploads/restart-check.mp4" with the upload ID recorded
      And multipart part number 1 is uploaded with body "durable-part-content"
      When the Spring application context is closed and recreated with the same filesystem root
      Then listing multipart uploads for bucket "multipart-restart-bucket" includes the recorded upload ID
      And ListParts for the recorded upload contains exactly 1 part
      And the ListParts entry for part number 1 has size 20 and the ETag returned before restart


  Rule: GetObject with a Range header must return 206 Partial Content with the correct bytes and a Content-Range response header

    @implemented-and-validated @REQ-S3-003-A @functional-requirement @non-functional-requirement @s3-api @range @webclient-required @awscli-required
    Scenario: GetObject with Range bytes=0-4 on an 11-byte object returns 206 with the first 5 bytes and a Content-Range header
      Given bucket "range-bucket" exists
      And object "data/sample.txt" is stored in bucket "range-bucket" with body "hello world"
      When the S3 GetObject API fetches object "data/sample.txt" from bucket "range-bucket" with Range header "bytes=0-4"
      Then the response status is 206
      And the response body is "hello"
      And the Content-Range response header is "bytes 0-4/11"

    @implemented-and-validated @REQ-S3-003-B @functional-requirement @non-functional-requirement @s3-api @range @webclient-required @awscli-required
    Scenario: GetObject with Range bytes=6-10 on the same 11-byte object returns 206 with the last 5 bytes
      Given bucket "range-bucket" exists
      And object "data/sample.txt" is stored in bucket "range-bucket" with body "hello world"
      When the S3 GetObject API fetches object "data/sample.txt" from bucket "range-bucket" with Range header "bytes=6-10"
      Then the response status is 206
      And the response body is "world"
      And the Content-Range response header is "bytes 6-10/11"

    @implemented-and-validated @REQ-S3-003-C @functional-requirement @non-functional-requirement @s3-api @range @webclient-required @awscli-required
    Scenario: GetObject with an unsatisfiable range on an 11-byte object returns 416 Range Not Satisfiable
      Given bucket "range-bucket" exists
      And object "data/sample.txt" is stored in bucket "range-bucket" with body "hello world"
      When the S3 GetObject API fetches object "data/sample.txt" from bucket "range-bucket" with Range header "bytes=100-200"
      Then the response status is 416

    @implemented-and-validated @REQ-S3-003-D @functional-requirement @non-functional-requirement @s3-api @range @webclient-required @awscli-required
    Scenario: GetObject without a Range header returns 200 OK with the full object body
      Given bucket "range-bucket" exists
      And object "data/sample.txt" is stored in bucket "range-bucket" with body "hello world"
      When the S3 GetObject API fetches object "data/sample.txt" from bucket "range-bucket" without a Range header
      Then the response status is 200
      And the response body is "hello world"


  Rule: GetObject and HeadObject must honor If-Match, If-None-Match, If-Modified-Since, and If-Unmodified-Since headers

    @implemented-and-validated @REQ-S3-004-A @functional-requirement @non-functional-requirement @s3-api @conditional @webclient-required @awscli-required
    Scenario: GetObject with If-Match matching the stored object ETag returns 200 OK with the object body
      Given bucket "conditional-bucket" exists
      And object "data/config.json" is stored in bucket "conditional-bucket" with body "configuration-file-content"
      And the PutObject ETag for "data/config.json" is saved as "current-etag"
      When the S3 GetObject API fetches object "data/config.json" from bucket "conditional-bucket" with header "If-Match" set to the saved ETag "current-etag"
      Then the response status is 200
      And the response body is "configuration-file-content"

    @implemented-and-validated @REQ-S3-004-B @functional-requirement @non-functional-requirement @s3-api @conditional @webclient-required @awscli-required
    Scenario: GetObject with If-Match not matching the stored object ETag returns 412 Precondition Failed
      Given bucket "conditional-bucket" exists
      And object "data/config.json" is stored in bucket "conditional-bucket" with body "configuration-file-content"
      When the S3 GetObject API fetches object "data/config.json" from bucket "conditional-bucket" with header "If-Match" set to value "\"00000000000000000000000000000000\""
      Then the response status is 412

    @implemented-and-validated @REQ-S3-004-C @functional-requirement @non-functional-requirement @s3-api @conditional @webclient-required @awscli-required
    Scenario: GetObject with If-None-Match matching the stored object ETag returns 304 Not Modified with no body
      Given bucket "conditional-bucket" exists
      And object "data/config.json" is stored in bucket "conditional-bucket" with body "configuration-file-content"
      And the PutObject ETag for "data/config.json" is saved as "current-etag"
      When the S3 GetObject API fetches object "data/config.json" from bucket "conditional-bucket" with header "If-None-Match" set to the saved ETag "current-etag"
      Then the response status is 304

    @implemented-and-validated @REQ-S3-004-D @functional-requirement @non-functional-requirement @s3-api @conditional @webclient-required @awscli-required
    Scenario: GetObject with If-None-Match not matching the stored object ETag returns 200 OK with the object body
      Given bucket "conditional-bucket" exists
      And object "data/config.json" is stored in bucket "conditional-bucket" with body "configuration-file-content"
      When the S3 GetObject API fetches object "data/config.json" from bucket "conditional-bucket" with header "If-None-Match" set to value "\"00000000000000000000000000000000\""
      Then the response status is 200
      And the response body is "configuration-file-content"

    @implemented-and-validated @REQ-S3-004-E @functional-requirement @non-functional-requirement @s3-api @conditional @webclient-required @awscli-required
    Scenario: GetObject with If-Modified-Since set to a time after the last modification returns 304 Not Modified
      Given bucket "conditional-bucket" exists
      And object "data/config.json" is stored in bucket "conditional-bucket" with body "configuration-file-content"
      When the S3 GetObject API fetches object "data/config.json" from bucket "conditional-bucket" with header "If-Modified-Since" set to a timestamp after the object's last modification time
      Then the response status is 304

    @implemented-and-validated @REQ-S3-004-F @functional-requirement @non-functional-requirement @s3-api @conditional @webclient-required @awscli-required
    Scenario: GetObject with If-Unmodified-Since set to a time before the last modification returns 412 Precondition Failed
      Given bucket "conditional-bucket" exists
      And object "data/config.json" is stored in bucket "conditional-bucket" with body "configuration-file-content"
      When the S3 GetObject API fetches object "data/config.json" from bucket "conditional-bucket" with header "If-Unmodified-Since" set to a timestamp before the object's last modification time
      Then the response status is 412

  Rule: PutObject conditional writes compare the current key state before publishing replacement bytes

    @implemented-and-validated @REQ-S3-019-A @functional-requirement @s3-api @conditional-write
    Scenario Outline: If-None-Match creates an absent object once and preserves it after a rejected replacement
      Given the "<runner>" test application uses Spring profile "storage-engine", property "storage.engine.filesystem.root" at "<storageRoot>", and one filesystem node
      And its storage catalogs use these YAML fixtures:
        | catalog property             | fixture                              |
        | storage.engine.policies.dir   | storage-policies/minio-standard.yaml |
        | storage.engine.devices.dir    | storage-devices/local-disk-0.yaml    |
        | storage.engine.disksets.dir   | disk-sets/default-diskset.yaml       |
      And bucket "conditional-write-archive" exists
      And any previous object for key "reports/create-once.json" in bucket "conditional-write-archive" is removed through DeleteObject
      When PutObject writes object "reports/create-once.json" in bucket "conditional-write-archive" with body "first-write-v1" and header "If-None-Match" set to "*"
      Then the response status is 200
      And the PutObject ETag is saved as "created-etag"
      When PutObject writes object "reports/create-once.json" in bucket "conditional-write-archive" with body "rejected-v2" and header "If-None-Match" set to "*"
      Then the response status is 412
      And the service error code is "PreconditionFailed"
      When the S3 GetObject API fetches object "reports/create-once.json" from bucket "conditional-write-archive" without a Range header
      Then the response status is 200
      And the response body is "first-write-v1"
      And the response header "ETag" matches the saved ETag value "created-etag"

      @webclient-required
      Examples: WebTestClient against an isolated one-node storage-engine root
        | runner        | storageRoot                       |
        | WebTestClient | target/storage-engine-it/current |

      @awscli-required
      Examples: AWS CLI against an isolated one-node storage-engine root
        | runner  | storageRoot                                    |
        | AWS CLI | target/storage-engine-it/phase5-awscli-current |

    @implemented-and-validated @REQ-S3-019-B @functional-requirement @s3-api @conditional-write
    Scenario Outline: If-Match updates the current ETag and rejects a stale writer without changing stored bytes
      Given the "<runner>" test application uses Spring profile "storage-engine", property "storage.engine.filesystem.root" at "<storageRoot>", and one filesystem node
      And its storage catalogs use these YAML fixtures:
        | catalog property             | fixture                              |
        | storage.engine.policies.dir   | storage-policies/minio-standard.yaml |
        | storage.engine.devices.dir    | storage-devices/local-disk-0.yaml    |
        | storage.engine.disksets.dir   | disk-sets/default-diskset.yaml       |
      And bucket "conditional-write-archive" exists
      And object "reports/compare-and-swap.json" is stored in bucket "conditional-write-archive" with body "initial-v1"
      And the PutObject ETag for "reports/compare-and-swap.json" is saved as "original-etag"
      When PutObject writes object "reports/compare-and-swap.json" in bucket "conditional-write-archive" with body "updated-v2" and header "If-Match" set to the saved ETag "original-etag"
      Then the response status is 200
      And the PutObject ETag is saved as "updated-etag"
      When PutObject writes object "reports/compare-and-swap.json" in bucket "conditional-write-archive" with body "stale-writer-v3" and header "If-Match" set to the saved ETag "original-etag"
      Then the response status is 412
      And the service error code is "PreconditionFailed"
      When the S3 GetObject API fetches object "reports/compare-and-swap.json" from bucket "conditional-write-archive" without a Range header
      Then the response status is 200
      And the response body is "updated-v2"
      And the response header "ETag" matches the saved ETag value "updated-etag"

      @webclient-required
      Examples: WebTestClient against an isolated one-node storage-engine root
        | runner        | storageRoot                       |
        | WebTestClient | target/storage-engine-it/current |

      @awscli-required
      Examples: AWS CLI against an isolated one-node storage-engine root
        | runner  | storageRoot                                    |
        | AWS CLI | target/storage-engine-it/phase5-awscli-current |

    @implemented-and-validated @REQ-S3-019-C @functional-requirement @s3-api @conditional-write
    Scenario Outline: If-Match on an absent destination returns PreconditionFailed without creating an object
      Given the "<runner>" test application uses Spring profile "storage-engine", property "storage.engine.filesystem.root" at "<storageRoot>", and one filesystem node
      And its storage catalogs use these YAML fixtures:
        | catalog property             | fixture                              |
        | storage.engine.policies.dir   | storage-policies/minio-standard.yaml |
        | storage.engine.devices.dir    | storage-devices/local-disk-0.yaml    |
        | storage.engine.disksets.dir   | disk-sets/default-diskset.yaml       |
      And bucket "conditional-write-archive" exists
      And any previous object for key "reports/absent-target.json" in bucket "conditional-write-archive" is removed through DeleteObject
      When PutObject writes object "reports/absent-target.json" in bucket "conditional-write-archive" with body "must-not-be-created" and header "If-Match" set to "\"00000000000000000000000000000000\""
      Then the response status is 412
      And the service error code is "PreconditionFailed"
      When the S3 GetObject API fetches object "reports/absent-target.json" from bucket "conditional-write-archive" without a Range header
      Then the response status is 404
      And the service error code is "NoSuchKey"

      @webclient-required
      Examples: WebTestClient against an isolated one-node storage-engine root
        | runner        | storageRoot                       |
        | WebTestClient | target/storage-engine-it/current |

      @awscli-required
      Examples: AWS CLI against an isolated one-node storage-engine root
        | runner  | storageRoot                                    |
        | AWS CLI | target/storage-engine-it/phase5-awscli-current |

    @implemented-and-validated @REQ-S3-019-D @functional-requirement @non-functional-requirement @s3-api @conditional-write @atomicity
    Scenario Outline: Concurrent If-None-Match writes publish exactly one complete object
      Given the "<runner>" test application uses Spring profile "storage-engine", property "storage.engine.filesystem.root" at "<storageRoot>", and one filesystem node
      And its storage catalogs use these YAML fixtures:
        | catalog property             | fixture                              |
        | storage.engine.policies.dir   | storage-policies/minio-standard.yaml |
        | storage.engine.devices.dir    | storage-devices/local-disk-0.yaml    |
        | storage.engine.disksets.dir   | disk-sets/default-diskset.yaml       |
      And bucket "conditional-write-archive" exists
      And any previous object for key "reports/concurrent-create.json" in bucket "conditional-write-archive" is removed through DeleteObject
      When two PutObject requests concurrently attempt different bodies for "reports/concurrent-create.json" in bucket "conditional-write-archive" with If-None-Match "*"
      Then exactly one request succeeds and the other returns S3 precondition failure or conditional-request conflict
      And GetObject returns the complete bytes from the successful request for "reports/concurrent-create.json" in bucket "conditional-write-archive"

      @webclient-required
      Examples: WebTestClient against an isolated one-node storage-engine root
        | runner        | storageRoot                       |
        | WebTestClient | target/storage-engine-it/current |

      @awscli-required
      Examples: AWS CLI against an isolated one-node storage-engine root
        | runner  | storageRoot                                    |
        | AWS CLI | target/storage-engine-it/phase5-awscli-current |


  Rule: CopyObject must return the ETag of the newly written destination object, not a placeholder

    @implemented-and-validated @REQ-S3-005-A @functional-requirement @s3-api @etag @copy @webclient-required
    Scenario: CopyObject response ETag matches the source object ETag
      Given bucket "copy-bucket" exists
      And object "originals/photo.jpg" is stored in bucket "copy-bucket" with body "photo-binary-content-fixture"
      And the PutObject ETag for "originals/photo.jpg" is saved as "source-etag"
      When object "originals/photo.jpg" is copied to "copies/photo.jpg" in bucket "copy-bucket"
      Then the response status is 200
      And the CopyObject response ETag matches the saved ETag "source-etag"

    @implemented-and-validated @REQ-S3-005-B @functional-requirement @s3-api @etag @copy @webclient-required
    Scenario: HeadObject on the copy destination returns the same ETag as the CopyObject response
      Given bucket "copy-bucket" exists
      And object "originals/photo.jpg" is stored in bucket "copy-bucket" with body "photo-binary-content-fixture"
      And the PutObject ETag for "originals/photo.jpg" is saved as "source-etag"
      When object "originals/photo.jpg" is copied to "copies/photo.jpg" in bucket "copy-bucket"
      Then the response status is 200
      And the CopyObject response ETag is saved as "copy-etag"
      When HEAD request is sent for object "copies/photo.jpg" in bucket "copy-bucket"
      Then the response status is 200
      And the response header "ETag" matches the saved ETag value "copy-etag"


  Rule: CopyObject copies or replaces object tags according to the tagging directive without changing the source
    The WebTestClient and AWS CLI runners exercise the same scenarios against the
    single-node storage-engine profile and the in-memory test backend. Separate
    restart runners use a filesystem root and real S3 HTTP listeners.

    @implemented-and-validated @REQ-S3-COPY-TAGGING-001 @functional-requirement @s3-api @tagging @webclient-required @awscli-required
    Scenario Outline: CopyObject replaces destination tags with source tags using the default or COPY directive
      Given bucket "copy-tagging-bucket" exists
      And object "reports/source.txt" is stored in bucket "copy-tagging-bucket" with body "source report"
      And the following tag set is applied to object "reports/source.txt" in bucket "copy-tagging-bucket" via PutObjectTagging
        | Key   | Value   |
        | env   | staging |
        | owner | reports |
      And object "reports/destination.txt" is stored in bucket "copy-tagging-bucket" with body "old destination"
      And the following tag set is applied to object "reports/destination.txt" in bucket "copy-tagging-bucket" via PutObjectTagging
        | Key   | Value    |
        | owner | previous |
      When CopyObject copies "reports/source.txt" to "reports/destination.txt" in bucket "copy-tagging-bucket" with tagging directive "<directive>"
      Then the response status is 200
      When object tags are requested for "reports/destination.txt" in bucket "copy-tagging-bucket"
      Then the response status is 200
      And the GetObjectTagging response returns exactly these tags:
        | Key   | Value   |
        | env   | staging |
        | owner | reports |
      When the S3 GetObject API fetches object "reports/destination.txt" from bucket "copy-tagging-bucket" without a Range header
      Then the response status is 200
      And the response body is "source report"
      When object tags are requested for "reports/source.txt" in bucket "copy-tagging-bucket"
      Then the response status is 200
      And the GetObjectTagging response returns exactly these tags:
        | Key   | Value   |
        | env   | staging |
        | owner | reports |
      When the S3 GetObject API fetches object "reports/source.txt" from bucket "copy-tagging-bucket" without a Range header
      Then the response status is 200
      And the response body is "source report"

      Examples:
        | directive |
        | DEFAULT   |
        | COPY      |

    @implemented-and-validated @REQ-S3-COPY-TAGGING-002 @functional-requirement @s3-api @tagging @webclient-required @awscli-required
    Scenario: CopyObject from an untagged source clears previous destination tags by default
      Given bucket "copy-tagging-empty-bucket" exists
      And object "reports/untagged.txt" is stored in bucket "copy-tagging-empty-bucket" with body "untagged source"
      And object "reports/destination.txt" is stored in bucket "copy-tagging-empty-bucket" with body "old destination"
      And the following tag set is applied to object "reports/destination.txt" in bucket "copy-tagging-empty-bucket" via PutObjectTagging
        | Key   | Value    |
        | owner | previous |
      When CopyObject copies "reports/untagged.txt" to "reports/destination.txt" in bucket "copy-tagging-empty-bucket" with tagging directive "DEFAULT"
      Then the response status is 200
      When object tags are requested for "reports/destination.txt" in bucket "copy-tagging-empty-bucket"
      Then the response status is 200
      And the GetObjectTagging response contains an empty tag set
      When the S3 GetObject API fetches object "reports/destination.txt" from bucket "copy-tagging-empty-bucket" without a Range header
      Then the response status is 200
      And the response body is "untagged source"

    @implemented-and-validated @REQ-S3-COPY-TAGGING-RESTART-001 @functional-requirement @non-functional-requirement @s3-api @tagging @durability @restart-safety
    Scenario Outline: CopyObject source tags survive a storage-engine restart on the destination
      Given the storage-engine profile is active with a fresh filesystem root under "target/storage-engine-it/REQ-S3-copy-tags-restart"
      And an object exists at bucket "copy-tags-restart-bucket" and key "reports/source.txt"
      And the object has tags "env=staging" and "owner=reports"
      And CopyObject copies that source to key "reports/copied.txt" in the same bucket
      When <restart action>
      Then GetObjectTagging for key "reports/copied.txt" returns exactly tags "env=staging" and "owner=reports"
      And GetObject for bucket "copy-tags-restart-bucket" and key "reports/copied.txt" returns body "ep2 metadata durability fixture for reports/source.txt"
      And GetObjectTagging for key "reports/source.txt" returns exactly tags "env=staging" and "owner=reports"
      And GetObject for bucket "copy-tags-restart-bucket" and key "reports/source.txt" returns body "ep2 metadata durability fixture for reports/source.txt"

      @phase5-application-context-restart @application-context-restart-required
      Examples: Spring application-context restart
        | restart action                                                                       |
        | the Spring application context is closed and recreated with the same filesystem root |

      @ep2-full-process-restart
      Examples: Separate JVM process restart
        | restart action                                                                     |
        | the application process is stopped and started again with the same filesystem root |

    @implemented-and-validated @REQ-S3-COPY-TAGGING-003 @functional-requirement @integrity @s3-api @tagging @webclient-required @awscli-required
    Scenario Outline: CopyObject rejects invalid tagging directives without changing the destination
      Given bucket "copy-tagging-reject-bucket" exists
      And object "reports/source.txt" is stored in bucket "copy-tagging-reject-bucket" with body "source report"
      And the following tag set is applied to object "reports/source.txt" in bucket "copy-tagging-reject-bucket" via PutObjectTagging
        | Key   | Value   |
        | owner | reports |
      And object "reports/destination.txt" is stored in bucket "copy-tagging-reject-bucket" with body "old destination"
      And the following tag set is applied to object "reports/destination.txt" in bucket "copy-tagging-reject-bucket" via PutObjectTagging
        | Key   | Value    |
        | owner | previous |
      When CopyObject copies "reports/source.txt" to "reports/destination.txt" in bucket "copy-tagging-reject-bucket" with tagging directive "<directive>" and tagging header "owner=new"
      Then the copy request fails with S3 error code "<error>"
      When object tags are requested for "reports/destination.txt" in bucket "copy-tagging-reject-bucket"
      Then the response status is 200
      And the GetObjectTagging response returns exactly these tags:
        | Key   | Value    |
        | owner | previous |
      When the S3 GetObject API fetches object "reports/destination.txt" from bucket "copy-tagging-reject-bucket" without a Range header
      Then the response status is 200
      And the response body is "old destination"
      When object tags are requested for "reports/source.txt" in bucket "copy-tagging-reject-bucket"
      Then the response status is 200
      And the GetObjectTagging response returns exactly these tags:
        | Key   | Value   |
        | owner | reports |

      Examples:
        | directive | error          |
        | MERGE     | InvalidArgument |

    @implemented-and-validated @REQ-S3-COPY-TAGGING-004 @functional-requirement @s3-api @tagging @webclient-required @awscli-required
    Scenario: CopyObject REPLACE installs the supplied tag set and preserves the source
      Given bucket "copy-tagging-replace-bucket" exists
      And object "reports/source.txt" is stored in bucket "copy-tagging-replace-bucket" with body "source report"
      And the following tag set is applied to object "reports/source.txt" in bucket "copy-tagging-replace-bucket" via PutObjectTagging
        | Key   | Value   |
        | owner | reports |
      And object "reports/destination.txt" is stored in bucket "copy-tagging-replace-bucket" with body "old destination"
      And the following tag set is applied to object "reports/destination.txt" in bucket "copy-tagging-replace-bucket" via PutObjectTagging
        | Key   | Value    |
        | owner | previous |
      When CopyObject copies "reports/source.txt" to "reports/destination.txt" in bucket "copy-tagging-replace-bucket" with tagging directive "REPLACE" and tagging header "owner=curated&team=ops%2Bcore&label=caf%C3%A9&lang=%E6%96%87%F0%90%90%80"
      Then the response status is 200
      When object tags are requested for "reports/destination.txt" in bucket "copy-tagging-replace-bucket"
      Then the response status is 200
      And the GetObjectTagging response returns exactly these tags:
        | Key   | Value    |
        | owner | curated  |
        | team  | ops+core |
        | label | café     |
        | lang  | 文𐐀      |
      When the S3 GetObject API fetches object "reports/destination.txt" from bucket "copy-tagging-replace-bucket" without a Range header
      Then the response status is 200
      And the response body is "source report"
      When object tags are requested for "reports/source.txt" in bucket "copy-tagging-replace-bucket"
      Then the response status is 200
      And the GetObjectTagging response returns exactly these tags:
        | Key   | Value   |
        | owner | reports |

    @implemented-and-validated @REQ-S3-COPY-TAGGING-REPLACE-RESTART-001 @functional-requirement @non-functional-requirement @s3-api @tagging @durability @restart-safety
    Scenario Outline: CopyObject replacement tags survive a storage-engine restart on the destination
      Given the storage-engine profile is active with a fresh filesystem root under "target/storage-engine-it/REQ-S3-copy-replace-tags-restart"
      And an object exists at bucket "copy-replace-tags-restart-bucket" and key "reports/source.txt"
      And the object has tags "env=staging" and "owner=reports"
      And CopyObject copies that source to key "reports/copied.txt" in the same bucket using replacement tags "owner=curated&team=ops%2Bcore"
      When <restart action>
      Then GetObjectTagging for key "reports/copied.txt" returns exactly tags "owner=curated" and "team=ops+core"
      And GetObject for bucket "copy-replace-tags-restart-bucket" and key "reports/copied.txt" returns body "ep2 metadata durability fixture for reports/source.txt"
      And GetObjectTagging for key "reports/source.txt" returns exactly tags "env=staging" and "owner=reports"
      And GetObject for bucket "copy-replace-tags-restart-bucket" and key "reports/source.txt" returns body "ep2 metadata durability fixture for reports/source.txt"

      @phase5-application-context-restart @application-context-restart-required
      Examples: Spring application-context restart
        | restart action                                                                       |
        | the Spring application context is closed and recreated with the same filesystem root |

      @ep2-full-process-restart
      Examples: Separate JVM process restart
        | restart action                                                                     |
        | the application process is stopped and started again with the same filesystem root |

    @implemented-and-validated @REQ-S3-COPY-TAGGING-005 @functional-requirement @s3-api @tagging @webclient-required @awscli-required
    Scenario: CopyObject REPLACE without a tagging header creates an empty tag set
      Given bucket "copy-tagging-replace-empty-bucket" exists
      And object "reports/source.txt" is stored in bucket "copy-tagging-replace-empty-bucket" with body "source report"
      And the following tag set is applied to object "reports/source.txt" in bucket "copy-tagging-replace-empty-bucket" via PutObjectTagging
        | Key   | Value   |
        | owner | reports |
      And object "reports/destination.txt" is stored in bucket "copy-tagging-replace-empty-bucket" with body "old destination"
      And the following tag set is applied to object "reports/destination.txt" in bucket "copy-tagging-replace-empty-bucket" via PutObjectTagging
        | Key   | Value    |
        | owner | previous |
      When CopyObject copies "reports/source.txt" to "reports/destination.txt" in bucket "copy-tagging-replace-empty-bucket" with tagging directive "REPLACE"
      Then the response status is 200
      When object tags are requested for "reports/destination.txt" in bucket "copy-tagging-replace-empty-bucket"
      Then the response status is 200
      And the GetObjectTagging response contains an empty tag set
      When the S3 GetObject API fetches object "reports/destination.txt" from bucket "copy-tagging-replace-empty-bucket" without a Range header
      Then the response status is 200
      And the response body is "source report"
      When object tags are requested for "reports/source.txt" in bucket "copy-tagging-replace-empty-bucket"
      Then the response status is 200
      And the GetObjectTagging response returns exactly these tags:
        | Key   | Value   |
        | owner | reports |

    @implemented-and-validated @REQ-S3-COPY-TAGGING-006 @functional-requirement @integrity @s3-api @tagging @webclient-required @awscli-required
    Scenario Outline: CopyObject rejects invalid replacement tag headers without replacing the destination
      Given bucket "copy-tagging-invalid-bucket" exists
      And object "reports/source.txt" is stored in bucket "copy-tagging-invalid-bucket" with body "source report"
      And object "reports/destination.txt" is stored in bucket "copy-tagging-invalid-bucket" with body "old destination"
      And the following tag set is applied to object "reports/destination.txt" in bucket "copy-tagging-invalid-bucket" via PutObjectTagging
        | Key   | Value    |
        | owner | previous |
      When CopyObject copies "reports/source.txt" to "reports/destination.txt" in bucket "copy-tagging-invalid-bucket" with tagging directive "REPLACE" and tagging header "<tags>"
      Then the copy request fails with S3 error code "InvalidTag"
      When object tags are requested for "reports/destination.txt" in bucket "copy-tagging-invalid-bucket"
      Then the response status is 200
      And the GetObjectTagging response returns exactly these tags:
        | Key   | Value    |
        | owner | previous |
      When the S3 GetObject API fetches object "reports/destination.txt" from bucket "copy-tagging-invalid-bucket" without a Range header
      Then the response status is 200
      And the response body is "old destination"

      Examples:
        | tags                     |
        | owner=one&owner=two      |
        | owner=one&%6Fwner=two    |
        | owner=%ZZ                |
        | owner=%FF                |
        | owner=%C3%28             |
        | owner=%C0%AF             |
        | =missing-key             |
        | owner                    |
        | a=1&b=2&c=3&d=4&e=5&f=6&g=7&h=8&i=9&j=10&k=11 |

  Rule: Object-tagging operations must preserve accepted tags, reject malformed or over-limit replacements, and refuse unsupported version-specific requests without changing current-object tags

    @implemented-and-validated @REQ-S3-006-A @functional-requirement @s3-api @tagging @webclient-required
    Scenario: PutObjectTagging on an existing object persists a tag set of two tags
      Given bucket "tagging-bucket" exists
      And object "docs/report.pdf" is stored in bucket "tagging-bucket" with body "document-body-content"
      When the following tag set is applied to object "docs/report.pdf" in bucket "tagging-bucket" via PutObjectTagging
        | Key   | Value      |
        | env   | production |
        | owner | team-a     |
      Then the response status is 200

    @implemented-and-validated @REQ-S3-006-B @functional-requirement @s3-api @tagging @webclient-required @awscli-required
    Scenario: GetObjectTagging on a tagged object returns all persisted tags
      Given bucket "tagging-bucket" exists
      And object "docs/report.pdf" is stored in bucket "tagging-bucket" with body "document-body-content"
      When the following tag set is applied to object "docs/report.pdf" in bucket "tagging-bucket" via PutObjectTagging
        | Key   | Value      |
        | env   | production |
        | owner | team-a     |
      And object tags are requested for "docs/report.pdf" in bucket "tagging-bucket"
      Then the response status is 200
      And the response body contains tag key "env" with value "production"
      And the response body contains tag key "owner" with value "team-a"

    @implemented-and-validated @REQ-S3-006-C @functional-requirement @s3-api @tagging @webclient-required @awscli-required
    Scenario: DeleteObjectTagging removes all tags and subsequent GetObjectTagging returns an empty tag set
      Given bucket "tagging-bucket" exists
      And object "docs/report.pdf" is stored in bucket "tagging-bucket" with body "document-body-content"
      And the following tag set is applied to object "docs/report.pdf" in bucket "tagging-bucket" via PutObjectTagging
        | Key   | Value      |
        | env   | production |
        | owner | team-a     |
      When object tags are deleted for "docs/report.pdf" in bucket "tagging-bucket"
      Then the response status is 204
      When object tags are requested for "docs/report.pdf" in bucket "tagging-bucket"
      Then the response status is 200
      And the GetObjectTagging response contains an empty tag set

    @implemented-and-validated @REQ-S3-006-D @functional-requirement @s3-api @tagging @webclient-required @awscli-required
    Scenario: PutObject with x-amz-tagging header persists inline tags that are then returned by GetObjectTagging
      Given bucket "tagging-bucket" exists
      When the S3 PutObject API stores object "docs/inline-tagged.pdf" in bucket "tagging-bucket" with body "tagged-document-body" and x-amz-tagging header "env=staging&project=magrathea"
      Then the response status is 200
      When object tags are requested for "docs/inline-tagged.pdf" in bucket "tagging-bucket"
      Then the response status is 200
      And the response body contains tag key "env" with value "staging"
      And the response body contains tag key "project" with value "magrathea"

    @implemented-and-validated @REQ-S3-006-INLINE-VALIDATION-001 @functional-requirement @integrity @s3-api @tagging @webclient-required @awscli-required
    Scenario Outline: PutObject rejects invalid inline tags before replacing existing bytes or tags
      Given bucket "inline-tag-invalid-bucket" exists
      And object "reports/original.txt" is stored in bucket "inline-tag-invalid-bucket" with body "original report"
      And the following tag set is applied to object "reports/original.txt" in bucket "inline-tag-invalid-bucket" via PutObjectTagging
        | Key   | Value    |
        | owner | previous |
      When the S3 PutObject API stores object "reports/original.txt" in bucket "inline-tag-invalid-bucket" with body "replacement report" and x-amz-tagging header "<tags>"
      Then the tagging request fails with S3 error code "InvalidTag"
      When object tags are requested for "reports/original.txt" in bucket "inline-tag-invalid-bucket"
      Then the response status is 200
      And the GetObjectTagging response returns exactly these tags:
        | Key   | Value    |
        | owner | previous |
      When the S3 GetObject API fetches object "reports/original.txt" from bucket "inline-tag-invalid-bucket" without a Range header
      Then the response status is 200
      And the response body is "original report"

      Examples:
        | tags                |
        | owner=one&owner=two |
        | owner=%ZZ           |
        | owner=%FF           |
        | owner=%C3%28        |
        | owner=%C0%AF        |
        | =missing-key        |

    @implemented-and-validated @REQ-S3-006-G @functional-requirement @s3-api @tagging @webclient-required @awscli-required
    Scenario: PutObjectTagging rejects an eleven-tag replacement and preserves the committed ten-tag set
      Given bucket "tag-limit-bucket" exists
      And object "reports/tag-limit.txt" is stored in bucket "tag-limit-bucket" with body "tag-limit-object-bytes"
      When the following tag set is applied to object "reports/tag-limit.txt" in bucket "tag-limit-bucket" via PutObjectTagging
        | Key | Value |
        | k01 | v01   |
        | k02 | v02   |
        | k03 | v03   |
        | k04 | v04   |
        | k05 | v05   |
        | k06 | v06   |
        | k07 | v07   |
        | k08 | v08   |
        | k09 | v09   |
        | k10 | v10   |
      Then the response status is 200
      When the following tag set is applied to object "reports/tag-limit.txt" in bucket "tag-limit-bucket" via PutObjectTagging
        | Key | Value |
        | k01 | v01   |
        | k02 | v02   |
        | k03 | v03   |
        | k04 | v04   |
        | k05 | v05   |
        | k06 | v06   |
        | k07 | v07   |
        | k08 | v08   |
        | k09 | v09   |
        | k10 | v10   |
        | k11 | v11   |
      Then the tagging request fails with S3 error code "InvalidTag"
      When object tags are requested for "reports/tag-limit.txt" in bucket "tag-limit-bucket"
      Then the response status is 200
      And the GetObjectTagging response returns exactly these tags:
        | Key | Value |
        | k01 | v01   |
        | k02 | v02   |
        | k03 | v03   |
        | k04 | v04   |
        | k05 | v05   |
        | k06 | v06   |
        | k07 | v07   |
        | k08 | v08   |
        | k09 | v09   |
        | k10 | v10   |

    @implemented-and-validated @REQ-S3-006-H @functional-requirement @s3-api @tagging @webclient-required
    Scenario: PutObjectTagging rejects malformed XML and preserves the previously committed tag
      Given bucket "tag-malformed-bucket" exists
      And object "reports/malformed-tagging.txt" is stored in bucket "tag-malformed-bucket" with body "malformed-tagging-object-bytes"
      When the following tag set is applied to object "reports/malformed-tagging.txt" in bucket "tag-malformed-bucket" via PutObjectTagging
        | Key   | Value |
        | owner | ops   |
      Then the response status is 200
      When malformed XML is submitted via PutObjectTagging for object "reports/malformed-tagging.txt" in bucket "tag-malformed-bucket"
      Then the tagging request fails with S3 error code "MalformedXML"
      When object tags are requested for "reports/malformed-tagging.txt" in bucket "tag-malformed-bucket"
      Then the response status is 200
      And the GetObjectTagging response returns exactly these tags:
        | Key   | Value |
        | owner | ops   |

    @implemented-and-validated @REQ-S3-006-M @functional-requirement @integrity @s3-api @tagging @webclient-required
    Scenario Outline: PutObjectTagging rejects a missing XML document or TagSet without clearing committed tags
      Given bucket "tag-missing-document-bucket" exists
      And object "reports/committed.txt" is stored in bucket "tag-missing-document-bucket" with body "committed report bytes"
      And the following tag set is applied to object "reports/committed.txt" in bucket "tag-missing-document-bucket" via PutObjectTagging
        | Key   | Value    |
        | owner | original |
      When the <document> is submitted via PutObjectTagging for object "reports/committed.txt" in bucket "tag-missing-document-bucket"
      Then the tagging request fails with S3 error code "MalformedXML"
      When object tags are requested for "reports/committed.txt" in bucket "tag-missing-document-bucket"
      Then the response status is 200
      And the GetObjectTagging response returns exactly these tags:
        | Key   | Value    |
        | owner | original |
      When the S3 GetObject API fetches object "reports/committed.txt" from bucket "tag-missing-document-bucket" without a Range header
      Then the response status is 200
      And the response body is "committed report bytes"

      Examples:
        | document          |
        | empty document    |
        | Tagging without a TagSet |

    @implemented-and-validated @REQ-S3-006-N @functional-requirement @s3-api @tagging @webclient-required @awscli-required
    Scenario: PutObjectTagging accepts an explicit empty TagSet to clear committed tags
      Given bucket "tag-empty-set-bucket" exists
      And object "reports/clear.txt" is stored in bucket "tag-empty-set-bucket" with body "report to retain"
      And the following tag set is applied to object "reports/clear.txt" in bucket "tag-empty-set-bucket" via PutObjectTagging
        | Key   | Value    |
        | owner | original |
      When an explicit empty TagSet is submitted via PutObjectTagging for object "reports/clear.txt" in bucket "tag-empty-set-bucket"
      Then the response status is 200
      When object tags are requested for "reports/clear.txt" in bucket "tag-empty-set-bucket"
      Then the response status is 200
      And the GetObjectTagging response contains no tags
      When the S3 GetObject API fetches object "reports/clear.txt" from bucket "tag-empty-set-bucket" without a Range header
      Then the response status is 200
      And the response body is "report to retain"

    @implemented-and-validated @REQ-S3-006-J @functional-requirement @s3-api @tagging @webclient-required @awscli-required
    Scenario: PutObjectTagging rejects duplicate tag keys and preserves the committed tag
      Given bucket "tag-duplicate-bucket" exists
      And object "reports/duplicate-tag.txt" is stored in bucket "tag-duplicate-bucket" with body "duplicate-tag-object-bytes"
      When the following tag set is applied to object "reports/duplicate-tag.txt" in bucket "tag-duplicate-bucket" via PutObjectTagging
        | Key   | Value       |
        | owner | original    |
      Then the response status is 200
      When the following tag set is applied to object "reports/duplicate-tag.txt" in bucket "tag-duplicate-bucket" via PutObjectTagging
        | Key   | Value        |
        | owner | replacement1 |
        | owner | replacement2 |
      Then the tagging request fails with S3 error code "InvalidTag"
      When object tags are requested for "reports/duplicate-tag.txt" in bucket "tag-duplicate-bucket"
      Then the response status is 200
      And the GetObjectTagging response returns exactly these tags:
        | Key   | Value    |
        | owner | original |

    @implemented-and-validated @REQ-S3-006-I @functional-requirement @s3-api @tagging @versioning @webclient-required @awscli-required
    Scenario Outline: PutObjectTagging, GetObjectTagging, and DeleteObjectTagging requests naming a nonexistent version ID return NoSuchVersion without changing current-object tags
      Given bucket "version-tagging-bucket" exists
      And object "reports/version-tagged.txt" is stored in bucket "version-tagging-bucket" with body "version-tagging-object-bytes"
      When the following tag set is applied to object "reports/version-tagged.txt" in bucket "version-tagging-bucket" via PutObjectTagging
        | Key   | Value   |
        | owner | current |
      Then the response status is 200
      When "<operation>" is requested with version ID "<versionId>" for object "reports/version-tagged.txt" in bucket "version-tagging-bucket" with tag set:
        | Key   | Value       |
        | owner | replacement |
      Then the version-specific object-tagging request fails with NoSuchVersion
      When object tags are requested for "reports/version-tagged.txt" in bucket "version-tagging-bucket"
      Then the response status is 200
      And the GetObjectTagging response returns exactly these tags:
        | Key   | Value   |
        | owner | current |

      Examples:
        | operation           | versionId   |
        | PutObjectTagging    | version-001 |
        | GetObjectTagging    | version-001 |
        | DeleteObjectTagging | version-001 |

    @implemented-and-validated @REQ-S3-006-K @functional-requirement @s3-api @tagging @webclient-required @awscli-required
    Scenario Outline: PutObjectTagging enforces S3 Unicode character limits and preserves the committed tags
      Given bucket "tag-length-bucket" exists
      And object "reports/tag-length.txt" is stored in bucket "tag-length-bucket" with body "tag-length-object-bytes"
      When the maximum S3 object-tag key and value lengths are applied to object "reports/tag-length.txt" in bucket "tag-length-bucket"
      Then the response status is 200
      When object tags are requested for "reports/tag-length.txt" in bucket "tag-length-bucket"
      Then the response status is 200
      And GetObjectTagging returns exactly one tag with a 128-character key and a 256-character value
      When an object tag with an overlong "<component>" of <length> Unicode characters is applied to object "reports/tag-length.txt" in bucket "tag-length-bucket" using character "<character>"
      Then the tagging request fails with S3 error code "InvalidTag"
      When object tags are requested for "reports/tag-length.txt" in bucket "tag-length-bucket"
      Then the response status is 200
      And GetObjectTagging returns exactly one tag with a 128-character key and a 256-character value

      Examples:
        | component | length | character |
        | key       | 129    | 😀        |
        | value     | 257    | 😀        |

  Rule: Storage-engine bucket tagging preserves the exact declared S3 round-trip outcome

    @implemented-and-validated @REQ-S3-006-E @functional-requirement @s3-api @tagging
    Scenario Outline: Bucket tagging preserves one exact round trip through the storage-engine backend
      Given the "<runner>" test application uses Spring profile "storage-engine", property "storage.engine.filesystem.root" at "<storageRoot>", and one filesystem node
      And its storage catalogs use these YAML fixtures:
        | catalog property             | fixture                              |
        | storage.engine.policies.dir   | storage-policies/minio-standard.yaml |
        | storage.engine.devices.dir    | storage-devices/local-disk-0.yaml    |
        | storage.engine.disksets.dir   | disk-sets/default-diskset.yaml       |
      And bucket "<bucket>" exists
      When GetBucketTagging reads bucket "<bucket>"
      Then the response status is 404
      And the service error code is "NoSuchTagSet"
      When PutBucketTagging stores tag "environment" = "staging" on bucket "<bucket>"
      Then the response status is 200
      When GetBucketTagging reads bucket "<bucket>"
      Then the response status is 200
      And GetBucketTagging returns exactly one tag "environment" = "staging"
      When DeleteBucketTagging deletes tags from bucket "<bucket>"
      Then the response status is 204
      When GetBucketTagging reads bucket "<bucket>"
      Then the response status is 404
      And the service error code is "NoSuchTagSet"

      @webclient-required
      Examples: WebTestClient against the storage-engine profile
        | runner        | storageRoot                       | bucket             |
        | WebTestClient | target/storage-engine-it/current | tagging-engine-web |

      @awscli-required
      Examples: AWS CLI against the storage-engine profile
        | runner  | storageRoot                                    | bucket                |
        | AWS CLI | target/storage-engine-it/phase5-awscli-current | tagging-engine-awscli |

    @implemented-and-validated @REQ-S3-006-F @functional-requirement @s3-api @tagging
    Scenario Outline: PutBucketTagging replaces the previous bucket tag set with the complete submitted set
      Given the "<runner>" test application uses Spring profile "storage-engine", property "storage.engine.filesystem.root" at "<storageRoot>", and one filesystem node
      And its storage catalogs use these YAML fixtures:
        | catalog property             | fixture                              |
        | storage.engine.policies.dir   | storage-policies/minio-standard.yaml |
        | storage.engine.devices.dir    | storage-devices/local-disk-0.yaml    |
        | storage.engine.disksets.dir   | disk-sets/default-diskset.yaml       |
      And bucket "<bucket>" exists
      When PutBucketTagging stores tag "legacy" = "discard-me" on bucket "<bucket>"
      Then the response status is 200
      When PutBucketTagging replaces bucket "<bucket>" with this complete tag set:
        | Key         | Value     |
        | environment | staging   |
        | project     | magrathea |
      Then the response status is 200
      When GetBucketTagging reads bucket "<bucket>"
      Then the response status is 200
      And GetBucketTagging returns exactly these tags:
        | Key         | Value     |
        | environment | staging   |
        | project     | magrathea |

      @webclient-required
      Examples: WebTestClient against a fresh storage-engine filesystem root
        | runner        | storageRoot                                  | bucket               |
        | WebTestClient | target/storage-engine-it/current | tagging-replace-web |

      @awscli-required
      Examples: AWS CLI against a fresh storage-engine filesystem root
        | runner  | storageRoot                                     | bucket                  |
        | AWS CLI | target/storage-engine-it/phase5-awscli-current | tagging-replace-awscli |

    @implemented-and-validated @REQ-S3-006-L @functional-requirement @s3-api @tagging
    Scenario Outline: PutBucketTagging enforces S3 bucket-tag limits and preserves the committed boundary tag set
      Given the "<runner>" test application uses Spring profile "storage-engine", property "storage.engine.filesystem.root" at "<storageRoot>", and one filesystem node
      And its storage catalogs use these YAML fixtures:
        | catalog property             | fixture                              |
        | storage.engine.policies.dir   | storage-policies/minio-standard.yaml |
        | storage.engine.devices.dir    | storage-devices/local-disk-0.yaml    |
        | storage.engine.disksets.dir   | disk-sets/default-diskset.yaml       |
      And bucket "<bucket>" exists
      When the maximum S3 bucket-tag set with 50 tags, a 128-character key, and a 256-character value is applied to bucket "<bucket>"
      Then the response status is 200
      When PutBucketTagging exceeds the "<limit>" bucket-tag limit on bucket "<bucket>" using size <size> and Unicode character "<character>"
      Then the tagging request fails with S3 error code "InvalidTag"
      When GetBucketTagging reads bucket "<bucket>"
      Then the response status is 200
      And GetBucketTagging returns the exact 50-tag boundary set

      @webclient-required
      Examples: WebTestClient validates bucket-tag limits on the selected storage-engine root
        | runner        | storageRoot                       | bucket                   | limit      | size | character |
        | WebTestClient | target/storage-engine-it/current | bucket-tag-limit-web     | tag count  | 51   | 😀        |
        | WebTestClient | target/storage-engine-it/current | bucket-tag-key-limit-web | key length | 129  | 😀        |
        | WebTestClient | target/storage-engine-it/current | bucket-tag-value-limit-web | value length | 257 | 😀 |

      @awscli-required
      Examples: AWS CLI validates bucket-tag limits on the selected storage-engine root
        | runner  | storageRoot                                    | bucket                     | limit      | size | character |
        | AWS CLI | target/storage-engine-it/phase5-awscli-current | bucket-tag-limit-awscli     | tag count  | 51   | 😀        |
        | AWS CLI | target/storage-engine-it/phase5-awscli-current | bucket-tag-key-limit-awscli | key length | 129  | 😀        |
        | AWS CLI | target/storage-engine-it/phase5-awscli-current | bucket-tag-value-limit-awscli | value length | 257 | 😀 |

  Rule: GetObjectAttributes reports the requested object's ETag and exact byte size from the storage-engine backend

    @implemented-and-validated @REQ-S3-011 @functional-requirement @s3-api @object-attributes
    Scenario Outline: GetObjectAttributes returns the stored ETag and ObjectSize through the selected storage-engine client
      Given the "<runner>" test application uses Spring profile "storage-engine", property "storage.engine.filesystem.root" at "<storageRoot>", and one filesystem node
      And its storage catalogs use these YAML fixtures:
        | catalog property             | fixture                              |
        | storage.engine.policies.dir   | storage-policies/minio-standard.yaml |
        | storage.engine.devices.dir    | storage-devices/local-disk-0.yaml    |
        | storage.engine.disksets.dir   | disk-sets/default-diskset.yaml       |
      And bucket "<bucket>" exists
      And object "<key>" is stored in bucket "<bucket>" with body "<body>"
      And the PutObject ETag for "<key>" is saved as "put-object-etag"
      When GetObjectAttributes requests ETag and ObjectSize for "<key>" in bucket "<bucket>" via "<runner>"
      Then the response status is 200
      And GetObjectAttributes returns ETag "<etag>" and ObjectSize <size> via "<runner>"
      And GetObjectAttributes ETag matches the saved PutObject ETag "put-object-etag" via "<runner>"

      @webclient-required
      Examples: WebTestClient against the single-node storage-engine profile
        | runner        | storageRoot                       | bucket                | key                    | body                  | etag                             | size |
        | WebTestClient | target/storage-engine-it/current | attributes-engine-web | reports/attributes.txt | attributes test body | 393ec468970cae6bff4ffd011f697682 | 20   |

      @awscli-required
      Examples: AWS CLI against the single-node storage-engine profile
        | runner  | storageRoot                                    | bucket                | key                    | body                  | etag                             | size |
        | AWS CLI | target/storage-engine-it/phase5-awscli-current | attributes-engine-cli | reports/attributes.txt | attributes test body | 393ec468970cae6bff4ffd011f697682 | 20   |

  Rule: GetObjectAttributes returns the requested object's storage class from the storage-engine backend

    @implemented-and-validated @REQ-S3-012 @functional-requirement @s3-api @object-attributes @storage-class
    Scenario Outline: GetObjectAttributes returns the stored StorageClass through the selected storage-engine client
      Given the "<runner>" test application uses Spring profile "storage-engine", property "storage.engine.filesystem.root" at "<storageRoot>", and one filesystem node
      And its storage catalogs use these YAML fixtures:
        | catalog property             | fixture                              |
        | storage.engine.policies.dir   | storage-policies/minio-standard.yaml |
        | storage.engine.devices.dir    | storage-devices/local-disk-0.yaml    |
        | storage.engine.disksets.dir   | disk-sets/default-diskset.yaml       |
      And bucket "<bucket>" exists
      And object "<key>" is stored in bucket "<bucket>" with body "<body>"
      When GetObjectAttributes requests StorageClass for "<key>" in bucket "<bucket>" via "<runner>"
      Then the response status is 200
      And GetObjectAttributes returns StorageClass "STANDARD" via "<runner>"

      @webclient-required
      Examples: WebTestClient against the single-node storage-engine profile
        | runner        | storageRoot                                      | bucket                      | key                        | body                      |
        | WebTestClient | target/storage-engine-it/current | attributes-class-engine-web | reports/storage-class.txt | storage class test body |

      @awscli-required
      Examples: AWS CLI against the single-node storage-engine profile
        | runner  | storageRoot                                   | bucket                      | key                        | body                      |
        | AWS CLI | target/storage-engine-it/phase5-awscli-current | attributes-class-engine-cli | reports/storage-class.txt | storage class test body |

  Rule: GetObjectAttributes reports NoSuchKey when an existing bucket has no requested object

    @REQ-S3-013 @implemented-and-validated @functional-requirement @s3-api @object-attributes
    Scenario Outline: GetObjectAttributes returns NoSuchKey for an absent key in the selected storage-engine bucket
      Given the "<runner>" test application uses Spring profile "storage-engine", property "storage.engine.filesystem.root" at "<storageRoot>", and one filesystem node
      And its storage catalogs use these YAML fixtures:
        | catalog property             | fixture                              |
        | storage.engine.policies.dir   | storage-policies/minio-standard.yaml |
        | storage.engine.devices.dir    | storage-devices/local-disk-0.yaml    |
        | storage.engine.disksets.dir   | disk-sets/default-diskset.yaml       |
      And bucket "<bucket>" exists
      When GetObjectAttributes requests StorageClass for "reports/missing-attributes.txt" in bucket "<bucket>" via "<runner>"
      Then the response status is 404
      And the service error code is "NoSuchKey"

      @webclient-required
      Examples: WebTestClient against the single-node storage-engine profile
        | runner        | storageRoot                       | bucket                       |
        | WebTestClient | target/storage-engine-it/current | attributes-missing-engine-web |

      @awscli-required
      Examples: AWS CLI against the single-node storage-engine profile
        | runner  | storageRoot                                    | bucket                       |
        | AWS CLI | target/storage-engine-it/phase5-awscli-current | attributes-missing-engine-cli |

  Rule: GetObjectAttributes reports NoSuchBucket when the requested bucket is absent

    @REQ-S3-014 @implemented-and-validated @functional-requirement @s3-api @object-attributes
    Scenario Outline: GetObjectAttributes returns NoSuchBucket for a missing storage-engine bucket
      Given the "<runner>" test application uses Spring profile "storage-engine", property "storage.engine.filesystem.root" at "<storageRoot>", and one filesystem node
      And its storage catalogs use these YAML fixtures:
        | catalog property             | fixture                              |
        | storage.engine.policies.dir   | storage-policies/minio-standard.yaml |
        | storage.engine.devices.dir    | storage-devices/local-disk-0.yaml    |
        | storage.engine.disksets.dir   | disk-sets/default-diskset.yaml       |
      And bucket "<bucket>" does not exist
      When GetObjectAttributes requests StorageClass for "reports/attributes.txt" in bucket "<bucket>" via "<runner>"
      Then the response status is 404
      And the service error code is "NoSuchBucket"

      @webclient-required
      Examples: WebTestClient against the single-node storage-engine profile
        | runner        | storageRoot                       | bucket                       |
        | WebTestClient | target/storage-engine-it/current | attributes-no-bucket-web     |

      @awscli-required
      Examples: AWS CLI against the single-node storage-engine profile
        | runner  | storageRoot                                    | bucket                       |
        | AWS CLI | target/storage-engine-it/phase5-awscli-current | attributes-no-bucket-cli     |

  Rule: Legacy GetBucketLifecycle and DeleteBucketLifecycle preserve lifecycle configuration behavior without claiming expiration enforcement

    @implemented-and-validated @REQ-S3-015 @functional-requirement @s3-api @lifecycle
    Scenario Outline: Legacy lifecycle operations read a configured rule and remove it through the selected storage-engine client
      Given the "<runner>" test application uses Spring profile "storage-engine", property "storage.engine.filesystem.root" at "<storageRoot>", and one filesystem node
      And its storage catalogs use these YAML fixtures:
        | catalog property             | fixture                              |
        | storage.engine.policies.dir   | storage-policies/minio-standard.yaml |
        | storage.engine.devices.dir    | storage-devices/local-disk-0.yaml    |
        | storage.engine.disksets.dir   | disk-sets/default-diskset.yaml       |
      And bucket "<bucket>" exists
      When PutBucketLifecycleConfiguration is applied to bucket "<bucket>" with an enabled "tmp/" expiration rule of 30 days
      Then the response status is 200
      When GetBucketLifecycle is requested for bucket "<bucket>"
      Then the response status is 200
      And legacy GetBucketLifecycle returns exactly one enabled rule "expire-tmp-objects" for prefix "tmp/" with expiration after 30 days
      When DeleteBucketLifecycle is requested for bucket "<bucket>"
      Then the response status is 204
      When the S3 API retrieves lifecycle configuration for bucket "<bucket>"
      Then the response status is 404
      And the response body contains "NoSuchLifecycleConfiguration"

      @webclient-required
      Examples: WebTestClient against the single-node storage-engine profile
        | runner        | storageRoot                       | bucket                     |
        | WebTestClient | target/storage-engine-it/current | legacy-lifecycle-web       |

      @awscli-required
      Examples: AWS CLI against the single-node storage-engine profile
        | runner  | storageRoot                                    | bucket                    |
        | AWS CLI | target/storage-engine-it/phase5-awscli-current | legacy-lifecycle-awscli   |

    @implemented-and-validated @REQ-S3-016 @functional-requirement @s3-api @lifecycle
    Scenario Outline: Deprecated PutBucketLifecycle stores a rule visible through both lifecycle read models
      Given the "<runner>" test application uses Spring profile "storage-engine", property "storage.engine.filesystem.root" at "<storageRoot>", and one filesystem node
      And its storage catalogs use these YAML fixtures:
        | catalog property             | fixture                              |
        | storage.engine.policies.dir   | storage-policies/minio-standard.yaml |
        | storage.engine.devices.dir    | storage-devices/local-disk-0.yaml    |
        | storage.engine.disksets.dir   | disk-sets/default-diskset.yaml       |
      And bucket "<bucket>" exists
      When legacy PutBucketLifecycle is applied to bucket "<bucket>" with an enabled "tmp/" expiration rule of 30 days
      Then the response status is 200
      When GetBucketLifecycle is requested for bucket "<bucket>"
      Then the response status is 200
      And legacy GetBucketLifecycle returns exactly one enabled rule "expire-tmp-objects" for prefix "tmp/" with expiration after 30 days
      When the S3 API retrieves lifecycle configuration for bucket "<bucket>"
      Then the response status is 200
      And the lifecycle response contains exactly one enabled rule "expire-tmp-objects" for prefix "tmp/" with expiration after 30 days

      @webclient-required
      Examples: WebTestClient against the single-node storage-engine profile
        | runner        | storageRoot                       | bucket                   |
        | WebTestClient | target/storage-engine-it/current | legacy-put-lifecycle-web |

      @awscli-required
      Examples: AWS CLI against the single-node storage-engine profile
        | runner  | storageRoot                                    | bucket                    |
        | AWS CLI | target/storage-engine-it/phase5-awscli-current | legacy-put-lifecycle-cli |

  Rule: Bucket website configuration APIs must preserve the S3 IndexDocument and ErrorDocument structures when writing, reading, and removing configuration

    @implemented-and-validated @REQ-S3-017 @functional-requirement @s3-api @website
    Scenario Outline: PutBucketWebsite, GetBucketWebsite, and DeleteBucketWebsite preserve a configured document pair
      Given the "<runner>" test application uses Spring profile "storage-engine", property "storage.engine.filesystem.root" at "<storageRoot>", and one filesystem node
      And its storage catalogs use these YAML fixtures:
        | catalog property             | fixture                              |
        | storage.engine.policies.dir   | storage-policies/minio-standard.yaml |
        | storage.engine.devices.dir    | storage-devices/local-disk-0.yaml    |
        | storage.engine.disksets.dir   | disk-sets/default-diskset.yaml       |
      And bucket "<bucket>" exists
      When PutBucketWebsite is applied to bucket "<bucket>" with index suffix "index.html" and error key "errors/404.html"
      Then the response status is 200
      When GetBucketWebsite is requested for bucket "<bucket>"
      Then the response status is 200
      And GetBucketWebsite returns index suffix "index.html" and error key "errors/404.html"
      When DeleteBucketWebsite is requested for bucket "<bucket>"
      Then the response status is 204
      When GetBucketWebsite is requested for bucket "<bucket>"
      Then the response status is 404
      And the response body contains "NoSuchWebsiteConfiguration"

      @webclient-required
      Examples: WebTestClient against the single-node storage-engine profile
        | runner        | storageRoot                       | bucket                 |
        | WebTestClient | target/storage-engine-it/current | website-config-web     |

      @awscli-required
      Examples: AWS CLI against the single-node storage-engine profile
        | runner  | storageRoot                                    | bucket                  |
        | AWS CLI | target/storage-engine-it/phase5-awscli-current | website-config-awscli   |

    @implemented-and-validated @REQ-S3-018 @functional-requirement @s3-api @website
    Scenario Outline: PutBucketWebsite, GetBucketWebsite, and DeleteBucketWebsite preserve redirect-all-requests configuration
      Given the "<runner>" test application uses Spring profile "storage-engine", property "storage.engine.filesystem.root" at "<storageRoot>", and one filesystem node
      And its storage catalogs use these YAML fixtures:
        | catalog property             | fixture                              |
        | storage.engine.policies.dir   | storage-policies/minio-standard.yaml |
        | storage.engine.devices.dir    | storage-devices/local-disk-0.yaml    |
        | storage.engine.disksets.dir   | disk-sets/default-diskset.yaml       |
      And bucket "<bucket>" exists
      When PutBucketWebsite is applied to bucket "<bucket>" with redirect host "www.example.org" and protocol "https"
      Then the response status is 200
      When GetBucketWebsite is requested for bucket "<bucket>"
      Then the response status is 200
      And GetBucketWebsite returns redirect host "www.example.org" and protocol "https"
      When DeleteBucketWebsite is requested for bucket "<bucket>"
      Then the response status is 204
      When GetBucketWebsite is requested for bucket "<bucket>"
      Then the response status is 404
      And the response body contains "NoSuchWebsiteConfiguration"

      @webclient-required
      Examples: WebTestClient against the single-node storage-engine profile
        | runner        | storageRoot                       | bucket                    |
        | WebTestClient | target/storage-engine-it/current | website-redirect-web      |

      @awscli-required
      Examples: AWS CLI against the single-node storage-engine profile
        | runner  | storageRoot                                    | bucket                     |
        | AWS CLI | target/storage-engine-it/phase5-awscli-current | website-redirect-awscli    |

  Rule: Unsupported or config-only S3 capabilities must expose their documented responses; accepting configuration does not imply versioning, object-lock, lifecycle, encryption, restore, or replication enforcement

    @implemented-and-validated @REQ-S3-007-A @functional-requirement @s3-api @versioning @webclient-required @awscli-required
    Scenario: GetBucketVersioning returns a versioning status indicating versioning is not enabled, not a 500 error
      Given bucket "versioning-bucket" exists
      When bucket versioning is requested for "versioning-bucket"
      Then the response status is 200
      And the bucket versioning response does not contain an "Enabled" versioning status

    @implemented-and-validated @REQ-S3-007-B @functional-requirement @s3-api @versioning @webclient-required @awscli-required
    Scenario: PutBucketVersioning persists its Enabled configuration and assigns object version IDs on PutObject
      Given bucket "versioning-bucket" exists
      And an object with key "uploads/versioned.txt" and content "enabled-object-versioning"
      When bucket versioning is enabled for "versioning-bucket"
      Then the response status is 200
      When bucket versioning is requested for "versioning-bucket"
      Then the response status is 200
      And the bucket versioning response contains an "Enabled" versioning status
      When the object is stored via S3 API in bucket "versioning-bucket"
      Then the response status is 200
      And a non-blank object version ID is returned

    @implemented-and-validated @REQ-S3-007-C @functional-requirement @s3-api @object-lock @webclient-required @awscli-required
    Scenario: GetObjectLockConfiguration returns the S3 configuration-not-found error when Object Lock was never enabled
      Given bucket "object-lock-bucket" exists
      When the S3 API retrieves object lock configuration for bucket "object-lock-bucket"
      Then the response status is 404
      And the service error code is "ObjectLockConfigurationNotFoundError"

    @implemented-and-validated @REQ-S3-007-C @functional-requirement @s3-api @object-lock @webclient-required @awscli-required
    Scenario: PutObjectLockConfiguration persists a default retention rule and Get returns its S3 representation
      Given bucket "object-lock-configured-bucket" exists
      And bucket versioning is enabled for "object-lock-configured-bucket"
      When PutObjectLockConfiguration enables Object Lock on bucket "object-lock-configured-bucket" with "GOVERNANCE" retention for 5 days
      Then the response status is 200
      When the S3 API retrieves object lock configuration for bucket "object-lock-configured-bucket"
      Then the response status is 200
      And the object lock configuration response reports "Enabled" with default retention "GOVERNANCE" for 5 days

    @implemented-and-validated @REQ-S3-007-D @functional-requirement @s3-api @lifecycle @webclient-required @awscli-required
    Scenario: GetBucketLifecycleConfiguration on a bucket without lifecycle rules returns 404 NoSuchLifecycleConfiguration per S3 specification
      Given bucket "lifecycle-bucket" exists
      When the S3 API retrieves lifecycle configuration for bucket "lifecycle-bucket"
      Then the response status is 404
      And the response body contains "NoSuchLifecycleConfiguration"

    @implemented-and-validated @REQ-S3-007-E @functional-requirement @s3-api @lifecycle @webclient-required @awscli-required
    Scenario: GetBucketLifecycleConfiguration returns a configured rule without claiming lifecycle enforcement
      Given bucket "lifecycle-config-bucket" exists
      When PutBucketLifecycleConfiguration is applied to bucket "lifecycle-config-bucket" with an enabled "tmp/" expiration rule of 30 days
      Then the response status is 200
      When the S3 API retrieves lifecycle configuration for bucket "lifecycle-config-bucket"
      Then the response status is 200
      And the lifecycle response contains exactly one enabled rule "expire-tmp-objects" for prefix "tmp/" with expiration after 30 days

  Rule: ListObjectsV2 continuation tokens must page through sorted contents without omissions or duplicates

    @implemented-and-validated @REQ-S3-010 @functional-requirement @s3-api @list-objects @webclient-required @awscli-required
    Scenario: ListObjectsV2 returns bounded pages and resumes at the next key with an opaque continuation token
      Given bucket "reports-archive" exists
      And object "reports/2026-03.json" is stored in bucket "reports-archive" with body "March close"
      And object "reports/2026-01.json" is stored in bucket "reports-archive" with body "January close"
      And object "reports/2026-02.json" is stored in bucket "reports-archive" with body "February close"
      When ListObjectsV2 is requested for bucket "reports-archive" with max-keys 2
      Then the response status is 200
      And the ListObjectsV2 response uses S3 XML root "ListBucketResult" in namespace "http://s3.amazonaws.com/doc/2006-03-01/"
      And the ListObjectsV2 response contains keys in order "reports/2026-01.json", "reports/2026-02.json"
      And the ListObjectsV2 response returns the stored ETag for key "reports/2026-01.json"
      And the ListObjectsV2 page reports key count 2 and max keys 2
      And the ListObjectsV2 page is truncated and provides a next continuation token
      When the next ListObjectsV2 page is requested for bucket "reports-archive" using the captured continuation token
      Then the response status is 200
      And the ListObjectsV2 response contains exactly key "reports/2026-03.json"
      And the ListObjectsV2 page reports key count 1 and max keys 2
      And the ListObjectsV2 page is complete and echoes the continuation token without another page token

    @implemented-and-validated @REQ-S3-010 @functional-requirement @s3-api @list-objects @webclient-required @awscli-required
    Scenario: ListObjectsV2 applies the requested Prefix before returning sorted object keys
      Given bucket "reports-prefix-archive" exists
      And object "reports/2026-02/final.json" is stored in bucket "reports-prefix-archive" with body "February close"
      And object "reports/2026-01/final.json" is stored in bucket "reports-prefix-archive" with body "January close"
      And object "reports/2026-02/manifest.json" is stored in bucket "reports-prefix-archive" with body "February manifest"
      And object "exports/2026-02/final.json" is stored in bucket "reports-prefix-archive" with body "Exported close"
      When ListObjectsV2 is requested for bucket "reports-prefix-archive" with prefix "reports/2026-02/" and max-keys 10
      Then the response status is 200
      And the ListObjectsV2 response echoes prefix "reports/2026-02/"
      And the ListObjectsV2 response contains keys in order "reports/2026-02/final.json", "reports/2026-02/manifest.json"
      And the ListObjectsV2 page reports key count 2 and max keys 10
      And the ListObjectsV2 page is complete and has no next continuation token

    @implemented-and-validated @REQ-S3-010 @functional-requirement @s3-api @list-objects @webclient-required @awscli-required
    Scenario: ListObjectsV2 rejects a continuation token that was not issued by the bucket listing
      Given bucket "reports-archive" exists
      When ListObjectsV2 is requested for bucket "reports-archive" with max-keys 2 and continuation token "not-a-valid-listing-token"
      Then the response status is 400
      And the service error code is "InvalidToken"

    @implemented-and-validated @REQ-S3-010 @functional-requirement @s3-api @list-objects @webclient-required @awscli-required
    Scenario: ListObjectsV2 rejects a continuation token issued for another bucket
      Given bucket "reports-token-source-archive" exists
      And bucket "reports-token-target-archive" exists
      And object "reports/2026-01.json" is stored in bucket "reports-token-source-archive" with body "January close"
      And object "reports/2026-02.json" is stored in bucket "reports-token-source-archive" with body "February close"
      When ListObjectsV2 is requested for bucket "reports-token-source-archive" with prefix "reports/" and max-keys 1
      Then the response status is 200
      And the ListObjectsV2 page is truncated and provides a next continuation token
      When the captured ListObjectsV2 continuation token is presented for bucket "reports-token-target-archive" with prefix "reports/"
      Then the response status is 400
      And the service error code is "InvalidToken"

    @implemented-and-validated @REQ-S3-010 @functional-requirement @s3-api @list-objects @webclient-required @awscli-required
    Scenario: ListObjectsV2 rejects a continuation token issued for another prefix in the same bucket
      Given bucket "reports-token-prefix-archive" exists
      And object "reports/2026-01.json" is stored in bucket "reports-token-prefix-archive" with body "January close"
      And object "reports/2026-02.json" is stored in bucket "reports-token-prefix-archive" with body "February close"
      When ListObjectsV2 is requested for bucket "reports-token-prefix-archive" with prefix "reports/" and max-keys 1
      Then the response status is 200
      And the ListObjectsV2 page is truncated and provides a next continuation token
      When the captured ListObjectsV2 continuation token is presented for bucket "reports-token-prefix-archive" with prefix "exports/"
      Then the response status is 400
      And the service error code is "InvalidToken"

    @implemented-and-validated @REQ-S3-010 @functional-requirement @s3-api @list-objects @webclient-required @awscli-required
    Scenario: A zero-key ListObjectsV2 page preserves the first object for a later positive-sized page
      Given bucket "reports-archive" exists
      And object "reports/2026-01.json" is stored in bucket "reports-archive" with body "January close"
      And object "reports/2026-02.json" is stored in bucket "reports-archive" with body "February close"
      When ListObjectsV2 is requested for bucket "reports-archive" with max-keys 0
      Then the response status is 200
      And the ListObjectsV2 response contains no object keys
      And the ListObjectsV2 page reports key count 0 and max keys 0
      And the ListObjectsV2 page is truncated and provides a next continuation token
      When the next ListObjectsV2 page is requested for bucket "reports-archive" using the captured continuation token with max-keys 1
      Then the response status is 200
      And the ListObjectsV2 response contains exactly key "reports/2026-01.json"
      And the ListObjectsV2 page reports key count 1 and max keys 1

    @implemented-and-validated @REQ-S3-010 @functional-requirement @s3-api @list-objects @webclient-required @awscli-required
    Scenario: ListObjectsV2 rejects a tampered continuation token with otherwise valid cursor data
      Given bucket "reports-archive" exists
      And object "reports/2026-01.json" is stored in bucket "reports-archive" with body "January close"
      And object "reports/2026-02.json" is stored in bucket "reports-archive" with body "February close"
      When ListObjectsV2 is requested for bucket "reports-archive" with max-keys 1
      Then the response status is 200
      And the ListObjectsV2 page is truncated and provides a next continuation token
      When the captured ListObjectsV2 continuation token is tampered and presented for bucket "reports-archive"
      Then the response status is 400
      And the service error code is "InvalidToken"
