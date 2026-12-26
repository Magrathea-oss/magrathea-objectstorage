@requirement @single-node-backend @object-crud @extended @webclient-required
Business Need: Extended object operations against the single-node in-memory backend
  As an S3-compatible client using WebTestClient against a single-node Magrathea
  deployment,
  I want CopyObject, ListObjectVersions, RenameObject, UpdateObjectEncryption,
  GetObjectTorrent, and RestoreObject to behave correctly, or
  to have their real limitations documented rather than hidden behind a passing
  status-code check,
  So that client integrations relying on these operations know precisely which ones
  are genuinely implemented, which are config-only, and which are placeholders.

  This feature shares the single-node-backend validation scope described in
  single-node-backend-bucket-operations.feature (no "storage-engine" profile active,
  InMemoryReactiveS3ObjectRepository backs the object repository). It was extracted
  from the legacy features/object-store/object-crud.feature, which mixed genuine
  extended-operation coverage with basic CRUD duplicates (now paired under existing
  REQ-SINGLENODE-CRUD-* IDs in single-node-backend-object-crud.feature) and two
  scenarios that duplicated an existing 404 scenario in the same legacy file under a
  different name ("... returns error from service" variants of the copy-nonexistent-
  source and restore-nonexistent-object checks) — these duplicates were dropped, not
  migrated.

  Two production-code findings from this review upgraded scenario classifications
  beyond what Phase 1 tagging alone would have concluded from Gherkin text:

  - GetObjectTorrent (`ReactiveObjectService.getObjectTorrent` →
    `InMemoryReactiveS3ObjectRepository.findTorrent`) returns a hardcoded string,
    "Placeholder torrent file for %s/%s ... mock torrent response for S3 API
    compatibility," regardless of the object's real content. Tagged `@placeholder`,
    not `@protocol-smoke`.
  - RestoreObject (`S3ObjectOperationsHandler.restoreObject`) parses the
    RestoreObjectCommand request body (tier, days) but never uses it: it re-saves
    the existing object unchanged and returns 200. No restore-in-progress or
    restore-completed state is ever tracked. Tagged `@placeholder`, not
    `@protocol-smoke`.

  Rule: GetObject echoes SSE and checksum headers that were set at PutObject time

    @REQ-SINGLENODE-EXT-016 @functional-requirement @webclient-required
    Scenario: GetObject echoes SSE and checksum headers
      Given bucket "test-bucket" exists
      And an object with key "sse-echo-test.txt" and content "data"
      When the object is stored via S3 API with multiple headers
        | x-amz-server-side-encryption | AES256 |
        | x-amz-checksum-sha256 | deadbeef |
      Then the response status is 200
      And GET response contains SSE header "x-amz-server-side-encryption" with value "AES256"
      And GET response contains checksum header "x-amz-checksum-sha256" with value "deadbeef"

  Rule: CopyObject must copy content to a new key and reject a nonexistent source or target bucket

    @REQ-SINGLENODE-EXT-001 @implemented-and-validated @functional-requirement @webclient-required @awscli-required
    Scenario: Copy an object and preserve exact source and destination bytes
      Given bucket "test-bucket" exists
      And object "hello.txt" exists with content "Hello Magrathea!"
      When object "hello.txt" is copied to "copy.txt" in bucket "test-bucket"
      Then the response status is 200
      When the object with key "copy.txt" is retrieved via S3 API
      Then the content is "Hello Magrathea!"
      When the object with key "hello.txt" is retrieved via S3 API
      Then the content is "Hello Magrathea!"

    @REQ-SINGLENODE-EXT-002 @implemented-and-validated @functional-requirement @webclient-required @awscli-required
    Scenario: CopyObject reports NoSuchKey and creates no destination when the source is missing
      Given bucket "test-bucket" exists
      And object "ghost.txt" does not exist
      When object "ghost.txt" is copied to "still-ghost.txt" in bucket "test-bucket"
      Then the response status is 404
      And the S3 error code is "NoSuchKey"
      And object "still-ghost.txt" does not appear in the object list for bucket "test-bucket"

    @REQ-SINGLENODE-EXT-003 @implemented-and-validated @functional-requirement @webclient-required @awscli-required
    Scenario: CopyObject rejects a nonexistent destination bucket without changing the source
      Given bucket "test-bucket" exists
      And object "hello.txt" exists with content "Hello Magrathea!"
      And bucket "no-such-bucket" does not exist
      When object "hello.txt" is copied to "copy.txt" in bucket "no-such-bucket"
      Then the response status is 404
      And the S3 error code is "NoSuchBucket"
      When HEAD request is sent for bucket "no-such-bucket"
      Then the response status is 404
      When the object with key "hello.txt" is retrieved in bucket "test-bucket" via S3 API
      Then the content is "Hello Magrathea!"

  Rule: CopyObject applies COPY or REPLACE to user-defined metadata without changing source bytes or metadata

    @REQ-SINGLENODE-EXT-COPY-METADATA-001 @implemented-and-validated @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario Outline: CopyObject applies an explicit or default user-metadata directive
      Given bucket "test-bucket" exists
      And object "reports/source.txt" contains "Copy the original report" with user metadata:
        | origin | ingest  |
        | owner  | archive |
      When object "reports/source.txt" is copied to "reports/copied.txt" with metadata directive "<directive>" and user metadata:
        | owner | curated   |
        | stage | published |
      Then the response status is 200
      When the object with key "reports/copied.txt" is retrieved via S3 API
      Then the content is "Copy the original report"
      And object "reports/copied.txt" has exactly user metadata JSON '<destinationMetadata>'
      When the object with key "reports/source.txt" is retrieved via S3 API
      Then the content is "Copy the original report"
      And object "reports/source.txt" has exactly user metadata JSON '{"origin":"ingest","owner":"archive"}'

      Examples:
        | directive | destinationMetadata                    |
        | DEFAULT   | {"origin":"ingest","owner":"archive"} |
        | COPY      | {"origin":"ingest","owner":"archive"} |
        | REPLACE   | {"owner":"curated","stage":"published"} |

    @REQ-SINGLENODE-EXT-COPY-METADATA-003 @implemented-and-validated @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario: CopyObject REPLACE without new user metadata creates an empty destination metadata set
      Given bucket "test-bucket" exists
      And object "reports/source.txt" contains "Copy without metadata" with user metadata:
        | owner | archive |
      When object "reports/source.txt" is copied to "reports/copied.txt" with directive REPLACE and no user metadata
      Then the response status is 200
      When the object with key "reports/copied.txt" is retrieved via S3 API
      Then the content is "Copy without metadata"
      And object "reports/copied.txt" has exactly user metadata JSON '{}'
      And object "reports/source.txt" has exactly user metadata JSON '{"owner":"archive"}'

    @REQ-SINGLENODE-EXT-COPY-METADATA-002 @implemented-and-validated @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario: CopyObject rejects an unsupported user-metadata directive without replacing the destination
      Given bucket "test-bucket" exists
      And object "reports/source.txt" contains "Original report" with user metadata:
        | owner | source |
      And object "reports/copied.txt" contains "Previous destination" with user metadata:
        | owner | previous |
      When object "reports/source.txt" is copied to "reports/copied.txt" with metadata directive "MERGE" and user metadata:
        | owner | attempted |
      Then the response status is 400
      And the S3 error code is "InvalidArgument"
      When the object with key "reports/copied.txt" is retrieved via S3 API
      Then the content is "Previous destination"
      And object "reports/copied.txt" has exactly user metadata JSON '{"owner":"previous"}'
      When the object with key "reports/source.txt" is retrieved via S3 API
      Then the content is "Original report"
      And object "reports/source.txt" has exactly user metadata JSON '{"owner":"source"}'

  Rule: Unsupported conditional CopyObject requests must fail without replacing existing data

    Until source-version-consistent conditional CopyObject is implemented, the
    adapter must reject conditional copy headers rather than silently ignoring a
    client's predicate and overwriting a destination.

    @REQ-SINGLENODE-EXT-COPY-CONDITION-001 @implemented-and-validated @functional-requirement @integrity @s3-api @webclient-required @awscli-required
    Scenario Outline: CopyObject fails with PreconditionFailed when a source condition does not hold without changing either object
      Given bucket "test-bucket" exists
      And object "reports/source.txt" contains "Original report" with user metadata:
        | owner | source |
      And object "reports/copied.txt" contains "Previous destination" with user metadata:
        | owner | previous |
      When object "reports/source.txt" is copied to "reports/copied.txt" with source condition "<condition>" value '<value>'
      Then the response status is 412
      And the S3 error code is "PreconditionFailed"
      When the object with key "reports/copied.txt" is retrieved via S3 API
      Then the content is "Previous destination"
      And object "reports/copied.txt" has exactly user metadata JSON '{"owner":"previous"}'
      When the object with key "reports/source.txt" is retrieved via S3 API
      Then the content is "Original report"
      And object "reports/source.txt" has exactly user metadata JSON '{"owner":"source"}'

      Examples:
        | condition              | value                    |
        | if-match               | "not-the-source-etag"    |
        | if-none-match          | *                        |
        | if-modified-since      | 2099-01-01T00:00:00Z     |
        | if-unmodified-since    | 2020-01-01T00:00:00Z     |

  Rule: ListObjectVersions returns current objects but does not provide version IDs, history, or delete markers

    @REQ-SINGLENODE-EXT-004 @implemented-and-validated @functional-requirement @webclient-required @awscli-required
    Scenario: ListObjectVersions exposes one current entry without historical versions
      Given bucket "test-bucket" exists
      And object "hello.txt" exists with content "Original content"
      And object "hello.txt" exists with content "Current content"
      When object versions are listed via S3 API
      Then the response status is 200
      And the versions response contains object "hello.txt"
      And the version listing contains exactly one version and no delete markers
      When the object with key "hello.txt" is retrieved via S3 API
      Then the content is "Current content"

  Rule: RenameObject must move an object to a new key, including onto a nonexistent destination

    @REQ-SINGLENODE-EXT-006 @functional-requirement @webclient-required
    Scenario: Rename an object
      Given bucket "test-bucket" exists
      And object "rename-me.txt" exists with content "Rename me!"
      When object "rename-me.txt" is renamed to "renamed.txt"
      Then the response status is 200
      And object "rename-me.txt" does not appear in the object list
      And object "renamed.txt" content is "Rename me!"

    @REQ-SINGLENODE-EXT-007 @functional-requirement @webclient-required
    Scenario: Rename object to nonexistent destination
      Given bucket "test-bucket" exists
      And object "rename-me-2.txt" exists with content "Still here"
      When object "rename-me-2.txt" is renamed to "renamed.txt"
      Then the response status is 200
      And object "renamed.txt" content is "Still here"

    @REQ-SINGLENODE-EXT-008 @protocol-smoke @webclient-required
    Scenario: Rename nonexistent object
      Given bucket "test-bucket" exists
      And object "ghost-rename.txt" does not exist
      When object "ghost-rename.txt" is renamed to "still-ghost.txt"
      Then the response status is 404

  Rule: UpdateObjectEncryption persists an encryption configuration without enforcing encryption at rest

    @REQ-SINGLENODE-EXT-009 @functional-requirement @config-only @webclient-required
    Scenario: Update object encryption
      Given bucket "test-bucket" exists
      And object "encrypted-file.txt" exists with content "Encrypt me"
      When encryption is updated for object "encrypted-file.txt" with SSE algorithm "AES256"
      Then the response status is 200

    @REQ-SINGLENODE-EXT-010 @functional-requirement @config-only @webclient-required
    Scenario: Update object encryption with KMS key
      Given bucket "test-bucket" exists
      And object "kms-file.txt" exists with content "KMS encrypt"
      When encryption is updated for object "kms-file.txt" with SSE algorithm "aws:kms" and KMS key "arn:aws:kms:us-east-1:123:key/test"
      Then the response status is 200

    @REQ-SINGLENODE-EXT-011 @protocol-smoke @webclient-required
    Scenario: Update encryption for nonexistent object
      Given bucket "test-bucket" exists
      And object "ghost-encrypt.txt" does not exist
      When encryption is updated for object "ghost-encrypt.txt" with SSE algorithm "AES256"
      Then the response status is 404

  Rule: GetObjectTorrent returns a fixed placeholder response, not a real torrent derived from object content

    @REQ-SINGLENODE-EXT-012 @functional-requirement @placeholder @webclient-required
    Scenario: Get object torrent
      Given bucket "test-bucket" exists
      And object "torrent-file.txt" exists with content "Torrent data"
      When the torrent is retrieved for object "torrent-file.txt"
      Then the response status is 200
      # Response body is a hardcoded placeholder string, not a real BitTorrent file
      # derived from "Torrent data". See feature-level note above.

    @REQ-SINGLENODE-EXT-013 @protocol-smoke @webclient-required
    Scenario: Get torrent for nonexistent object
      Given bucket "test-bucket" exists
      When the torrent is retrieved for object "ghost-torrent.txt"
      Then the response status is 404

  Rule: RestoreObject accepts a restore request but does not track restore state or honor tier/duration

    @REQ-SINGLENODE-EXT-014 @functional-requirement @placeholder @webclient-required
    Scenario: Restore an object
      Given bucket "test-bucket" exists
      And object "restore-me.txt" exists with content "Restore me"
      When the object is restored via S3 API with tier "Standard" and days 30
      Then the response status is 200
      # The request body (tier, days) is parsed but discarded; the handler re-saves
      # the object unchanged. No restore-in-progress or restore-completed state is
      # ever tracked or observable. See feature-level note above.

    @REQ-SINGLENODE-EXT-014 @functional-requirement @placeholder @webclient-required
    Scenario: Restore object from Glacier with tier
      Given bucket "test-bucket" exists
      And object "glacier-restore.txt" exists with content "Glacier data"
      When the object is restored via S3 API with Glacier tier "Bulk" and days 60
      Then the response status is 200

    @REQ-SINGLENODE-EXT-015 @protocol-smoke @webclient-required
    Scenario: Restore nonexistent object
      Given bucket "test-bucket" exists
      When the object with key "ghost-restore.txt" is restored via S3 API
      Then the response status is 404
