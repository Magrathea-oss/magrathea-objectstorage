@requirement @single-node-backend @put-object @headers @webclient-required
Business Need: PutObject header, metadata, and checksum handling against the single-node in-memory backend
  As an S3-compatible client validating through WebTestClient or AWS CLI against
  a single-node Magrathea deployment,
  I want Content-MD5 to be verified against the uploaded bytes before an object
  replacement is committed, and I want the request checksum to remain distinct from
  persisted user metadata,
  So that clients can detect corrupted uploads and a rejected checksum cannot
  replace previously committed object data. Other header support and security
  enforcement boundaries remain explicitly scoped by their individual scenarios.

  This feature shares the single-node-backend validation scope described in
  single-node-backend-bucket-operations.feature (no "storage-engine" profile active,
  InMemoryReactiveS3ObjectRepository backs the object repository). It was extracted
  from the legacy features/object-store/put_object.feature ("PutObject API — Anomaly
  Tests"), which mixed genuine header-handling requirements with plain CRUD
  duplicates (now in single-node-backend-object-crud.feature) and one non-observable
  pseudo-scenario asserting behavior "verified by code review," which has been
  dropped: it described no runtime-observable outcome and does not belong in an
  executable requirement per AGENTS.md §A.2.

  Rule: Storage class values are accepted without validation against a fixed AWS enum

    @implemented-and-validated @REQ-SINGLENODE-PUTHDR-001 @functional-requirement @webclient-required
    Scenario: WebTestClient PutObject accepts a nonstandard storage class and preserves its bytes
      Given bucket "test-bucket" exists
      And an object with key "storage-class/2026/nonstandard-webclient.txt" and content "Storage class compatibility fixture"
      When the object is stored via S3 API with storage class "PARANOIC_MODE"
      Then the response status is 200
      And the object appears in the object list
      When the object is retrieved via S3 API
      Then the response status is 200
      And the content is "Storage class compatibility fixture"

    @implemented-and-validated @REQ-SINGLENODE-PUTHDR-001 @functional-requirement @awscli-required @awscli-only
    Scenario: AWS CLI PutObject accepts a nonstandard storage class and preserves its bytes
      Given the S3 API is running with the single-node in-memory backend and no storage-engine profile active
      And bucket "test-bucket" exists
      And an object with key "storage-class/2026/nonstandard-awscli.txt" and content "Storage class compatibility fixture"
      When the object is stored via AWS CLI with storage class "PARANOIC_MODE"
      Then the response status is 200
      And the object appears in the object list
      When the object is retrieved via S3 API
      Then the response status is 200
      And the content is "Storage class compatibility fixture"
      # Documents that the storage class field is not validated against a fixed
      # enum of AWS-defined values (STANDARD, GLACIER, ...); any string is accepted.

  Rule: PutObject metadata and checksum headers are retained verbatim through HEAD or GET without claiming checksum verification

    The checksum strings in these scenarios are opaque fixtures. These scenarios
    validate request-header retention and the named HEAD/GET response projection;
    they do not calculate or validate checksum bytes. They do not replace the
    Content-MD5 integrity contract in REQ-SINGLENODE-PUTHDR-008 or broader S3
    checksum semantics.

    @implemented-and-validated @REQ-SINGLENODE-PUTHDR-002 @functional-requirement @webclient-required
    Scenario: Put object stores user metadata headers
      Given bucket "test-bucket" exists
      And an object with key "metadata/2026/meta-test.txt" and content "project metadata fixture"
      When the object is stored via S3 API with metadata header "x-amz-meta-project" value "magrathea"
      Then the response status is 200
      And the object metadata returned by HEAD contains header "x-amz-meta-project" with value "magrathea"

    @implemented-and-validated @REQ-SINGLENODE-PUTHDR-002 @functional-requirement @awscli-required @awscli-only
    Scenario: AWS CLI PutObject stores user metadata returned by HeadObject
      Given the S3 API is running with the single-node in-memory backend and no storage-engine profile active
      And bucket "test-bucket" exists
      And an object with key "metadata/2026/awscli-meta-test.txt" and content "AWS CLI project metadata fixture"
      When the object is stored via AWS CLI with user metadata
        | project | magrathea |
      Then the response status is 200
      Then AWS CLI HeadObject contains user metadata "project" with value "magrathea"

    @implemented-and-validated @REQ-SINGLENODE-PUTHDR-003 @functional-requirement @webclient-required
    Scenario: Put object stores checksum SHA256 header
      Given bucket "test-bucket" exists
      And an object with key "checksum-test.txt" and content "data"
      When the object is stored via S3 API with header "x-amz-checksum-sha256" value "deadbeef1234567890abcdef1234567890"
      Then the response status is 200
      And the object metadata returned by HEAD contains header "x-amz-checksum-sha256" with value "deadbeef1234567890abcdef1234567890"

    @implemented-and-validated @REQ-SINGLENODE-PUTHDR-004 @functional-requirement @webclient-required
    Scenario: Put object ignores x-amz-checksum-crc64nvme (AWS CLI v2 default)
      Given bucket "test-bucket" exists
      And an object with key "crc64-test.txt" and content "data"
      When the object is stored via S3 API with header "x-amz-checksum-crc64nvme" value "crc64value"
      Then the response status is 200
      And the object metadata returned by HEAD contains header "x-amz-checksum-crc64nvme" with value "crc64value"

    @implemented-and-validated @REQ-SINGLENODE-PUTHDR-005 @functional-requirement @webclient-required
    Scenario: Put object ignores x-amz-sdk-checksum-algorithm (AWS CLI v2 default)
      Given bucket "test-bucket" exists
      And an object with key "sdk-checksum-test.txt" and content "data"
      When the object is stored via S3 API with header "x-amz-sdk-checksum-algorithm" value "crc64nvme"
      Then the response status is 200
      And the object metadata returned by HEAD contains header "x-amz-sdk-checksum-algorithm" with value "crc64nvme"

    @implemented-and-validated @REQ-SINGLENODE-PUTHDR-006 @functional-requirement @webclient-required
    Scenario: Put object with direct x-amz-checksum header (no SDK hint) succeeds and echoes in HEAD
      Given bucket "test-bucket" exists
      And an object with key "direct-checksum-test.txt" and content "data"
      When the object is stored via S3 API with direct checksum header "x-amz-checksum-crc32c" value "AAAAAA=="
      Then the response status is 200
      And the object metadata returned by HEAD contains header "x-amz-checksum-crc32c" with value "AAAAAA=="

    @implemented-and-validated @REQ-SINGLENODE-PUTHDR-007 @functional-requirement @webclient-required
    Scenario: PutObject with checksum echo in GET
      Given bucket "test-bucket" exists
      And an object with key "checksum-get-test.txt" and content "data"
      When the object is stored via S3 API with header "x-amz-checksum-sha256" value "deadbeef"
      Then the response status is 200
      And GET response contains checksum header "x-amz-checksum-sha256" with value "deadbeef"

  Rule: Content-MD5 must match the uploaded bytes before PutObject can replace an object

    @implemented-and-validated @REQ-SINGLENODE-PUTHDR-008 @functional-requirement @non-functional-requirement @integrity @webclient-required
    Scenario: WebTestClient verifies Content-MD5 and preserves committed bytes after a mismatched replacement
      Given bucket "test-bucket" exists
      And an object with key "integrity/2026-10-28/content-md5-webclient.txt" and content "data"
      When the object is stored via S3 API with Content-MD5 header "jXd/OF09/siBXSD3SWAm3A=="
      Then the response status is 200
      And the response ETag header is "\"8d777f385d3dfec8815d20f7496026dc\""
      When the object is overwritten via S3 API with content "replacement body" and Content-MD5 header "jXd/OF09/siBXSD3SWAm3A=="
      Then the response status is 400
      And the S3 error code is "BadDigest"
      When the object is retrieved via S3 API
      Then the response status is 200
      And the content is "data"
      And the object metadata does not contain header "Content-MD5"

    @implemented-and-validated @REQ-SINGLENODE-PUTHDR-008 @functional-requirement @non-functional-requirement @integrity @awscli-required @awscli-only
    Scenario: AWS CLI verifies Content-MD5 and preserves committed bytes after a mismatched replacement
      Given the S3 API is running with the single-node in-memory backend and no storage-engine profile active
      And bucket "test-bucket" exists
      And an object with key "integrity/2026-10-28/content-md5-awscli.txt" and content "data"
      When the object is stored via AWS CLI with content-md5 "jXd/OF09/siBXSD3SWAm3A=="
      Then the response status is 200
      When the object is overwritten via AWS CLI with content "replacement body" and content-md5 "jXd/OF09/siBXSD3SWAm3A=="
      Then the response status is 400
      And the S3 error code is "BadDigest"
      When the object is retrieved via S3 API
      Then the response status is 200
      And the content is "data"
      Then AWS CLI HeadObject reports ContentLength 4 and ETag "\"8d777f385d3dfec8815d20f7496026dc\""

  Rule: SSE request headers are retained only as metadata in the unsecured single-node backend

    These scenarios require the default in-memory backend to retain the named encryption-related request headers in object metadata and echo them from HEAD. They validate metadata retention only; they do not validate whether stored bytes are encrypted, verify server-side encryption, validate SSE-C customer keys, or contact a KMS. In particular, the SSE-C and SSE-KMS examples below do not claim those encryption modes are supported. REQ-SEC-009 separately requires SSE-S3 encryption at rest; inspection-copy tests do not establish that the selected backend persists ciphertext.

    @implemented-and-validated @REQ-SINGLENODE-PUTHDR-009 @functional-requirement @webclient-required
    Scenario: PutObject retains the SSE-S3 algorithm header as opaque metadata
      Given bucket "test-bucket" exists
      And an object with key "sse-test.txt" and content "data"
      When the object is stored via S3 API with header "x-amz-server-side-encryption" value "AES256"
      Then the response status is 200
      And the object metadata returned by HEAD contains header "x-amz-server-side-encryption" with value "AES256"
      # This unsecured single-node header scenario stores and echoes metadata only.
      # REQ-SEC-009 separately requires encryption at rest; inspection-copy tests do not establish backend persistence.

    @implemented-and-validated @REQ-SINGLENODE-PUTHDR-010 @functional-requirement @webclient-required
    Scenario: PutObject retains the SSE-C algorithm header as opaque metadata
      Given bucket "test-bucket" exists
      And an object with key "ssec-test.txt" and content "data"
      When the object is stored via S3 API with header "x-amz-server-side-encryption-customer-algorithm" value "AES256"
      Then the response status is 200
      And the object metadata returned by HEAD contains header "x-amz-server-side-encryption-customer-algorithm" with value "AES256"

    @implemented-and-validated @REQ-SINGLENODE-PUTHDR-011 @functional-requirement @webclient-required
    Scenario: PutObject retains SSE-KMS headers as opaque metadata
      Given bucket "test-bucket" exists
      And an object with key "sse-kms-test.txt" and content "data"
      When the object is stored via S3 API with SSE header "x-amz-server-side-encryption" value "aws:kms" and KMS key "test-key"
      Then the response status is 200
      And HEAD response contains SSE header "x-amz-server-side-encryption" with value "aws:kms"
      And HEAD response contains SSE header "x-amz-server-side-encryption-aws-kms-key-id" with value "test-key"

  Rule: SigV4 request signature headers are accepted without validation in default unsecured mode

    Opt-in secured mode (`s3.security.enabled=true`) now verifies SigV4 Authorization
    headers for configured in-process access keys. These scenarios document the
    default unsecured compatibility mode, where SigV4-related headers are tolerated
    without enabling authentication so that existing trusted-environment client
    integrations continue to work. Secured authentication, selected-route IAM
    authorization, durable audit, SSE-S3, and dual WebTestClient/AWS CLI behavior are
    specified separately by REQ-SEC-001..016.

    @REQ-SINGLENODE-PUTHDR-012 @protocol-smoke @not-implemented @webclient-required
    Scenario Outline: Put object accepts SigV4-related headers without validating them
      Given bucket "test-bucket" exists
      And an object with key "<key>" and content "data"
      When the object is stored via S3 API with header "<header>" value "<value>"
      Then the response status is 200

      Examples: SigV4 headers tolerated only in explicitly unsecured mode
        | key         | header               | value                                                     |
        | date-test.txt | X-Amz-Date          | 20260527T000000Z                                          |
        | sha-test.txt  | X-Amz-Content-SHA256 | unhashedpayload                                            |
        | auth-test.txt | Authorization        | AWS4-HMAC-SHA256 Credential=.../s3/aws4_request            |

  Rule: Non-S3 protocol headers do not affect the PutObject outcome

    @REQ-SINGLENODE-PUTHDR-013 @protocol-smoke @webclient-required
    Scenario Outline: Put object ignores non-S3 protocol headers
      Given bucket "test-bucket" exists
      And an object with key "<key>" and content "data"
      When the object is stored via S3 API with header "<header>" value "<value>"
      Then the response status is 200

      Examples:
        | key            | header      | value           |
        | ua-test.txt     | User-Agent  | aws-sdk-v2       |
        | expect-test.txt | Expect      | 100-continue     |

  Rule: PutObject must not expose a version ID when bucket versioning is disabled

    @implemented-and-validated @REQ-SINGLENODE-PUTHDR-014 @functional-requirement @webclient-required
    Scenario: PutObject response omits version ID when versioning is disabled
      Given bucket "test-bucket" exists
      And an object with key "objects/2026/unversioned-webclient.txt" and content "Unversioned report fixture"
      When the object is stored via S3 API
      Then the response status is 200
      And the response header "x-amz-version-id" is absent

    @implemented-and-validated @REQ-SINGLENODE-PUTHDR-014 @functional-requirement @awscli-required @awscli-only
    Scenario: AWS CLI PutObject response omits VersionId when versioning is disabled
      Given the S3 API is running with the single-node in-memory backend and no storage-engine profile active
      And bucket "test-bucket" exists
      And an object with key "objects/2026/unversioned-awscli.txt" and content "AWS CLI unversioned report fixture"
      When the object is stored via AWS CLI with default headers
      Then the response status is 200
      And AWS CLI PutObject response has no VersionId

  Rule: x-amz-expected-bucket-owner is accepted without cross-account validation

    @REQ-SINGLENODE-PUTHDR-015 @protocol-smoke @not-implemented @webclient-required
    Scenario: Put object with expected bucket owner
      Given bucket "test-bucket" exists
      And an object with key "owner-test.txt" and content "data"
      When the object is stored via S3 API with header "x-amz-expected-bucket-owner" value "expected-owner"
      Then the response status is 200

  Rule: CopyObject accepts a metadata directive without failing

    @REQ-SINGLENODE-PUTHDR-016 @protocol-smoke @webclient-required
    Scenario: Copy object with metadata directive returns 200
      Given bucket "test-bucket" exists
      And object "copy-source.txt" exists with content "Copy source data"
      When the object with key "copy-source.txt" is copied to "copy-target.txt" with metadata "REPLACE"
      Then the response status is 200

  Rule: Unsupported object-level lock and archive query requests fail closed without replacing data

    Magrathea does not implement object-level `?lock` or `?archive` operations.
    Until those operations have defined S3 behavior, a PUT carrying either query
    must return HTTP 501 with the S3 XML error `NotImplemented`; it must not fall
    through to ordinary PutObject handling. The existing object bytes remain
    readable after rejection. This fail-closed boundary does not claim object-lock
    enforcement, archive transitions, bucket-level lock configuration, or the
    separate object legal-hold and retention operations. WebTestClient exercises
    these raw query forms because the AWS CLI PutObject interface does not expose
    an arbitrary `lock` or `archive` subresource query.

    @implemented-and-validated @REQ-SINGLENODE-PUTHDR-017 @functional-requirement @non-functional-requirement @integrity @webclient-required
    Scenario: PUT with an unsupported lock query is rejected without overwriting the object
      Given bucket "test-bucket" exists
      And object "lock-me.txt" exists with content "Lockable data"
      When object "lock-me.txt" receives a PUT with the unsupported lock query and COMPLIANCE duration 30 days
      Then the response status is 501
      And the S3 error code is "NotImplemented"
      When the object is retrieved via S3 API
      Then the response status is 200
      And the content is "Lockable data"

    @implemented-and-validated @REQ-SINGLENODE-PUTHDR-018 @functional-requirement @non-functional-requirement @integrity @webclient-required
    Scenario: PUT with an unsupported archive query is rejected without overwriting the object
      Given bucket "test-bucket" exists
      And object "archive-me.txt" exists with content "Archivable data"
      When object "archive-me.txt" receives a PUT with the unsupported archive query and an empty body
      Then the response status is 501
      And the S3 error code is "NotImplemented"
      When the object is retrieved via S3 API
      Then the response status is 200
      And the content is "Archivable data"
