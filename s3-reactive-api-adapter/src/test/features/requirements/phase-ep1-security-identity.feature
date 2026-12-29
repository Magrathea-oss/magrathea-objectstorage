@requirement @phase-ep1 @s3-api @security @identity @auth @business-need
Business Need: EP-1 S3 security and identity
  Magrathea must authenticate S3 requests, authorize actions deny-by-default,
  audit decisions, and encrypt protected object data at rest before it can be
  exposed to untrusted networks or claim production S3 compatibility.

  Rule: SigV4 authentication is required in secured mode

    @REQ-SEC-001 @functional-requirement @security @sigv4 @authentication @webclient-required @awscli-required @implemented-and-validated
    Scenario: Anonymous PutObject is rejected when secured S3 mode is enabled
      Given secured S3 mode is enabled with credential profile "tenant-a-dev"
      And bucket "secure-ingest" exists for account "111122223333"
      When an unsigned S3 PutObject request stores object "incoming/report.csv" with body "tenant data"
      Then the response status is 403
      And the S3 error code is "AccessDenied"
      And object "incoming/report.csv" is not stored in bucket "secure-ingest"

    @REQ-SEC-002 @functional-requirement @security @sigv4 @authentication @webclient-required @awscli-required @implemented-and-validated
    Scenario: Correctly signed SigV4 PutObject is accepted for a known access key
      Given secured S3 mode is enabled with access key "AKIAMAGRATHEATEST1" for principal "tenant-a-writer"
      And bucket "secure-ingest" exists for account "111122223333"
      When a SigV4 signed S3 PutObject request stores object "incoming/report.csv" with body "tenant data"
      Then the response status is 200
      And the response ETag header is present
      And a subsequent signed GetObject for "incoming/report.csv" returns body "tenant data"

    @REQ-SEC-002A @functional-requirement @security @sigv4 @authentication @payload-integrity @webclient-required @awscli-required @implemented-and-validated
    Scenario: Correctly signed exact payload hash PutObject is accepted without losing the request body
      Given secured S3 mode is enabled with access key "AKIAMAGRATHEATEST1" for principal "tenant-a-writer"
      And bucket "secure-ingest" exists for account "111122223333"
      When a SigV4 signed S3 PutObject request with an exact payload hash stores object "incoming/exact-hash.csv" with body "signed payload data"
      Then the response status is 200
      And the response ETag header is present
      And a subsequent signed GetObject for "incoming/exact-hash.csv" returns body "signed payload data"

    @REQ-SEC-003 @functional-requirement @security @sigv4 @authentication @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: Invalid SigV4 authentication is rejected before object mutation
      Given secured S3 mode is enabled with access key "AKIAMAGRATHEATEST1" for principal "tenant-a-writer"
      And bucket "secure-ingest" exists for account "111122223333"
      When a SigV4 signed S3 PutObject request for object "incoming/bad-auth.txt" is sent with authentication defect "<defect>"
      Then the response status is 403
      And the S3 error code is "<errorCode>"
      And object "incoming/bad-auth.txt" is not stored in bucket "secure-ingest"

      Examples:
        | defect             | errorCode             |
        | unknown-access-key | InvalidAccessKeyId    |
        | bad-signature      | SignatureDoesNotMatch |
        | stale-x-amz-date   | RequestTimeTooSkewed  |

    @REQ-SEC-003A @functional-requirement @security @sigv4 @authentication @payload-integrity @webclient-required @awscli-required @implemented-and-validated
    Scenario: Payload hash mismatch is rejected before object mutation
      Given secured S3 mode is enabled with access key "AKIAMAGRATHEATEST1" for principal "tenant-a-writer"
      And bucket "secure-ingest" exists for account "111122223333"
      When a SigV4 signed S3 PutObject request for object "incoming/bad-auth.txt" is sent with authentication defect "payload-hash-mismatch"
      Then the response status is 403
      And the S3 error code is "XAmzContentSHA256Mismatch"
      And object "incoming/bad-auth.txt" is not stored in bucket "secure-ingest"

  Rule: S3 authorization is deny-by-default and policy driven

    @REQ-SEC-004 @functional-requirement @security @authorization @bucket-policy @webclient-required @awscli-required @implemented-and-validated
    Scenario: Authenticated principal without an allow policy is denied by default
      Given secured S3 mode is enabled with access key "AKIAMAGRATHEAREAD1" for principal "tenant-a-reader"
      And bucket "secure-ingest" exists for account "111122223333"
      And no bucket policy or ACL grants principal "tenant-a-reader" action "s3:GetObject" on object "incoming/report.csv"
      When principal "tenant-a-reader" sends a correctly signed GetObject request for "incoming/report.csv"
      Then the response status is 403
      And the S3 error code is "AccessDenied"
      And an audit event records decision "deny" with reason "no-allowing-policy"

    @REQ-SEC-005 @functional-requirement @security @authorization @bucket-policy @webclient-required @awscli-required @implemented-and-validated
    Scenario: Explicit bucket policy deny overrides an allow
      Given secured S3 mode is enabled with principal "tenant-a-writer"
      And bucket policy for "secure-ingest" allows principal "tenant-a-writer" action "s3:PutObject" on prefix "incoming/"
      And bucket policy for "secure-ingest" denies principal "tenant-a-writer" action "s3:PutObject" on object "incoming/blocked.csv"
      When principal "tenant-a-writer" sends a correctly signed PutObject request for "incoming/blocked.csv" with body "blocked"
      Then the response status is 403
      And the S3 error code is "AccessDenied"
      And object "incoming/blocked.csv" is not stored in bucket "secure-ingest"
      And an audit event records decision "deny" with reason "explicit-deny"

    @REQ-SEC-006 @functional-requirement @security @authorization @acl @public-access-block @webclient-required @awscli-required @implemented-and-validated
    Scenario: PublicAccessBlock prevents public ACL access even when an object ACL is public-read
      Given secured S3 mode is enabled
      And bucket "secure-public-block" has PublicAccessBlock setting "BlockPublicAcls" enabled
      And object "docs/public.txt" has ACL "public-read"
      When an unsigned GetObject request reads "docs/public.txt" from bucket "secure-public-block"
      Then the response status is 403
      And the S3 error code is "AccessDenied"
      And an audit event records decision "deny" with reason "public-access-block"

    @REQ-SEC-007 @functional-requirement @security @authorization @expected-owner @webclient-required @awscli-required @implemented-and-validated
    Scenario: Expected bucket owner mismatch rejects an otherwise authorized request
      Given secured S3 mode is enabled with principal "tenant-a-reader"
      And bucket "secure-ingest" is owned by account "111122223333"
      And principal "tenant-a-reader" is allowed action "s3:GetObject" on bucket "secure-ingest"
      When principal "tenant-a-reader" sends a signed GetObject request with header "x-amz-expected-bucket-owner" set to "999900001111"
      Then the response status is 403
      And the S3 error code is "AccessDenied"
      And an audit event records decision "deny" with reason "expected-owner-mismatch"

    @REQ-SEC-015 @functional-requirement @security @authorization @iam @route-selection @audit @webclient-required @awscli-required @implemented-and-validated
    Scenario: IAM action and object resource come from the selected S3 route rather than a coarse HTTP method and path
      Given secured S3 mode is enabled with access key "AKIAMAGRATHEAREAD1" for principal "tenant-a-reader"
      And bucket "secure-ingest" exists for account "111122223333"
      And writer setup has stored object "incoming/route-metadata.txt" with tag "classification=internal"
      And principal "tenant-a-reader" is allowed only selected route action "s3:GetObjectTagging" on object "incoming/route-metadata.txt"
      When principal "tenant-a-reader" sends a correctly signed GetObjectTagging request for "incoming/route-metadata.txt"
      Then the response status is 200
      And the response contains object tag "classification=internal"
      And an audit event records selected action "s3:GetObjectTagging", bucket "secure-ingest", key "incoming/route-metadata.txt", and decision "allow"
      When principal "tenant-a-reader" sends a correctly signed GetObject request for "incoming/route-metadata.txt"
      Then the response status is 403
      And the S3 error code is "AccessDenied"
      And an audit event records selected action "s3:GetObject", bucket "secure-ingest", key "incoming/route-metadata.txt", and decision "deny"

    @REQ-SEC-025 @functional-requirement @non-functional-requirement @security @authorization @expected-owner @audit @observability @webclient-required @awscli-required @implemented-and-validated
    Scenario: A configured expected owner permits the matching account and denies a different account
      Given secured S3 mode is enabled with principal "tenant-a-writer"
      And bucket "secure-ingest" exists for account "111122223333"
      And principal "tenant-a-writer" has stored object "incoming/owner-match.csv" with body "owner-matched report"
      When principal "tenant-a-writer" requests "incoming/owner-match.csv" with expected bucket owner "111122223333"
      Then the expected-owner object request returns body "owner-matched report"
      When principal "tenant-a-writer" requests "incoming/owner-match.csv" with expected bucket owner "999900001111"
      Then the expected-owner object request is denied with error code "AccessDenied"
      And an audit event records decision "deny" with reason "expected-owner-mismatch"
      And a subsequent signed GetObject for "incoming/owner-match.csv" returns body "owner-matched report"

    @REQ-SEC-024 @functional-requirement @non-functional-requirement @security @authorization @expected-owner @audit @observability @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: An expected owner fails closed when secured mode cannot establish the bucket owner
      Given secured S3 mode is enabled with principal "tenant-a-writer"
      And bucket "secure-owner-unknown" exists with owner configuration "<owner_state>" and writer object access
      And principal "tenant-a-writer" has stored object "incoming/owner-report.csv" with body "owner-guarded report"
      When principal "tenant-a-writer" requests "incoming/owner-report.csv" with expected bucket owner "111122223333"
      Then the expected-owner object request is denied with error code "AccessDenied"
      And an audit event records decision "deny" with reason "expected-owner-unavailable"
      And a subsequent signed GetObject for "incoming/owner-report.csv" returns body "owner-guarded report"

      Examples:
        | owner_state   |
        | absent        |
        | blank         |

    @REQ-SEC-023 @functional-requirement @non-functional-requirement @security @authorization @cors @audit @observability @webclient-required @awscli-required @implemented-and-validated
    Scenario: Secured PutBucketCors, GetBucketCors, and DeleteBucketCors use S3 IAM permissions
      AWS S3 authorizes DeleteBucketCors with s3:PutBucketCORS, not a separate delete action.
      Given secured S3 mode is enabled with principal "tenant-a-writer"
      And bucket "secure-ingest" exists for account "111122223333"
      And principal "tenant-a-writer" may read and update bucket CORS for "secure-ingest"
      And principal "tenant-a-reader" may only read bucket CORS for "secure-ingest"
      When principal "tenant-a-writer" stores a bucket CORS rule on "secure-ingest" allowing GET from "https://console.example.test" with header "authorization"
      Then the S3 bucket CORS update succeeds
      And the latest audit event records principal "tenant-a-writer", action "s3:PutBucketCORS", bucket "secure-ingest", no object key, and decision "allow"
      When principal "tenant-a-reader" deletes bucket CORS on "secure-ingest"
      Then the S3 bucket CORS deletion is denied with error code "AccessDenied"
      And the latest audit event records principal "tenant-a-reader", action "s3:PutBucketCORS", bucket "secure-ingest", no object key, and decision "deny"
      When principal "tenant-a-reader" reads bucket CORS on "secure-ingest"
      Then the S3 bucket CORS response contains exactly one rule allowing GET from "https://console.example.test" with header "authorization"
      And the latest audit event records principal "tenant-a-reader", action "s3:GetBucketCORS", bucket "secure-ingest", no object key, and decision "allow"
      When principal "tenant-a-writer" deletes bucket CORS on "secure-ingest"
      Then the S3 bucket CORS deletion succeeds
      And the latest audit event records principal "tenant-a-writer", action "s3:PutBucketCORS", bucket "secure-ingest", no object key, and decision "allow"
      When principal "tenant-a-reader" reads bucket CORS on "secure-ingest"
      Then the S3 bucket CORS read fails with error code "NoSuchCORSConfiguration"

    @REQ-SEC-022 @functional-requirement @non-functional-requirement @security @authorization @bucket-tagging @audit @observability @webclient-required @awscli-required @implemented-and-validated
    Scenario: Secured PutBucketTagging, GetBucketTagging, and DeleteBucketTagging use S3 IAM permissions
      AWS S3 authorizes DeleteBucketTagging with s3:PutBucketTagging, not a separate delete action.
      Given secured S3 mode is enabled with principal "tenant-a-writer"
      And bucket "secure-ingest" exists for account "111122223333"
      And principal "tenant-a-writer" may read and update bucket tags for "secure-ingest"
      And principal "tenant-a-reader" may only read bucket tags for "secure-ingest"
      When principal "tenant-a-writer" replaces bucket tags on "secure-ingest" with "environment=staging"
      Then the S3 bucket tag update succeeds
      And the latest audit event records principal "tenant-a-writer", action "s3:PutBucketTagging", bucket "secure-ingest", no object key, and decision "allow"
      When principal "tenant-a-reader" deletes bucket tags on "secure-ingest"
      Then the S3 bucket tag deletion is denied with error code "AccessDenied"
      And the latest audit event records principal "tenant-a-reader", action "s3:PutBucketTagging", bucket "secure-ingest", no object key, and decision "deny"
      When principal "tenant-a-reader" reads bucket tags on "secure-ingest"
      Then the S3 bucket tag set is exactly "environment=staging"
      And the latest audit event records principal "tenant-a-reader", action "s3:GetBucketTagging", bucket "secure-ingest", no object key, and decision "allow"
      When principal "tenant-a-writer" deletes bucket tags on "secure-ingest"
      Then the S3 bucket tag deletion succeeds
      And the latest audit event records principal "tenant-a-writer", action "s3:PutBucketTagging", bucket "secure-ingest", no object key, and decision "allow"
      When principal "tenant-a-reader" reads bucket tags on "secure-ingest"
      Then the S3 bucket tag read fails with error code "NoSuchTagSet"

    @REQ-SEC-021 @functional-requirement @non-functional-requirement @security @authorization @versioning @audit @observability @webclient-required @awscli-required @implemented-and-validated
    Scenario: Secured bucket versioning uses separate read and update permissions
      This scenario validates configuration only, not object versioning behavior.
      Given secured S3 mode is enabled with principal "tenant-a-writer"
      And bucket "secure-ingest" exists for account "111122223333"
      And principal "tenant-a-writer" may read and update bucket versioning for "secure-ingest"
      And principal "tenant-a-reader" may only read bucket versioning for "secure-ingest"
      When principal "tenant-a-writer" sets bucket versioning for "secure-ingest" to "Enabled"
      Then the S3 bucket versioning update succeeds
      And an audit event records selected action "s3:PutBucketVersioning", bucket "secure-ingest", no object key, and decision "allow"
      When principal "tenant-a-reader" sets bucket versioning for "secure-ingest" to "Suspended"
      Then the S3 bucket versioning update is denied with error code "AccessDenied"
      And an audit event records selected action "s3:PutBucketVersioning", bucket "secure-ingest", no object key, and decision "deny"
      When principal "tenant-a-reader" reads bucket versioning for "secure-ingest"
      Then the S3 bucket versioning status is "Enabled"
      And an audit event records selected action "s3:GetBucketVersioning", bucket "secure-ingest", no object key, and decision "allow"
      When principal "tenant-a-writer" sets bucket versioning for "secure-ingest" to "Suspended"
      Then the S3 bucket versioning update succeeds
      When principal "tenant-a-reader" reads bucket versioning for "secure-ingest"
      Then the S3 bucket versioning status is "Suspended"

    @REQ-SEC-020 @functional-requirement @non-functional-requirement @security @authorization @bucket-policy @audit @observability @webclient-required @awscli-required @implemented-and-validated
    Scenario: Secured GetBucketPolicy requires its own permission and returns the stored policy
      Given secured S3 mode is enabled with principal "tenant-a-writer"
      And bucket "secure-ingest" exists for account "111122223333"
      And principal "tenant-a-writer" has permission to manage the S3 bucket policy for "secure-ingest"
      And principal "tenant-a-writer" is allowed S3 GetBucketPolicy on "secure-ingest"
      When an administrator stores an S3 bucket policy denying everyone "s3:PutObject" on "incoming/protected.csv" in "secure-ingest"
      Then the S3 bucket policy update succeeds
      When principal "tenant-a-writer" retrieves the S3 bucket policy for "secure-ingest"
      Then the retrieved S3 bucket policy denies everyone "s3:PutObject" on "incoming/protected.csv" in "secure-ingest"
      And an audit event records selected action "s3:GetBucketPolicy", bucket "secure-ingest", no object key, and decision "allow"
      When principal "tenant-a-reader" retrieves the S3 bucket policy for "secure-ingest"
      Then the S3 bucket policy retrieval is denied with error code "AccessDenied"
      And an audit event records selected action "s3:GetBucketPolicy", bucket "secure-ingest", no object key, and decision "deny"
      When an administrator deletes the S3 bucket policy for "secure-ingest"
      Then the S3 bucket policy deletion succeeds

    @REQ-SEC-018 @functional-requirement @non-functional-requirement @security @authorization @bucket-policy @audit @observability @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: An S3 bucket policy deny protects an existing object until the policy is deleted
      Given secured S3 mode is enabled with principal "tenant-a-writer"
      And bucket "secure-ingest" exists for account "111122223333"
      And principal "tenant-a-writer" has permission to manage the S3 bucket policy for "secure-ingest"
      And principal "tenant-a-writer" has stored object "incoming/policy-protected.csv" with body "original report"
      When an administrator stores an S3 bucket policy denying everyone "<action_pattern>" on "<resource_key_pattern>" in "secure-ingest"
      Then the S3 bucket policy update succeeds
      When principal "tenant-a-writer" performs S3 PutObject for "incoming/policy-protected.csv" with body "forbidden replacement"
      Then the S3 PutObject is denied with error code "AccessDenied"
      And an audit event records decision "deny" with reason "bucket-policy-deny"
      And a subsequent signed GetObject for "incoming/policy-protected.csv" returns body "original report"
      When principal "tenant-a-writer" performs S3 PutObject for "incoming/policy-unrestricted.csv" with body "other report"
      Then the S3 PutObject succeeds
      And a subsequent signed GetObject for "incoming/policy-unrestricted.csv" returns body "other report"
      When an administrator deletes the S3 bucket policy for "secure-ingest"
      Then the S3 bucket policy deletion succeeds
      When principal "tenant-a-writer" performs S3 PutObject for "incoming/policy-protected.csv" with body "allowed replacement"
      Then the S3 PutObject succeeds
      And a subsequent signed GetObject for "incoming/policy-protected.csv" returns body "allowed replacement"

      Examples:
        | action_pattern | resource_key_pattern          |
        | s3:PutObject   | incoming/policy-protected.csv |
        | s3:Put*        | incoming/policy-protected.csv |
        | s3:PutObject   | incoming/policy-protected.*   |

    @REQ-SEC-019 @functional-requirement @non-functional-requirement @security @authorization @bucket-policy @audit @observability @webclient-required @awscli-required @implemented-and-validated
    Scenario: Unsupported deny constraints fail closed until principal and condition evaluation is implemented
      Given secured S3 mode is enabled with principal "tenant-a-writer"
      And bucket "secure-ingest" exists for account "111122223333"
      And principal "tenant-a-writer" has permission to manage the S3 bucket policy for "secure-ingest"
      And principal "tenant-a-writer" has stored object "incoming/policy-constrained.csv" with body "original constrained report"
      When an administrator stores an S3 bucket policy denying principal "arn:aws:iam::999900001111:root" when "aws:PrincipalArn" equals "arn:aws:iam::999900001111:root" for "s3:PutObject" on "incoming/policy-constrained.csv" in "secure-ingest"
      Then the S3 bucket policy update succeeds
      When principal "tenant-a-writer" performs S3 PutObject for "incoming/policy-constrained.csv" with body "potentially forbidden replacement"
      Then the S3 PutObject is denied with error code "AccessDenied"
      And an audit event records decision "deny" with reason "bucket-policy-deny"
      When an administrator deletes the S3 bucket policy for "secure-ingest"
      Then the S3 bucket policy deletion succeeds
      And a subsequent signed GetObject for "incoming/policy-constrained.csv" returns body "original constrained report"

  Rule: Security side effects are observable and safe

    @REQ-SEC-008 @functional-requirement @non-functional-requirement @security @audit @observability @webclient-required @awscli-required @implemented-and-validated
    Scenario: Audit events are durable and redact secrets and object bodies
      Given secured S3 mode is enabled with principal "tenant-a-writer"
      When principal "tenant-a-writer" sends a signed PutObject request for "incoming/secret.txt" with body "do-not-log-this-body"
      Then an audit event is durably recorded with request id, principal, action, bucket, object key, decision, and response status
      And the audit event does not contain the secret access key
      And the audit event does not contain object body text "do-not-log-this-body"
      And the audit event remains available after an application restart

    @REQ-SEC-009 @functional-requirement @non-functional-requirement @security @encryption @sse @durability @webclient-required @awscli-required @implemented-and-validated
    Scenario: SSE-S3 encrypted object bytes are not stored as plaintext at rest
      Given secured S3 mode is enabled with SSE-S3 default encryption for bucket "secure-encrypted"
      When a signed PutObject request stores object "records/pii.json" with body "{\"ssn\":\"123-45-6789\"}"
      Then the response status is 200
      And a signed GetObject request returns body "{\"ssn\":\"123-45-6789\"}"
      And filesystem inspection under storage root "target/storage-engine-it/REQ-SEC-009-sse" finds no plaintext occurrence of "123-45-6789"
      And an audit event records encryption mode "SSE-S3"

    @REQ-SEC-017 @functional-requirement @non-functional-requirement @security @encryption @sse @confidentiality @nonce-safety @webclient-required @awscli-required @implemented-and-validated
    Scenario: Repeated SSE-S3 overwrites use distinct authenticated ciphertext envelopes
      Given secured S3 mode is enabled with SSE-S3 default encryption for bucket "secure-encrypted"
      When the same signed PutObject request stores object "records/rotation-safe.json" with body "{\"account\":\"acct-production-4711\"}" twice and captures each committed ciphertext
      Then both encrypted PutObject responses have status 200
      And both ciphertext samples use versioned envelope "MAGSSE1"
      And the ciphertext samples differ even though bucket, key, and plaintext are identical
      And neither ciphertext sample contains plaintext "acct-production-4711"
      And a signed GetObject request returns body "{\"account\":\"acct-production-4711\"}"
