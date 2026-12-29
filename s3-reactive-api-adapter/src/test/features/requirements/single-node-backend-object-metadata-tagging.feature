@requirement @single-node-backend @metadata @acl @tagging
Business Need: Bucket and object ACL, tagging, and attributes against the single-node in-memory backend
  As an S3-compatible client using WebTestClient or the AWS CLI against a single-node
  Magrathea deployment,
  I want ACL, bucket-tagging, object-tagging, and GetObjectAttributes operations
  to return well-formed responses against the single-node in-memory backend, with one
  exact bucket-tag and object-tag value round trip plus deletion outcome validated through
  both clients,
  So that tagging clients can verify a stored tag and its removal without implying full
  ACL or S3 tagging compatibility.

  This feature shares the single-node-backend validation scope described in
  single-node-backend-bucket-operations.feature: per ADR-0014, "single-node" is the
  Spring-default profile intended for development and single-node/test deployments,
  not durable production storage; no "storage-engine" profile is active here, so the
  in-memory reactive repositories are used.

  Bucket ACL scenarios remain @placeholder where they check command success or response
  status without proving policy persistence. Bucket tagging now has a narrow shared-client
  requirement: PutBucketTagging must persist exactly one key/value, GetBucketTagging must
  return it unchanged, and GetBucketTagging after DeleteBucketTagging must return S3's
  NoSuchTagSet error. Object tagging
  has the corresponding exact single-tag round trip. These scoped requirements do not
  validate tag-count/character constraints, process-restart persistence, versioned-object
  tagging, or complete S3 tagging compatibility.

  Both bucket-tagging and object-tagging requirements (REQ-SINGLENODE-TAGGING-001/002)
  exercise WebTestClient and AWS CLI against the in-memory backend. Nonexistent-resource
  error paths remain covered by WebTestClient (REQ-SINGLENODE-TAGGING-003..008).

  Rule: Bucket and object ACL round-trip without error

    @REQ-SINGLENODE-ACL-001 @functional-requirement @implemented-and-validated @awscli-required
    Scenario: Bucket ACL can be set and retrieved via AWS CLI
      Given the S3 API is running with the single-node in-memory backend and no storage-engine profile active
      And bucket "awscli-acl-bucket" exists
      When bucket ACL "public-read" is applied via AWS CLI to "awscli-acl-bucket"
      Then the AWS CLI exit code is 0
      When bucket ACL is requested via AWS CLI for "awscli-acl-bucket"
      Then the AWS CLI exit code is 0

    @REQ-SINGLENODE-ACL-001 @functional-requirement @implemented-and-validated @webclient-required
    Scenario: Bucket ACL can be updated and read
      Given bucket "test-bucket" exists
      When bucket ACL "public-read" is applied to "test-bucket"
      Then the response status is 200
      When bucket ACL is requested for "test-bucket"
      Then the response status is 200
      And the metadata response contains "READ"

    @REQ-SINGLENODE-ACL-002 @functional-requirement @implemented-and-validated @awscli-required
    Scenario: Object ACL can be set and retrieved via AWS CLI
      Given the S3 API is running with the single-node in-memory backend and no storage-engine profile active
      And bucket "awscli-obj-acl-bucket" exists
      And object "awscli-acl-object.txt" exists with content "acl test body"
      When object ACL "public-read" is applied via AWS CLI to "awscli-acl-object.txt"
      Then the AWS CLI exit code is 0
      When object ACL is requested via AWS CLI for "awscli-acl-object.txt"
      Then the AWS CLI exit code is 0

    @REQ-SINGLENODE-ACL-002 @functional-requirement @implemented-and-validated @webclient-required
    Scenario: Object ACL can be updated and read
      Given bucket "test-bucket" exists
      And object "hello.txt" exists
      When object ACL "public-read" is applied to "hello.txt"
      Then the response status is 200
      When object ACL is requested for "hello.txt"
      Then the response status is 200
      And the object metadata response contains "READ"

    @REQ-SINGLENODE-ACL-003 @protocol-smoke @webclient-required
    Scenario: Get bucket ACL for nonexistent bucket
      When bucket ACL is requested for "ghost-bucket"
      Then the response status is 404

    @REQ-SINGLENODE-ACL-004 @protocol-smoke @webclient-required
    Scenario: Put bucket ACL for nonexistent bucket
      When bucket ACL "private" is applied to "ghost-bucket"
      Then the response status is 404

    @REQ-SINGLENODE-ACL-005 @protocol-smoke @webclient-required
    Scenario: Get object ACL for nonexistent object
      Given bucket "test-bucket" exists
      When object ACL is requested for "ghost.txt"
      Then the response status is 404

    @REQ-SINGLENODE-ACL-006 @protocol-smoke @webclient-required
    Scenario: Put object ACL for nonexistent object
      Given bucket "test-bucket" exists
      When object ACL "private" is applied to "ghost.txt"
      Then the response status is 404

  Rule: Bucket tagging round-trips one exact value and deletion clears the tag set

    @REQ-SINGLENODE-TAGGING-001 @functional-requirement @implemented-and-validated @awscli-required
    Scenario: PutBucketTagging, GetBucketTagging, and DeleteBucketTagging preserve the declared one-tag outcome through AWS CLI
      Given the S3 API is running with the single-node in-memory backend and no storage-engine profile active
      And bucket "awscli-tag-bucket" exists
      When bucket tags are requested via AWS CLI for "awscli-tag-bucket"
      Then the AWS CLI exit code is non-zero
      And the S3 error code is "NoSuchTagSet"
      When bucket tag "env" = "test" is applied via AWS CLI to "awscli-tag-bucket"
      Then the AWS CLI exit code is 0
      When bucket tags are requested via AWS CLI for "awscli-tag-bucket"
      Then the AWS CLI exit code is 0
      And the AWS CLI bucket tag set contains exactly "env" = "test"
      When bucket tags are deleted via AWS CLI for "awscli-tag-bucket"
      Then the AWS CLI exit code is 0
      When bucket tags are requested via AWS CLI for "awscli-tag-bucket"
      Then the AWS CLI exit code is non-zero
      And the S3 error code is "NoSuchTagSet"

    @REQ-SINGLENODE-TAGGING-001 @functional-requirement @implemented-and-validated @webclient-required
    Scenario: PutBucketTagging, GetBucketTagging, and DeleteBucketTagging preserve the declared one-tag outcome through WebTestClient
      Given bucket "test-bucket" exists
      When bucket tags are requested for "test-bucket"
      Then the response status is 404
      And the S3 error code is "NoSuchTagSet"
      When bucket tag "env" = "test" is applied to "test-bucket"
      Then the response status is 200
      When bucket tags are requested for "test-bucket"
      Then the response status is 200
      And the bucket tagging response contains exactly "env" = "test"
      When bucket tags are deleted for "test-bucket"
      Then the response status is 204
      When bucket tags are requested for "test-bucket"
      Then the response status is 404
      And the S3 error code is "NoSuchTagSet"

  Rule: Object tagging persists an exact value and deletion clears the tag set

    @REQ-SINGLENODE-TAGGING-002 @functional-requirement @implemented-and-validated @awscli-required
    Scenario: Object tagging round trip and deletion preserve the declared tag outcome through AWS CLI
      Given the S3 API is running with the single-node in-memory backend and no storage-engine profile active
      And bucket "awscli-obj-tag-bucket" exists
      And object "reports/awscli-tag-object.txt" exists with content "tag test body"
      When object tag "env" = "test" is applied via AWS CLI to "reports/awscli-tag-object.txt"
      Then the AWS CLI exit code is 0
      When object tags are requested via AWS CLI for "reports/awscli-tag-object.txt"
      Then the AWS CLI exit code is 0
      And the AWS CLI object tag set contains exactly "env" = "test"
      When object tags are deleted via AWS CLI for "reports/awscli-tag-object.txt"
      Then the AWS CLI exit code is 0
      When object tags are requested via AWS CLI for "reports/awscli-tag-object.txt"
      Then the AWS CLI exit code is 0
      And the AWS CLI object tag set is empty

    @REQ-SINGLENODE-TAGGING-002 @functional-requirement @implemented-and-validated @webclient-required
    Scenario: Object tagging round trip and deletion preserve the declared tag outcome through WebTestClient
      Given bucket "test-bucket" exists
      And object "reports/tag-object.txt" exists with content "tag test body"
      When object tag "env" = "test" is applied to "reports/tag-object.txt" in bucket "test-bucket"
      Then the response status is 200
      When object tags are requested for "reports/tag-object.txt" in bucket "test-bucket"
      Then the response status is 200
      And the object tagging response contains exactly "env" = "test"
      When object tags are deleted for "reports/tag-object.txt" in bucket "test-bucket"
      Then the response status is 204
      When object tags are requested for "reports/tag-object.txt" in bucket "test-bucket"
      Then the response status is 200
      And the object tagging response is empty

    @REQ-SINGLENODE-TAGGING-003 @protocol-smoke @webclient-required
    Scenario: Get bucket tagging for nonexistent bucket
      When bucket tags are requested for "ghost-bucket"
      Then the response status is 404

    @REQ-SINGLENODE-TAGGING-004 @protocol-smoke @webclient-required
    Scenario: Put bucket tagging for nonexistent bucket
      When bucket tag "x" = "y" is applied to "ghost-bucket"
      Then the response status is 404

    @REQ-SINGLENODE-TAGGING-005 @protocol-smoke @webclient-required
    Scenario: Delete bucket tagging for nonexistent bucket
      When bucket tags are deleted for "ghost-bucket"
      Then the response status is 404

    @REQ-SINGLENODE-TAGGING-006 @protocol-smoke @webclient-required
    Scenario: Get object tagging for nonexistent object
      Given bucket "test-bucket" exists
      When object tags are requested for "ghost.txt"
      Then the response status is 404

    @REQ-SINGLENODE-TAGGING-007 @protocol-smoke @webclient-required
    Scenario: Put object tagging for nonexistent object
      Given bucket "test-bucket" exists
      When object tag "x" = "y" is applied to "ghost.txt"
      Then the response status is 404

    @REQ-SINGLENODE-TAGGING-008 @protocol-smoke @webclient-required
    Scenario: Delete object tagging for nonexistent object
      Given bucket "test-bucket" exists
      When object tags are deleted for "ghost.txt"
      Then the response status is 404

  Rule: GetObjectAttributes reports the object's actual ETag and byte size

    @REQ-SINGLENODE-ATTRS-001 @functional-requirement @implemented-and-validated @awscli-required
    Scenario: GetObjectAttributes reports the actual ETag and byte size through AWS CLI
      Given the S3 API is running with the single-node in-memory backend and no storage-engine profile active
      And bucket "awscli-attrs-bucket" exists
      And object "reports/attributes.txt" exists with content "attributes test body"
      When object attributes are requested via AWS CLI for "reports/attributes.txt" including ETag and ObjectSize
      Then the response status is 200
      And the AWS CLI object attributes report ETag "393ec468970cae6bff4ffd011f697682" and ObjectSize 20

    @REQ-SINGLENODE-ATTRS-001 @functional-requirement @implemented-and-validated @webclient-required
    Scenario: GetObjectAttributes reports the actual ETag and byte size through WebTestClient
      Given bucket "test-bucket" exists
      And object "reports/attributes.txt" exists with content "attributes test body"
      When object attributes are requested for "reports/attributes.txt" in bucket "test-bucket"
      Then the response status is 200
      And the object attribute response reports ETag "393ec468970cae6bff4ffd011f697682" and ObjectSize 20
