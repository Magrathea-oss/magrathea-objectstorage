@requirement @single-node-backend @bucket-configuration @enforcement @webclient-required
Business Need: Bucket configuration enforcement effects against the single-node in-memory backend
  As an S3-compatible client using WebTestClient against a single-node Magrathea
  deployment,
  I want BucketOwnerEnforced ownership controls to reject reversion to a weaker
  ownership mode, and PublicAccessBlock to actually reject a public bucket policy
  rather than silently accepting it,
  So that these two configuration families are known to be genuinely enforced at
  runtime, not merely stored, unlike the config-only families documented in
  single-node-backend-bucket-configuration.feature.

  This feature shares the single-node-backend validation scope described in
  single-node-backend-bucket-operations.feature (no "storage-engine" profile
  active). It was extracted from the legacy features/object-store/runtime-effects.feature.

  Both scenarios here are classified `Business Need` rather than `Ability`: they
  describe cross-cutting enforcement behavior observable through the external
  S3-compatible API (PutBucketOwnershipControls, PutBucketPolicy interacting with
  PutPublicAccessBlock), not an internal mechanism with no S3 API equivalent, so
  AGENTS.md §B.2/§B.3 place them in requirements/ rather than specs/.

  Rule: Ownership controls set to BucketOwnerEnforced must reject reversion to a weaker ownership mode

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-OWNERSHIP-ENFORCE-001 @functional-requirement @webclient-required
    Scenario: BucketOwnerEnforced ownership controls cannot be reverted
      Given bucket "ownership-runtime-bucket" exists
      When bucket ownership controls are set directly for "ownership-runtime-bucket" to "BucketOwnerEnforced"
      Then the response status is 200
      When bucket ownership controls are set directly for "ownership-runtime-bucket" to "ObjectWriter"
      Then the response status is 409

  Rule: Bucket policy uploads are limited to 20480 UTF-8 bytes without replacing an existing policy

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-SIZE-001 @functional-requirement @non-functional-requirement @security @s3-api @webclient-required @awscli-required
    Scenario: A policy exactly at the S3 bucket policy size limit is stored
      Given bucket "policy-limit-bucket" exists
      When a private policy for "policy-limit-bucket" is padded to exactly 20480 UTF-8 bytes and submitted
      Then the response status is 200
      When bucket policy is requested for "policy-limit-bucket"
      Then the response status is 200
      And the returned policy matches the padded private policy for "policy-limit-bucket"

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-SIZE-002 @functional-requirement @non-functional-requirement @security @s3-api @webclient-required @awscli-required
    Scenario: A policy exceeding the S3 bucket policy size limit cannot replace a private policy
      Given bucket "policy-over-limit-bucket" exists
      When bucket policy is submitted for "policy-over-limit-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-over-limit-bucket/*"}]}
        """
      Then the response status is 200
      When a private policy for "policy-over-limit-bucket" is padded to exactly 20481 UTF-8 bytes and submitted
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-over-limit-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-over-limit-bucket/*"}]}
        """

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-SIZE-004 @functional-requirement @non-functional-requirement @security @s3-api @webclient-required @awscli-required
    Scenario: A multibyte UTF-8 policy at the byte limit round-trips unchanged
      Given bucket "policy-unicode-limit-bucket" exists
      When a Unicode private policy for "policy-unicode-limit-bucket" is padded to exactly 20480 UTF-8 bytes and submitted
      Then the response status is 200
      When bucket policy is requested for "policy-unicode-limit-bucket"
      Then the response status is 200
      And the returned policy matches the padded private policy for "policy-unicode-limit-bucket"

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-SIZE-005 @functional-requirement @non-functional-requirement @security @s3-api @webclient-required @awscli-required
    Scenario: A multibyte UTF-8 policy above the byte limit cannot replace a private policy
      Given bucket "policy-unicode-over-bucket" exists
      When bucket policy is submitted for "policy-unicode-over-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-unicode-over-bucket/*"}]}
        """
      Then the response status is 200
      When a Unicode private policy for "policy-unicode-over-bucket" is padded to exactly 20481 UTF-8 bytes and submitted
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-unicode-over-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-unicode-over-bucket/*"}]}
        """

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-SIZE-003 @functional-requirement @non-functional-requirement @streaming @security @s3-api @webclient-required
    Scenario: A chunked policy exceeding the limit leaves the existing private policy unchanged
      Given bucket "policy-chunked-bucket" exists
      When bucket policy is submitted for "policy-chunked-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-chunked-bucket/*"}]}
        """
      Then the response status is 200
      When a 20481-byte private policy is sent to "policy-chunked-bucket" as chunked HTTP through a real listener
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-chunked-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-chunked-bucket/*"}]}
        """

  Rule: Malformed bucket policies must not replace an existing policy

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-009 @functional-requirement @non-functional-requirement @integrity @s3-api @webclient-required
    Scenario: Invalid UTF-8 bytes cannot replace an existing bucket policy
      Given bucket "policy-invalid-utf8-bucket" exists
      When bucket policy is submitted for "policy-invalid-utf8-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-invalid-utf8-bucket/*"}]}
        """
      Then the response status is 200
      When a private policy containing malformed UTF-8 bytes is sent to "policy-invalid-utf8-bucket" through a real listener
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-invalid-utf8-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-invalid-utf8-bucket/*"}]}
        """

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-001 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario: An invalid JSON policy does not overwrite a private policy
      Given bucket "policy-validation-bucket" exists
      When bucket policy is submitted for "policy-validation-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-validation-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is submitted for "policy-validation-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[
        """
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-validation-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-validation-bucket/*"}]}
        """

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-002 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario: A trailing JSON value does not replace a private policy
      Given bucket "policy-trailing-bucket" exists
      When bucket policy is submitted for "policy-trailing-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-trailing-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is submitted for "policy-trailing-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[]} {"unexpected":true}
        """
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-trailing-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-trailing-bucket/*"}]}
        """

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-003 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario: A JSON array cannot replace a bucket policy document
      Given bucket "policy-array-bucket" exists
      When bucket policy is submitted for "policy-array-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-array-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is submitted for "policy-array-bucket" as JSON:
        """
        [{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-array-bucket/*"}]
        """
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-array-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-array-bucket/*"}]}
        """

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-004 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario: An empty policy document cannot replace a private policy
      Given bucket "policy-empty-bucket" exists
      When bucket policy is submitted for "policy-empty-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-empty-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is submitted for "policy-empty-bucket" as JSON:
        """
        """
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-empty-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-empty-bucket/*"}]}
        """

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-005 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario: A policy with an empty statement array cannot replace a private policy
      Given bucket "policy-empty-statements-bucket" exists
      When bucket policy is submitted for "policy-empty-statements-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-empty-statements-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is submitted for "policy-empty-statements-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[]}
        """
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-empty-statements-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-empty-statements-bucket/*"}]}
        """

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-006 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario Outline: An invalid Statement value cannot replace a private policy
      Given bucket "policy-statement-type-bucket" exists
      When bucket policy is submitted for "policy-statement-type-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-statement-type-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is submitted for "policy-statement-type-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":<invalid_statement>}
        """
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-statement-type-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-statement-type-bucket/*"}]}
        """

      Examples:
        | invalid_statement |
        | null              |
        | 42                |
        | "not-a-statement" |
        | [null]            |
        | {}                |
        | [{}]              |

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-007 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario: A policy without Statement cannot replace a private policy
      Given bucket "policy-missing-statement-bucket" exists
      When bucket policy is submitted for "policy-missing-statement-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-missing-statement-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is submitted for "policy-missing-statement-bucket" as JSON:
        """
        {"Version":"2012-10-17"}
        """
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-missing-statement-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-missing-statement-bucket/*"}]}
        """

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-008 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario Outline: A statement with a missing or invalid Effect cannot replace a private policy
      Given bucket "policy-effect-bucket" exists
      When bucket policy is submitted for "policy-effect-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-effect-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is submitted for "policy-effect-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[<statement>]}
        """
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-effect-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-effect-bucket/*"}]}
        """

      Examples:
        | statement                                                                                                                  |
        | {"Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-effect-bucket/*"}                                 |
        | {"Effect":"allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-effect-bucket/*"}                |
        | {"Effect":"Permit","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-effect-bucket/*"}               |
        | {"Effect":null,"Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-effect-bucket/*"}                   |

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-010 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario Outline: A statement with an invalid action selector cannot replace a private policy
      Given bucket "policy-action-bucket" exists
      When bucket policy is submitted for "policy-action-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-action-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is submitted for "policy-action-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",<selector>"Resource":"arn:aws:s3:::policy-action-bucket/*"}]}
        """
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-action-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-action-bucket/*"}]}
        """

      Examples:
        | selector                                      |
        | "Sid":"missing-action",                      |
        | "Action":null,                                |
        | "Action":"",                                  |
        | "Action":[],                                  |
        | "Action":["s3:GetObject",null],               |
        | "Action":"s3:GetObject","NotAction":"s3:PutObject", |

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-011 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario: A private policy may use a nonempty NotAction list
      Given bucket "policy-notaction-bucket" exists
      When bucket policy is submitted for "policy-notaction-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","NotAction":["s3:GetObject","s3:ListBucket"],"Resource":"arn:aws:s3:::policy-notaction-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is requested for "policy-notaction-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","NotAction":["s3:GetObject","s3:ListBucket"],"Resource":"arn:aws:s3:::policy-notaction-bucket/*"}]}
        """

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-012 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario Outline: An invalid resource selector cannot replace a private policy
      Given bucket "policy-resource-bucket" exists
      When bucket policy is submitted for "policy-resource-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-resource-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is submitted for "policy-resource-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject",<selector>"Sid":"resource-check"}]}
        """
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-resource-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-resource-bucket/*"}]}
        """

      Examples:
        | selector                                                                                         |
        | "Condition":{"Bool":{"aws:SecureTransport":"false"}},                                           |
        | "Resource":null,                                                                                 |
        | "Resource":"",                                                                                   |
        | "Resource":[],                                                                                   |
        | "Resource":["arn:aws:s3:::policy-resource-bucket/*",null],                                       |
        | "Resource":"arn:aws:s3:::policy-resource-bucket/*","NotResource":"arn:aws:s3:::other-bucket/*", |

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-013 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario: A private policy may use a nonempty NotResource list
      Given bucket "policy-notresource-bucket" exists
      When bucket policy is submitted for "policy-notresource-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","NotResource":["arn:aws:s3:::policy-notresource-bucket/public/*"]}]}
        """
      Then the response status is 200
      When bucket policy is requested for "policy-notresource-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","NotResource":["arn:aws:s3:::policy-notresource-bucket/public/*"]}]}
        """

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-014 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario Outline: An invalid principal selector cannot replace a private policy
      Given bucket "policy-principal-bucket" exists
      When bucket policy is submitted for "policy-principal-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-principal-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is submitted for "policy-principal-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:GetObject",<selector>"Resource":"arn:aws:s3:::policy-principal-bucket/*"}]}
        """
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-principal-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-principal-bucket/*"}]}
        """

      Examples:
        | selector                                                                      |
        | "Sid":"missing-principal",                                                    |
        | "Principal":null,                                                             |
        | "Principal":"",                                                               |
        | "Principal":[],                                                               |
        | "Principal":{"AWS":[]},                                                       |
        | "Principal":{"AWS":["arn:aws:iam::123456789012:root",null]},                  |
        | "Principal":"*","NotPrincipal":{"AWS":"arn:aws:iam::123456789012:root"},      |

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-015 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario: A bucket policy may use a nonempty NotPrincipal list
      Given bucket "policy-notprincipal-bucket" exists
      When bucket policy is submitted for "policy-notprincipal-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Deny","NotPrincipal":{"AWS":["arn:aws:iam::123456789012:root"]},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-notprincipal-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is requested for "policy-notprincipal-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Deny","NotPrincipal":{"AWS":["arn:aws:iam::123456789012:root"]},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-notprincipal-bucket/*"}]}
        """

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-016 @functional-requirement @non-functional-requirement @security @s3-api @webclient-required @awscli-required
    Scenario Outline: Duplicate policy fields cannot replace an existing private policy
      Given bucket "policy-duplicate-key-bucket" exists
      When bucket public access block is configured for "policy-duplicate-key-bucket" with blockPublicAcls "false", ignorePublicAcls "false", blockPublicPolicy "true", restrictPublicBuckets "false"
      Then the response status is 200
      When bucket policy is submitted for "policy-duplicate-key-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-duplicate-key-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is submitted for "policy-duplicate-key-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{<fields>,"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-duplicate-key-bucket/*"}]}
        """
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-duplicate-key-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-duplicate-key-bucket/*"}]}
        """

      Examples:
        | fields                                                                                  |
        | "Effect":"Deny","Effect":"Allow","Principal":"*"                                         |
        | "Effect":"Allow","Principal":"*","Principal":{"AWS":"arn:aws:iam::123456789012:root"} |
        | "Effect":"Allow","Principal":{"AWS":"*","AWS":"arn:aws:iam::123456789012:root"}       |

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-017 @functional-requirement @security @s3-api @webclient-required @awscli-required
    Scenario Outline: Partial principal wildcards are malformed and cannot replace a private bucket policy
      AWS IAM does not permit a wildcard to match part of a principal name or ARN.
      Given bucket "policy-principal-wildcard-bucket" exists
      When bucket public access block is configured for "policy-principal-wildcard-bucket" with blockPublicAcls "false", ignorePublicAcls "false", blockPublicPolicy "true", restrictPublicBuckets "false"
      Then the response status is 200
      When bucket policy is submitted for "policy-principal-wildcard-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-principal-wildcard-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is submitted for "policy-principal-wildcard-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow",<principal>,"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-principal-wildcard-bucket/*"}]}
        """
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-principal-wildcard-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-principal-wildcard-bucket/*"}]}
        """

      Examples:
        | principal                                                                                         |
        | "Principal":"arn:aws:iam::*:role/reader"                                                         |
        | "Principal":{"AWS":"arn:aws:iam::*:role/reader"}                                               |
        | "Principal":{"AWS":["arn:aws:iam::123456789012:root","arn:aws:iam::123456789012:role/read*"]} |
        | "NotPrincipal":{"AWS":"arn:aws:iam::123456789012:role/read?"}                                  |

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-018 @functional-requirement @security @s3-api @webclient-required @awscli-required
    Scenario Outline: Trailing JSON values cannot replace a valid bucket policy
      Given bucket "policy-trailing-json-bucket" exists
      When bucket public access block is configured for "policy-trailing-json-bucket" with blockPublicAcls "false", ignorePublicAcls "false", blockPublicPolicy "true", restrictPublicBuckets "false"
      Then the response status is 200
      When bucket policy is submitted for "policy-trailing-json-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-trailing-json-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is submitted for "policy-trailing-json-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-trailing-json-bucket/*"}]} <suffix>
        """
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-trailing-json-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-trailing-json-bucket/*"}]}
        """

      Examples:
        | suffix                 |
        | {}                     |
        | []                     |
        | true                   |
        | null                   |
        | "second document"      |
        | unparseable            |

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-019 @functional-requirement @security @s3-api @webclient-required @awscli-required
    Scenario Outline: Unknown principal types cannot replace a private bucket policy
      Given bucket "policy-principal-type-bucket" exists
      When bucket public access block is configured for "policy-principal-type-bucket" with blockPublicAcls "false", ignorePublicAcls "false", blockPublicPolicy "true", restrictPublicBuckets "false"
      Then the response status is 200
      When bucket policy is submitted for "policy-principal-type-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-principal-type-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is submitted for "policy-principal-type-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow",<principal>,"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-principal-type-bucket/*"}]}
        """
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-principal-type-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-principal-type-bucket/*"}]}
        """

      Examples:
        | principal                                                                                    |
        | "Principal":{"AWSX":"arn:aws:iam::123456789012:root"}                                     |
        | "Principal":{"aws":"arn:aws:iam::123456789012:root"}                                      |
        | "Principal":{"ServicePrincipal":"logs.amazonaws.com"}                                     |
        | "Principal":{"AWS":"arn:aws:iam::123456789012:root","Unknown":"*"}                     |
        | "NotPrincipal":{"Unknown":"arn:aws:iam::123456789012:root"}                               |

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-020 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario Outline: Known principal types retain their submitted private policy
      Given bucket "policy-known-principal-bucket" exists
      When bucket policy is submitted for "policy-known-principal-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{<principal>},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-known-principal-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is requested for "policy-known-principal-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{<principal>},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-known-principal-bucket/*"}]}
        """

      Examples:
        | principal                                                               |
        | "AWS":"arn:aws:iam::123456789012:root"                                  |
        | "Service":"cloudtrail.amazonaws.com"                                    |
        | "Federated":"arn:aws:iam::123456789012:saml-provider/example"           |
        | "CanonicalUser":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" |

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-021 @functional-requirement @security @s3-api @webclient-required @awscli-required
    Scenario Outline: An unsupported policy language version cannot replace a private policy
      Given bucket "policy-invalid-version-bucket" exists
      When bucket public access block is configured for "policy-invalid-version-bucket" with blockPublicAcls "false", ignorePublicAcls "false", blockPublicPolicy "true", restrictPublicBuckets "false"
      Then the response status is 200
      When bucket policy is submitted for "policy-invalid-version-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-invalid-version-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is submitted for "policy-invalid-version-bucket" as JSON:
        """
        {"Version":<version>,"Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-invalid-version-bucket/*"}]}
        """
      Then the response status is 400
      And the S3 error code is "MalformedPolicy"
      When bucket policy is requested for "policy-invalid-version-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-invalid-version-bucket/*"}]}
        """

      Examples:
        | version         |
        | "2020-01-01"    |
        | ""              |
        | null            |
        | 2012            |
        | ["2012-10-17"]  |

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-022 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario Outline: Supported policy language versions retain their submitted policy
      Given bucket "policy-supported-version-bucket" exists
      When bucket policy is submitted for "policy-supported-version-bucket" as JSON:
        """
        {<version>"Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-supported-version-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is requested for "policy-supported-version-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {<version>"Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-supported-version-bucket/*"}]}
        """

      Examples:
        | version                    |
        | "Version":"2012-10-17",  |
        | "Version":"2008-10-17",  |

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-022 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario: An omitted policy language version retains the submitted policy
      Given bucket "policy-omitted-version-bucket" exists
      When bucket policy is submitted for "policy-omitted-version-bucket" as JSON:
        """
        {"Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-omitted-version-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is requested for "policy-omitted-version-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::policy-omitted-version-bucket/*"}]}
        """

  Rule: PublicAccessBlock with blockPublicPolicy enabled must reject a subsequent public bucket policy

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-PAB-ENFORCE-001 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario: PublicAccessBlock blocks public bucket policies
      Given bucket "pab-policy-bucket" exists
      When bucket public access block is configured for "pab-policy-bucket" with blockPublicAcls "false", ignorePublicAcls "false", blockPublicPolicy "true", restrictPublicBuckets "false"
      Then the response status is 200
      When bucket policy is set for "pab-policy-bucket" to a public read policy
      Then the response status is 403
      And the S3 error code is "AccessDenied"
      And the response body contains "Public bucket policies are blocked"

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-PAB-ENFORCE-002 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario: BlockPublicPolicy rejects a wildcard AWS principal inside an array
      Given bucket "pab-array-bucket" exists
      When bucket public access block is configured for "pab-array-bucket" with blockPublicAcls "false", ignorePublicAcls "false", blockPublicPolicy "true", restrictPublicBuckets "false"
      Then the response status is 200
      When bucket policy is submitted for "pab-array-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":["*"]},"Action":"s3:GetObject","Resource":"arn:aws:s3:::pab-array-bucket/*"}]}
        """
      Then the response status is 403
      And the S3 error code is "AccessDenied"
      When bucket policy is requested for "pab-array-bucket"
      Then the response status is 404
      And the S3 error code is "NoSuchBucketPolicy"

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-PAB-ENFORCE-003 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario: BlockPublicPolicy distinguishes separate deny and private allow statements
      Given bucket "pab-private-bucket" exists
      When bucket public access block is configured for "pab-private-bucket" with blockPublicAcls "false", ignorePublicAcls "false", blockPublicPolicy "true", restrictPublicBuckets "false"
      Then the response status is 200
      When bucket policy is submitted for "pab-private-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::pab-private-bucket/*"},{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::pab-private-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is requested for "pab-private-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::pab-private-bucket/*"},{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::pab-private-bucket/*"}]}
        """

    @implemented-and-validated @REQ-SINGLENODE-BUCKETCFG-PAB-ENFORCE-004 @functional-requirement @s3-api @webclient-required @awscli-required
    Scenario: A rejected public policy does not replace the existing private policy
      Given bucket "pab-preserved-bucket" exists
      When bucket public access block is configured for "pab-preserved-bucket" with blockPublicAcls "false", ignorePublicAcls "false", blockPublicPolicy "true", restrictPublicBuckets "false"
      Then the response status is 200
      When bucket policy is submitted for "pab-preserved-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::pab-preserved-bucket/*"}]}
        """
      Then the response status is 200
      When bucket policy is submitted for "pab-preserved-bucket" as JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":["*"]},"Action":"s3:GetObject","Resource":"arn:aws:s3:::pab-preserved-bucket/*"}]}
        """
      Then the response status is 403
      And the S3 error code is "AccessDenied"
      When bucket policy is requested for "pab-preserved-bucket"
      Then the response status is 200
      And the returned bucket policy is JSON:
        """
        {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::pab-preserved-bucket/*"}]}
        """
