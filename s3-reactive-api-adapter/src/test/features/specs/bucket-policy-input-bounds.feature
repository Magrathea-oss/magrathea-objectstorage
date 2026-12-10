@spec @bucket-policy @streaming @component-spec-required
Ability: Bound bucket-policy input aggregation and release pooled buffers
  The S3 bucket-policy adapter must enforce its 20,480-byte request limit as
  bytes arrive, without consuming an unbounded remainder or retaining pooled
  request buffers after an over-limit request.

  Rule: The exact limit is accepted while releasing the pooled input

    @implemented-and-validated @REQ-POLICY-INPUT-002 @non-functional-requirement @streaming @resource-bounds
    Scenario: A policy at the limit releases its chunks after the bucket update
      Given bucket "policy-stream-bucket" has an existing private policy
      And a valid 20480-byte private policy arrives in pooled chunks of 8192, 8192 and 4096 bytes
      When the bucket-policy handler consumes the streamed request
      Then the handler returns HTTP 200 and updates the bucket with the exact policy
      And all three pooled chunks delivered to the handler have been released

    @implemented-and-validated @REQ-POLICY-INPUT-003 @non-functional-requirement @streaming @integrity
    Scenario: A multibyte character split between pooled chunks survives policy decoding
      Given bucket "policy-stream-bucket" has an existing private policy
      And a valid 20480-byte Unicode policy arrives in two pooled chunks split inside the UTF-8 encoding of "é"
      When the bucket-policy handler consumes the streamed request
      Then the handler returns HTTP 200 and updates the bucket with the exact policy
      And both pooled chunks delivered to the handler have been released

    @implemented-and-validated @REQ-POLICY-INPUT-004 @non-functional-requirement @streaming @integrity
    Scenario: Malformed UTF-8 releases pooled input without updating the bucket
      Given bucket "policy-stream-bucket" has an existing private policy
      And a policy with malformed UTF-8 arrives in two pooled chunks split within the invalid sequence
      When the bucket-policy handler consumes the streamed request
      Then the handler returns HTTP 400 and does not update the bucket
      And both pooled chunks delivered to the handler have been released

  Rule: Exceeding the limit cancels the input and does not update the bucket

    @implemented-and-validated @REQ-POLICY-INPUT-001 @non-functional-requirement @streaming @resource-bounds @security
    Scenario: An over-limit chunk releases received buffers and cancels the remaining input
      Given bucket "policy-stream-bucket" has an existing private policy
      And the policy input supplies pooled chunks of 8192, 8192 and 4097 bytes followed by another chunk
      When the bucket-policy handler consumes the streamed request
      Then the handler returns HTTP 400 and does not update the bucket
      And it cancels the input before requesting the remaining chunk
      And all pooled chunks delivered to the handler have been released
