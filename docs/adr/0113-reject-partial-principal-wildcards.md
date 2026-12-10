# ADR 0113 — Reject partial wildcards in bucket-policy principals

## Status

Proposed. The scenarios cover selected principal shapes on the single-node
backend; complete S3 policy validation and authorization remain partial.

## Context

AWS IAM's [Principal element documentation](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_elements_principal.html)
states that a wildcard cannot match part of a principal name or ARN (consulted
2026-10-31). Previously `PutBucketPolicy` accepted values such as
`arn:aws:iam::*:role/reader`. With `BlockPublicPolicy` enabled, the same value
was not recognized as the complete `*` public principal, so an invalid policy
could replace a private one without an error.

## Decision

Validate each string in `Principal` and `NotPrincipal` before public-policy
classification. The complete `*` value remains valid, while an otherwise
nonempty value containing `*` or `?` is rejected as `MalformedPolicy`. This
applies to string values and values nested in principal objects or arrays.
A rejected update does not replace the existing bucket policy. This is a
structural boundary only: accepting a value here does not establish that the
principal exists or that its identity and conditions can be evaluated.

The shared `REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-017` examples validate
four malformed shapes with BlockPublicPolicy enabled and compare the preserved
private policy through WebTestClient and AWS CLI. Existing shared scenarios
also validate the complete wildcard, private allow with wildcard Deny, and a
valid NotPrincipal list. These local examples do not establish storage-engine,
restart, distributed, full IAM or production security compatibility.

## Consequences

Some formerly accepted partial-wildcard principal values are now rejected with
HTTP 400 rather than stored or classified as public. Exact public `*` and
non-wildcard principal behavior remains covered by separate regression
scenarios. Principal existence, all policy grammar rules and runtime identity
semantics remain open; this decision does not complete BlockPublicPolicy or IAM.
