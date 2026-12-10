# ADR 0110 — Conservatively enforce stored S3 bucket-policy denies

## Status

Proposed. The implementation and evidence below cover only the named local
workflows; EP-1 and general S3/IAM policy compatibility remain partial.

## Context

The secured S3 router previously authorized requests solely against configured
identity rules and a separate durable rule store. A policy submitted through
`PutBucketPolicy` was stored on the bucket but did not affect authorization.
A client could therefore overwrite an object despite an explicit deny in that
bucket's S3 policy. The former EP-1 scenario used preconfigured security rules
instead of installing the stated S3 policy; it did not validate that workflow.

## Decision

The selected S3 handler remains the authority for action and resource metadata.
The policy PUT, GET and DELETE routes now carry `s3:PutBucketPolicy`,
`s3:GetBucketPolicy` and `s3:DeleteBucketPolicy` metadata respectively. After an otherwise allowed authenticated
request, the reactive authorization manager reads the current bucket policy via
`ReactiveBucketService` and applies explicit Deny statements before recording
and returning an allow decision. A bucket lookup failure propagates rather than
permitting access; absence of a bucket or policy leaves the existing decision
unchanged. Policy parsing rejects duplicate JSON keys; unparseable documents,
missing statements, unrecognized effects and malformed Deny selectors fail
closed. This is not full validation of persisted policy schemas.

For Deny statements, action and resource selectors support strings and arrays,
`Action`/`NotAction`, `Resource`/`NotResource`, and `*`/`?` wildcard matching;
actions are case-insensitive. Until principal identity and condition evaluation
are implemented, principal and condition constraints on a Deny are treated as
potential matches. This deliberately over-denies requests that a fully compliant
IAM evaluator could allow. Stored policy Allow statements do not grant rights;
configured identity allows are still required. An unsupported or malformed
Deny selector fails closed. Bucket-policy management itself remains subject to
the same rules, so an administrator must retain authorization to remove a
restrictive policy. This is an explicit partial security posture, not a claim of
complete IAM compatibility.

## Evidence and limitations

`REQ-SEC-018` exercises sequential policy creation, denial of an overwrite,
preservation of prior bytes, a separate unaffected object, policy deletion and
a subsequent successful overwrite through the shared WebTestClient and AWS CLI
feature. Its examples cover exact action/resource and selected wildcard action
and resource patterns. `REQ-SEC-019` checks that an unevaluated principal and
condition constraint does not silently permit the targeted mutation.
`REQ-SEC-020` covers retrieval of the stored policy by a separately authorized
principal and denial of a principal without GetBucketPolicy permission. The
requirements remain `@partial`: principal matching, condition operators, policy
Allow grants, complete ARN semantics, atomicity between authorization and object
mutation, backend parity, process restart and multi-node behavior remain open.
The per-request bucket lookup also has not received runtime resource or latency
certification. Detailed RED/GREEN and runner evidence is in
[`docs/test-report.md`](../test-report.md).

## Consequences

The secured path can now reject the demonstrated policy-denied mutation using
S3-stored policy state rather than a test-only deny rule. It can also deny more
than AWS would when principal or condition constraints do not match. Operators
must not interpret this partial implementation as S3 IAM conformance or as a
basis for exposing the service to untrusted networks. Remaining policy
semantics and atomic consistency must be implemented and validated before EP-1
or the broader roadmap can be considered complete.
