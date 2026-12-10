# ADR 0115 — Validate bucket-policy language versions

## Status

Proposed. This is a narrow policy-input boundary, not full IAM policy grammar
or enforcement.

## Context

AWS IAM's [Version element documentation](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_elements_version.html)
lists `2008-10-17` and `2012-10-17` as policy language versions (consulted
2026-10-31). `PutBucketPolicy` previously ignored the `Version` field, so a
null, number, array, empty string or unsupported date could replace an existing
private policy.

## Decision

When `Version` is present in a submitted bucket policy, require a string equal
to `2008-10-17` or `2012-10-17`; otherwise reject the update as
`MalformedPolicy`. A policy without a Version field remains accepted by this
narrow validator. Invalid updates must not replace the stored policy.

Shared `REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-021/022` cover five invalid
values and round trips for both supported values and an omitted field through
WebTestClient and AWS CLI on the single-node backend. This is not validation of
all IAM grammar, principal identity, version-specific policy features, legacy
persisted data, restart, storage-engine or distributed behavior.

## Consequences

Previously accepted unsupported Version values now receive HTTP 400. This does
not change authorization semantics or make accepted policies fully IAM
compatible. Comprehensive policy parsing and evaluation remain partial.
