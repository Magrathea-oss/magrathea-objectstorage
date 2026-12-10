# ADR 0114 — Reject unknown bucket-policy principal types

## Status

Proposed. This defines a narrow input boundary, not complete S3 policy grammar
or runtime IAM authorization.

## Context

The S3 bucket-policy validator previously accepted arbitrary nonblank keys in
`Principal` and `NotPrincipal` objects. A policy using `AWSX`, lowercase `aws`,
or an unknown key alongside a valid `AWS` entry could therefore be stored as
private, or rejected as public, instead of being rejected as malformed. The AWS
[IAM Principal documentation](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_elements_principal.html)
describes the `AWS`, `Service`, `Federated`, and `CanonicalUser` forms (consulted
2026-10-31).

## Decision

Allow only those four case-sensitive keys in principal objects, for both
`Principal` and `NotPrincipal`. Reject any unknown key as `MalformedPolicy`
before public-access-block classification or policy replacement. This check
validates the declared type, not whether the value identifies a real account,
service or federated provider. Existing wildcard and shape validation remains
separate.

Shared `REQ-SINGLENODE-BUCKETCFG-POLICY-VALIDATION-019/020` scenarios cover
five unknown-key shapes and preserve a prior private policy, then store and
retrieve one example of each known key. WebTestClient and AWS CLI run the same
feature on the single-node backend. These examples do not prove full IAM grammar,
principal identity, all backend modes, restart safety, or distributed behavior.

## Consequences

Some previously stored unknown principal-key shapes are now rejected with HTTP
400. This does not implement authentication or authorization for the accepted
principal types and does not establish that a principal exists. Full policy and
public-access-block semantics remain partial.
