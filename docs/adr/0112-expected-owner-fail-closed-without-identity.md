# ADR 0112 — Fail closed when the expected bucket owner cannot be verified

## Status

Proposed. Secured-mode expected-owner handling is partial; the bucket aggregate
and the S3 API do not yet establish a durable authoritative account identity.

## Context

`x-amz-expected-bucket-owner` is intended to protect callers from acting on a
bucket owned by another account. Secured authorization previously compared this
header only when an operator-configured bucket rule had an owner. If the rule was
absent, an otherwise allowed GetObject could return bytes even though the server
had no basis to verify the caller's expected owner. A blank configured owner was
treated as a mismatch rather than as unavailable identity.

## Decision

When secured authorization sees a nonblank expected-owner header, it denies the
request with `AccessDenied` and audit reason `expected-owner-unavailable` if the
selected bucket has no configured owner or its configured owner is blank. When
an owner is configured, a mismatch remains `expected-owner-mismatch`; a match
continues to normal authorization. Requests without a nonblank expected-owner
header retain the previous behavior. The decision applies before S3 handler
execution, including for nonexistent buckets; it can therefore return 403 instead
of a later 404 when identity is unavailable. Security-disabled mode is unchanged.

The shared `REQ-SEC-024` and `REQ-SEC-025` scenarios cover missing and blank
configuration, a matching and a mismatching configured account, unchanged object
bytes, and audit reasons through WebTestClient and AWS CLI. This is deliberately
fail-closed, not an assertion that an operator-supplied security rule is an
immutable, authoritative or durable bucket owner. Restart, identity provisioning,
security-disabled behavior, storage-engine profile and distributed consistency
remain outside these scenarios.

## Consequences

Clients that supply an expected owner may now be denied until an operator
configures a bucket owner. This avoids silently accepting a condition that cannot
be checked, but does not implement cross-account IAM, durable ownership or full
S3 expected-owner compatibility. Any future authoritative ownership model must
replace the configuration lookup and validate all relevant API families and
backend modes rather than treating this interim decision as completion.
