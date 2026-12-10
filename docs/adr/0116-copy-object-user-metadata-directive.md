# ADR 0116 — CopyObject user-metadata directive

## Status

Proposed. This decision covers a subset of CopyObject metadata semantics; it is
not a full CopyObject compatibility claim.

## Context

The existing S3 adapter copied source user metadata for every CopyObject request,
even when the client supplied `x-amz-metadata-directive: REPLACE` and new
`x-amz-meta-*` headers. It also accepted unsupported directive values. Clients
could receive a successful response while the destination retained metadata they
intended to replace.

## Decision

For distinct-source and destination CopyObject requests, an omitted directive or
`COPY` retains the source user-defined metadata; `REPLACE` uses only the request's
user-defined metadata, including an empty set. A present value other than `COPY`
or `REPLACE` is rejected with `InvalidArgument` before the destination is
written. A malformed directive may therefore be reported before a missing bucket
or object is checked.

Shared `REQ-SINGLENODE-EXT-COPY-METADATA-001/002/003` exercise these cases in
WebTestClient and AWS CLI against the single-node in-memory backend, including
source and destination bytes and metadata after the selected requests.

## Consequences

Successful REPLACE copies now expose the supplied user metadata rather than the
source metadata; invalid directives that were previously accepted now return
HTTP 400. This decision does not establish system metadata such as Content-Type,
tagging directives, checksums, encryption, conditional copy headers, same-key
copy behavior, duplicate headers, storage-engine/restart behavior, or distributed
consistency. Those areas remain open and the shared requirements remain
`@partial`.
