# ADR 0117 — Fail closed for unsupported conditional copy operations

## Status

Proposed. Conditional CopyObject and UploadPartCopy remain `@not-implemented`.

## Context

The existing CopyObject handler ignored `x-amz-copy-source-if-match`,
`x-amz-copy-source-if-none-match`, `x-amz-copy-source-if-modified-since`, and
`x-amz-copy-source-if-unmodified-since`. A client could therefore submit a
condition and receive success even though the destination was overwritten
without evaluating that condition. UploadPartCopy had the same omission and
could replace an existing multipart part. Source object metadata and its content are
currently fetched separately, so evaluating a condition against one metadata
read would not by itself prove that the copied bytes came from that version.

## Decision

Until source-version-consistent conditional copy is implemented, a
CopyObject or UploadPartCopy request containing any of these four headers returns
HTTP 501 `NotImplemented` before writing the destination object or part. This
deliberately rejects both matching and nonmatching conditions, including an empty
header. Requests without these headers retain the existing copy paths. Source
parsing occurs before this check; the unsupported-condition error can precede
destination, upload, or source existence checks.

Shared `REQ-SINGLENODE-EXT-COPY-CONDITION-001` verifies one request per header
through WebTestClient and AWS CLI on the single-node in-memory backend. Each
case checks that both objects' bytes and user metadata remain unchanged. Shared
`REQ-S3-002-UPLOADPARTCOPY-CONDITION-001` uses both clients against the
storage-engine profile and verifies the existing part survives rejection and
completes to the original bytes, while source bytes remain intact.

## Consequences

Clients using these headers now receive a visible unsupported error instead of a
false successful copy. This is not S3-compatible conditional evaluation or
proof of atomicity, and it does not cover other copy headers, all combinations,
restart, distributed consistency, or concurrent mutation. Those capabilities remain open.
