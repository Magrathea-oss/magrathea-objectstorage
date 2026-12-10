# ADR 0118 — UploadPartCopy source byte ranges

## Status

Proposed. UploadPartCopy remains `@partial`.

## Context

The UploadPartCopy handler ignored `x-amz-copy-source-range` and copied the
entire source object, potentially replacing an existing part with unintended
bytes. The [AWS UploadPartCopy API](https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPartCopy.html)
(consulted 2026-10-31) describes inclusive `bytes=first-last` offsets and limits
range copying to source objects larger than 5 MB.

## Decision

For a source larger than 5 MiB, accept one `bytes=first-last` range with
nonnegative, representable inclusive offsets wholly within the source. Stream
only those bytes into the destination part using the existing bounded range
slicer. The normal part-store ETag is computed from the selected bytes, and the
configured per-part capacity check uses the selected length rather than the
whole source size. An absent range retains the previous whole-object path.

Reject an invalid, reversed, overflowing, multiple or out-of-bounds range with
HTTP 416 `InvalidRange`; reject a ranged source of at most 5 MiB with HTTP 400
`InvalidRequest`. These errors precede part storage and leave an existing part
unchanged. Source-size validation precedes range syntax validation. These error
mappings are Magrathea's documented behavior; no live AWS conformance run was
performed.

Shared `REQ-S3-002-UPLOADPARTCOPY-RANGE-001/002/003/004` exercise selected valid,
invalid, small-source and exact-five-MiB boundary cases through WebTestClient and AWS CLI on the
single-node storage-engine profile. Valid cases verify the selected bytes and
their exact MD5 ETag; failure cases complete the upload with the previous part
and check its bytes. Shared `REQ-S3-002-UPLOADPARTCOPY-RANGE-RESTART-001` also
checks the selected part and source length after either Spring context restart
or graceful replacement of the single-node JVM process.

## Consequences

A formerly ignored range now changes the copied part, and invalid requests that
previously copied the whole source return an error. This is not a full range or
UploadPartCopy compatibility claim. Conditional copy predicates remain
unsupported; source metadata and content are not atomically version-bound;
concurrent overwrites, all range boundary combinations, capacity limits,
stream cancellation/buffer ownership, abrupt crash or power-loss recovery, and
distributed backends remain unvalidated. The per-buffer slicer avoids collecting the complete source in the
adapter, but these tests do not prove global memory or resource bounds.
