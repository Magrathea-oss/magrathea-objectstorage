# ADR 0059 — Bounded AWS streaming CRC64NVME authentication

Date: 2026-08-09

## Status

Accepted — implemented and validated by `REQ-SEC-014` and packaged AWS CLI fixed-HA3
acceptance.

## Context

AWS CLI can send `STREAMING-UNSIGNED-PAYLOAD-TRAILER` requests using the
`aws-chunked` content encoding and an `x-amz-checksum-crc64nvme` trailer. The SigV4
header signature authenticates the declared streaming mode, but the logical object
body must still be decoded and checksum-authenticated before publication.

The previous implementation cached the whole encoded request body before decoding.
That contradicted the reactive bounded-memory contract and allowed a large client body
to consume heap before Storage Engine backpressure applied. Passing framing bytes to
the object handler, trusting an unverified trailer, or reporting checksum failure as a
generic 500 would also violate S3 behavior.

## Decision

`S3SigV4ServerAuthenticationConverter` parses and authenticates the streaming headers
without retaining the encoded body. It stores one bounded decoding specification on
the exchange. After authentication,
`S3AuthenticatedRequestDecorationWebFilter` decorates the request with the decoded
`Flux<DataBuffer>`, sets the logical decoded Content-Length, and removes transport
Content-Encoding and Transfer-Encoding.

`S3AwsChunkedBodyDecoder` is an incremental state machine with these limits and
checks:

- at most an 8 KiB framing/trailer line;
- at most 256 KiB of retained transport data;
- exact hexadecimal chunk lengths and CRLF framing;
- exact announced decoded length;
- a declared `x-amz-checksum-crc64nvme` trailer;
- no undeclared, duplicate, malformed, or truncated trailer state; and
- incremental reflected CRC64/NVME using polynomial `0x9a6c9329ac4bc9b5L`.

The decoder publishes downstream buffers as demand permits and never aggregates the
logical request. The terminal Base64 checksum is compared before successful stream
completion. Mismatch raises `S3StreamingPayloadException` with S3 error `BadDigest`.
The object operation maps that failure to HTTP 400, and no object reference may become
visible.

The decoder authenticates framing and CRC64 integrity; it does not turn
`STREAMING-UNSIGNED-PAYLOAD-TRAILER` into per-chunk SigV4 signing and does not weaken
the authenticated header signature or credential policy.

## Validation

The maintainer Ability `REQ-SEC-014` decodes a deterministic 6,291,579-byte payload
whose framing boundaries and checksum trailer are fragmented down to individual bytes
while payload transport buffers remain at most 4,096 bytes. It proves exact ordered
output, bounded retention, and the published checksum vector `ae8b14860a799888`. A
one-bit trailer change fails with `BadDigest` before publication.

Focused unit cases cover valid decoding, malformed framing, decoded-length mismatch,
and checksum mismatch. Packaged AWS CLI HA acceptance uploads the same logical size
through the TLS load balancer and separately sends a manually signed corrupt trailer;
the endpoint returns HTTP 400 `BadDigest`, and subsequent HeadObject remains 404. The
check passes on both host-network fallback and production Docker bridge deployment.

## Consequences

- AWS CLI trailer-framed uploads no longer require whole-request heap retention.
- Integrity failure is observable as the S3-compatible error rather than a generic 500.
- Backpressure and buffer ownership remain on the reactive request path.
- Additional AWS streaming payload variants or checksum algorithms require separate
  requirements; unsupported framing continues to fail closed.

## Related decisions

- [ADR 0023 — Reactive Spring Security for S3 Security](0023-reactive-spring-security-for-s3-security.md)
- [ADR 0057 — Fixed HA3 deployment and reconstruction](0057-fixed-ha3-single-endpoint-consensus-multipart-and-reconstruction.md)
- [ADR 0058 — Route-owned IAM metadata](0058-route-owned-iam-operation-and-resource-metadata.md)
