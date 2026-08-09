# ADR 0066: Single-pass exact SigV4 PutObject payload verification

- Status: Accepted
- Date: 2026-08-09
- Requirements: `REQ-SEC-002A/003A/023`, `REQ-PERF-014`
- Extends: ADR 0023, ADR 0059, and ADR 0063

## Context

For a request carrying an exact `X-Amz-Content-SHA256`, the SigV4 converter previously
collected every request DataBuffer, copied all bytes into a `ByteArrayOutputStream`, calculated
SHA-256, and cached one complete `byte[]` so the authenticated request could replay the body to
the handler. The one-MiB characterization therefore retained and copied a complete payload in
the authentication layer before storage streaming began. Larger allowed objects amplified that
memory and allocation behavior.

The header signature already authenticates the declared payload digest and principal before the
body is consumed. Actual-body integrity still has to fail closed before object publication and
before a success response. The storage repository commits only after its input Flux completes;
a terminal body-integrity error therefore can fence publication without granting the handler a
complete in-memory replay buffer. This is safe only for routes whose production handler is
guaranteed to consume the complete object body.

## Decision

1. A narrow eligibility predicate selects a normal object PutObject only when:
   - the method is `PUT`;
   - the raw path contains bucket and object segments;
   - Content-Length is known and non-zero;
   - Content-Encoding is absent or `identity`;
   - `X-Amz-Copy-Source` is absent; and
   - the query is empty or exactly `x-id=PutObject`.
2. For that predicate, `S3SigV4ServerAuthenticationConverter` verifies the canonical/header
   signature and publishes an immutable expected-digest specification. It does not subscribe to,
   collect, copy, or cache the body.
3. `S3AuthenticatedRequestDecorationWebFilter` decorates the original request body with
   `S3ExactPayloadVerifier`. Each bounded DataBuffer updates SHA-256 through a read-only view and
   the same DataBuffer instance continues downstream under the same demand. No complete-body
   array, join, replay cache, or second body subscription is introduced.
4. After the final DataBuffer, the verifier compares the calculated and declared digests before
   emitting completion. A mismatch emits `XAmzContentSHA256Mismatch`; because storage has not
   observed successful input completion, unpublished state is cleaned and no object reference
   can commit. Both the object handler and decoration boundary preserve HTTP 403 for the existing
   S3 contract.
5. Requests not guaranteed to consume a normal object body retain the previous pre-authentication
   verification/cached replay path. This includes bucket-level PUT, copy-source PUT, alternate
   query operations, unknown-length bodies, and non-identity content encodings. No route is
   silently allowed to ignore an unverified exact-hash body.
6. AWS trailer-framed bodies remain governed by ADR 0059 and `S3AwsChunkedBodyDecoder`.
7. This slice removes authentication-time aggregation for the declared hot path; it does not
   claim all SigV4 modes, SSE processing, or every S3 request body are aggregation-free. The
   SigV4 SHA-256 and storage durable-byte checksum remain separate trust-boundary calculations
   until an explicit cross-layer verified-digest contract can preserve both guarantees.

## Validation

- `REQ-SEC-023` exercises two DataBuffers under finite demand, proves identity/readability is
  preserved, verifies terminal success and mismatch behavior, and checks the eligible/fallback
  source boundaries.
- `S3ExactPayloadVerifierTest` independently proves incremental demand, same-buffer forwarding,
  exact success, and terminal `XAmzContentSHA256Mismatch` after downstream sees the data buffers.
- Shared security Business Needs pass in both agreed modes: 15/15 WebTestClient and 15/15 AWS CLI
  executions, including exact-hash success, HTTP 403 mismatch, and absence of the rejected object.
- Existing AWS trailer-streaming, audit, authorization, SSE, ETag, and storage cleanup tests remain
  regression gates.
- Clean revision `c522651c6d81a1d2295bbce23f0c4d6c47f670dc` passes `REQ-PERF-014`:
  35,358 measured one-MiB operations / 34.529 GiB, zero request or integrity failures,
  exact no-EC representation, and complete runtime cleanup. All eight matched PUT rates
  improved 1.8%–34.4% versus ADR 0065 and 1.8%–13.8% versus ADR 0064; total operations
  improved 6.8% and 3.0%, respectively. GET remains mixed. This single ordered observation
  supports the expected PUT-path reduction but is not statistical or causal proof.

## Consequences

- Normal exact signed PutObject starts storage consumption without retaining another full payload
  in authentication memory.
- Payload mismatch may occur after temporary storage work has begun, but it still occurs before
  reactive input completion, manifest/reference publication, and S3 success. This is staged
  uncommitted work, not an accepted object mutation.
- Header authentication and policy authorization complete before terminal body integrity. Audit
  may therefore record an authorized attempt whose storage outcome later fails payload integrity;
  it must not be interpreted as a successful object commit.
- The fallback remains intentionally aggregating and is a boundedness risk for exact-hash routes
  outside the eligible PutObject contract. Separate route-owned streaming contracts are required
  before broadening eligibility.
- Observed heap reached 512,102,400 bytes (95.39% of `-Xmx512m`) and sampled RSS reached
  1,020,760,064 bytes without a cgroup limit. The 15.5% RSS increase versus ADR 0064 is a
  visible risk, not evidence of memory improvement or headroom.
- No MinIO ratio or parity claim follows from the architecture change alone.
