# ADR 0063: Bounded reactive security and single-owner plain PUT measurement

- Status: Accepted; audit Scheduler decision superseded by ADR 0092
- Date: 2026-08-09
- Requirements: `REQ-SEC-022`, `REQ-PERF-014/015`
- Extends: ADR 0023 and ADR 0062
- Superseded by: ADR 0092 for decisions 3–4's `s3-audit-writer` implementation

ADR 0092 retains immutable snapshots, reactive audit composition, finite admission, exact chain
ordering, visible failure, and awaited completion while replacing the application Scheduler with a
provider-owned asynchronous channel and finite reactive queue. The audit worker validation below is
revision-bound historical evidence.

## Context

The corrected no-EC run remained CPU-bound on cache-hot GET: the child consumed roughly
3.3–3.5 of its four configured processors while reporting almost no physical disk reads.
Source inspection found request-time filesystem work inside the Spring Security Reactive
boundary. SigV4 credential lookup reread and decrypted the complete credential file for
every request. File-backed policy evaluation could reread its file more than once per
decision. Authorization invoked the file audit sink synchronously on the caller thread.

The plain PutObject path also calculated MD5 in both the HTTP handler and storage repository,
then performed a second metadata save even though the repository result already carried the
measured size and ETag. SSE is different: encrypted persisted bytes need an explicit overlay
of the plaintext S3 measurements.

Reactive types alone do not make these effects non-blocking, and adding an unbounded queue or
silently weakening audit behavior would not be an acceptable correction.

## Decision

1. `S3CredentialStore` loads configured and file-backed credentials into immutable snapshots
   at construction. Request lookup reads only the current snapshot. A credential mutation
   writes the file first and atomically publishes a replacement snapshot only after success.
2. `DurableS3SecurityPolicyStore` follows the same write-then-publish rule. External file
   changes are not polled on request threads; a newly constructed store reloads them. A future
   live-reload contract, if required, must be explicit and lifecycle-owned.
3. `S3SecurityAuditSink` exposes a reactive append boundary. The production file sink owns
   one named `s3-audit-writer` worker and a finite 1,024-task queue. Authorization,
   authentication-denial, SSE, and legacy-filter paths compose that boundary instead of
   invoking synchronous `record` directly. Queue rejection or append failure remains visible;
   events are not silently dropped.
4. The file sink keeps one append channel for its bean lifecycle, serializes chain updates on
   the writer, and closes the channel and scheduler at shutdown. The response continues to
   await completion of the buffered append. ADR 0062 remains authoritative: no per-event
   `force`, directory synchronization, power-loss RPO, WAL, or transaction guarantee follows.
5. For non-SSE PutObject, `StorageEngineReactiveS3ObjectRepository` is the sole owner of
   streaming size/MD5 measurement and returns the committed S3 aggregate. The HTTP handler
   performs neither a duplicate MD5 nor a second metadata save. SSE may retain one explicit
   plaintext metadata overlay because persisted ciphertext measurements are not S3 plaintext
   measurements.
6. Every repository implementation returning the committed plain object derives the S3 ETag
   from the stored bytes. A request `Content-MD5` remains Base64 integrity metadata and is not
   echoed as the hexadecimal ETag. This keeps measurement ownership below the handler without
   regressing the existing header-handling requirement.
7. This slice does not claim the whole S3 path is non-blocking. Exact signed PUT body
   aggregation, synchronous SSE processing, foreground overwrite garbage collection,
   persisted-byte checksum reread, filesystem durability barriers, generic `boundedElastic`
   usage, duplicate read planning, and buffer-copy/zero-copy work remain separate targets.

## Validation

- `REQ-SEC-022` removes credential and policy backing files after startup, proves exact
  snapshot decisions still succeed, records one event through the reactive boundary on the
  named writer, fills the one-worker finite queue to observe `RejectedExecutionException`
  without blocking the caller, and rejects synchronous audit calls from production reactive
  security sources.
- Existing security regressions continue to validate file reload, credential revocation,
  policy deny precedence, audit visibility/redaction/tamper evidence, WebTestClient, and AWS
  CLI behavior.
- `REQ-PERF-015` requires the plain handler to delegate the bounded body without its own MD5,
  accept repository-returned size/ETag without a second save, and retain the SSE plaintext
  overlay boundary. The existing Content-MD5 requirement additionally verifies that the
  repository-returned ETag is the quoted hexadecimal MD5 of stored bytes.
- Its clean `REQ-PERF-014` packet passed request, integrity, representation, and cleanup
  gates. ADR 0067 later proved every earlier no-EC packet contained a scenario-only
  copy-on-write read observer; the quantitative performance and memory interpretation is
  superseded while this semantic evidence remains valid.

## Consequences

- Ordinary signed requests perform no credential or policy file read/decryption after startup,
  and file audit writes no longer execute on the reactive caller thread.
- Credential and policy updates remain immediately visible after their backing write succeeds.
- Audit is bounded and lifecycle-owned rather than fire-and-forget or unbounded, but one writer
  can still become an explicit saturation point.
- Plain PUT removes one complete MD5 pass and one reference metadata rewrite without weakening
  ETag, length, integrity, or SSE semantics.
- A MinIO comparison remains inadmissible until both products run the same workload and
  durability/security semantics on the same host.
