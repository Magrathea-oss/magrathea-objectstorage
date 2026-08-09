# ADR 0062: File-backed audit without per-event fsync

- Status: Accepted
- Date: 2026-08-09
- Requirements: `REQ-SEC-008/012/021`, `REQ-PERF-014`
- Supersedes: only ADR 0023's per-event audit-fsync decision

## Context

The observable security requirements require redacted audit decisions, hash-chain tamper
evidence, and availability after an ordinary sink/application reload. They do not require a
filesystem synchronization barrier before every S3 response and do not define a crash-loss
RPO for audit events.

ADR 0023 nevertheless selected `FileChannel.force(true)` for every audit event. The file
sink also reread the complete growing history before every append to recover the preceding
hash. The signed single-node no-EC characterization exposed substantial ordered degradation
while exercising this path. Treating the forced synchronization as a product requirement was
therefore an unjustified architecture expansion rather than evidence of requested behavior.

## Decision

1. ADR 0023 remains authoritative for Spring Security Reactive integration, redaction,
   file-backed audit, and hash-chain tamper evidence. Its per-event fsync statement is
   superseded.
2. `FileS3SecurityAuditSink` uses ordinary buffered file append. Its append path must not call
   `FileChannel.force`, request `SYNC`/`DSYNC`, or synchronize a directory for each event.
3. A newly opened sink scans an existing audit file once to recover the current chain tail.
   Successful later appends derive the next hash from the cached tail and update it only after
   all encoded bytes have been written. Explicit integrity verification may still scan the
   complete file.
4. Reload and tamper-detection behavior remains unchanged. An append `IOException` remains
   visible to the caller. This decision does not claim that a recently buffered event survives
   power loss or kernel failure.
5. File-backed audit remains synchronous local I/O and is not atomic with the corresponding S3
   object mutation. This correction does not invent a queue, WAL, group-commit interval, audit
   RPO, or transaction protocol. Any such guarantee requires a separate explicit requirement
   and decision.
6. Performance evidence created with per-event `force(true)` remains historical evidence for
   that superseded implementation only. ADR 0067 also supersedes quantitative interpretation
   of every pre-isolation no-EC packet.

## Validation

- `REQ-SEC-012` continues to reload the file-backed audit and detect hash-chain tampering.
- `REQ-SEC-021` inspects the production append boundary and rejects history rescans or
  per-event file/directory synchronization.
- `REQ-PERF-014` exercises the corrected audit mode through signed real-TCP S3 requests and
  records the exact mode in its evidence manifest. Its clean packet passed request,
  integrity, and cleanup gates. ADR 0067 later proved every earlier no-EC packet contained a
  scenario-only copy-on-write read observer; the quantitative performance and memory
  interpretation is superseded while this semantic evidence remains valid.

## Consequences

- The request path no longer pays an unrequested disk synchronization barrier or an O(n)
  history scan for every audit decision.
- Restart availability after ordinary process/file close and hash-chain verification remain;
  crash-loss bounds are intentionally unspecified.
- ADR 0063 subsequently removes file append from the reactive caller thread through one finite
  lifecycle-owned writer while preserving this ADR's no-fsync/no-crash-RPO boundary.
