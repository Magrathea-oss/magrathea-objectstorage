# Space Management and Data Hygiene

## Integrity scrubbing

The single-node `storage-engine` profile enables integrity scrub by default. Scrub owns no timer or
executor: the one system-health UTC calendar admits finite pages on its dedicated maintenance worker.
Configure cadence and page limits with the shared health settings:

```properties
storage.health.cron=0 */5 * * * *
storage.health.zone=UTC
storage.health.maximum-records=64
storage.health.maximum-repairs=16
storage.health.maximum-inspected-bytes=268435456
storage.health.maximum-cycle-duration=30s
storage.engine.integrity.scrub.enabled=true
storage.engine.integrity.scrub.repair-policy=REPORT_ONLY
```

Environment overrides use the corresponding uppercase names, including
`STORAGE_ENGINE_INTEGRITY_SCRUB_ENABLED` and `STORAGE_ENGINE_INTEGRITY_SCRUB_REPAIR_POLICY`.
A page stops before exceeding its record or persisted-payload-byte budget, cooperatively stops at its
deadline or foreground-pressure signal, and durably checkpoints the next candidate. A restarted task
resumes that cursor; a completed pass removes it. No S3 or Admin request advances the cursor.

`repair-policy` accepts `REPORT_ONLY` or `QUARANTINE`. Scrubbing hashes the final persisted
representation incrementally. Compressed and encrypted artifacts are checked as stored bytes; the
manifest transformation chain remains internal and plaintext or encryption keys are never required.
Use `REPORT_ONLY` unless separately authorized recovery evidence justifies quarantine.

A read-scoped operator can inspect the latest page without activating work:

```http
GET /admin/reports/scrub
```

Before the first page the configured provider reports `pending-first-run`. Afterwards it returns
sanitized timestamps, outcome, record/byte/finding counts, cursor presence, stop reason, and failure-
category counts. It never returns bucket/object names, artifact/manifest identifiers, filesystem roots,
payloads, credentials, signatures, or key material.

## Garbage collection

PUT, overwrite, and DELETE update only authoritative latest-reference liveness; they create no
reclamation marker, submit no worker, and delete no obsolete payload. A later admitted system-health
calendar page discovers obsolete generations from references and manifests and applies fenced typed
reclamation:

- plain uploads remove their uniquely owned `WHOLE_OBJECT` unit;
- deduplicated chunks remain until no live manifest references them;
- aborted or expired multipart uploads remove their uncommitted parts;
- EC deletion removes the owning data and parity shard set.

Legacy pending markers and unmarked orphan manifests remain bounded restart-discovery inputs.
Repeated calendar pages are idempotent. Do not remove internal GC or scrub state manually.

## Bucket quotas

Configure a logical-byte quota through the Admin API:

```http
PUT /admin/buckets/{bucket}/quota
Content-Type: application/json

{"quotaBytes": 10737418240}
```

Inspect accounting with:

```http
GET /admin/buckets/{bucket}/capacity
```

The response reports `usedBytes`, `reservedBytes`, `quotaBytes`, `rejectedReservations`, and `lastRejectedBytes`. Accounting uses logical committed object bytes; deduplication and compression do not reduce a tenant's logical usage.

Quota reservations are atomic for the declared single-process storage-engine deployment. Multi-node quota coordination belongs to EP-10.

## Capacity failures

A quota rejection returns S3 error `QuotaExceeded`. Filesystem exhaustion returns `InsufficientStorage`; both use HTTP 507 in the current contract. Failed writes publish no S3 object reference and clean unpublished artifacts and reservations.

Capacity failure events contain backend, configured storage root, requested bytes, and available bytes. They must not contain payload bytes, user metadata, or credentials.
