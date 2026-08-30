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
storage.health.readiness-required=true
storage.health.overdue-tolerance=5m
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

## Calendar freshness and readiness

The production default treats the system-health calendar as required. `/admin/ready` adds component
`system-health-calendar` after the required storage catalogs. Before the first due instant and through
the configured tolerance it reports `CALENDAR_FRESH`. If a due cycle is skipped, fails, or times out
and no matching due identity succeeds by `lastDue + overdueTolerance`, readiness returns HTTP 503
with reason `DUE_CYCLE_NOT_SUCCESSFUL`. A later independently scheduled successful due clears the
condition; calling readiness or backend status never runs a task or changes `nextDue`.

Use authorized backend status to inspect sanitized `lastDue`, `lastSuccessfulDue`, `overdueSince`,
cycle counters, and the explicit policy:

```http
GET /admin/backend-status
GET /admin/ready
```

The backend `maintenance.tasks` map lists every task actually registered in that process even before
its first cycle. `executionState: pending-first-run` is paired with zero counters rather than a false
success. Each entry includes `providerAvailability`, `cursorSupported`, atomic `cursorPresent`, a
numeric backlog or `not-estimated`, latest-page `scanned`/`repaired`/`deleted`/`skipped`/`blocked`/
`failed`, `lastFailureCategory`, `incomplete`, and `exhaustedBudget`. Local GC has no declared durable
cursor; local scrub reports cursor presence loaded at startup and changed only by admitted scrub
pages. Reading status never opens that cursor file. These entries cover registered providers only:
an absent future responsibility is not silently promoted to available, and `not-estimated` is not a
zero backlog.

A disabled required calendar reports `CALENDAR_DISABLED`; an enabled calendar that is no longer
running reports `CALENDAR_NOT_RUNNING`. If maintenance is deliberately disabled for a controlled
foreground-only experiment, set both `STORAGE_HEALTH_ENABLED=false` and
`STORAGE_HEALTH_READINESS_REQUIRED=false`, and record that readiness no longer enforces maintenance
freshness. Do not use a zero tolerance outside deterministic validation; it intentionally makes the
probe not-ready between a due instant and successful cycle completion.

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

`REQ-HEALTH-010` validates the maintenance-disable boundary used by foreground-only phases. With both
`storage.health.enabled=false` and `storage.health.readiness-required=false`, 128 signed PLAIN PUTs,
9,808 byte-exact signed GETs, and 64 signed DELETEs complete through the real S3 listener while the
coordinator remains at zero cycles and constructs no health timer/worker. Zero current references
coexist with all 128 obsolete manifest/payload/checksum generations until foreground traffic has
stopped. Enabling the same production coordinator afterward charges the 384 payload, checksum, and
manifest files through six exact 64-deletion pages with `DELETION_LIMIT`, followed by one
independently discovered empty page, without any S3 or Admin request.

For local obsolete-generation GC, one configured deletion is one successfully removed
retirement-owned regular file: payload/chunk/shard, checksum sidecar, content-address index entry,
manifest, or legacy pending marker. Missing-path probes and directory forcing do not consume the
limit. If a page reaches the limit mid-generation, the obsolete manifest remains the durable retry
record; do not delete it manually. `REQ-HEALTH-011` proves reconstruction after such a partial page.
The configured limit is currently task-local; do not interpret it as a cycle-wide aggregate across
future destructive providers or as distributed authority.

This validation does not authorize operators to toggle the production calendar casually: a
deliberately disabled calendar suspends reclamation and requires explicit readiness-policy opt-out.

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
