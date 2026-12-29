@spec @system-health @maintenance @calendarization @request-isolation @storage-engine
Ability: Calendar-owned system health maintenance remains outside S3 requests
  As a storage-system maintainer and operator,
  I want one bounded calendar owner to discover and execute health maintenance,
  So that S3 traffic never starts, wakes, queues, or waits for repair, healing, scrub, reconciliation, or garbage collection.

  A foreground S3 operation may perform only the work required for its own authentication,
  authorization, integrity decision, authoritative commit, response, mandatory audit, and bounded
  observability. Whole-object quorum replication required before a cluster PUT acknowledgement is
  foreground durability, not maintenance. A request must never create a maintenance record, submit
  a maintenance task, signal a worker, advance a maintenance cursor, or activate a maintenance
  scheduler. Maintenance discovers work independently from authoritative persisted state when its
  configured calendar becomes due.

  Rule: Request traffic never dispatches maintenance

    @REQ-HEALTH-001 @functional-requirement @non-functional-requirement @performance @threading @backpressure @partial
    Scenario: Foreground operations leave all maintenance execution dormant until the calendar tick
      Given validation mode "real S3 listener with scheduler, queue, thread, job-record, and filesystem inspection" is selected for requirement "REQ-HEALTH-001"
      And the next system-health calendar tick is at "2026-09-01T02:00:00Z"
      And bucket "health-fast-path" contains current key "datasets/current.bin" while an overwrite can make its previous manifest unreachable
      When signed clients complete these operations before that tick:
        | operation             | object or upload                                      | expected foreground outcome                         |
        | PutObject overwrite   | health-fast-path/datasets/current.bin                 | one authoritative replacement                       |
        | PutObject failure     | health-fast-path/datasets/rejected.bin                | no authoritative object                             |
        | DeleteObject          | health-fast-path/datasets/deleted.bin                 | the current reference is removed                    |
        | GetObject degraded    | health-fast-path/replicas/missing-local.bin           | transient read or typed unavailable response        |
        | GetObject corrupt     | health-fast-path/replicas/corrupt-local.bin           | typed integrity failure                             |
        | AbortMultipartUpload  | health-fast-path upload "health-multipart-abandoned" | upload authority is removed                         |
      Then no operation creates or mutates a maintenance job
      And no operation invokes a retirement, repair, healing, scrub, cleanup, reconciliation, or rebalance worker
      And no operation submits to or wakes a maintenance executor or changes the maintenance thread count
      And mandatory security audit, metrics, and traces may record bounded request evidence without becoming maintenance triggers
      And unreachable manifests, abandoned temporary bytes, missing replicas, and corrupt shards remain independently discoverable from authoritative state at a later calendar tick

  Rule: One lifecycle owner controls every maintenance calendar
    Production retains the five-minute UTC default and deterministic per-node jitter. The focused
    validation uses a compressed one-second calendar only to observe consecutive real timer firings;
    it does not expose a manual tick or frequency-control product API. The coordinator's own finite
    deadline belongs to the same lifecycle timer. A task owns neither that deadline nor any other
    timer, subscription, listener, or retry schedule.

    @REQ-HEALTH-002 @functional-requirement @non-functional-requirement @scheduling @lifecycle @bounded-resources @component-spec-required @implemented-and-validated
    Scenario: One coordinator skips overlap and terminates active work without a catch-up cycle
      Given validation mode "real SmartLifecycle coordinator, compressed real UTC calendar, controlled timer-free provider, thread inspection, and atomic status" is selected for requirement "REQ-HEALTH-002"
      And production configuration retains UTC calendar "0 */5 * * * *", deterministic per-node jitter up to 30 seconds, one timer, one worker, and one pending slot
      And the validation calendar is "*/1 * * * * *" with zero jitter and a ten-second maximum cycle duration
      And one controlled provider holds its first invocation until released and holds its second invocation until lifecycle cancellation
      When the coordinator starts between due instants
      Then no startup invocation or maintenance worker exists before the first real due instant
      When the first real due instant starts the controlled provider
      Then exactly one lifecycle-owned calendar thread and one maintenance worker thread exist
      And the cycle deadline creates no Reactor parallel timer or task-owned timer thread
      When the next real due instant occurs while the first invocation remains active
      Then exactly one overlap is recorded while the provider remains at one invocation and no catch-up work is queued
      When the first invocation is released
      Then the first cycle completes exactly once and the next independent real due instant starts the second invocation
      When lifecycle shutdown occurs while the second invocation is active
      Then the provider observes cancellation and no later due instant invokes it
      And shutdown records exactly one bounded terminal category "ShutdownCancellation" for the active cycle without also completing or timing it out
      And the calendar thread, worker thread, scheduled deadline, next due instant, and pending slot terminate within five seconds

  Rule: Authoritative state is the only maintenance discovery source
    Cluster multipart expiry must apply a consensus-bound idle-age policy to committed activity,
    not merely compare a supplied timestamp with signed current time. A committed abort and a
    logical reference retirement are not physical replica deletions. Each node charges actual
    local artifact removal against its remaining shared cycle allowance, reserves before effects,
    and retains exact continuation or uncertainty across failure, cancellation and restart.
    Bounded upload and part queries must bound examined records and encoded/decoded bytes before
    aggregation. The fixed-topology shared REQ-CLUSTER-057 workflow is separately implemented and
    validated; that bounded result does not implement this broader health-provider contract or its
    remaining provider, discovery, and distributed-authority obligations.

    @REQ-HEALTH-003 @functional-requirement @non-functional-requirement @durability @restart-safety @idempotence @not-implemented
    Scenario: A calendar cycle discovers every supported health obligation without request notifications
      Given the calendar task catalog contains these bounded responsibilities:
        | responsibility                         | authoritative discovery source                                      | permitted outcome                                              |
        | local obsolete-generation collection   | latest references plus committed manifests                          | fenced deletion of unreachable artifacts                       |
        | temporary and abandoned upload cleanup | committed upload state or prior-process provenance plus exact state absence | fenced deletion of uncommitted expired bytes                    |
        | bucket capacity reconciliation          | latest references plus committed object lengths                      | corrected durable accounting or visible blocked report          |
        | local integrity scrub                   | committed manifests, descriptors, payloads, checksums, and key IDs   | report, quarantine, or separately authorized repair             |
        | audit integrity and retention           | committed audit segments and chain checkpoints                       | verified rotation or visible fail-closed report                 |
        | whole-replica anti-entropy              | consensus current references plus target-local artifact evidence     | canonical consensus repair work                                 |
        | EC shard health and repair              | consensus EC layouts plus target-local shard evidence                | geometry-fenced canonical shard repair                          |
        | consensus-authorized cleanup            | committed retirement jobs, fences, and deletion tokens               | exact target-local deletion and completion                      |
        | cluster multipart expiry                | signed time, committed upload activity, agreed idle age and exact retired replica identities | abort due uploads and bound actual target-local deletion         |
        | device and certificate health           | configured devices, filesystem facts, and certificate validity       | sanitized operator status without automatic authority changes  |
        | observability-state retention           | bounded span, metric, and report registries                           | expiration or compaction under declared retention               |
      When one due cycle starts after requests have stopped and after the process has restarted
      Then every task derives candidates from its authoritative source rather than an in-memory request queue
      And repeated discovery deduplicates by stable persisted identity
      And a lost process-local cursor restarts from a safe bounded page without losing or duplicating authoritative effects
      And absent task providers are reported as unavailable rather than treated as healthy or successful
      And key rotation, policy mutation, placement change, or destructive repair is never inferred solely from a health observation

  Rule: Device health observation remains read-only authority evidence
    The focused device-health slice below adds one real provider without claiming the complete
    catalog above. Its YAML device identifiers and filesystem paths are discovery inputs only;
    operator status retains aggregate counters and cursor presence, never either identity. A lost
    cursor may repeat a bounded read-only page, but it cannot create a configured device path or mutate catalog health.

    @REQ-HEALTH-003 @functional-requirement @non-functional-requirement @durability @restart-safety @idempotence @device-health @filesystem @resource-bounds @bounded-memory @component-spec-required @implemented-and-validated
    Scenario: Restarted bounded device-health pages rediscover YAML devices without changing their authority
      Given validation mode "real lifecycle coordinator, filesystem YAML catalog, durable cursor, component restart boundary, and sanitized atomic status" is selected for the device-health slice of requirement "REQ-HEALTH-003"
      And filesystem-backed YAML catalog "target/health-device-catalog/catalog" declares:
        | device id | storage path relative to target/health-device-catalog/storage-root | configured health | authoritative filesystem fact |
        | device-a  | devices/alpha                                                    | HEALTHY           | readable directory            |
        | device-b  | devices/bravo                                                    | DEGRADED          | readable directory            |
        | device-c  | devices/missing                                                  | HEALTHY           | absent                        |
      And each device-health page admits at most 2 records with no foreground pressure and no request notification
      When the first coordinator starts between due instants and one real calendar due runs
      Then its first device-health page scans "device-a,device-b", reports 1 blocked device and no failure, stops at "RECORD_LIMIT", and durably records cursor "device-b"
      When that coordinator stops, the cursor is lost, and fresh production components reconstruct from the same YAML catalog and storage root
      Then the next real calendar due safely repeats only "device-a,device-b" with the same bounded result and no catalog or filesystem mutation
      When those components stop and reconstruct again with their second cursor intact
      Then the next independent real calendar due scans only "device-c", reports 1 blocked device and no failure, completes the catalog page, and removes the cursor
      And the three pages cumulatively scan exactly 5 records while the configured health values and readable or absent filesystem facts remain unchanged
      And no page reads more than 3 canonical catalog entries including its one-record continuation lookahead
      And task status exposes provider availability, cursor presence, aggregate counters, and a sanitized outcome without a device identifier or filesystem path
      And no inspection creates a configured device storage path, changes device eligibility, infers a policy transition, or owns a timer, scheduler, subscription, or retry

  Rule: Mounted cluster certificate validity is observed without reading keys or changing trust authority
    This focused process-local slice observes only the four certificate files already configured for
    the node's control and replica-data mTLS roles. It checks bounded file readability, X.509 parsing,
    and the half-open validity interval using a process-local UTC clock. It does not read private keys,
    build or replace trust, verify revocation or hostname policy, rotate material, reload a listener,
    or claim signed/distributed time. A durable opaque cursor binds to the canonical role-and-path
    configuration fingerprint so a restart with changed mounted paths restarts at a safe bounded page.
    Equality at not-after is expired; equality at the warning horizon is expiring.

    @REQ-HEALTH-003 @functional-requirement @non-functional-requirement @security @certificate-health @pki @mtls @filesystem @observability @restart-safety @idempotence @resource-bounds @bounded-memory @component-spec-required @implemented-and-validated
    Scenario: Restarted bounded pages report mounted certificate validity without exposing or mutating PKI material
      Given validation mode "real lifecycle coordinator, mounted cluster X.509 files, controlled process-local UTC clock, configuration-bound durable cursor, component restart boundary, and sanitized atomic status" is selected for the certificate-health slice of requirement "REQ-HEALTH-003"
      And controlled process-local UTC clock "2026-09-01T00:00:00Z" applies inclusive certificate-expiry warning horizon "P14D"
      And fixed node mTLS configuration declares these canonical certificate roles:
        | role                  | mounted public certificate fixture                                      | half-open validity interval                         | initial observation |
        | cluster-control-leaf  | fixtures/health-certificates/control-leaf.pem                            | [2026-08-01T00:00:00Z,2027-08-01T00:00:00Z)       | valid               |
        | cluster-control-trust | fixtures/health-certificates/control-trust.pem                           | [2025-01-01T00:00:00Z,2035-01-01T00:00:00Z)       | valid               |
        | cluster-data-leaf     | fixtures/health-certificates/data-leaf-expiring.pem                      | [2026-08-01T00:00:00Z,2026-09-15T00:00:00Z)       | expiring            |
        | cluster-data-trust    | fixtures/health-certificates/data-trust-expired-at-observation.pem       | [2025-01-01T00:00:00Z,2026-09-01T00:00:00Z)       | expired             |
      And each certificate-health page admits at most 2 configured roles, 8192 inspected bytes, one continuation lookahead, and one mebibyte per certificate file with no request notification
      When the first coordinator starts between due instants and one real calendar due runs
      Then its first certificate-health page scans "cluster-control-leaf,cluster-control-trust", reports no finding or failure, stops at "RECORD_LIMIT", and durably records an opaque cursor after "cluster-control-trust"
      When those components stop and the configured control-leaf path changes to equally valid fixture "fixtures/health-certificates/control-leaf-rotated.pem" before reconstruction
      Then the next real due invalidates the old configuration fingerprint before inspection, safely rescans only "cluster-control-leaf,cluster-control-trust", and records a new opaque cursor after "cluster-control-trust"
      When provider, task adapter, and coordinator reconstruct again with that cursor intact
      Then the next independent due scans only "cluster-data-leaf,cluster-data-trust", reports one expiring and one expired finding at the inclusive boundaries, completes, and removes the cursor
      When an operator replaces the mounted data-leaf bytes with valid fixture "fixtures/health-certificates/data-leaf-rotated.pem" and the data-trust bytes with malformed public fixture "fixtures/health-certificates/malformed-certificate.pem" without an S3, Admin, or maintenance signal
      Then the next 2 independent due pages scan the control roles followed by the data roles, report the rotated leaf as valid and the malformed trust as one sanitized inspection failure, and leave every mounted byte unchanged
      When the operator replaces only that malformed trust with valid fixture "fixtures/health-certificates/data-trust-rotated.pem" without signalling maintenance
      Then the final 2 independent due pages scan the control roles followed by the data roles, report all 4 configured roles valid, complete, and retain no cursor
      And the 7 pages cumulatively scan exactly 14 configured roles without reading or changing any private key, certificate, trust, listener, or cluster identity authority
      And no page reads or retains more than 3 canonical role entries, 8192 certificate bytes, or one certificate file at a time including its continuation lookahead
      And task status exposes only provider availability, cursor presence, aggregate counters, byte counts, and sanitized outcomes without role, path, subject, issuer, serial, SAN, fingerprint, certificate bytes, private-key identity, credential, or secret
      And the provider owns no timer, scheduler, thread, subscription, listener, retry, rotation, reload, trust mutation, request callback, or automatic readiness transition

    @REQ-HEALTH-003 @functional-requirement @non-functional-requirement @security @certificate-health @pki @mtls @filesystem @failure-handling @resource-bounds @bounded-memory @component-spec-required @implemented-and-validated
    Scenario: Missing, non-regular, oversized, and byte-starved certificate sources fail closed within finite pages
      Given validation mode "real lifecycle coordinator, configured certificate filesystem failures, durable cursor, exact byte budget, component restart boundary, and sanitized atomic status" is selected for the certificate-health bounds slice of requirement "REQ-HEALTH-003"
      And controlled process-local UTC clock "2026-09-01T00:00:00Z" applies certificate-expiry warning horizon "P14D"
      And fixed node certificate roles resolve in canonical order to:
        | role                  | authoritative filesystem fact                                  |
        | cluster-control-leaf  | absent configured file                                         |
        | cluster-control-trust | directory instead of regular file                              |
        | cluster-data-leaf     | regular file of exactly 1048577 bytes                          |
        | cluster-data-trust    | valid fixture fixtures/health-certificates/data-trust-rotated.pem |
      And the first certificate-health process admits 3 records, 1 inspected byte, one continuation lookahead, and a hard one-mebibyte certificate-file ceiling
      When its first real calendar due runs
      Then the page scans the first 3 canonical roles, reads 0 certificate bytes, reports 3 sanitized inspection failures, stops at "RECORD_LIMIT", and durably records a cursor after "cluster-data-leaf"
      When fresh components reconstruct with that cursor and the same one-byte cycle budget
      Then the next independent due offers only "cluster-data-trust", stops at "BYTE_LIMIT" before opening it, scans 0 records, reads 0 certificate bytes, and retains the unchanged cursor
      When components reconstruct with an 8192-byte cycle budget without a request or filesystem change
      Then the next independent due scans only "cluster-data-trust", reports it valid, completes, and removes the cursor
      And the 3 pages read exactly "4,1,1" canonical catalog entries including lookahead while scanning exactly 4 roles and 627 certificate bytes
      And all missing, directory, oversized, and valid filesystem facts remain byte-for-byte or structurally unchanged
      And task status reports only aggregate provider, cursor, record, byte, blocked, failed, incomplete, and exhausted-budget evidence without role, path, certificate, key, credential, or secret material

  Rule: File-backed security-audit integrity is verified from a committed prefix without controlling append or retention authority
    This focused process-local slice verifies only the hash chain of the existing file-backed S3
    security audit. The foreground sink atomically publishes a lock-free committed byte boundary and
    chain tail only after an append completes. A due page pins that finite prefix, verifies records in
    order, and persists only offsets, hashes, source-session identity, and a path fingerprint. Later
    foreground appends remain outside the pinned pass and never signal or wait for maintenance. A
    changed source session safely invalidates partial progress. This slice does not rotate, truncate,
    delete, compact, upload, repair, or define retention/RPO authority for audit records.

    @REQ-HEALTH-003 @functional-requirement @non-functional-requirement @security @audit @integrity @observability @restart-safety @idempotence @request-isolation @resource-bounds @bounded-memory @component-spec-required @implemented-and-validated
    Scenario: Bounded pages verify a pinned committed audit prefix while later foreground appends remain independent
      Given validation mode "real lifecycle coordinator, production file-backed audit sink, lock-free committed-prefix snapshot, durable opaque verification cursor, component reconstruction, and sanitized atomic status" is selected for the audit-integrity slice of requirement "REQ-HEALTH-003"
      And production audit file "target/health-audit-integrity/security-audit.tsv" contains these committed hash-chained records in order:
        | request id | principal       | action             | bucket       | object key             | decision | response status |
        | audit-r1   | tenant-a-writer | s3:PutObject       | audit-bucket | incoming/alpha.bin     | allowed  |             200 |
        | audit-r2   | tenant-a-reader | s3:GetObject       | audit-bucket | incoming/alpha.bin     | allowed  |             200 |
        | audit-r3   | tenant-b-writer | s3:DeleteObject    | audit-bucket | rejected/obsolete.bin  | denied   |             403 |
      And each audit-integrity page admits at most 2 complete records, 8192 inspected bytes, and a hard 65536-byte record ceiling with no request notification
      When the first coordinator starts between due instants and one real calendar due runs
      Then no audit-integrity work ran before that due instant
      And the first page verifies only "audit-r1,audit-r2", stops at "RECORD_LIMIT", and durably records an opaque checkpoint after "audit-r2" for the pinned 3-record prefix
      When the foreground audit sink commits record "audit-r4" for action "s3:ListBucket" after that page without a maintenance signal
      And provider, task adapter, and coordinator reconstruct with the same source session and checkpoint intact
      Then the next independent due verifies only "audit-r3", completes the pinned 3-record prefix, and removes the checkpoint without reading "audit-r4"
      When a fresh verification pass runs for 2 more independent due pages
      Then those pages verify "audit-r1,audit-r2" followed by "audit-r3,audit-r4", complete the 4-record committed prefix, and retain no checkpoint
      And the 4 pages cumulatively verify exactly 7 records while every pre-append source byte and all 4 foreground audit records remain unchanged
      And no page inspects more than 8192 bytes or retains more than one 65536-byte record plus one fixed read window
      And task status exposes only provider availability, cursor presence, aggregate record and byte counts, blocked or failed counts, exhausted budget, and sanitized outcome without request id, principal, action, bucket, object key, decision reason, response content, source path, chain hash, credential, or secret
      And the provider owns no timer, scheduler, thread, subscription, listener, retry, append queue, rotation, retention, truncation, audit-record deletion, upload, repair, request callback, or automatic readiness transition

    @REQ-HEALTH-003 @functional-requirement @non-functional-requirement @security @audit @integrity @observability @restart-safety @failure-handling @resource-bounds @bounded-memory @component-spec-required @implemented-and-validated
    Scenario: Tampered, oversized, incomplete, unavailable, and byte-starved audit prefixes fail closed within finite pages
      Given validation mode "real lifecycle coordinator, committed audit-prefix fault fixtures, exact record and byte limits, durable opaque verification cursor, source-session restart boundary, and sanitized atomic status" is selected for the audit-integrity bounds slice of requirement "REQ-HEALTH-003"
      And the configured audit-integrity fault sources are:
        | source fact                                               | page record budget | page byte budget | expected scanned | expected inspected bytes | expected failure category       | expected stop reason       |
        | missing committed source                                  |                  2 |            70000 |                0 |                        0 | AuditIntegritySourceFailure     | SOURCE_UNAVAILABLE          |
        | directory instead of regular file                         |                  2 |            70000 |                0 |                        0 | AuditIntegritySourceFailure     | SOURCE_UNAVAILABLE          |
        | one encoded field byte changes without updating chain hash |                  2 |            70000 |                1 |                      318 | AuditIntegrityVerificationFailure | CHAIN_MISMATCH           |
        | first record exceeds 65536 bytes before newline            |                  2 |            70000 |                1 |                    65537 | AuditIntegrityVerificationFailure | RECORD_TOO_LARGE         |
        | committed prefix ends inside its first record              |                  2 |            70000 |                1 |                      317 | AuditIntegrityVerificationFailure | INCOMPLETE_RECORD        |
        | valid 318-byte record with only one inspected byte offered |                  2 |                1 |                0 |                        1 | NONE                            | BYTE_LIMIT                  |
      When each fault source is observed by a separately reconstructed real calendar process
      Then every page matches its exact scanned, inspected-byte, failure-category, and stop-reason evidence
      And no page advances beyond an unavailable, oversized, incomplete, or byte-starved candidate or mutates any source byte
      When each source is remediated to the same valid 318-byte committed record and components reconstruct with an 8192-byte budget
      Then every later independent due verifies one record, completes, removes its checkpoint, and reports no finding or failure
      When a valid partial checkpoint is created and the production audit sink is closed and reopened over the unchanged file
      Then the next independent due invalidates the prior source-session checkpoint, safely restarts from the first record, and exposes only aggregate invalidation evidence
      And every fault and recovery status remains free of request metadata, source path, chain hash, credential, or secret material
      And no source observation acquires the foreground audit append monitor or creates a provider-owned executor, timer, queue, listener, subscription, retry, rotation, retention, truncation, audit-record deletion, upload, or repair path

  Rule: Process-local storage metric identities remain finitely admitted and health observes overflow without retention authority
    This focused process-local slice bounds only the Micrometer identities retained by the storage
    pipeline listener. It admits at most 256 timer identities and 256 counter identities; unseen
    identities after either bound reuse one fixed overflow timer or counter instead of registering
    another original identity. Already-admitted meters continue to record. A timer-free health task
    reads one immutable aggregate snapshot only on a calendar due and never enumerates, evicts,
    clears, closes, or exports the meter registry. Status contains counts only, never metric tags,
    stage names, correlation identifiers, object identities, or exporter details. Process restart
    begins a new registry without replay. OpenTelemetry in-flight spans, external backends, durable
    telemetry, cross-node aggregation, automatic retention/deletion, and readiness policy are outside
    this slice.

    @REQ-HEALTH-003 @functional-requirement @non-functional-requirement @observability @metrics @micrometer @retention @request-isolation @idempotence @resource-bounds @bounded-memory @component-spec-required @implemented-and-validated
    Scenario: Finite metric-identity admission reports overflow without deleting admitted meters
      Given validation mode "real lifecycle coordinator, production Micrometer storage listener, simple meter registry, immutable aggregate registry snapshot, and sanitized atomic task status" is selected for the metrics-retention slice of requirement "REQ-HEALTH-003"
      And the listener admits at most 256 timer identities and 256 counter identities plus one fixed overflow meter for each category
      When 257 sequential foreground stage-success events offer one distinct timer identity and one distinct counter identity each before the first calendar due
      Then all 257 foreground metric events complete without invoking the health task
      And exactly 256 timer identities, 256 counter identities, one overflow timer, and one overflow counter remain registered
      And exactly 2 identity offers use the fixed overflow meters while every admitted identity remains usable
      When one real independent calendar due observes the metrics registry
      Then the task scans one atomic registry snapshot, reports 2 blocked identity offers and no failure, and removes no meter
      When one already-admitted identity records again and 257 unseen identities are offered after that due
      Then the admitted timer and counter advance, retained managed meters remain exactly 514, cumulative blocked identity offers become 516, and no health task runs again
      When a later independently scheduled due observes the registry
      Then task status reports one scanned source, 516 blocked offers, zero bytes, no cursor, no backlog estimate, no failure, and a sanitized finding outcome
      And status exposes no metric name, tag, stage, correlation id, request id, bucket, object key, manifest, credential, exporter endpoint, or secret
      And neither metric events nor status reads enqueue, wake, retry, or wait for maintenance

    @REQ-HEALTH-003 @functional-requirement @non-functional-requirement @observability @metrics @micrometer @retention @concurrency @request-isolation @idempotence @resource-bounds @bounded-memory @component-spec-required @implemented-and-validated
    Scenario: Concurrent metric identities cannot overshoot bounds or fabricate retained state after restart
      Given validation mode "production Micrometer listener, 16 concurrent callers, real lifecycle coordinator, process reconstruction, and sanitized atomic task status" is selected for the concurrent metrics-retention slice of requirement "REQ-HEALTH-003"
      And a fresh process-local listener and meter registry have no retained storage metric identity
      When 512 distinct stage-success events are concurrently recorded through 16 foreground callers
      Then all 512 events complete without error or maintenance invocation
      And retained timer and counter identities never exceed 256 each, exactly two fixed overflow meters exist, and exactly 512 identity offers are blocked
      And an already-admitted identity still records its next timer sample and counter increment after saturation
      When task adapter and coordinator reconstruct around that unchanged listener and one real due runs
      Then one aggregate source is observed with 512 blocked offers and no registry enumeration, eviction, clearing, closure, or exporter call
      When a fresh listener, meter registry, task adapter, and coordinator represent a new process with no telemetry replay
      Then its next independent due truthfully reports zero retained identities and zero blocked offers without a cursor or fabricated prior-process backlog
      And the prior registry remains unchanged and no provider-owned timer, scheduler, executor, thread, queue, listener, subscription, retry, retention deletion, request callback, or readiness transition exists

  Rule: Process-local OpenTelemetry request-parent retention is finite and health has no span-lifecycle authority
    This focused process-local slice bounds only the request-level OpenTelemetry Span handles retained
    by the storage listener between a stage-start event and its terminal event. At most 256 distinct
    correlations may retain request parents. A later stage-start offered at capacity is counted but
    retains no correlation or parent handle; its stage events still finish as standalone spans. A
    terminal event for an admitted correlation ends and removes exactly that request parent and frees
    one admission slot. The timer-free health task reads one immutable count-only snapshot only on a
    calendar due. It receives neither Tracer, Span, SDK provider, processor, nor exporter authority and
    cannot end, evict, flush, sample, or export spans. An admitted request abandoned without a terminal
    event remains until process shutdown, but retention cannot exceed the hard bound. Finished-span
    exporter queues/backends, timeout recovery, durable telemetry, cross-node aggregation, sampling,
    automatic span expiry, and readiness policy remain outside this slice.

    @REQ-HEALTH-003 @functional-requirement @non-functional-requirement @observability @tracing @opentelemetry @retention @request-isolation @idempotence @resource-bounds @bounded-memory @component-spec-required @implemented-and-validated
    Scenario: Finite request-parent admission releases only on terminal events and calendar health remains read-only
      Given validation mode "production OpenTelemetry listener, SDK tracer and in-memory exporter, real lifecycle coordinator, immutable count-only retention source, and sanitized atomic task status" is selected for the trace-retention slice of requirement "REQ-HEALTH-003"
      And the listener admits at most 256 active request-parent spans while the health task receives no tracer, span, SDK, processor, or exporter object
      When 257 distinct foreground stage-start events are recorded sequentially before the first calendar due
      Then all 257 foreground trace events complete without invoking the health task
      And exactly 256 request parents remain active, one request-parent admission is blocked, and no request span has finished
      When terminal success events arrive for admitted correlation "trace-000" and blocked correlation "trace-256"
      Then the admitted request parent ends exactly once, the blocked correlation creates no retained request parent, both terminal stage spans finish, active retention becomes 255, and the blocked count remains 1
      When new correlation "trace-257" starts after that terminal release
      Then it occupies the freed slot without another blocked admission and active retention returns to 256
      When one real independent calendar due observes trace retention
      Then the task scans one atomic source, reports active 256 of 256, one blocked admission, one completed admitted request span, zero bytes, no cursor, no failure, and a sanitized finding outcome
      And the due ends, evicts, flushes, samples, and exports no span and leaves both listener retention and finished exporter evidence unchanged
      And status exposes no span name, attribute, trace id, span id, correlation id, request id, stage, bucket, object key, manifest, exporter endpoint, credential, or secret
      And neither trace events nor status reads enqueue, wake, retry, or wait for maintenance

    @REQ-HEALTH-003 @functional-requirement @non-functional-requirement @observability @tracing @opentelemetry @retention @concurrency @request-isolation @idempotence @resource-bounds @bounded-memory @component-spec-required @implemented-and-validated
    Scenario: Concurrent request-parent saturation cannot overshoot and a new process fabricates no prior trace state
      Given validation mode "production OpenTelemetry listener, SDK tracer and in-memory exporter, 16 concurrent callers, real lifecycle coordinator, process reconstruction, and sanitized atomic task status" is selected for the concurrent trace-retention slice of requirement "REQ-HEALTH-003"
      And a fresh process-local listener has no active, blocked, or completed retained request-parent evidence
      When 512 distinct stage-start events are concurrently recorded through 16 foreground callers
      Then all 512 starts complete without error or maintenance invocation
      And active request-parent retention never exceeds 256 while exactly 256 admission offers are blocked
      When terminal cancellation events for all 512 correlations are concurrently recorded through 16 foreground callers
      Then all 512 terminal stage spans finish, exactly 256 admitted request parents end once, blocked correlations create no hidden parent, and active retention becomes zero
      When 256 later correlations start after those releases
      Then all 256 are admitted and the cumulative blocked count remains 256
      When task adapter and coordinator reconstruct around that unchanged listener and one real due runs
      Then one aggregate source reports active 256 of 256, 256 blocked admissions, 256 completed admitted request spans, and no listener or exporter mutation
      When a fresh tracer, exporter, listener, task adapter, and coordinator represent a new process with no telemetry replay
      Then its next independent due truthfully reports zero active, blocked, and completed retained request-parent evidence without a cursor or fabricated prior-process backlog
      And the prior listener and exporter remain unchanged and no provider-owned timer, scheduler, executor, thread, queue, subscription, retry, span expiry, exporter flush, request callback, or readiness transition exists

  Rule: Explicit in-memory storage span-recorder retention is finite and health receives counts only
    This focused process-local slice applies only when property
    `storage.observability.in-memory-span-recorder.enabled=true` explicitly configures an
    InMemoryStorageSpanRecorder. The recorder retains the first 256 completed safe StorageSpan records. A later offer
    at capacity is counted and discarded without evicting or overwriting an admitted record. The
    timer-free health task receives a separate immutable count-only projection, never the recorder or
    a StorageSpan, and reads it only on a calendar due. A deployment without this optional recorder
    publishes neither a tracing listener for it nor a health task; absence is not fabricated as zero.
    Process reconstruction around one recorder preserves its process-local counts, while a genuinely
    new process starts at zero without cursor or replay. Automatic expiry, record deletion, external
    OpenTelemetry SDK/exporter queues, durable telemetry, cross-node aggregation, sampling, transport,
    readiness policy, and production-default recorder configuration remain outside this slice.

    @REQ-HEALTH-003 @functional-requirement @non-functional-requirement @observability @tracing @span-recorder @retention @request-isolation @idempotence @resource-bounds @bounded-memory @component-spec-required @implemented-and-validated
    Scenario: Finite span-recorder admission preserves retained records and calendar health remains payload-blind
      Given validation mode "production storage tracing listener, explicitly configured in-memory recorder, real lifecycle coordinator, separate immutable count-only source, and sanitized atomic task status" is selected for the span-recorder slice of requirement "REQ-HEALTH-003"
      And property "storage.observability.in-memory-span-recorder.enabled" is "true" for the optional recorder while missing or false keeps it unavailable
      And the recorder admits at most 256 completed safe span records while the health task receives neither recorder nor span object
      When 257 distinct foreground terminal stage-success events are recorded sequentially before the first calendar due
      Then all 257 foreground trace events complete without invoking the health task
      And exactly 256 span records remain retained, one retention offer is blocked, the first admitted record is unchanged, and the blocked record is absent
      When 257 further distinct terminal stage-success events are recorded
      Then retained records remain exactly 256 without eviction or overwrite, the first admitted record is unchanged, and blocked offers total 258
      When one real independent calendar due observes span-recorder retention
      Then the task scans one atomic source, reports retained 256 of 256, 258 blocked offers, generation 514, zero bytes, no cursor, no failure, and a sanitized finding outcome
      And the due enumerates, evicts, overwrites, clears, exports, and deletes no span record and leaves recorder state unchanged
      And status exposes no span name, attribute, correlation id, request id, stage, bucket, object key, manifest, filesystem path, exporter endpoint, credential, or secret
      And neither trace events nor status reads enqueue, wake, retry, or wait for maintenance

    @REQ-HEALTH-003 @functional-requirement @non-functional-requirement @observability @tracing @span-recorder @retention @concurrency @request-isolation @idempotence @resource-bounds @bounded-memory @component-spec-required @implemented-and-validated
    Scenario: Concurrent span-recorder saturation cannot overshoot or fabricate an absent provider after restart
      Given validation mode "production storage tracing listener, explicitly configured in-memory recorder, 16 concurrent callers, real lifecycle coordinator, process reconstruction, and sanitized atomic task status" is selected for the concurrent span-recorder slice of requirement "REQ-HEALTH-003"
      And property "storage.observability.in-memory-span-recorder.enabled" is "true" for the optional recorder while missing or false keeps it unavailable
      And a fresh process-local recorder has no retained, blocked, or replayed span evidence
      When 512 distinct terminal stage-success events are concurrently recorded through 16 foreground callers
      Then all 512 foreground events complete without error or maintenance invocation
      And retained span records never exceed 256 while exactly 256 offers are blocked and no admitted record is overwritten
      When task adapter and coordinator reconstruct around the unchanged recorder and one real due runs
      Then one aggregate source reports retained 256 of 256, 256 blocked offers, and no recorder mutation or span-payload access
      When a fresh recorder, count-only source, task adapter, and coordinator represent a new process with no telemetry replay
      Then its next independent due truthfully reports zero retained and blocked span evidence without a cursor or fabricated prior-process backlog
      When configuration omits or disables property "storage.observability.in-memory-span-recorder.enabled" and has no StorageSpanRecorder bean
      Then the storage span-recorder listener is a no-op and the span-recorder health task is unavailable rather than reporting fabricated zero state
      And the prior recorder remains unchanged and no provider-owned timer, scheduler, executor, thread, queue, listener, subscription, retry, expiry, eviction, deletion, request callback, or readiness transition exists

  Rule: Expired multipart cleanup commits terminal authority before deleting local part artifacts
    This focused process-local slice does not claim orphan-directory cleanup or cluster-wide expiry.
    An active upload is expired only when its latest committed activity — initiation or persisted part
    timestamp — is strictly older than the configured cutoff. The local UTC clock used for that decision
    is not signed or distributed time. A maintenance page must atomically acquire the upload's CAS cleanup
    fence, re-read and durably abort eligible authority, and only then remove part or temporary files.
    Foreground UploadPart, UploadPartCopy, CompleteMultipartUpload, and AbortMultipartUpload operations
    acquire the sibling try-lease first and never wait for cleanup. Every removed regular file consumes one
    physical-deletion unit; directory removal is uncharged, and terminal upload state remains durable.

    @REQ-HEALTH-003 @functional-requirement @non-functional-requirement @durability @restart-safety @idempotence @multipart-expiry @filesystem @fencing @resource-bounds @bounded-memory @component-spec-required @implemented-and-validated
    Scenario: Restarted bounded pages abort expired upload authority before resuming physical part deletion
      Given validation mode "real lifecycle coordinator, storage-engine multipart state, local part store, process-local CAS fence, durable cursor, component restart boundary, and filesystem inspection" is selected for the multipart-expiry slice of requirement "REQ-HEALTH-003"
      And controlled process-local UTC clock "2026-09-08T02:00:00Z" applies multipart expiry age "P7D"
      And durable multipart authority and local part artifacts contain:
        | upload id       | state  | latest committed activity | regular part or temporary artifacts                  |
        | uploadaexpired  | active | 2026-08-31T01:59:59Z      | part-1.bin,part-2.bin,part-3.bin.tmp                 |
        | uploadbcurrent  | active | 2026-09-01T02:00:00Z      | part-1.bin                                           |
      And each multipart-expiry page admits at most 2 upload records and 2 charged physical deletions with no request notification
      And one foreground UploadPart operation holds the process-local fence for "uploadaexpired" before the first due instant
      When the first reconstructed coordinator runs one real calendar due
      Then its page inspects only "uploadaexpired", reports one foreground-fenced upload, deletes nothing, advances no cursor, and leaves both upload authority and artifacts unchanged
      When that held foreground operation commits "part-4.bin" with activity "2026-09-08T02:00:00Z" and releases its fence without signalling maintenance
      Then the next independently scheduled page scans "uploadaexpired,uploadbcurrent" as current, deletes nothing, completes, and retains no cursor
      When the controlled clock advances to "2026-09-16T02:00:00Z" without an S3 or Admin maintenance signal
      Then the next independently scheduled page durably aborts "uploadaexpired" before deleting exactly 2 artifacts, stops at "DELETION_LIMIT", and does not advance past that upload
      When repository, part-store, fence, provider, task adapter, and coordinator components reconstruct over the same roots
      Then the next real due resumes the terminal "uploadaexpired", deletes its remaining 2 artifacts, stops at "DELETION_LIMIT", and durably records cursor "uploadaexpired"
      And a final reconstructed due seeks after that cursor, durably aborts "uploadbcurrent", deletes its one artifact, completes, and removes the cursor
      And the five pages cumulatively inspect exactly 6 upload records and charge exactly 5 regular-file deletions while retaining both terminal state documents
      And no page reads more than 3 canonical upload-state entries including its one-record continuation lookahead
      And task status exposes provider availability, cursor presence, aggregate counters, and sanitized outcomes without bucket, object-key, upload-id, part-path, credential, or filesystem-root identity
      And every mutating multipart route uses the same non-waiting foreground fence while the cleanup provider owns no timer, scheduler, thread, subscription, listener, or retry

  Rule: State-free multipart artifacts require durable prior-process provenance and exact absence authority
    This focused process-local slice covers only part directories registered by the production part
    store before it creates an artifact. Directory age or an unmarked legacy path never authorizes
    deletion. A provenance record binds the exact upload ID, last part-store activity, mutation token,
    and creating process session. Cleanup must acquire the same non-waiting upload fence used by every
    multipart mutation, re-read unchanged provenance, prove that no readable or unreadable committed
    upload-state document exists, require a strictly expired activity from a process session that is no
    longer current, and only then remove regular artifacts. Every removed regular part, temporary file,
    or provenance record consumes one physical-deletion unit; empty-directory removal is uncharged.

    @REQ-HEALTH-003 @functional-requirement @non-functional-requirement @durability @restart-safety @idempotence @multipart-orphan @orphan-cleanup @filesystem @fencing @resource-bounds @bounded-memory @component-spec-required @implemented-and-validated
    Scenario: Restarted bounded pages reclaim only provenance-verified state-free multipart artifacts
      Given validation mode "real lifecycle coordinator, durable multipart provenance, exact state-presence probe, process-local CAS fence, opaque cursor, component restart boundary, and filesystem inspection" is selected for the state-free multipart slice of requirement "REQ-HEALTH-003"
      And controlled process-local UTC clock "2026-09-16T02:00:00Z" applies state-free multipart expiry age "P7D"
      And a stopped prior process durably registered these canonical multipart candidates:
        | upload id       | recorded activity          | committed upload state | regular part or temporary artifacts          |
        | orphanacrash    | 2026-09-09T01:59:59Z       | absent                 | part-1.bin,part-2.bin,part-3.bin.tmp          |
        | orphanbboundary | 2026-09-09T02:00:00Z       | absent                 | part-1.bin                                    |
        | orphancblocked  | 2026-09-09T01:59:59Z       | absent                 | part-1.bin.tmp                                |
        | orphandstate    | 2026-09-09T01:59:59Z       | active readable state  | part-1.bin                                    |
      And unmarked legacy directory "orphanlegacy" contains old regular file "part-1.bin" without a provenance record
      And each state-free multipart page admits at most 3 provenance records and 2 charged physical deletions with no request notification
      When the first real calendar due runs after the prior process has stopped
      Then its page scans only "orphanacrash", deletes exactly 2 regular artifacts, stops at "DELETION_LIMIT", and advances no cursor
      When provider, part-store, fence, task adapter, and coordinator reconstruct over the same roots
      Then the next independently scheduled page rescans only "orphanacrash", deletes its final regular artifact and provenance record, removes its empty directory, and durably records cursor "orphanacrash"
      And that current reconstructed process registers state-free candidate "orphaneprocess" with activity "2026-09-09T01:59:59Z" and artifact "part-1.bin"
      And one foreground multipart lease holds "orphancblocked" before the next due instant
      When that due instant scans "orphanbboundary,orphancblocked"
      Then equality at the strict cutoff preserves "orphanbboundary", the held candidate reports "FOREGROUND_PRESSURE", no artifact is deleted, and cursor "orphanbboundary" is retained
      When the lease is released without signalling maintenance and a later independent due runs
      Then only "orphancblocked" is reclaimed with exactly 2 charged deletions before the page stops and records cursor "orphancblocked"
      When that cursor is deliberately lost without changing any multipart authority
      Then the next independent due safely repeats only "orphanbboundary,orphandstate,orphaneprocess", deletes nothing, completes, and retains no cursor
      And exact readable state preserves "orphandstate" while the current process session preserves "orphaneprocess"
      When components reconstruct once more so the owner of "orphaneprocess" is no longer the current process
      Then one final independent due rechecks "orphanbboundary,orphandstate,orphaneprocess", reclaims only "orphaneprocess" with exactly 2 charged deletions, and completes without a cursor
      And the six pages cumulatively scan exactly 11 provenance records and charge exactly 8 physical-file deletions
      And no page reads or retains more than 4 canonical provenance records including its one-record continuation lookahead
      And the unmarked legacy directory, strict-boundary candidate, readable-state candidate, and their bytes remain unchanged
      And task status exposes provider availability, cursor presence, aggregate counters, and sanitized outcomes without upload ID, part name, process session, mutation token, credential, or filesystem identity
      And foreground mutation and cleanup use the same non-waiting fence while the provider owns no timer, scheduler, thread, subscription, listener, retry, state mutation, or request callback

  Rule: Bounded referenced-bucket capacity audit reports drift without mutating admission authority
    This focused process-local slice audits only buckets present in committed latest-object references;
    durably configured empty buckets are covered separately below and cluster accounting remains outside
    its scope. Reference coordinates and
    committed logical lengths are canonical authority. The provider compares one stable process-local
    reference epoch and generation with a lock-free capacity observation. Process reconstruction or any
    intervening reference mutation invalidates a partial accumulator before it can report a finding. A
    mismatch is a visible blocked finding, never automatic quota, reservation, rejection, or usage mutation.

    @REQ-HEALTH-003 @functional-requirement @non-functional-requirement @capacity @referenced-capacity @quota @observability @restart-safety @idempotence @request-isolation @resource-bounds @bounded-memory @component-spec-required @implemented-and-validated
    Scenario: Restart and reference changes invalidate partial capacity audits before an exact drift report
      Given validation mode "real lifecycle coordinator, storage-engine current-reference snapshot, lock-free capacity observation, durable opaque cursor, component restart boundary, and sanitized atomic status" is selected for the capacity-audit slice of requirement "REQ-HEALTH-003"
      And durable latest-object references contain these committed logical lengths:
        | bucket            | object key          | committed length |
        | capacity-archive-a | objects/alpha.bin   |               40 |
        | capacity-archive-a | objects/bravo.bin   |               60 |
        | capacity-archive-a | objects/charlie.bin |               80 |
        | capacity-archive-b | objects/alpha.bin   |               70 |
        | capacity-archive-b | objects/bravo.bin   |               80 |
      And lock-free capacity observations report:
        | bucket             | used bytes | reserved bytes | quota bytes | rejected reservations | last rejected bytes |
        | capacity-archive-a |        170 |              0 |        1000 |                     2 |                  200 |
        | capacity-archive-b |        150 |              0 |        1000 |                     0 |                    0 |
      And each capacity-audit page admits at most 2 committed-reference records with no request notification
      When the first coordinator starts between due instants and one real calendar due runs
      Then the first page scans only "capacity-archive-a/objects/alpha.bin,capacity-archive-a/objects/bravo.bin", reports no finding before that bucket is complete, and durably records a partial opaque cursor
      When repository, provider, task adapter, and coordinator reconstruct over the same storage root
      Then the next real due invalidates the prior process epoch before comparison, scans no record, reports "REFERENCE_CHANGED", and removes that cursor
      And a later independently scheduled due safely repeats only the first 2 canonical reference records and recreates a partial cursor
      When committed reference "capacity-archive-a/objects/charlie.bin" changes from length 80 to 90 without a maintenance signal
      Then the next independently scheduled due invalidates the partial generation before comparison, scans no record, reports "REFERENCE_CHANGED", and removes that cursor
      And the following due safely rescans only the first 2 canonical reference records
      And one more due scans "capacity-archive-a/objects/charlie.bin,capacity-archive-b/objects/alpha.bin", reports exactly one drift finding with authoritative used bytes 190 and observed used bytes 170, and retains a cursor within the second bucket
      And the final due scans only "capacity-archive-b/objects/bravo.bin", confirms authoritative and observed used bytes 150, completes, and removes the cursor
      And the seven pages cumulatively scan exactly 9 committed-reference records without changing used, reserved, quota, rejection-count, or last-rejected capacity authority
      And no page retains or reads more than 3 canonical reference entries including its one-record continuation lookahead
      And task status exposes provider availability, cursor presence, aggregate counters, and sanitized outcomes without bucket, object-key, manifest, credential, or filesystem identity
      And the audit provider owns no timer, scheduler, thread, subscription, listener, retry, quota mutation, or request callback

  Rule: Durably configured empty-bucket capacity observations are audited without creating accounting authority
    This focused process-local slice audits only bucket entries already committed to the filesystem
    capacity ledger. A configured entry with no committed latest-object reference has authoritative
    logical usage zero; a referenced entry remains the responsibility of the referenced-bucket audit.
    Canonical maximum-plus-one pages bind their opaque cursor to both the configured-capacity inventory
    identity and the latest-reference identity. Process reconstruction or either intervening mutation
    invalidates partial progress before findings publication. The provider receives read-only inventory,
    membership, and count snapshots only; it never creates a bucket or capacity entry, configures quota,
    reserves or commits bytes, corrects drift, or changes rejection authority. Namespace-only buckets
    without a durable capacity-ledger entry and cluster-wide accounting remain outside this slice.

    @REQ-HEALTH-003 @functional-requirement @non-functional-requirement @capacity @configured-empty-capacity @quota @observability @restart-safety @idempotence @request-isolation @resource-bounds @bounded-memory @component-spec-required @implemented-and-validated
    Scenario: Dual-generation pages invalidate before reporting exact configured-empty capacity drift
      Given validation mode "real lifecycle coordinator, production filesystem capacity-ledger inventory, storage-engine current-reference membership, dual-generation durable opaque cursor, component restart boundary, and sanitized atomic status" is selected for the configured-empty capacity-audit slice of requirement "REQ-HEALTH-003"
      And durable quota entries plus current lock-free capacity observations contain:
        | bucket                 | quota bytes | observed used bytes | committed latest-reference fact |
        | capacity-configured-a  |        1000 |                   0 | absent                          |
        | capacity-configured-b  |        1000 |                  25 | absent                          |
        | capacity-referenced-c  |        1000 |                  40 | one 40-byte reference           |
        | capacity-referenced-d  |        1000 |                  30 | one 30-byte reference           |
      And each configured-empty capacity page admits at most 2 durable ledger entries, one continuation lookahead, and constant-time reference membership checks with no request notification
      When the first coordinator starts between due instants and one real calendar due runs
      Then the first page scans only "capacity-configured-a,capacity-configured-b", matches the first empty bucket, reports one exact zero-versus-25 drift finding for the second, and durably records an opaque cursor
      When capacity store, reference repository, provider, task adapter, and coordinator reconstruct over the same storage root
      Then the next real due invalidates both prior process identities before comparison, scans no entry, reports "SOURCE_CHANGED", and removes that cursor
      When the process-local 25-byte empty-bucket drift is reintroduced without a maintenance signal
      Then a later independent due safely rescans only "capacity-configured-a,capacity-configured-b", reports the same exact drift, and recreates the cursor
      When foreground quota configuration for "capacity-referenced-d" changes from 1000 to 1200 without a maintenance signal
      Then the next independent due invalidates the configured-capacity generation before comparison, scans no entry, reports "SOURCE_CHANGED", and removes the cursor
      And a later independent due again scans only "capacity-configured-a,capacity-configured-b" and reports the unchanged exact drift
      When a crash-boundary fixture removes the 30-byte committed latest reference from "capacity-referenced-d" after reference deletion and before the process-local capacity commit without a maintenance signal
      Then the next independent due invalidates the latest-reference generation before comparison, scans no entry, reports "SOURCE_CHANGED", and removes the cursor
      When the process-local drift for "capacity-configured-b" is remediated to zero without a maintenance signal
      Then the next 2 independent due pages scan "capacity-configured-a,capacity-configured-b" followed by "capacity-referenced-c,capacity-referenced-d", match both earlier configured-empty buckets, skip the still-referenced bucket, report one exact zero-versus-30 drift for the newly empty bucket, complete, and retain no cursor
      And the 8 pages cumulatively scan exactly 10 durable capacity-ledger entries, report exactly 4 drift findings, match 5 configured-empty observations, skip 1 referenced observation, and perform 10 constant-time reference membership checks
      And no page reads or retains more than 3 canonical capacity entries including its one-record continuation lookahead or more than one reference entry per scanned bucket
      And task status exposes only provider availability, cursor presence, aggregate counters, and sanitized outcomes without bucket, object-key, quota, reference, manifest, credential, or filesystem identity
      And explicit foreground fixture mutations are the only capacity or reference changes while the provider owns no timer, scheduler, thread, queue, subscription, listener, retry, bucket creation, quota mutation, reservation, commit, release, correction, request callback, or readiness transition

  Rule: One admitted cycle shares numeric quotas across ordered task providers
    The coordinator offers each task only the records, inspected bytes, repairs, and physical
    deletions left by earlier task results in that same cycle. A task-local page may stop below the
    offered quota without donating invented work or blocking later providers. Once any shared quota
    reaches zero, the coordinator records every exhausted dimension, ends the cycle successfully as
    incomplete, and reports later registered providers as deferred without invoking them. The local
    physical-deletion unit and restart-safe retry authority remain independently specified by
    REQ-HEALTH-011; task result accounting cannot redefine one deletion or replace provider fencing.

    @REQ-HEALTH-004 @functional-requirement @non-functional-requirement @performance @backpressure @resource-bounds @component-spec-required @implemented-and-validated
    Scenario: Two ordered providers exhaust one shared cycle budget before a third provider can run
      Given validation mode "real coordinator lifecycle with ordered timer-free providers and atomic cycle-budget status" is selected for requirement "REQ-HEALTH-004"
      And one due cycle has these shared limits:
        | records | inspected bytes | repairs | physical deletions | duration |
        |       8 |             100 |       3 |                  5 | PT5S     |
      And the ordered timer-free providers would report:
        | order | provider        | outcome    | incomplete | provider exhausted budget | scanned | inspected bytes | repaired | deleted |
        |    10 | inventory-proof | INCOMPLETE | true       | PROVIDER_PAGE_LIMIT        |       3 |              40 |        1 |       2 |
        |    20 | scrub-proof     | COMPLETED  | false      | NONE                       |       5 |              60 |        2 |       3 |
        |    30 | deferred-proof  | COMPLETED  | false      | NONE                       |       1 |               1 |        1 |       1 |
      When the lifecycle owner admits exactly one due cycle and is stopped after its first terminal outcome
      Then provider "inventory-proof" was offered 8 records, 100 inspected bytes, 3 repairs, and 5 physical deletions
      And provider "inventory-proof" retains incomplete task outcome "INCOMPLETE" and provider exhausted budget "PROVIDER_PAGE_LIMIT" without ending the cycle
      And provider "scrub-proof" was offered the exact remainder of 5 records, 60 inspected bytes, 2 repairs, and 3 physical deletions
      And both providers ran serially on the one dedicated system-health worker
      And provider "deferred-proof" was never invoked or offered a task budget and reports execution state "deferred-cycle-budget"
      And atomic cycle-budget status reports:
        | budget             | maximum | consumed | remaining |
        | records            |       8 |        8 |         0 |
        | inspected bytes    |     100 |      100 |         0 |
        | repairs            |       3 |        3 |         0 |
        | physical deletions |       5 |        5 |         0 |
      And the successful cycle is incomplete with exhausted budgets "RECORD_LIMIT,BYTE_LIMIT,REPAIR_LIMIT,DELETION_LIMIT"
      And each provider status retains only its own reported counters while their sums equal the atomic cycle-budget totals
      And repeated status inspection neither invokes a provider nor changes any consumed or remaining budget

  Rule: Maintenance yields to foreground traffic and has a finite blast radius
    Numeric record, inspected-byte, repair, and physical-deletion sharing is specified by the
    preceding scenario. This process-local contention scenario adds signed request admission,
    shared filesystem-AIO pressure, a hard wall-clock timeout, and local immutable-generation
    read/publication fences. Consensus topology/policy epoch changes and destructive cluster tokens
    remain separately governed by REQ-HEALTH-005 and are not inferred from local pressure evidence.

    @REQ-HEALTH-004 @functional-requirement @non-functional-requirement @performance @backpressure @resource-bounds @signed-contention @real-listener-required @component-spec-required @implemented-and-validated
    Scenario: Signed foreground work and local generation fences make bounded maintenance yield without blocking requests
      Given validation mode "secured real S3 listener, production pressure gauge and coordinator, shared filesystem AIO inspection, repository fence inspection, and filesystem outcomes" is selected for the signed-contention slice of requirement "REQ-HEALTH-004"
      And one UTC cycle has these finite bounds and pressure thresholds:
        | records | inspected bytes | repairs | physical deletions | duration | active S3 requests | active filesystem AIO tasks | queued filesystem AIO tasks |
        |      64 |       268435456 |      16 |                 64 | PT2S     |                   1 |                           1 |                           1 |
      And secured bucket "health-under-load" contains current non-transformed PLAIN object "fences/current.bin" with exactly 1048576 fixture bytes
      When 16 signed one-MiB PutObject clients under "uploads/held/" are admitted and each is held after its first 65536 request-body bytes
      Then the next independently scheduled due instant reports pressure reason "ACTIVE_S3_REQUEST_LIMIT" with exactly 16 active S3 requests
      And it increments the foreground-pressure skip count without starting a cycle, invoking a task, creating a worker thread, advancing a cursor, or mutating the current object
      When all held request bodies are released without an S3 or Admin maintenance signal
      Then all 16 PutObject requests return HTTP 200 with the exact body MD5 ETag before the 30-second request deadline
      And release-to-terminal p99 is recorded separately from throughput with zero rejected, timed-out, or integrity-failed requests
      When one test-owned blocker occupies the shared filesystem AIO provider with no active S3 request until another due instant
      Then that due instant reports pressure reason "FILESYSTEM_AIO_ACTIVE_LIMIT" and again skips before task invocation
      When the test-owned filesystem blocker is released
      And one later signed PutObject publication is held after its first 65536 bytes while a provider page polls only atomic publication state
      Then the provider page returns incomplete with exhausted budget "FOREGROUND_PRESSURE", scans and deletes nothing, and does not wait for publication
      When that publication completes and a prepared read retains the first generation of "fences/current.bin" while a signed overwrite commits a second exact generation
      Then one provider page rechecks durable liveness, defers the reader-held obsolete generation, deletes nothing, and returns without making the prepared read wait
      And the prepared read terminates with the exact first-generation fixture while a signed GetObject returns only the exact second-generation fixture
      When a timer-free proof task exceeds the two-second cycle deadline after all foreground and filesystem pressure has cleared
      Then the lifecycle owner cancels it, records one timed-out failed cycle, leaves provider progress repeatable, and owns no additional timer, worker, or pending cycle
      When a later independently scheduled cycle runs after that proof task is disarmed and the prepared read is closed
      Then the obsolete PLAIN payload, checksum, and manifest are reclaimed within the declared record and physical-deletion limits
      And the current second generation remains byte-exact and no request waited for a namespace-wide, process-wide, or maintenance-held lock
      And the local manifest fence uses finite atomic try-acquisition without a lock, wait, park, sleep, timer, or detached subscription

  Rule: Cluster scheduling preserves consensus and target-local ownership

    @REQ-HEALTH-005 @functional-requirement @non-functional-requirement @cluster @consensus @fencing @restart-safety @not-implemented
    Scenario: One calendar coordinates cluster-wide discovery and target-local execution without a thundering herd
      Given fixed nodes A, B, and C reach the same due UTC calendar window
      And consensus contains current whole-object, EC shard, repair, retirement, and cleanup authority
      When their system-health cycles evaluate due cluster tasks
      Then leader-scoped discovery has at most one valid cluster lease for that cycle identity
      And target-local probes, repairs, and cleanup execute only on the node named by committed authority
      And deterministic per-node jitter prevents simultaneous root scans
      And leader change, node restart, or lease expiry leaves authoritative jobs retryable without relying on an S3 request
      And no S3 GET or PUT signals the repair dispatcher before the next admitted calendar cycle

  Rule: Operators can distinguish healthy idle overdue blocked and unavailable maintenance

    @REQ-HEALTH-006 @functional-requirement @non-functional-requirement @admin-api @observability @redaction @not-implemented
    Scenario: Backend status exposes bounded maintenance evidence without client or secret data
      Given the Admin backend-status provider is authorized for a read-scoped operator
      When it reports the system-health calendar
      Then the response includes configured calendar, time zone, next due instant, last start, last completion, last successful completion, active state, skipped-overlap count, and overdue state
      And each registered task reports provider availability, cursor presence, backlog estimate, scanned, repaired, deleted, skipped, blocked, failed, last failure category, and exhausted budget
      And readiness becomes degraded only through an explicit overdue, backlog, integrity, capacity, or unavailable-provider policy
      And bucket names, object keys, payloads, credentials, key material, signatures, and filesystem roots are absent from status, metrics, and logs

  Rule: Readiness degradation follows an explicit calendar-freshness policy

    @REQ-HEALTH-008 @functional-requirement @non-functional-requirement @readiness @observability @request-isolation @implemented-and-validated
    Scenario: Required calendar freshness becomes overdue only after a due cycle misses its success tolerance
      Given validation mode "deterministic UTC policy clock plus real coordinator lifecycle and atomic status inspection" is selected for requirement "REQ-HEALTH-008"
      And system-health readiness is required with overdue tolerance "PT30S"
      And no system-health due instant has occurred since process start
      When the first due instant is admitted and its bounded task cycle succeeds
      Then calendar readiness remains ready and records that due instant as successfully completed
      When a later due instant is skipped for foreground pressure or completes with a task failure
      Then calendar readiness remains ready through that due instant plus 30 seconds
      But the first later clock observation makes readiness not-ready with a stable overdue reason and overdue-since instant
      When a subsequent independently scheduled bounded cycle succeeds
      Then the overdue condition clears without any S3 or Admin request activating maintenance
      And disabling or stopping a required calendar reports not-ready through a distinct availability reason
      And status contains no bucket, object, credential, signature, key-material, or filesystem-root identity

  Rule: Registered task status is complete before and after its first bounded page

    @REQ-HEALTH-009 @functional-requirement @non-functional-requirement @observability @resource-bounds @request-isolation @implemented-and-validated
    Scenario: Atomic task catalog status begins pending and publishes exact bounded-page evidence
      Given validation mode "real coordinator lifecycle with controlled timer-free task and atomic status inspection" is selected for requirement "REQ-HEALTH-009"
      And the registered task "catalog-proof-task" reports provider availability "available", cursor support true, cursor presence true, and backlog estimate "not-estimated"
      When task status is inspected twice before the coordinator starts or any due instant occurs
      Then that task reports execution state "pending-first-run", zero scanned, repaired, deleted, skipped, blocked, and failed counts, failure category "NONE", and exhausted budget "NONE"
      And neither status inspection invokes the task or changes calendar counters
      When the real coordinator starts and its next calendar instant admits one incomplete bounded page
      Then that task reports execution state "observed", outcome "INCOMPLETE", 64 scanned, 2 repaired, 3 deleted, 4 skipped, 5 blocked, 0 failed, failure category "NONE", and exhausted budget "RECORD_LIMIT"
      And repeated status inspection still cannot invoke the task, mutate its provider snapshot, or schedule another cycle
      And provider status contains no bucket, object, credential, signature, key-material, or filesystem-root identity

  Rule: Sustained foreground traffic stays isolated and converges only after calendar admission

    @REQ-HEALTH-010 @functional-requirement @non-functional-requirement @request-isolation @resource-bounds @durability @real-listener-required @implemented-and-validated
    Scenario: Ten thousand signed foreground operations activate no maintenance before bounded post-phase calendar convergence
      Given validation mode "secured real S3 listener, atomic coordinator inspection, thread inspection, and filesystem convergence" is selected for requirement "REQ-HEALTH-010"
      And the single-node storage-engine root is fresh, system-health scheduling is disabled with readiness enforcement explicitly disabled, and no maintenance timer or worker exists
      And bucket "health-isolation-10000" is prepared outside the counted phase for 64 current keys under "datasets/current/"
      When the signed real-listener phase completes exactly 10000 successful foreground operations:
        | operation           | count | semantic outcome                                      |
        | PutObject initial   |    64 | initial bytes are durably acknowledged                |
        | PutObject overwrite |    64 | replacement bytes become authoritative               |
        | GetObject           |  9808 | exact replacement bytes are returned                  |
        | DeleteObject        |    64 | every current reference is removed                    |
      Then the coordinator still reports 0 started, completed, and failed cycles and the local garbage-collection task remains "pending-first-run"
      And no system-health calendar or worker thread, maintenance marker, scrub cursor, task invocation, or request-fed repair, healing, cleanup, or retirement record was created
      And all 128 committed manifests and their persisted representations remain physically present while 0 current references remain
      When foreground execution has stopped and the exact production coordinator is explicitly enabled with a one-second UTC calendar and 64-record and 64-charged-deletion page bounds
      Then independently scheduled bounded pages reach 0 references, manifests, payloads, pending markers, temporary files, and task failures within 120 seconds
      And at least 7 admitted cycles prove six 64-deletion reclamation pages plus one independently discovered empty convergence page
      And every non-empty reclamation page reports exactly 64 charged deletions and exhausted budget "DELETION_LIMIT"
      And no S3 or Admin request is issued to start, wake, advance, or complete that maintenance

  Rule: Local obsolete-generation collection charges every physical deletion
    One charged deletion is one successful removal of a retirement-owned regular file: payload,
    chunk, shard, checksum sidecar, content-address index entry, committed manifest, or legacy
    pending marker. Missing-path probes and directory-force operations are not deletions. The
    obsolete manifest remains the durable retry record until every owned persisted representation
    has been removed and forced; reaching the deletion limit before that point leaves the page
    incomplete and restart-safe.

    @REQ-HEALTH-011 @functional-requirement @non-functional-requirement @resource-bounds @restart-safety @durability @component-spec-required @filesystem-inspection-required @implemented-and-validated
    Scenario: A partial obsolete-generation retirement resumes after reconstruction without exceeding its physical deletion limit
      Given validation mode "timer-free production local-GC entry point, filesystem inspection, and repository reconstruction" is selected for requirement "REQ-HEALTH-011"
      And one unreachable PLAIN generation consists of one payload, one checksum sidecar, and one committed manifest with no current reference or pending marker
      When one local garbage-collection page runs with limits of 64 records and 1 charged deletion
      Then the page reports 1 scanned record, 1 charged deletion, 0 reclaimed manifests, outcome incomplete, and exhausted budget "DELETION_LIMIT"
      And only the payload is absent while its checksum sidecar and durable obsolete manifest remain
      When the repository is reconstructed over the same root without an S3 or Admin request
      Then a second page with the same limits removes only the checksum sidecar and retains the obsolete manifest with exhausted budget "DELETION_LIMIT"
      And a third page with the same limits removes only the manifest, reports 1 reclaimed manifest, and still checkpoints exhausted budget "DELETION_LIMIT"
      And a fourth independently discovered page reports 0 scanned records, 0 charged deletions, 0 failures, complete outcome, and exhausted budget "NONE"
      And every page reports at most 1 charged deletion and no request, timer, detached subscription, or foreground filesystem worker activates collection

  Rule: Fast-path performance remains a release gate

    @REQ-HEALTH-007 @non-functional-requirement @performance @regression @minio @real-process-required @not-implemented
    Scenario: Removing request-triggered maintenance preserves the accepted signed PUT topology and throughput
      Given the accepted unrestricted same-host directional packet at production source revision "51a5560c2e64a92e30c1e916bb0938cf85415ce4" recorded 111040 Magrathea and 39118 pinned-MinIO measured one-MiB PUTs
      And Magrathea led all 12 phases by 1.360 to 5.480 times while using materially different CPU, RSS, and process counts
      And a fresh current-HEAD baseline and the candidate use the same authorized host, pinned MinIO digest, signed client, unique keys, warm-up, phase order, filesystem, and interference checks
      And both products retain the accepted host-unrestricted absence of CPU, memory, swap, PID, heap, garbage-collector, and JVM active-processor limits while resource use is observed
      When an ABBA candidate-versus-baseline run executes the same signed PUT-only curve with the maintenance calendar outside every measured phase
      Then measured requests create zero maintenance tasks, worker wakeups, retirement submissions, repair signals, default Reactor parallel workers, or post-warm-up executor growth
      And an equal-resource or mixed PUT/GET curve remains separate capacity characterization and cannot substitute for this fast-path gate
      And promotion requires a predeclared non-inferiority result for Magrathea throughput and p99 at concurrency 1, 4, 8, and 16
      And the pinned-MinIO phase direction, CPU, RSS, tasks, block I/O, retries, integrity, and cleanup are reported without converting one unrestricted observation into resource-efficiency, statistical-superiority, saturation, or production-sizing claims
