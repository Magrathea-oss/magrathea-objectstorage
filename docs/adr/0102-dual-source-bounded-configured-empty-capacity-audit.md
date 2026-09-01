# ADR 0102: Dual-source bounded configured-empty capacity audit

- Status: Accepted
- Date: 2026-09-01
- Requirements: focused `REQ-HEALTH-003`
- Refines: ADR 0098's referenced-bucket capacity-audit boundary

## Context

The accepted referenced-bucket audit at exact `bf55bd05` can discover only buckets present in
committed latest-object references. A bucket can nevertheless have a durable filesystem capacity-ledger
entry after its last reference is removed, or before its first object is committed. Treating the
reference catalog as the only inventory therefore leaves configured empty buckets unobserved.

Scanning configured capacity must not create accounting authority. It also must not collect or seek an
ordered reference map once per bucket and call that constant-time. Findings assembled from two
process-local sources are safe to publish only while both exact source identities remain stable.

## Decision

1. `ConfiguredBucketCapacityAuditSource` is the read-only inventory boundary. It emits only entries
   already committed to the durable filesystem capacity ledger, in canonical bucket order, up to the
   caller's maximum plus one continuation. Its immutable observation includes used, reserved, quota,
   rejection, process-epoch, and configured-generation evidence, but no create/configure/reserve/
   commit/release/correct/delete operation.
2. `FileSystemBucketCapacityStore` publishes that projection from its immutable lock-free capacity
   snapshot. Startup receives a new process epoch. Every completed durable configured-capacity
   mutation attempt advances the configured generation; an active such mutation makes the identity
   unstable. Ordinary reservation/usage observations remain lock-free and are fenced separately by
   foreground-pressure and latest-reference evidence.
3. `BucketCapacityAuditRepository.capacityAuditBucketPresence(bucket)` returns one reference
   membership result plus the exact reference epoch/generation and stability bit. The backing
   `S3ObjectManifestReferenceStore` maintains a `ConcurrentHashMap<String,Integer>` count index,
   rebuilds it from durable current references on startup, and updates it across reference publication
   and deletion. Membership is one `containsKey` lookup; removing one sibling object preserves bucket
   presence while another committed sibling remains.
4. `LocalConfiguredEmptyBucketCapacityAuditTask` retains only the caller-offered configured records
   plus one lookahead, one active candidate, and one membership result while inspecting that candidate. It treats
   an unreferenced configured entry as authoritative logical usage zero. A referenced entry is skipped
   because ADR 0098's referenced-bucket provider owns its logical-length comparison.
5. The opaque durable cursor stores only the exclusive bucket coordinate and both process-epoch/
   generation identities. Restart, either source mutation, an unstable per-bucket lookup, or failed
   terminal revalidation deletes progress, reports `SOURCE_CHANGED`, and suppresses all stale findings.
   Both identities are checked at page start; reference identity is checked with each membership
   lookup; both identities are revalidated after observation before any finding is published.
6. Drift is a sanitized blocked finding comparing authoritative zero with observed used bytes. The
   provider cannot create buckets or ledger entries, configure quotas, reserve, commit, release,
   correct, or delete accounting state. Explicit foreground fixture actions remain the only mutations.
7. `local-configured-empty-capacity-audit` is a timer-free `SystemHealthTask` at order 61. One
   lifecycle-calendar due invokes one bounded page with remaining cycle records and deadline/pressure
   admission. Task status exposes availability, cursor presence, aggregate counters, and sanitized
   outcome only. The provider owns no timer, scheduler, executor, thread, queue, subscription,
   listener, retry, request callback, or readiness transition.
8. Namespace-only buckets without a durable capacity-ledger entry remain outside this decision, as do
   automatic correction, cluster accounting, distributed quota/budget authority, signed/distributed
   time, Admin end-to-end findings, and broad `REQ-HEALTH-003` completion.

## Validation

Requirement revision `822fcfc8` and missing-production RED revision `c1ea0f7c` precede implementation
revision `a48b0ac0`. Terminal dual-identity publication fencing was added at `5cd09e99`. Corrective RED
revision `7507218f` rejected the initial ordered-map seek as non-constant-time; exact accepted revision
`33304b11c7154320b51eac93a69d05512ea4b8fb` replaces it with the restart-rebuilt hash index (tree
`237b3311bc6ba00835cfdf597eb0ee3dfdedbc01`). Follow-up commit `67456829` promotes the
scenario tag only after that evidence and introduces no production-source change relative to the
accepted revision. On authorized host `.157`, exact `33304b11` passes:

- one focused `REQ-HEALTH-003` Ability / 20 steps in three real-calendar repetitions;
- eight calendar pages that scan 10 durable ledger entries, perform 10 constant-time membership
  lookups, match five configured-empty observations, skip one referenced observation, and publish four
  exact non-mutating drift findings, including authoritative zero versus observed 25 and 30 bytes;
- reconstruction plus configured-capacity and latest-reference mutations invalidating stale cursors
  before comparison, followed by safe bounded rediscovery without a request signal;
- a terminal-race mechanism that changes both identities after one observation and reports
  `SOURCE_CHANGED` with `scanned=1`, `referenceEntriesRead=1`, no finding, and no cursor;
- capacity-store paging/restart tests and reference-index sibling-deletion/rebuild tests;
- all 26 sequential accepted gates: full 19-project Java test compilation, focused and referenced
  capacity tests, complete affected application/infrastructure/repository suites, default context,
  current Phase-4 selection, Phase-3 static architecture, health/Admin/context, Admin, EP-6, EP-4,
  secured WebTestClient/AWS CLI, multipart Web/restart/AWS CLI, physical deletion, focused real-process
  cluster health, Ratis control/lease, gRPC data plane, and runtime dependency audit;
- static and RefactorKit inspection showing no provider mutation authority or owned execution resource.
  RefactorKit retains unrelated baseline JDT diagnostics; exact Maven compilation is authoritative.

The exact source archive SHA-256 is
`ae738565a20e3bf9532083f5fc3fd42dcf1d09231a0fc58f835d70d6565a4db8`.
Checksummed evidence is
`/home/paperboy/workspace/.tmp/objectstorage-33304b11-health-configured-empty-capacity-evidence`;
evidence-manifest and deterministic packet SHA-256 are
`8f5a02776134729a6349afbad988feeab3c1c46efbb93d03e6ebf4258649eca1` and
`2c9a57eec1e439d51340ccd7ad0e9b5065349ec971ffee3695d47c591d800a95`.

The excluded stale Phase-4 corrupted-artifact status test fails identically at exact pre-slice
`09277421` and candidate `33304b11`: expected HTTP 200, actual HTTP 500. One focused real-process
cluster gate also had an unrelated timing failure; its immediate exact-revision retry passed and only
the retry is accepted. Both controls remain in `nonaccepted/` and do not establish a capacity-audit
regression.

A runtime dependency audit finds OpenTelemetry API/context/common only. Production has no SDK,
processor, exporter, batch queue, retry, or flush mechanism; this work therefore does not fabricate an
exporter-health provider or a zero-valued backlog.

## Consequences

- Durable configured capacity entries remain observable after their final current reference disappears.
- Each scanned bucket uses bounded page state and one constant-time hash-index membership lookup.
- Two independent source identities prevent stale zero-usage findings from crossing restart or mutation.
- Findings remain reports, never correction authority or an alternate bucket/quota API.
- Namespace-only buckets, correction, cluster accounting, signed time, Admin e2e presentation,
  readiness policy, performance, packaging, sizing, and production readiness remain open.
