# C4 model workflow

The canonical C4 workspace for this project is:

```text
docs/c4/workspace.dsl
```

## Current frontend modeling boundary

The C2 model includes the independently built **Object Storage Admin Browser Application** as a browser-runtime container. Its C3 view models the deployable product application, product-neutral Product Shell library, Object Storage Product Extension library, application-owned browser adapters, separate typed Admin API and optional S3 HeadObject clients, and application-owned documentation viewer.

The model does not represent Product Shell or a product extension as separately running C4 containers: they are build-time package boundaries that execute as components in the browser application. It also does not invent operational report providers. The single-node storage-engine profile has one real read-only bounded scrub provider; it also exposes atomic system-health calendar-freshness readiness and registered-task backend status. None of those Admin reads can activate work or open the durable scrub cursor. Recovery, garbage-collection reporting, Admin audit reports, metrics operational reports, and traces remain provider-not-configured. Exact `33304b11` adds an actually registered read-only configured-empty capacity-audit task to backend task status, exact `220346c9` adds a count-only storage-metrics registry health task, exact `536105e2` adds a count-only OpenTelemetry request-parent retention task, and exact `c3bf9a22` adds a count-only task only when the disabled-by-default in-memory diagnostic recorder is explicitly enabled; none is an Admin operational report, metrics/traces report, or exporter. Any absent operational-report provider still returns that explicit state.

## Lifecycle-owned non-overlapping health calendar

Exact `95875074` changes no C2 boundary. `SystemHealthMaintenanceCoordinator` owns one real UTC cron executor, one maintenance worker, one pending slot, and the hard cycle deadline on that same timer. `LifecycleOwnedCalendarRuntime` shows no startup activation, one held first invocation, one skipped overlap without catch-up, one independent later invocation, and one CAS-protected `ShutdownCancellation` that clears `nextDue` and finite resources. The one-second acceptance cadence is compressed real time, not a manual product tick. ADR 0103 separately models fixed-voter signed time for whole-replica Acquire/RecoverExpired; wider providers, other distributed-time consumers, distributed budgets, performance, and production readiness remain outside the calendar diagram.

## Restart-safe bounded storage-device observation

Exact `0090b2b4` changes no C2 or external API boundary. `DeviceHealthDiscoveryRuntime` shows the calendar invoking one timer-free provider, `StorageDeviceCatalog.findPageAfter` retaining only two offered records plus one continuation, an opaque cursor surviving component reconstruction, deliberate cursor loss causing only a finite read-only page repetition, and a later cursor-preserving reconstruction inspecting only the final device. Configured YAML health/eligibility and readable/absent paths remain unchanged; task status maps no device identity or filesystem path. Broad `REQ-HEALTH-003`, Admin e2e device-findings presentation, and the remaining providers are outside the diagram.

## Configuration-bound bounded mounted-certificate observation

Exact `9a31b632` changes no C2 or public API boundary. `CertificateHealthRuntime` shows the cluster-only calendar provider mapping the four existing public control/data leaf/trust roles without receiving key paths, reading one file at a time under record/byte/one-mebibyte bounds, binding its cursor to the role/path fingerprint, and applying half-open expiry plus inclusive warning. Seven validity/rotation pages and three failure-bound pages prove restart, configuration change, malformed/missing/non-regular/oversized and one-byte-budget handling, operator remediation, aggregate redaction, and unchanged certificate/trust/listener/identity authority. Chain/path, hostname/SAN, revocation, key matching, reload/rotation, signed/distributed time, aggregate multi-node health, and production readiness remain outside the diagram.

## Pinned bounded local file-audit integrity

Exact `485c550d` changes no C2 or public API boundary. `AuditIntegrityRuntime` separates the existing foreground-owned `FileS3SecurityAuditSink` from the timer-free order-67 verifier. The sink publishes a lock-free committed byte/tail snapshot only after exact append completion and never signals health. Four pages pin and verify three records around an independent fourth append, then verify all four in a fresh pass. Six fault pages prove missing, directory, same-length tamper, 65,537-byte oversize, 317-byte incomplete, and one-byte-budget behavior; six remediations and one source-session restart recover safely. The verifier retains one 65,536-byte record plus a 256-byte window, persists only source/offset/hash evidence, emits aggregate status, and owns no append, rotation, retention, truncation, audit deletion, upload, repair, or readiness authority. Stable-media RPO, external anchoring, cross-node aggregation, immediate behind-cursor detection, Admin e2e presentation, and production readiness remain outside the diagram.

## Finite storage-metric identity admission and read-only health

Exact `220346c9` changes no C2 or public API boundary. `MetricsRegistryHealthRuntime` shows the storage pipeline listener hard-admitting 256 original timer and 256 original counter identities, reusing two fixed overflow instruments afterward, and publishing only immutable counts. Sequential pages retain exactly 514 managed meters and expose blocked-offer totals 2 then 516; a separate 16-caller fixture records 512 distinct events with exactly 512 blocked offers and no overshoot. The order-68 task reads one atomic source only on a calendar due, consumes zero bytes, owns no cursor, and cannot enumerate, evict, clear, close, export, or delete metric state. A new process-local registry truthfully starts at zero. ADR 0100 separately bounds listener-retained OpenTelemetry request parents, and ADR 0101 separately bounds the optional in-memory completed-span recorder; external exporter queues/backends, batch processors, other recorders, durable or cross-node telemetry, automated age expiry/deletion, Admin e2e findings, performance, packaging, sizing, and production readiness remain outside the diagram.

## Finite OpenTelemetry request-parent retention and read-only health

Exact `536105e2` changes no C2 or public API boundary. `TraceRetentionHealthRuntime` shows the storage listener hard-admitting 256 request parents retained between stage start and terminal delivery. A later start retains no correlation/parent and its terminal stage finishes standalone; one admitted terminal ends exactly once and frees its slot. Sequential evidence admits 256 of 257 and reuses one released slot. A separate 16-caller fixture completes 512 starts/terminals with exact 256 admitted, blocked, and completed parents, reaches zero active, then admits 256 later starts. The order-69 task reads one immutable count-only source only on a calendar due, consumes zero bytes, owns no cursor, and receives no tracer, span, SDK provider/processor/sampler, or exporter authority. A new process truthfully starts at zero. ADR 0101 separately bounds the optional in-memory completed-span recorder. Finished-span exporter queues/backends, batch processors, other recorders, automatic abandoned-parent age expiry, durable/cross-node telemetry, Admin e2e findings, performance, packaging, sizing, and production readiness remain outside the diagram.

Exact `c3bf9a22` changes no C2 or public API boundary. `SpanRecorderHealthRuntime` shows disabled-by-default property `storage.observability.in-memory-span-recorder.enabled=true` explicitly creating the optional recorder and order-66 task. Sequential evidence offers 514 records, retains an unchanged 256-record prefix, and blocks 258; a 16-caller fixture offers 512, retains at most 256, and blocks exactly 256. The task receives a separate payload-blind retained/maximum/blocked/generation source only on a calendar due, consumes zero bytes, owns no cursor, and cannot enumerate, evict, overwrite, clear, export, or delete records. A fresh process truthfully starts at zero; missing/false creates neither recorder nor task. Production-default diagnostic recording, automatic expiry/deletion/rotation/persistence, OpenTelemetry exporter queues/batch processors/backends, other recorders, durable/cross-node telemetry, Admin e2e findings, performance, packaging, sizing, and production readiness remain outside the diagram.

## Foreground-first bounded local multipart expiry

Exact `05af4d9f` changes no C2 or public endpoint boundary. `MultipartExpiryRuntime` shows UploadPart holding a shared CAS try-lease, the independent calendar deferring without waiting or mutating state/files, and a foreground activity refresh that remains current at the next due. After controlled local-clock advancement, cleanup acquires exclusivity, forces aborted authority before deletion, charges files in `2/2/1` pages across reconstruction, advances/removes an opaque cursor, and retains terminal state. All five mutating multipart routes share the foreground fence; status maps no workload/path identity. Provenance-safe state-free cleanup is shown separately below; cluster expiry, signed/distributed time, Admin e2e findings, and broad `REQ-HEALTH-003` remain outside the diagram.

## Provenance-safe state-free multipart cleanup

Exact `cbdac0a2` changes no C2 or public API boundary. `MultipartOrphanCleanupRuntime` shows ordinary schema-1 provenance committed before local part bytes without creating a health record/signal, six calendar-owned pages requiring stopped-process activity, unchanged token, strict cutoff, shared non-waiting fence, and exact state absence, and eight charged artifact/provenance deletions. Readable/unreadable state, current-process work, cutoff equality, and unmarked legacy bytes remain protected; cursor loss repeats one finite page. Cluster authority, signed/distributed time, generalized orphan classes, and production readiness remain outside the diagram.

## Stable-generation referenced-bucket capacity audit

Exact `bf55bd05` changes no C2 or public endpoint boundary. `CapacityAuditRuntime` shows two-record current-reference pages with one continuation, one-bucket accumulation, process reconstruction and logical-length mutation invalidating stale cursors before comparison, and a post-observation identity recheck. Stable pages compare immutable capacity snapshots, report aggregate `190 != 170` drift plus an exact 150 match, and mutate no used/reserved/quota/rejection authority. Durable configured-empty entries are modeled separately below; automatic correction, cluster accounting, signed/distributed time, and Admin e2e findings remain outside the diagram.

## Dual-source bounded configured-empty capacity audit

Exact `33304b11` changes no C2 or public endpoint boundary. `ConfiguredEmptyCapacityAuditRuntime` shows canonical two-record durable capacity-ledger pages plus one continuation and one O(1) hash-index reference-membership lookup per scanned bucket. The restart-rebuilt bucket-count index preserves membership while a sibling reference remains. The opaque cursor binds both configured-capacity and latest-reference process epoch/generation identities; reconstruction, either mutation, per-lookup instability, or terminal identity change suppresses stale findings as `SOURCE_CHANGED`. Eight independent pages scan 10 entries, perform 10 membership checks, match five configured-empty observations, skip one referenced observation, and publish four exact zero-versus-25/30 drift findings without changing bucket, quota, reservation, usage, rejection, or correction authority. Namespace-only buckets without durable ledger entries, automatic correction, cluster accounting, signed/distributed time, Admin e2e findings, and production readiness remain outside the diagram.

## Process-local signed maintenance contention

Exact `12f84c03` adds `SystemHealthPressure`, `S3CapacityWebFilter and S3CapacityMetrics`, atomic shared-filesystem-AIO pressure, and the CAS `ManifestAccessFence` responsibilities to the existing containers; it creates no new C2 container or API. `SignedMaintenanceContentionRuntime` shows sixteen held signed PUTs deferring before task activation, independent shared-AIO deferral, held publication and prepared-reader retirement returning without waiting, one hard lifecycle timeout, and later bounded PLAIN reclamation. Requests update only ordinary atomic capacity/AIO evidence and never signal the calendar. Cluster-wide budgets/epochs/tokens beyond ADR 0103's focused whole-replica signed-time authority, throughput, and production readiness remain outside this diagram.

## Signed fixed-voter maintenance-time authority

Exact `0e24a4ec` changes no C2 or public API boundary. `SignedMaintenanceTimeAuthorityRuntime` shows the calendar-owned coordinator building canonical Acquire/RecoverExpired challenges bound to task, due, owner UUID/process session, actual committed Ratis term, exact recovery token, and hard deadline. Mounted fixed-A/B/C control identities sign local observations or answer only bounded UUID-bound-mTLS `AttestTime`; that RPC neither executes maintenance nor exposes object semantics. Deterministic Ratis apply validates common trust, certificate validity at the signed instant, URI UUID, fixed membership, unique challenge/signature evidence, coherent two-of-three majority, and at-most-one-second skew, excludes one voter ten minutes fast, and uses the earliest selected time without consulting a local clock. Invalid proof returns `UNTRUSTED_TIME`; schema 9 restores identical authority/replay facts; Admin receives only source, selected UUIDs, authoritative/earliest/latest instants, skew, and challenge hash. Renewal, cross-owner same-term takeover, other lease families, dynamic trust, broad Byzantine-clock tolerance, distributed budgets, performance, packaging, and production readiness remain outside the diagram.

## EP-10 bounded first-cluster implementation baseline

ADRs 0027 and 0028 define the original **implemented-and-validated bounded first slice**. Accepted ADR 0029 records the current **implementation-informed bounded repair** of current-generation replicas, with the conservative requirement statuses below. This remains fixed-A/B/C evidence, not EP-10 completion or a distributed production-readiness claim.

C2 models one Cluster Node Runtime instantiated as fixed co-located voter/storage nodes A, B, and C. Each node JVM owns one Ratis voter, one independent replica data server, one request-facing repair coordinator, one process-local bounded scheduler, and one fenced worker. `ClusterNodeRuntime` in `bootstrap-application` is the SmartLifecycle composition authority for those process-local parts; Ratis, not the lifecycle or wake signal, is the durable repair authority. The model preserves these implementation-informed constraints:

- The existing object-store-to-storage-engine adapter remains the only S3 integration boundary; no cluster module exposes a second object API.
- The cluster slice is limited to unconditional `CreateBucket`, single-part whole-object `PUT`, and whole-object `GET`.
- Consensus orders bucket and object-reference generations; object bytes stay out of the Ratis log.
- Direct whole-object replication uses fixed `N=3, W=2`; insufficient data acknowledgements or control quorum fails the write, with no degraded mode.
- Stable node UUIDs are recovered from per-node identity roots. Identity, Ratis, object, temporary, and runtime roots remain independent and survive complete process restart.
- PA-6 placement remains pure inside `storage-engine-domain`, without Ratis, gRPC, protobuf, Spring, filesystem, certificate, or lifecycle types.
- Fixed A/B/C bootstrap is a first-slice constraint, not dynamic membership.
- Internal Ratis control and replica-data connections use mutual TLS bound to stable node identities. Ephemeral test-local CA/certificate/trust fixtures exercise that path only and are not production PKI evidence.
- The failover runtime stops coordinator A after a successful write, then requires exact-byte `GET` through B while B and C retain quorum.
- The restart runtime stops all A/B/C JVMs, restarts them from non-empty roots, recovers identities and committed generations, and verifies the exact object through B.

The implemented baseline diagrams are:

- `ClusterNodeComponents` — complete bounded runtime decomposition, including lifecycle composition, signed fixed-voter maintenance-time authority, and repair components;
- `ClusterCreateBucketRuntime` — consensus bucket-generation publication;
- `ClusterWriteRuntime` — direct whole-object replication followed by consensus reference publication;
- `ClusterFailoverReadRuntime` — exact-byte read after coordinator A stops;
- `ClusterCompleteRestartRuntime` — stable-identity and persisted-state recovery;
- `FixedThreeNodeRuntimeDeployment` — co-located voter, data server, repair coordinator, scheduler, and worker in each JVM with separate roots; and
- `FixedThreeNodeAcceptanceDeployment` — validated real-child-process topology with test-local mTLS fixtures.

## EP-10 bounded current-generation repair slice

The implemented repair slice applies only to a missing or corrupt `WHOLE_OBJECT` replica already named by the current consensus-committed reference on fixed A/B/C. Ratis snapshot version 2 persists canonical repair jobs and migrates version 1 without invented jobs. Schema 9 additionally persists current discovery lease authority and exact command replays. Payload bytes and temporary files remain outside Ratis.

The implementation-informed repair diagrams are:

- `LifecycleOwnedCalendarRuntime` — one real calendar/deadline timer, overlap skip without catch-up, independent later due work, and one finite shutdown terminal outcome;
- `DeviceHealthDiscoveryRuntime` — canonical maximum-plus-one YAML-device pages, opaque cursor loss/reconstruction, unchanged authority, and aggregate redaction;
- `CertificateHealthRuntime` — four configured public control/data leaf/trust roles, record/byte/file bounds, role/path cursor invalidation, temporal validity, fail-closed source faults, and no key or PKI/listener mutation;
- `AuditIntegrityRuntime` — lock-free completed-prefix snapshots, pinned finite hash-chain pages, fixed record/window memory, source-session cursor invalidation, exact fault remediation, and no append/retention authority;
- `MetricsRegistryHealthRuntime` — 256 timer + 256 counter original identities, two fixed overflow instruments, admitted-meter continuity, exact sequential/concurrent blocked offers, process-local reset, and count-only calendar observation without registry authority;
- `TraceRetentionHealthRuntime` — 256 retained OpenTelemetry request parents, parentless overflow stages, exact terminal/failure release, sequential/concurrent saturation, process-local reset, and count-only calendar observation without tracing SDK/exporter authority;
- `SpanRecorderHealthRuntime` — explicit optional recorder activation, stable 256-record prefix, counted/dropped overflow without eviction, sequential/concurrent saturation, truthful process reset/default absence, and payload-blind calendar observation without recorder/span authority;
- `MultipartExpiryRuntime` — strict committed-activity cutoff, bidirectional non-waiting CAS fencing, abort-before-delete authority, exact charged file pages, and opaque restart cursor;
- `MultipartOrphanCleanupRuntime` — pre-artifact provenance, stopped-process/token/state-absence fencing, charged provenance deletion, cursor loss, and protected unmarked/stateful bytes;
- `CapacityAuditRuntime` — canonical reference pages, one-bucket memory, process epoch/generation invalidation, lock-free observation, and non-mutating drift evidence;
- `ConfiguredEmptyCapacityAuditRuntime` — canonical durable capacity-ledger pages, O(1) restart-rebuilt reference membership, dual-source identity invalidation, and non-mutating zero-usage drift evidence;
- `SignedMaintenanceContentionRuntime` — process-local signed request/shared-AIO pressure, publication/reader fences, hard lifecycle timeout, and later bounded PLAIN reclamation without request signaling;
- `RepairComponents` — the Storage Engine ACL, `ClusterDiscoveryLeaseCoordinator`, signed maintenance-time authority, `ClusterAntiEntropyTask`, `ClusterRepairCoordinator`, target dispatcher, worker, Ratis control infrastructure, direct replica infrastructure, and `ClusterNodeRuntime` lifecycle authority;
- `InFlightDiscoveryLeaseFenceRuntime` — the old leader acquires token `f1` under command-bound signed time, a later committed term replaces it with `f2`, the old ensure is rejected, and successor discovery creates one canonical target job;
- `ExpiredDiscoveryLeaseRecoveryRuntime` — a real lifecycle timeout leaves `f1` expired without a job, signed ordinary acquisition is refused, and explicit same-owner/session/exact-token recovery with a new proof mints `f2` before one target job;
- `SignedMaintenanceTimeAuthorityRuntime` — canonical Acquire/RecoverExpired challenges, mounted fixed-voter X.509 attestations over local or bounded UUID-bound-mTLS `AttestTime`, coherent two-of-three/one-second selection, exclusion of one ten-minute-fast signer, earliest-time authority, deterministic replay, and sanitized Admin evidence;
- `MissingReplicaRepairRuntime` — known local absence fails the request without maintenance; a later fenced calendar discovery ensures work and target-local dispatch performs verified transfer/publication before a later GET;
- `CorruptReplicaRepairRuntime` — a present local artifact is opened once and checked incrementally during the response pass. The reader retains only the pending final frame, not a complete preflight copy. Corruption fails that request without a second full read or transparent alternate-replica retry; a committed repair job may make only a later GET succeed;
- `RepairRestartRetryRuntime` — versioned snapshot/log recovery, periodic committed-state rediscovery through leader changes, expired-claim reclaim with a newer generation, already-valid-target idempotence, and stale-token rejection; and
- `FixedThreeNodeRuntimeDeployment` — the process calendar, timer-free tasks, and workers remain co-located in each existing JVM while Ratis carries lease/job metadata and direct mTLS gRPC carries whole-object bytes.

`ClusterNodeRuntime` starts voter and replica services before the bootstrap-owned system-health calendar. Repair tasks own no timer, immediate wake, committed-work listener, or durable queue. Under focused `REQ-HEALTH-005`, only the leader-ready node may acquire a finite consensus page lease, page current whole-object references, and check every named target through local filesystem or a finite status-only UUID-bound-mTLS probe. Due identity, owner/session, actual committed Ratis term, hard non-renewable deadline, monotonic token, and ADR 0103 canonical fixed-voter proof fence ensure/completion. The proof is signed by mounted control identities locally or through bounded UUID-bound-mTLS `AttestTime`; deterministic Ratis apply chooses a coherent two-of-three majority within one second, excludes one ten-minute-fast signer, uses the earliest selected instant, and reads no local clock. After expiry, ordinary acquisition is refused and only explicit recovery of the exact token by the same owner/session for a later due identity and new command-bound proof can continue. Every node's target dispatcher later queries at most 16 committed locally targeted jobs sequentially. Ratis lease/job state, not the leader observation or process memory, remains authority.

Status remains intentionally bounded:

- `REQ-CLUSTER-019..027` are implemented and semantically validated within their declared repair/request-isolation scopes, including the complete `REQ-CLUSTER-024` interruption matrix.
- Exact `3b8c629f` implements and validates one `REQ-HEALTH-005` post-commit leader-loss/target-restart workflow through real A/B/C JVMs, S3/Admin listeners, Ratis, and UUID-bound mTLS in both client modes.
- Exact `5c042950` implements and validates one additional live in-flight outcome: higher-term lease replacement, old-token ensure rejection, successor repair, exact S3 recovery, sanitized Admin evidence, and snapshot-schema-9 restoration.
- Exact `7d0204b7` implements and validates real non-renewable timeout cancellation, explicit exact-token same-owner/session recovery, stale delayed-effect rejection, one target repair, exact S3 recovery, and sanitized timeout/recovery evidence in both modes.
- Exact `0e24a4ec` implements and validates canonical fixed-voter X.509 time for Acquire/RecoverExpired, deterministic coherent two-of-three selection within one second, conservative earliest authority, one ten-minute-fast signer exclusion, trust/identity/challenge/signature/quorum/skew failure, schema-9 replay, and sanitized exact recovery evidence in both modes.
- Broad `REQ-CLUSTER-017` and the remaining broad `REQ-HEALTH-005` scope stay partial for broad rebalance/orphan discovery, EC/cleanup/multipart lease authority, signed time for other consumers, dynamic trust, distributed budgets, and generalized recovery. Renewable pages and cross-owner same-term takeover are unsupported.

A separate `FutureClusterCapabilities` diagram keeps excluded scope visibly distinct: prepared-artifact intents, broad automated orphan cleanup, broad rebalance, signed time outside focused whole-replica Acquire/RecoverExpired, dynamic membership and trust/certificate lifecycle, and broader partition handling. Existing single-node features, PA-6 planning models, and focused calendar recovery are not evidence for those capabilities.

None of these diagrams claims production PKI, dynamic membership, rolling upgrades, general partition tolerance, two-node-loss tolerance, generalized recovery, broader S3 cluster support, or distributed production readiness.

This project uses **Structurizr local** through the official `docker.io/structurizr/structurizr` container image, following the current Structurizr local workflow. The helper scripts are compatible with both **Podman** and **Docker**; Podman is preferred when both are available.

<https://docs.structurizr.com/local/quickstart>

## Start Structurizr local

Preferred command:

```bash
~/.pi/agent/skills/multi-agent/tools/c4model-local.sh
```

The script auto-detects the container runtime in this order:

1. `CONTAINER_RUNTIME`, if explicitly set
2. `podman`
3. `docker`

The default image is `docker.io/structurizr/structurizr` so Podman does not depend on short-name registry resolution. Override it with `STRUCTURIZR_IMAGE` if needed.

Examples:

```bash
# auto-detect podman/docker
~/.pi/agent/skills/multi-agent/tools/c4model-local.sh

# force Podman
CONTAINER_RUNTIME=podman ~/.pi/agent/skills/multi-agent/tools/c4model-local.sh

# force Docker
CONTAINER_RUNTIME=docker ~/.pi/agent/skills/multi-agent/tools/c4model-local.sh
```

The scripts run the container as the current host user. With Podman they also add `--userns=keep-id`, so Structurizr can write `workspace.json` and static exports without changing ownership of files under `docs/c4`.

Equivalent Docker Compose command, for Docker-based environments:

```bash
docker compose up structurizr-local
```

If you use Podman Compose externally, the same `structurizr-local` service definition can be used.

Open:

```text
http://localhost:9090
```

Port `9090` is used intentionally because the application uses port `8080`.

## Edit workflow

1. Edit `docs/c4/workspace.dsl`.
2. Keep Structurizr local running.
3. Refresh/open the browser at `http://localhost:9090`.
4. Use the Structurizr diagram editor for manual layout changes.
5. Structurizr local auto-saves layout into `docs/c4/workspace.json`.

When layout changes are intentional, commit both:

```text
docs/c4/workspace.dsl
docs/c4/workspace.json
```

If `workspace.json` does not exist yet, Structurizr local can still render directly from `workspace.dsl`; layout will be automatic until a manual layout is saved.

## Validation

Use the Structurizr vNext command syntax through the `docker.io/structurizr/structurizr` container image. The script works with Podman and Docker using the same runtime auto-detection described above:

```bash
~/.pi/agent/skills/multi-agent/tools/c4model-validate.sh
```

Do **not** use the old local `structurizr-cli` syntax (`-w`, DOT export, Graphviz PNG rendering) as the project workflow.

## Export workflow

The project uses the official Structurizr `export` command semantics:

<https://docs.structurizr.com/export>

Generic export:

```bash
~/.pi/agent/skills/multi-agent/tools/c4model-export.sh static
~/.pi/agent/skills/multi-agent/tools/c4model-export.sh mermaid
~/.pi/agent/skills/multi-agent/tools/c4model-export.sh plantuml/c4plantuml      # reference only — NOT for PNG generation
~/.pi/agent/skills/multi-agent/tools/c4model-export.sh json
```

> ⚠️ **Warning:** PlantUML export (`.puml`) is for reference/documentation only.
> PNGs MUST be generated via the Structurizr browser-based renderer
> (`c4model-export-images.sh png workspace`), NOT by rendering PlantUML to PNG.

Convenience static-site command:

```bash
~/.pi/agent/skills/multi-agent/tools/c4model-export-static.sh
```

The export script uses `workspace.json` when present, because it contains curated diagram layout. Otherwise it falls back to `workspace.dsl`.

Default outputs:

```text
static                  -> docs/c4/export/static/
plantuml/c4plantuml    -> docs/c4/export/plantuml-c4plantuml/  (reference only)
mermaid                 -> docs/c4/export/mermaid/
json                    -> docs/c4/export/json/
png/svg                 -> docs/c4/images/  (canonical — Structurizr browser renderer)
```

Override the output with:

```bash
STRUCTURIZR_EXPORT_OUTPUT=some/path ~/.pi/agent/skills/multi-agent/tools/c4model-export.sh mermaid
```

## Build Structurizr from source for PNG/SVG export

PNG/SVG export requires the Structurizr browser-based renderer. If you don't already have a compatible preview/source WAR, build Structurizr from source:

```bash
~/.pi/agent/skills/multi-agent/tools/c4model-build-structurizr.sh
```

This clones `https://github.com/structurizr/structurizr.git` under `.cache/structurizr-source`, runs the Maven build, and copies the generated WAR to:

```text
.cache/structurizr/structurizr.war
```

`.cache/` is ignored by Git. `~/.pi/agent/skills/multi-agent/tools/c4model-export-images.sh` automatically uses this WAR when present. You can override it with `STRUCTURIZR_WAR=/path/to/structurizr.war`.

## PNG/SVG export policy

PNG/SVG must be generated directly by Structurizr's browser-based renderer, not through PlantUML, DOT, Graphviz, or Mermaid:

```bash
# preferred: export from the running Structurizr local diagrams page
~/.pi/agent/skills/multi-agent/tools/c4model-export-images.sh png url
~/.pi/agent/skills/multi-agent/tools/c4model-export-images.sh svg url

# alternative: export directly from workspace.dsl/workspace.json
~/.pi/agent/skills/multi-agent/tools/c4model-export-images.sh png workspace
~/.pi/agent/skills/multi-agent/tools/c4model-export-images.sh svg workspace
```

This follows the official PNG/SVG documentation:

<https://docs.structurizr.com/export/png-and-svg>

The script invokes one of these supported forms:

```text
export -format png|svg -url http://localhost:9090/workspace/1/diagrams -output docs/c4/images
export -format png|svg -workspace docs/c4/workspace.dsl -output docs/c4/images
```

Use `url` mode when Structurizr local is running and you want to export the rendered diagrams from the local instance. Use `workspace` mode for direct file-based export. If `workspace.json` exists, it is preferred over `workspace.dsl` to preserve manual layout.

The official documentation notes that PNG/SVG export currently requires building Structurizr from source or using the preview Java WAR; it is not available in every distribution. The prebuilt `docker.io/structurizr/structurizr` image currently returns `Exporting to PNG/SVG is not supported in this build`.

Therefore:

- the approved PNG/SVG path is still Structurizr `export -format png|svg`;
- agents must not regenerate PNGs via DOT/Graphviz, PlantUML, Mermaid, or other substitute renderers;
- if the installed Structurizr distribution does not support PNG/SVG, stop and report that a supported preview/source build is required.

## Agent rules for C4 model changes

When an agent is asked to work on the C4 model:

1. Treat `docs/c4/workspace.dsl` as the source of truth.
2. Use `~/.pi/agent/skills/multi-agent/tools/c4model-validate.sh` for validation.
3. Use `~/.pi/agent/skills/multi-agent/tools/c4model-local.sh` for visual review; it supports Podman and Docker. Docker users may alternatively use `docker compose up structurizr-local`.
4. Preserve `workspace.json` if present; it contains manual layout.
5. Do not introduce alternate diagram generation workflows unless explicitly requested.
6. Do not overwrite PNG documentation artifacts unless using the approved Structurizr PNG/SVG export command.
