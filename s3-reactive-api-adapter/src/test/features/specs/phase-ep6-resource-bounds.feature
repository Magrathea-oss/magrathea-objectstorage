@spec @phase-ep6 @performance @capacity @single-node @resource-bounds
Ability: Reproducible EP-6 resource-bound validation
  As a maintainer of the 0.1.x single-node preview,
  I want deterministic CI and opt-in soak evidence with redacted telemetry,
  So that capacity regressions are reproducible without presenting this validation as a production or competitive benchmark.

  The CI load validation mode runs for 45 seconds in the mandatory build envelope.
  The soak validation mode runs for 15 minutes only when explicitly selected.
  Connection-limit behavior is owned by the separate real-socket connection validation mode.

  Rule: Deterministic mixed load remains bounded by the declared JVM envelope

    @implemented-and-validated @REQ-PERF-009 @non-functional-requirement @load @bounded-memory @streaming @ci @ci-load-required
    Scenario: Eight deterministic workers sustain mixed S3 load for 45 seconds under Xmx256m
      Given a storage-engine S3 child process runs with "-Xmx256m" and filesystem root "target/ep6/ci-load"
      And load seed "ep6-ci-0.1.x" assigns these repeating operations to eight workers:
        | workers | operation                  | fixture or target                         |
        | 1,2     | PutObject                  | deterministic 1 MiB unique objects        |
        | 3,4     | GetObject                  | deterministic 2 MiB read fixtures         |
        | 5       | HeadObject                 | an existing read fixture                  |
        | 6       | ranged GetObject           | bytes 262144-786431 of a read fixture     |
        | 7       | Create and complete upload | two deterministic 5 MiB multipart parts   |
        | 8       | DeleteObject               | a worker-owned existing object            |
      When the eight workers execute the seeded schedule for 45 seconds
      Then the child process exits the load window without an out-of-memory error or forced restart
      And observed heap usage never exceeds the configured 268435456-byte maximum
      And every acknowledged write remains checksum-readable
      And every failed operation is classified in the result manifest rather than discarded

    @implemented-and-validated @REQ-PERF-010 @non-functional-requirement @soak @bounded-memory @streaming @opt-in @soak-required
    Scenario: The opt-in 15-minute soak detects resource growth and preserves acknowledged data
      Given the same eight-worker workload and seed family used by CI validation
      And a storage-engine S3 child process runs with "-Xmx256m" and filesystem root "target/ep6/soak"
      When the opt-in soak profile runs the mixed workload for 15 minutes
      Then the process completes without an out-of-memory error, deadlock, or forced restart
      And heap, active requests, open connections, and temporary storage return to their declared idle bounds after the load stops
      And every sampled acknowledged write remains checksum-readable
      And the result manifest identifies validation mode "soak" and duration 900 seconds

  Rule: Single-node whole-object performance is characterized separately from EC

    @partial @REQ-PERF-014 @functional-requirement @non-functional-requirement @performance-characterization @single-node @no-ec @whole-object @integrity @streaming @sigv4 @real-process @opt-in @single-node-no-ec-performance-required
    Scenario: Signed one-MiB PUT and cache-hot GET phases expose a bounded no-EC concurrency curve
      Given one storage-engine S3 child process uses real loopback TCP with "-Xmx512m" and JVM active processor count 4
      And storage class "PLAIN" uses replication factor 1 with deduplication, compression, encryption, and erasure coding disabled
      And transient SigV4 credentials authorize only the performance bucket while a transient file-backed tamper-evident audit records signed decisions without a per-event disk synchronization contract, and both are removed before evidence publication
      When the runner completes a 10 second warm-up and two 12 second closed-loop repetitions of one-MiB PutObject and cache-hot GetObject at concurrency 1, 4, 8, and 16
      Then every measured phase completes at least 12 successful operations without an unexpected response, timeout, or admission rejection
      And every GetObject body and every sampled acknowledged PutObject remains byte-exact
      And each phase records operation count, payload bytes, elapsed time, operations per second, MiB per second, p50, p95, p99, and maximum latency
      And committed manifests identify storage class "PLAIN" and only "WHOLE_OBJECT" artifacts with no EC layout or chunk artifact
      And the child process remains alive without an out-of-memory error or forced restart and reports the configured heap bound plus sampled process RSS observations
      And the machine-readable manifest records 4 filesystem read threads and queue capacity 128
      And it records zero request-linked retirement workers during measured phases, the maintenance calendar state, and exact physical convergence only after explicit post-measurement bounded maintenance cycles
      And a machine-readable manifest records source revision, dirty-tree state, seed, JVM and host envelope, security mode, no-EC policy checksum, phase order, per-phase results, physical representation counts, resource observations, artifact checksums, and cleanup disposition
      And the result states that the loopback closed-loop observation is not saturation proof, production sizing guidance, cold-read evidence, or a comparative benchmark

  Rule: Foreground-only diagnostics preserve historical zero-retirement evidence
    REQ-PERF-039 proved that signed PLAIN foreground execution can run without retirement workers.
    ADR 0098 supersedes its former production-default request-fed retirement decision: the production
    target now uses request-independent calendar discovery under REQ-HEALTH-001..007. The historical
    diagnostic retains every completed physical generation until test-root cleanup, records the mode
    in evidence, and MUST NOT claim S3 versioning, Object Lock enforcement, normal physical
    convergence, production sizing, or fair comparison with a server that reclaims overwritten data.

    @implemented-and-validated @REQ-PERF-039 @non-functional-requirement @performance-characterization @test-isolation @garbage-collection @bounded-memory @component-spec-required
    Scenario: Production contains no request-fed retirement worker or compatibility switch
      Given the production storage-engine repository, calendar, and configuration sources
      When the maintainer inspects foreground and maintenance execution ownership
      Then request-fed retirement classes, properties, executors, queues, and submission calls are absent
      And disabling the system-health calendar constructs no maintenance timer or worker
      And obsolete manifests remain authoritative calendar-discovery input without request-side counters
      And close and status inspection remain safe without a started maintenance lifecycle

    @partial @REQ-PERF-039 @non-functional-requirement @performance-characterization @test-isolation @garbage-collection @integrity @real-process @opt-in @single-node-no-retirement-diagnostic-required
    Scenario: Signed PLAIN foreground diagnostics retain obsolete generations without a versioning claim
      Given one fresh-root storage-engine S3 child uses real loopback TCP with the system-health calendar disabled
      And storage class "PLAIN" uses replication factor 1 with deduplication, compression, encryption, and erasure coding disabled
      When the diagnostic completes a 10 second warm-up and two 12 second closed-loop PutObject and cache-hot GetObject repetitions at concurrency 1, 4, 8, and 16
      Then every phase remains byte-exact without unexpected response, timeout, admission rejection, or corruption
      And exactly 249 latest references remain while complete manifest and whole-object generations exceed that latest count
      And no maintenance timer or worker, pending marker, chunk payload, EC layout, or temporary file is present
      And evidence records disabled calendar maintenance, retained obsolete generation count, complete root cleanup, and the foreground-only disclaimer

  Rule: Signed PLAIN PutObject does not activate unrelated execution resources
    The single-node PLAIN write path MUST NOT eagerly construct maintenance or EC-reconstruction
    schedulers that perform no work for that storage policy. Request deadlines MAY use one shared
    timer, but MUST NOT initialize Reactor's processor-sized parallel scheduler. The signed SigV4
    chain is stateless and MUST NOT create or persist a WebSession-backed security context.
    Filesystem asynchronous channels used by payload, manifest, latest-reference, and security-audit writes
    MUST share one lifecycle-owned bounded executor; opening one channel or accepting one request
    MUST NOT create an executor. Calendar maintenance is disabled outside timed diagnostic phases.
    GET reader sizing and cluster healing semantics are outside this requirement.

    @implemented-and-validated @REQ-PERF-040 @non-functional-requirement @performance @resource-bounds @threading @single-node @no-ec @plain-put @component-spec-required
    Scenario: PLAIN write wiring contains no eager or per-request executor creation
      Given the production non-cluster storage-engine configuration and signed PutObject sources
      When the component runner inspects PLAIN write execution resources
      Then no EC reconstruction, integrity scrub, cluster healing, or maintenance task is activated by the diagnostic requests
      And request deadlines use one shared timer rather than the default Reactor parallel scheduler
      And signed SigV4 authentication uses no WebSession-backed security context
      And payload, manifest, latest-reference, and audit asynchronous channels use one shared bounded filesystem executor
      And no request handler, repository save method, or asynchronous-channel factory creates an executor or thread
      And executor shutdown remains owned by the Spring application lifecycle

    @implemented-and-validated @REQ-PERF-040 @non-functional-requirement @performance-characterization @resource-telemetry @threading @single-node @no-ec @plain-put @sigv4 @real-process @opt-in @plain-put-thread-diagnostic-required
    Scenario: Repeated signed PLAIN PUT phases retain a fixed execution-resource topology
      Given one fresh-root storage-engine S3 child uses real loopback TCP with runtime retirement disabled
      And storage class "PLAIN" uses replication factor 1 with deduplication, compression, encryption, and erasure coding disabled
      And the child has no CPU, memory, swap, PID, heap, or active-processor limit
      When MinIO first and Magrathea second each complete a 10 second warm-up and three 12 second unique-key PutObject repetitions at concurrency 1, 4, 8, and 16
      Then every phase remains byte-exact without an unexpected response, timeout, admission rejection, corruption, or restart
      And snapshots captured outside measured intervals distinguish operating-system tasks from JVM threads and compare the post-warm-up baseline with every measured phase
      And Magrathea starts no retirement, EC reconstruction, integrity scrub, cluster healing, or default Reactor parallel worker
      And Magrathea uses at most the configured shared filesystem asynchronous-I/O workers plus one shared request-deadline timer
      And measured PutObject phases add no default JDK asynchronous-file or bounded-elastic worker beyond the post-warm-up integrity baseline
      And accepting additional PutObject requests creates no executor and does not increase either configured worker bound
      And raw JVM thread dumps, credentials, roots, containers, and authorization data are removed before checksummed evidence publication
      And the result reports phase throughput and latency without claiming production sizing, general superiority, GET behavior, EC behavior, or causal improvement

    @implemented-and-validated @REQ-PERF-042 @non-functional-requirement @performance @comparative @minio @same-host @sigv4 @real-process @opt-in @put-only @host-unrestricted-put-abba-required
    Scenario: Counterbalanced host-unrestricted signed PUT curves establish workload-specific throughput superiority
      Given the exact Magrathea candidate and pinned MinIO run sequentially alone from clean roots on the same authorized host and filesystem
      And neither product has a CPU, memory, swap, PID, heap, garbage-collector, or JVM active-processor limit while host interference is sampled
      And Magrathea calendar maintenance is disabled during timing without changing foreground PutObject durability
      When the same signed client executes products in Magrathea, MinIO, MinIO, Magrathea order
      And each product execution uses a 10 second warm-up followed by three 12 second unique-key one-MiB PUT repetitions at concurrency 1, 4, 8, and 16
      Then every phase remains byte-exact with zero unexpected response, timeout, admission rejection, corruption, OOM, or restart
      And Magrathea leads all six matched repetition ratios at each concurrency, giving a one-sided exact sign probability no greater than 0.015625 per concurrency
      And phase and concurrency reports include throughput, p50, p95, p99, maximum latency, CPU, RSS, operating-system tasks, block I/O, and CPU per successful PUT
      And resource observations remain separate from the throughput criterion and make no resource-efficiency, lower-footprint, saturation, Rust-parity, or production-sizing claim
      And signed cleanup runs only after timing, Magrathea bounded production maintenance reaches exact physical convergence, and both disposable roots are removed
      And checksummed evidence records the exact revisions, pinned image digest, product order, host-interference samples, all phase observations, the predeclared verdict, and cleanup
      But superiority is limited to this signed one-MiB PUT-only workload and is not a universal product-performance claim

    @implemented-and-validated @REQ-PERF-044 @non-functional-requirement @performance @comparative @minio @same-host @real-process @opt-in @host-unrestricted-put-abba-required @methodology-evidence-required
    Scenario: The unrestricted comparison records each product's effective runtime policy and vetoes host interference
      Given the host-unrestricted signed PUT comparison runs both products with no imposed CPU, memory, swap, PID, heap, collector, or active-processor limit
      When the comparison records its environment identity
      Then the evidence records the JVM's effective maximum heap, the collector actually selected, and the container-derived default heap for the host memory, resolved from the running process rather than assumed
      And the evidence records the Go runtime's effective memory-target and garbage-collection percentage settings, including defaults, as the counterpart of a heap ceiling
      And the absence of an imposed ceiling is recorded together with the runtime values it produced, so neither an implicit multi-gibibyte heap nor an implicit low heap remains unexplained
      And every interference sample taken during timing names each CPU-active userland process that is not the product under test, its client, or the harness
      And a measured phase is invalidated only when a named foreign userland process reaches at least half of one CPU core in a sample overlapping that phase, or when the named foreign total averages at least one whole CPU core across that phase, both limits being fixed before any observation is taken
      And an invalidated phase is excluded from the paired ratio, sign probability, and geometric mean instead of being reported as a passing observation
      And the verdict remains valid only when every phase of a concurrency survives that interference test and the runtime policy records are complete

  Rule: Same-host product ratios require one unrestricted matched workload
    A cross-product ratio is publishable only when both servers run sequentially from clean roots
    on the same host and filesystem with no imposed CPU, memory, swap, PID, heap, collector, or
    active-processor limit, signed payloads, one client, one phase schedule, integrity checks, and
    explicit standalone no-replication/no-EC scope. A constrained-cgroup run characterizes each
    product under that declared budget only. It is not a comparison, because a memory ceiling
    interacts with the JVM's container-derived heap and collector ergonomics without an equal
    effect on the Go runtime, so an imposed budget measures throttled behavior rather than either
    product's natural footprint.

    @implemented-not-e2e-validated @REQ-PERF-022 @functional-requirement @non-functional-requirement @performance-characterization @non-comparative @constrained-profile @minio @same-host @sigv4 @real-process @opt-in @matched-minio-comparison-required
    Scenario: Magrathea and pinned standalone MinIO expose a phase-by-phase matched one-MiB curve
      Given clean Magrathea source and pinned MinIO image digest "sha256:a1ea29fa28355559ef137d71fc570e508a214ec84ff8083e39bc5428980b015e"
      And each server runs alone under one declared constrained profile of 4 CPUs, 768 MiB memory, and 512 PIDs, with one clean root on the same filesystem and no replication or erasure coding
      And that constrained profile is recorded as a deliberate budget for bounded behavior, not as a product requirement, and each product's effective runtime policy is captured at startup
      And one scoped transient SigV4 principal, one compiled HTTP client, deterministic one-MiB payloads, and byte-exact integrity checks are used for both products
      When the same client runs a 10 second warm-up and two 12 second closed-loop PUT and cache-hot GET repetitions at concurrency 1, 4, 8, and 16 in the recorded product and phase order
      Then every phase records operations, MiB per second, p50, p95, p99, maximum latency, failures, cgroup CPU and memory observations, and the exact product version or source revision
      And both products complete with zero unexpected response, timeout, admission rejection, or checksum corruption
      And Magrathea runs no maintenance during measured phases and reaches exact latest-reference, manifest, payload, and maintenance-backlog convergence only after explicit admitted bounded maintenance cycles
      And MinIO records standalone single-drive representation without a distributed peer or erasure parity set
      And the result reports each product's per-phase observations separately and publishes no cross-product ratio, because an imposed ceiling throttles the JVM's container-derived heap and collector ergonomics without an equal effect on the Go runtime
      And transient credentials, roots, containers, and raw authorization data are removed before checksummed evidence publication
      And the report states that this constrained profile is a bounded per-product characterization, is not a comparison, and cannot establish statistical parity, either product's natural footprint, saturation, cold-media behavior, production sizing, or general competitive standing

    @implemented-and-validated @REQ-PERF-026 @non-functional-requirement @performance-characterization @constrained-profile @resource-telemetry @same-host @real-process @opt-in @matched-minio-comparison-required
    Scenario: Matched phases expose cgroup work and support reversed product order
      Given the matched runner selects either Magrathea-first or MinIO-first execution before starting a product
      When the exact signed curve executes in the recorded product order
      Then every measured product phase records cgroup CPU-use and throttling deltas
      And every measured product phase records block-read and block-write byte and operation deltas
      And phase resource telemetry records boundary memory and PID observations without sampling client credentials or request data
      And a MinIO-first run uses the same phase identities, workload, limits, integrity checks, representation checks, cleanup, and checksummed evidence as a Magrathea-first run
      But one reversed pair does not establish statistical parity or an isolated causal magnitude

  Rule: Performance evidence excludes scenario-only event capture

    @implemented-and-validated @REQ-PERF-017 @non-functional-requirement @performance-characterization @test-isolation @bounded-memory @component-spec-required
    Scenario: The no-EC child does not activate the Phase 3 scenario event recorder
      Given the no-EC child application and Phase 3 recorder configuration sources
      When the maintainer inspects the scenario event-capture boundary
      Then the recorder bean is activated only by the in-process requirements context
      And an inactive recorder retains no read-demand or chunk observations
      And active scenario capture uses an append-scalable concurrent collection rather than copy-on-write retention

  Rule: Plain PutObject does not duplicate payload measurement or reference publication

    @implemented-and-validated @REQ-PERF-015 @non-functional-requirement @performance @streaming @metadata @whole-object @component-spec-required
    Scenario: The storage repository owns one plain-object ETag measurement and committed reference
      Given the production PutObject handler and storage-engine object repository sources
      When the maintainer inspects the non-SSE plain-object completion path
      Then the handler passes the bounded body downstream without computing a second MD5 digest
      And the repository-returned object supplies the plain-object size and ETag without a second metadata save
      But SSE plaintext measurements may still request an explicit metadata overlay after encrypted persistence

  Rule: Capacity controls expose useful metrics without leaking client data

    @implemented-and-validated @REQ-PERF-011 @non-functional-requirement @observability @metrics @redaction @ci-load-required
    Scenario: Load and overload metrics explain resource use and rejection decisions
      Given CI load records accepted, concurrency-rejected, rate-limited, and timed-out request counts
      When the validation captures process and application metrics
      Then the evidence includes heap usage, active requests, open TCP connections, accepted requests, concurrency rejections, rate-limit rejections, and request timeouts
      And counters distinguish operation and outcome without recording access keys, authorization signatures, object bodies, user metadata, bucket names, or object keys
      And logs and metric labels comply with the existing telemetry redaction policy

  Rule: Capacity-control components are deterministic before load validation

    @implemented-and-validated @REQ-PERF-COMP-001 @non-functional-requirement @component-spec-required @configuration @capacity
    Scenario: The S3 capacity envelope has safe preview defaults
      Given a default S3 capacity configuration
      Then capacity controls are enabled with 268435456 single PUT bytes, 67108864 multipart part bytes, and 268435456 assembled bytes
      And the defaults allow 16 concurrent requests with a 300 second timeout
      And the default token bucket refills 100 requests per second with burst 200

    @implemented-and-validated @REQ-PERF-COMP-002 @non-functional-requirement @component-spec-required @streaming @fail-closed
    Scenario: Body limits reject declared and streamed excess without aggregation
      Given a component capacity filter with a 4 byte single PUT limit
      When PUT declares a 5 byte Content-Length
      Then the filter rejects it as "EntityTooLarge" without invoking downstream storage
      When an unknown-length PUT streams chunks of 3, 2, and 1 bytes
      Then the filter rejects it incrementally as "EntityTooLarge" after observing the excess chunk
      And every rejected or subsequently discarded pooled body buffer is released exactly once

    @implemented-and-validated @REQ-PERF-COMP-003 @non-functional-requirement @component-spec-required @concurrency @timeout @rate-limiting @metrics @redaction
    Scenario: Admission controls fail fast, recover permits, and emit bounded telemetry
      Given deterministic capacity controls with one concurrency permit, a 50 millisecond timeout, and a two-token burst
      Then a third immediate token request is rejected as "SlowDown" with Retry-After "1"
      And advancing one refill interval admits another token request
      When one request holds the only concurrency permit
      Then another request is rejected immediately as "SlowDown" without a pending subscription
      And cancelling the holder permits the next request
      When an admitted request remains stalled beyond 50 milliseconds
      Then it is cancelled as "RequestTimeout" and its permit is reusable
      And capacity metric tags contain only operation and outcome vocabularies

  Rule: Every result is reproducible and explicitly not a benchmark claim

    @implemented-and-validated @REQ-PERF-012 @non-functional-requirement @reproducibility @reporting
    Scenario Outline: A validation run writes a machine-readable result manifest
      Given EP-6 runs in validation mode "<mode>" for <duration> seconds
      When the run finishes
      Then its result directory contains a machine-readable manifest
      And the manifest records Git revision, release line "0.1.x", dirty-tree state, validation mode, workload seed, worker count 8, duration, JVM vendor and version, maximum heap "256m", operating system, processor count, backend, filesystem root, object and multipart limits, timeout, concurrency limit, rate-limit settings, TCP connection cap, operation counts, error counts, latency summary, peak heap, and artifact checksums
      And rerunning with the recorded configuration and seed reproduces the operation schedule
      And the manifest states "Capacity validation only; not a production sizing, comparative, or competitive benchmark"

      @ci-load-required
      Examples: CI load
        | mode | duration |
        | ci   | 45       |

      @soak-required
      Examples: Opt-in soak
        | mode | duration |
        | soak | 900      |

    @implemented-and-validated @REQ-PERF-013 @non-functional-requirement @reporting @benchmark-disclaimer @ci-load-required @soak-required @connection-validation-required
    Scenario: Human-readable EP-6 results preserve the non-benchmark scope
      Given CI, soak, or connection validation has produced a result manifest
      When maintainers publish the EP-6 result summary
      Then the summary links to the exact result manifest and its artifact checksums
      And it identifies the tested 0.1.x single-node hardware and software envelope
      And it separates observed values from configured limits and pass criteria
      And it states that the result is not production sizing guidance and not a comparison with another object store
