# ADR 0094: Stateless S3 security and shared bounded filesystem AIO

- Status: Accepted and validated for signed single-node `PLAIN` PutObject
- Date: 2026-08-11
- Requirement: `REQ-PERF-040`
- Refines: ADR 0063 request-security lifecycle and ADR 0091 successful PutObject boundaries
- Supersedes in part: ADR 0092's unbounded JDK-provider worker ownership

## Context

A clean create-only, PUT-only census at revision
`fd73f627f446378983ef2012dbe218dbca24ca70` separated JVM thread names from container OS tasks.
After a ten-second warm-up and twelve measured one-MiB signed PUT phases, Magrathea reached 127 JVM
threads and 130 OS tasks, versus 43 OS tasks for pinned MinIO. Growth included 24
`parallel-*` workers, 16 Reactor Netty workers, ten additional `boundedElastic-*` workers, 31
unnamed JDK default asynchronous-file workers, and four configured `storage-file-reader-*` workers.
The server was single-node `PLAIN`; EC healing was not active and could not explain the result.

Source tracing found three independent causes rather than one per-request thread:

1. Spring Security's default web-session persistence called `InMemoryWebSessionStore`, activating
   Reactor's processor-sized `parallel` scheduler and `boundedElastic` work even though S3 SigV4 is
   stateless.
2. Payload, persisted-byte verification, manifest, latest-reference, and file-audit channels used
   provider-default asynchronous-file execution. Linux AIO therefore grew unnamed worker tasks
   dynamically and offered no application-visible queue bound.
3. `S3CapacityWebFilter` used Reactor's default timer for request deadlines, while the non-cluster
   bootstrap eagerly constructed an EC reconstruction scheduler that no `PLAIN` PUT could use.

Netty event loops, JVM GC/JIT/service threads, and asynchronous filesystem workers that perform
actual writes are runtime resources, not automatically removable jobs. The decision must remove
unrelated/eager resources without moving blocking filesystem calls onto Netty or introducing a
foreground executor hop solely for each request. GET repair/healing semantics, periodic EC
maintenance design, retirement architecture, and JVM collector tuning are separate work.

## Decision

1. Both permit-all and SigV4 S3 security chains are explicitly stateless. They use
   `NoOpServerSecurityContextRepository`; the authentication filter uses the same repository; and
   request caching is disabled. No S3 request requires a `WebSession` to retain authentication or
   authorization state.
2. The storage-engine filesystem configuration owns one shared bounded asynchronous-file executor:
   16 fixed workers, a 256-task `ArrayBlockingQueue`, immediate rejection on saturation, named
   `storage-async-file-*` threads, and Spring lifecycle shutdown. The bounds remain configurable as
   `storage.engine.filesystem.async-io-threads` and `storage.engine.filesystem.async-io-queue-capacity`.
3. Payload write, persisted-byte verification, immutable-manifest publication, latest-reference
   publication, and file-backed S3 audit channels receive that same executor explicitly. No one of
   those adapters creates a request-scoped executor or falls back to the default JDK
   asynchronous-file pool in the production composition.
4. The file audit retains its independent finite 1,024-append FIFO and exact serialized hash-chain
   state. Sharing byte-execution workers does not merge audit ordering with storage ordering or
   detach mandatory audit completion from the request.
5. `S3CapacityWebFilter` owns one single-thread `s3-request-deadline-*` Scheduler for its outer
   whole-request deadline. The redundant inner timeout on request-body accounting is removed; one
   request has one deadline owner.
6. Non-cluster storage wiring no longer constructs the unused local EC reconstruction Scheduler.
   Cluster-specific reconstruction and maintenance resources remain confined to cluster wiring.
7. Netty event loops, G1 GC/JIT/service threads, and the four existing GET readers are unchanged.
   Runtime retirement remains governed independently by ADR 0093. No GET response, read-through,
   repair, healing cadence, EC authority, stable-media durability, or JVM GC policy is changed here.
8. The real-process diagnostic remains an opt-in, temporary harness. It must run pinned MinIO first
   and Magrathea second, sequentially and alone on the authorized `.161` host, use fresh roots and
   never-reused keys, defer integrity GETs until all timed PUT phases finish, take JVM dumps only
   outside timed intervals, perform signed deletion after measurement, sanitize raw dumps, and
   remove all runtime material. Its source is not retained in the main branch.

## Validation

Requirements and component validation preceded implementation. Focused filesystem configuration,
manifest, payload, reference, audit, security, capacity, repository, bootstrap HTTP, static
architecture, and package/layering checks pass. The component `REQ-PERF-040` scenario verifies one
lifecycle owner, explicit channel injection, finite worker/queue bounds, one deadline Scheduler,
stateless security, no eager single-node EC reconstruction Scheduler, and no request-created
executor.

The accepted clean real-process packet used temporary revision
`8d97e06730b457ea7d08d8b3c0cc8426810e4860`, tree
`95123042e4733ed7e41ae7002f4de1db023c012b`, on authorized host `pop@192.168.5.161`. Pinned MinIO
ran first. Each product ran sequentially and alone with no Docker CPU, memory, swap, PID, JVM heap,
or `ActiveProcessorCount` limit. `llama-router.service` was stopped; all external samples observed
zero `llama-server`; the service, listener, and authenticated model list were verified after the
run. Maven 3.9.16 discovered 19 scenarios, executed one, filtered 18, and passed in 355.3 seconds.

The runner captured idle, post-warm-up, and twelve post-phase thread snapshots. Dumps occurred after
phase timing and were replaced by the sanitized census. The topology checks all passed:

- maximum JVM dump threads fell from 127 to 80 (`-47`, `-37.0%`);
- maximum sampled container OS tasks fell from 130 to 92 (`-38`, `-29.2%`), while MinIO observed
  42 in the accepted run;
- default Reactor `parallel` workers fell from 24 to zero;
- default unnamed JDK asynchronous-file workers fell from 31 observed in the baseline to zero;
- shared `storage-async-file-*` workers reached exactly the configured 16 and never exceeded it;
- bounded-elastic family count was three post-warm-up and three at the measured maximum, with no
  PUT-phase growth, versus twelve at the baseline maximum;
- exactly one request-deadline timer was present;
- Reactor Netty reached 17 and G1 GC remained 26; neither family was targeted; and
- no maintenance Scheduler or forbidden application executor thread was observed.

All twelve Magrathea and twelve MinIO timed phases completed with zero response, timeout,
admission, integrity, OOM, or restart failure. Magrathea completed 81,404 measured PUTs and MinIO
38,157. Signed post-phase cleanup removed 87,345 / 43,466 unique objects, three not-found samples
per product passed, both roots and credentials were removed, and no raw JVM dump or signature
material remained in the packet.

Magrathea observed 220.22–1,331.75 MiB/s and 7–280 ms p99. Against the preceding same-protocol
Magrathea packet, seven of twelve phase rates rose and five fell; the median phase ratio was 1.026,
the geometric mean was 1.016, and total measured PUTs moved +4.06%. The paired MinIO process also
moved in the opposite aggregate direction (-3.97%) across the two independent runs, and individual
Magrathea concurrency-16 phases moved both up and down. These observations support no causal
throughput magnitude, statistical superiority, parity, saturation, production sizing, or general
competitive claim. Phase-correlated CPU moved from 8,143.7 to 7,015.6 microseconds per Magrathea
PUT, but it is likewise observational rather than method attribution.

Accepted result SHA-256 is
`31f429885361fa12a6b13a1a9b9f1033d21b3bb5a164bcf3494c2a32ba1ac5df`; runner
manifest SHA-256 is `c96d366d1cf99d6e7fe338a6c16ac42acd669b0d279b5a162479596951294846`; external
packet-manifest SHA-256 is `77c6544c3865d2f872a654fee2d6c2d259b74438b17ad24742eacfead803c7f8`.
The temporary diagnostic source, branch, remote bundle, runtime roots, containers, and credentials
were removed after checksum and redaction verification.

A user-requested MinIO-first repeat subsequently exercised production sources identical to current
main `51a5560c2e64a92e30c1e916bb0938cf85415ce4`; temporary candidate
`54b5b72f6bdb16c82ca3deaf6a56daa0e9eabbfb` (tree
`e8d22a7d18b01321c38b5e85123d76aacf0e2438`) differed only by the isolated six-file test harness.
Maven 3.9.16 passed 1 executed / 18 filtered in 360.3 seconds. All 180 two-second external samples
recorded zero `llama-server`, and all topology, integrity, cleanup, OOM, restart, and redaction gates
passed.

Magrathea/MinIO completed 111,040 / 39,118 measured PUTs. Magrathea throughput exceeded MinIO in
all twelve phases by 1.360–5.480× (median 3.311×; geometric mean 2.930×), while its p99 was lower in
eight phases and higher in four. This was not equal resource consumption: peak CPU/RSS/OS tasks
were 1,180.54% / 5,709,085,278 B / 93 for Magrathea and 396.86% / 2,335,388,467 B / 44 for MinIO;
phase-correlated CPU was 6,604.5 / 4,550.7 microseconds per PUT. No CPU throttling occurred.
Therefore the repeat supports a directional unrestricted-throughput observation, not resource
efficiency, statistical superiority, saturation, or production sizing.

Signed cleanup removed all 117,079 / 44,447 created objects; Magrathea needed 230 cleanup retries
outside measured phases but had zero terminal deletion failure. Result SHA-256 is
`277ce877549a7353c71d4f2f2f99cd1f5a5544cab8cf1219c2033164c65f4416`; runner manifest SHA-256
is `02ca1c9364f6da6c33daaa1a02584e0e3104fe1d2c869bcc53dc5606d2c307aa`; external packet-manifest
SHA-256 is `cff9daef39cc0e7bd27f361631bde91fca98e4bc124b2aea128557ea524ecb6a`.
The remote packet and temporary harness were again removed after local verification.

## Consequences

- Signed S3 authentication no longer creates or saves a web session, removing unrelated Reactor
  `parallel` activation and measured-phase bounded-elastic growth from the `PLAIN` PUT path.
- Filesystem AIO has one visible worker/queue/lifecycle budget instead of several channels silently
  growing the provider-default pool. This remains worker-backed blocking filesystem execution on
  Linux; it is not kernel AIO, thread-free I/O, or permission to execute filesystem syscalls on
  Netty.
- A saturated 16-worker/256-task executor fails visibly rather than buffering without an application
  bound. The initial values are validated for this exact concurrency-1/4/8/16 diagnostic, not
  universal production sizing; 8/24/32-worker tuning requires a separate controlled experiment.
- Audit ordering/backpressure and request deadline semantics remain explicit, but they now share a
  finite filesystem execution budget with object publication. Queue-contention monitoring and
  overload error mapping remain operational risks.
- ADR 0092 remains authoritative for asynchronous audit ordering, failure, cancellation, and
  recovery semantics; its direct provider-default worker ownership is superseded by this shared
  bounded executor.
- GET readers and cluster repair/healing are deliberately untouched. A later decision must move any
  agreed healing/reconciliation work to non-overlapping periodic bounded maintenance without using
  this PUT result as EC evidence.
- JVM collector selection and container GC/heap/processor policy remain a separate measurement and
  decision.
