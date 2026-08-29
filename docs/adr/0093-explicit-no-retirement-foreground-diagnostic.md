# ADR 0093: Explicit foreground diagnostic without runtime retirement

- Status: Superseded for production dispatch by ADR 0098; historical opt-in diagnostic evidence remains valid
- Date: 2026-08-10
- Superseded: 2026-08-29
- Requirement: `REQ-PERF-039`
- Follows: ADR 0091–0092 foreground Scheduler removal and the current thread-placement audit
- Superseded by: ADR 0098 calendar-owned request-isolated system health maintenance

## Context

The current single-node repository implements latest-only S3 behavior. A same-key PutObject makes
its previous manifest unreachable and submits that generation to four finite background retirement
workers. Those workers are not awaited semantic work, but they delete payload/checksum/manifest
files and force the changed directories on the same volume used by foreground writes. Current
profiling found every thresholded `FileForce` in this detached retirement boundary.

Future real S3 versioning will retain previous versions, and Object Lock will fence deletion of
protected versions. Those semantics are not implemented today: bucket versioning is config-only,
object lock/retention metadata is not write/delete enforcement, and the current reference index
contains only the latest generation. Silently calling the current latest-only runtime “versioned”
would therefore be false.

Maintainers nevertheless need a bounded diagnostic that isolates the current signed `PLAIN`
foreground path from immediate physical reclamation. Changing the matched MinIO comparison would
be unfair because MinIO would still reclaim non-versioned overwrites.

## Decision

1. At this historical revision production kept `storage.engine.filesystem.retirement-enabled=true`
   by default, with four workers and a 256-task queue. ADR 0098 supersedes this as the production
   target: requests must not feed retirement, and a calendar-owned bounded health cycle must discover
   obsolete generations from authoritative references/manifests.
2. An explicit `false` value disables **runtime** retirement construction: no
   `storage-artifact-retirer-*` or retry executor is created. Submitted obsolete manifest IDs are
   counted as retained and no delete/force is attempted.
3. Startup legacy-marker resume and orphan reconciliation remain unchanged. The diagnostic must use
   a fresh disposable root; it is not persistent version history and a restart may reconcile the
   retained generations.
4. Maven profile `ep6-single-node-no-retirement-diagnostic` selects a dedicated Cucumber scenario
   and passes the disabled property only to its child process. The ordinary no-EC and matched MinIO
   profiles retain their existing production-default convergence contract.
5. Diagnostic evidence records the effective boolean, zero configured/observed retirement workers,
   latest-reference count, retained obsolete-generation count, physical manifests/payloads,
   integrity, temporary/pending artifacts, and final root cleanup.
6. The mode MUST NOT be described as S3 versioning, Object Lock enforcement, production sizing,
   physical convergence, or a fair comparative benchmark.
7. A user-directed one-off create-only observation may avoid retirement submissions entirely by
   assigning a never-reused key to every measured PutObject, deleting every key through signed S3
   only after all measured phases, and then removing the roots. Its temporary comparative runner is
   not retained in the project; the ordinary matched runner remains unchanged.

## Validation

Component evidence passes 16 discovered / 6 applicable scenarios and
`FileSystemArtifactRetirementServiceTest` 3/3. The complete repository module passes 48/48.

On authorized host `pop@192.168.5.161`, candidate source tree
`209774442f29bd50d19267d0c6da52d3c2c6e15f` passed the dedicated real-process scenario: 16
examples discovered, 1 executed, 15 filtered, zero response/timeout/admission/integrity failures.
It observed zero retirement worker threads, exactly 249 latest references, 85,673 complete
manifest/whole-object generations, 85,424 retained obsolete generations, and zero pending markers,
chunk payloads, EC layouts, or temporary files. All sampled acknowledged PUTs and 175,829 GET
responses were byte-exact; credentials, key material, and the approximately 85-GiB disposable
storage root were removed.

The host was not clean: unrelated `llama-server` remained present in all 48 external samples at
39.8–49.2% CPU and 7.1% memory. Throughput, latency, CPU, I/O, memory, cross-revision movement, and
causal retirement cost are therefore rejected as quantitative evidence. Result SHA-256 is
`8496f223084b1e3bf57719a3c36d0c96886beaf59c3a79758883f7f6ed8cfefd`; external packet-manifest
SHA-256 is `f2e20e1243e2621e2e3085c0ec013420d5ac8b6b6cac62445ea8e7846c27a5b3`.

A later user-directed clean create-only observation used exact temporary revision
`d74bebfa32603f6f5ebcacf30857038a75054704` (tree
`54a1391f00160a1da1fbe53292ea3244df8ccb65`). Pinned MinIO ran first and Magrathea second,
sequentially and alone, with no Docker CPU/memory/swap/PID limits and no JVM active-processor or
heap override. `llama-router.service` was stopped and all 90 external samples recorded zero
`llama-server` processes. Every successful PUT used a never-reused key. Before cleanup, Magrathea
had 57,951 latest references, manifests, and whole-object payloads, zero obsolete generations, zero
retirement workers, and zero pending/temporary artifacts; MinIO had 54,956 current metadata/payload
pairs. Signed post-phase DELETE removed all 57,951 / 54,956 objects with zero retry or failure,
three not-found samples per product passed, and both roots were removed.

The runner discovered 17 scenarios, executed one, filtered 16, and passed in 439.8 seconds with
zero request, integrity, OOM, or restart failure. Magrathea completed 223,050 measured operations
and MinIO 216,873. Across PUT phases Magrathea observed 181.11–1,172.60 MiB/s and 6–859 ms p99;
MinIO observed 75.09–1,279.22 MiB/s and 8–43 ms p99. MinIO/Magrathea PUT ratios were
0.267–7.063 and cache-hot GET ratios 0.743–1.115. Magrathea was faster in six of eight PUT phases,
but both concurrency-16 repetitions favored MinIO and the first Magrathea concurrency-16 phase
collapsed materially, so no general superiority or statistical claim follows.

The unrestricted observation confirms different resource use rather than hiding it behind a
4-CPU cgroup: peak CPU/RSS/PIDs were 932.98% / 3,666,828,328 B / 138 for Magrathea and
613.44% / 2,618,856,308 B / 41 for MinIO. PUT-correlated CPU was 7,400 versus 3,896 microseconds
per successful operation, with zero cgroup throttling and 10.97 versus 10.48 block-write operations.
These are phase-correlated whole-container observations, not method attribution or production
sizing.

Result SHA-256 is `c23c88f5240c4b3042ae24f512558fbbad3db0148c45e71e15012c03d1086cb7`;
runner evidence-manifest SHA-256 is
`34917a72387a26262f994f8fc1e3d77845aa7e9902df9a491a680508d18232e6`; external packet-manifest
SHA-256 is `668a91233ae3bd548df612b8154f9bbf89404e990b5c622759d7f1aab3dbd982`.
`llama-router.service`, its listener, and authenticated model-list response were verified after
restart. Per user direction, the temporary comparative scenario, Maven profile, runner, and helper
code were removed after evidence capture.

## Consequences

- Foreground diagnostics can run without constructing the retirement executors the user intended
  to exclude.
- Production behavior was unchanged at this historical decision unless the property was explicitly disabled; ADR 0098 now requires replacement of that request-fed production behavior.
- Disabled runtime retirement consumes storage linearly with successful overwrite generations; it
  is unsafe as an unmonitored steady-state mode.
- This is a test-isolation tool, not a substitute for implementing a durable version catalog,
  version-specific reads/deletes, delete markers, lifecycle expiry, legal hold, or retention
  enforcement.
