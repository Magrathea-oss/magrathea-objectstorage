# ADR 0093: Explicit foreground diagnostic without runtime retirement

- Status: Accepted and validated for the opt-in diagnostic mode only
- Date: 2026-08-10
- Requirement: `REQ-PERF-039`
- Follows: ADR 0091–0092 foreground Scheduler removal and the current thread-placement audit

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

1. Production keeps `storage.engine.filesystem.retirement-enabled=true` by default, with four
   workers and a 256-task queue.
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

## Consequences

- Foreground diagnostics can run without constructing the retirement executors the user intended
  to exclude.
- Production behavior is unchanged unless the property is explicitly disabled.
- Disabled runtime retirement consumes storage linearly with successful overwrite generations; it
  is unsafe as an unmonitored steady-state mode.
- This is a test-isolation tool, not a substitute for implementing a durable version catalog,
  version-specific reads/deletes, delete markers, lifecycle expiry, legal hold, or retention
  enforcement.
