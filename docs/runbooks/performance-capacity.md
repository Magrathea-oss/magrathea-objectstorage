# EP-6 Performance and Capacity Validation

## Scope

EP-6 validates a conservative operating envelope for the Magrathea `0.1.x` single-node JVM/storage-engine preview. It does not provide production sizing, hardware extrapolation, distributed-capacity evidence, or comparisons with other object stores.

## Enforced defaults

```properties
s3.capacity.enabled=true
s3.capacity.max-single-put-bytes=268435456
s3.capacity.max-multipart-part-bytes=67108864
s3.capacity.max-assembled-multipart-bytes=268435456
s3.capacity.max-concurrent-requests=16
s3.capacity.max-tcp-connections=64
s3.capacity.request-timeout=300s
s3.capacity.rate-limit-per-second=100
s3.capacity.rate-limit-burst=200
```

Known and streamed over-limit uploads fail with `EntityTooLarge`. Requests that exceed concurrency or rate limits fail immediately with `SlowDown`; rate rejection includes `Retry-After`. Stalled request bodies fail with `RequestTimeout`. Admission permits and TCP capacity are released after success, error, timeout, or cancellation.

These are preview safety limits, not AWS S3 maxima. Raising them creates an unvalidated operating envelope and requires a new EP-6 run.

## Validation profiles

### Capacity and protocol limits

```bash
mvn -B --no-transfer-progress \
  -Pep6-performance-capacity-tests \
  -pl s3-reactive-api-adapter -am test
```

Runs the 256 MiB single-object and multipart envelope, rejection, timeout, concurrency, and token-bucket scenarios under `-Xmx256m`.

### Real TCP connection cap

```bash
mvn -B --no-transfer-progress \
  -Pep6-connection-cap-tests \
  -pl s3-reactive-api-adapter -am test
```

Uses a real child JVM and sockets. The low test cap is four: the fifth connection is closed, established connections remain serviceable, and closing one restores capacity.

### Mandatory CI load

```bash
mvn -B --no-transfer-progress \
  -Pep6-ci \
  -pl s3-reactive-api-adapter -am test
```

The deterministic seed `ep6-ci-0.1.x` drives eight workers for 45 seconds with PUT, GET, HEAD, ranged GET, multipart, and delete operations. The child process runs with `-Xmx256m`. The gate requires at least 90 completed operations, zero corruption/unexpected responses, p99 below 10 seconds, heap within 256 MiB, post-GC heap within 192 MiB, and idle request/connection/temp-artifact counts of zero.

### Scheduled/manual soak

```bash
mvn -B --no-transfer-progress \
  -Pep6-soak \
  -pl s3-reactive-api-adapter -am test
```

The soak runs the same deterministic family for 15 minutes and requires at least 1,800 operations, zero corruption/unexpected responses, bounded retained heap, and zero idle leaks. It is scheduled weekly in CI and can be started manually.

### Signed single-node no-EC characterization

```bash
JAVA_HOME=/usr/lib/jvm/java-21-openjdk mvn -B --no-transfer-progress \
  -Pep6-single-node-no-ec-performance \
  -pl s3-reactive-api-adapter -am \
  -Dtest=SingleNodeNoEcPerformanceCucumberIT \
  -Dsurefire.failIfNoSpecifiedTests=false test
```

This opt-in runner is separate from the historical EP-6 mixed-load profile, whose
`STANDARD` catalog enables EC 4+2. It starts one real-TCP child JVM with `-Xmx512m`
and `-XX:ActiveProcessorCount=4`, enables SigV4 using transient credentials, and
selects the `PLAIN` storage class: replication factor 1 with deduplication,
compression, encryption, and erasure coding disabled.

SigV4 decisions use immutable credential snapshots and the buffered file-backed
tamper-evident audit rather than request-time credential file reads or the unbounded
in-memory test fallback. ADR 0062 forbids per-event synchronization; ADR 0063 routes
append through one named finite audit writer. The runtime audit is integrity-checked,
counted, and removed rather than copied into evidence.

After a ten-second warm-up, the runner executes two deterministic twelve-second
closed-loop repetitions of one-MiB PutObject and cache-hot GetObject at concurrency
1, 4, 8, and 16. Each phase records operation and byte rates, p50/p95/p99/maximum
latency, process CPU/I/O observations, heap, and RSS. It checks every GET body,
samples every final acknowledged PUT slot, and inspects committed manifests and
physical namespaces before cleanup. Accepted evidence requires only `PLAIN` /
`WHOLE_OBJECT` references, zero EC layouts, zero chunk payloads, and zero temporary
artifacts.

Runtime credentials, local key material, and the inspected payload root are removed
before evidence publication. No container/cgroup memory or CPU limit is applied in
this mode: `-Xmx512m` and `-XX:ActiveProcessorCount=4` constrain JVM configuration,
while RSS is an observation only. The result is a loopback closed-loop
characterization; it is not saturation proof, a cold-read result, production sizing
guidance, or a comparative benchmark.

#### Historical pre-ADR-0063 observation recorded on 2026-08-09

This ADR 0062 observation predates immutable security snapshots, the bounded audit
writer, and single-owner plain-PUT measurement. `REQ-PERF-014` is
`implemented-not-e2e-validated` until the clean ADR 0063 mode is rerun.

Clean revision `f6b5909643ebbff7ab103622cad26ded4e4faa91` passed the selected
Cucumber scenario in 213.1 seconds and the 16-module focused reactor in 3:39.
The 16 measured phases completed 27,731 one-MiB operations (27.081 GiB) with
zero unexpected responses, timeouts, admission rejections, or corruptions. Because
each operation transfers exactly one MiB, operations/s and MiB/s are numerically
equal in this run.

| Operation | Concurrency | Repetition 1: MiB/s / p99 | Repetition 2: MiB/s / p99 |
|---|---:|---:|---:|
| cache-hot GET | 1 | 247.44 / 24 ms | 77.37 / 63 ms |
| cache-hot GET | 4 | 229.12 / 49 ms | 122.23 / 67 ms |
| cache-hot GET | 8 | 189.02 / 95 ms | 132.30 / 116 ms |
| cache-hot GET | 16 | 139.86 / 284 ms | 141.57 / 207 ms |
| PUT | 1 | 69.11 / 20 ms | 46.86 / 26 ms |
| PUT | 4 | 159.29 / 32 ms | 117.62 / 46 ms |
| PUT | 8 | 183.63 / 53 ms | 132.78 / 84 ms |
| PUT | 16 | 174.10 / 127 ms | 142.96 / 150 ms |

The run checksum-verified 20,462 GET responses and 248 final acknowledged PUT
slots. Filesystem inspection found 249 `PLAIN` manifests, 249 `WHOLE_OBJECT`
references and payloads, zero EC layouts, zero chunk payloads, and zero temporary
files. It verified 33,899 buffered file-backed tamper-evident audit decisions
(10,181,106 bytes) before removing the audit, credentials, key material, and payload
root.

Observed heap reached 477,164,544 bytes and returned to 51,205,120 bytes after
GC; sampled process RSS reached 870,637,568 bytes. The RSS value has no cgroup
denominator and is not a sizing result. Substantial ordered-phase variation remains:
for example concurrency-1 GET moved from 247.44 to 77.37 MiB/s. The test reverses
operation and concurrency order in repetition two, so one run cannot isolate the
cause or establish steady-state throughput.

The superseded `force(true)` run completed 21,790 operations; the corrected run
completed 27,731 (+27.3%) in the same configured phase durations. This is a single
before/after observation, not statistically repeated comparative evidence, and it
must not be used as a MinIO or other cross-product comparison.

The first RED execution also exposed a concurrent reachability-scan race: GC could
walk a reference temp name while atomic publication consumed it, returning HTTP 500.
Reference mutation now shares a lifecycle read lock and live-manifest reachability
takes the exclusive lock; successful moves no longer perform a second temp delete.
The concurrent reference-store regression and the clean S3 curve both pass.

Evidence is under
`s3-reactive-api-adapter/target/ep6/results/single-node-no-ec-performance/`.

## Evidence format

Each load run writes under:

```text
s3-reactive-api-adapter/target/ep6/results/<mode>/
├── child.log
├── result.json
└── summary.md
```

`result.json` records revision, dirty-tree state, seed, runtime, operating system, processor count, configured bounds, operation/error counts, latency summary, heap samples, resource counts, redaction vocabulary, and artifact checksums. CI uploads this directory even when a gate fails.

## Local validation recorded on 2026-07-12

| Mode | Duration | Completed operations | p99 | Peak heap | Post-GC heap | Corruption/unexpected errors |
|---|---:|---:|---:|---:|---:|---:|
| CI | 45 s | 184 | 204 ms | 179,890,176 B | 32,521,216 B | 0 |
| Soak | 900 s | 3,600 | 187 ms | 138,494,976 B | 34,362,368 B | 0 |

The run used Java 25.0.3 on the recorded local runner. CI validates the same requirements on its declared Java 21 release environment.

**Capacity validation only; not a production sizing, comparative, or competitive benchmark.**

Competitive benchmark methodology and published cross-product results belong exclusively to KA-6.
