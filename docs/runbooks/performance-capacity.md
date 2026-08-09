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

SigV4 decisions use the buffered file-backed tamper-evident audit rather than the
unbounded in-memory test fallback. ADR 0062 explicitly forbids an unrequested
per-event file/directory synchronization contract. The runtime audit is
integrity-checked, counted, and removed rather than copied into evidence.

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

#### Superseded per-event-fsync observation recorded on 2026-08-09

This observation is retained only to explain the defect and must not be presented as
the current no-EC product curve. ADR 0062 superseded its unrequested per-event fsync;
`REQ-PERF-014` is `implemented-not-e2e-validated` until the corrected mode is rerun.

Clean revision `090c97238046fd8c79417cca0d0abba2e44e2728` passed the selected
Cucumber scenario in 215.0 seconds and the 16-module focused reactor in 3:41.
The 16 measured phases completed 21,790 one-MiB operations (21.279 GiB) with
zero unexpected responses, timeouts, admission rejections, or corruptions. Because
each operation transfers exactly one MiB, operations/s and MiB/s are numerically
equal in this run.

| Operation | Concurrency | Repetition 1: MiB/s / p99 | Repetition 2: MiB/s / p99 |
|---|---:|---:|---:|
| cache-hot GET | 1 | 195.10 / 6 ms | 51.51 / 35 ms |
| cache-hot GET | 4 | 193.31 / 46 ms | 64.98 / 94 ms |
| cache-hot GET | 8 | 145.36 / 90 ms | 71.95 / 156 ms |
| cache-hot GET | 16 | 128.69 / 152 ms | 82.15 / 223 ms |
| PUT | 1 | 47.46 / 29 ms | 32.53 / 38 ms |
| PUT | 4 | 163.04 / 36 ms | 99.84 / 56 ms |
| PUT | 8 | 129.39 / 95 ms | 121.94 / 111 ms |
| PUT | 16 | 161.13 / 279 ms | 118.29 / 336 ms |

The run checksum-verified 14,720 GET responses and 248 final acknowledged PUT
slots. Filesystem inspection found 249 `PLAIN` manifests, 249 `WHOLE_OBJECT`
references and payloads, zero EC layouts, zero chunk payloads, and zero temporary
files. It verified 26,326 tamper-evident audit decisions (7,925,392 bytes) before
removing the audit, credentials, key material, and payload root.

Observed heap reached 366,328,832 bytes and returned to 44,570,624 bytes after
GC; sampled process RSS reached 907,874,304 bytes. The RSS value has no cgroup
denominator and is not a sizing result. The lower later-phase rates are visible,
not normalized away. They captured an implementation that reread the complete growing
audit file and forced every append to disk even though no product requirement asked
for that barrier. ADR 0062 removes both behaviors; these numbers are not a baseline for
the corrected implementation.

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
