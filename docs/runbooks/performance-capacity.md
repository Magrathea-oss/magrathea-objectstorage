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
in-memory test fallback. ADR 0062 forbids per-event synchronization; ADR 0063 introduced
a finite named audit writer, and ADR 0092 supersedes it with a finite reactive FIFO plus one
provider-owned asynchronous channel. ADR 0066 authenticates the declared exact
hash and streams known-length normal object PUT DataBuffers through incremental actual-body
SHA-256 instead of caching a complete authentication replay body. The runtime audit is
integrity-checked, counted, and removed rather than copied into evidence.

After a ten-second warm-up, the runner executes two deterministic twelve-second
closed-loop repetitions of one-MiB PutObject and cache-hot GetObject at concurrency
1, 4, 8, and 16. Each phase records operation and byte rates, p50/p95/p99/maximum
latency, process CPU/I/O observations, heap, and RSS. It checks every GET body,
samples every final acknowledged PUT slot, and inspects committed manifests and
physical namespaces before cleanup. Accepted evidence requires only `PLAIN` /
`WHOLE_OBJECT` references, zero EC layouts, zero chunk payloads, and zero temporary
artifacts. ADR 0065 now prepares one checksum-verified `CommittedManifestSnapshot` containing
manifest plus optional COMPRESS/CRYPT inverse descriptors and one deferred ordinary handle per
artifact before response commitment; the response does not repeat manifest, inverse-metadata, or
artifact-metadata lookup. ADR 0068/0069 fill response-native buffers from deferred
asynchronous file channels without intermediate full-block arrays or conversion copies.
ADR 0067 explicitly disables the scenario-only Phase 3 event recorder in this child and
records that isolation state in the result manifest.

Runtime credentials, local key material, and the inspected payload root are removed
before evidence publication. No container/cgroup memory or CPU limit is applied in
this mode: `-Xmx512m` and `-XX:ActiveProcessorCount=4` constrain JVM configuration,
while RSS is an observation only. The result is a loopback closed-loop
characterization; it is not saturation proof, a cold-read result, production sizing
guidance, or a comparative benchmark.

> **Superseded evidence warning:** every no-EC packet before ADR 0067 installed a
> scenario-only copy-on-write read observer. All pre-ADR 0067 values below are retained
> only for historical traceability. Their GET, aggregate, heap/RSS, and cross-run
> interpretation must not be used as product-performance evidence.

#### ADR 0063 reactive-hot-path observation recorded on 2026-08-09

Clean revision `e1d89c64e3b93b771f1cb47d0b8145dde3d820d5` passed the selected
Cucumber scenario in 213.4 seconds and the 16-module focused reactor in 3:40.
The 16 measured phases completed 28,158 one-MiB operations (27.498 GiB) with
zero unexpected responses, timeouts, admission rejections, or corruptions. Because
each operation transfers exactly one MiB, operations/s and MiB/s are numerically
equal in this run.

| Operation | Concurrency | Repetition 1: MiB/s / p99 | Repetition 2: MiB/s / p99 |
|---|---:|---:|---:|
| cache-hot GET | 1 | 244.02 / 25 ms | 77.60 / 65 ms |
| cache-hot GET | 4 | 237.25 / 46 ms | 117.20 / 72 ms |
| cache-hot GET | 8 | 199.83 / 81 ms | 123.32 / 124 ms |
| cache-hot GET | 16 | 147.57 / 207 ms | 133.74 / 229 ms |
| PUT | 1 | 74.00 / 19 ms | 48.30 / 27 ms |
| PUT | 4 | 166.04 / 31 ms | 115.14 / 49 ms |
| PUT | 8 | 210.99 / 56 ms | 128.37 / 78 ms |
| PUT | 16 | 174.84 / 114 ms | 140.94 / 139 ms |

The run checksum-verified 20,467 GET responses and 248 final acknowledged PUT
slots. Filesystem inspection found 249 `PLAIN` manifests, 249 `WHOLE_OBJECT`
references and payloads, zero EC layouts, zero chunk payloads, and zero temporary
files. It verified 34,350 buffered file-backed tamper-evident audit decisions
(10,320,848 bytes) before removing the audit, credentials, key material, and payload
root.

Observed heap reached 529,471,488 bytes (98.62% of `-Xmx512m`) and returned to
51,212,288 bytes after GC; sampled process RSS reached 870,113,280 bytes. RSS has
no cgroup denominator, and the transient near-Xmx heap peak is a risk rather than
headroom. Substantial ordered-phase variation remains: concurrency-1 GET moved from
244.02 to 77.60 MiB/s. The test reverses operation and concurrency order in
repetition two, so one run cannot isolate the cause or establish steady-state
throughput.

The preceding ADR 0062 run completed 27,731 operations; ADR 0063 completed 28,158
(+1.5%) in the same configured phase durations. Several first-repetition PUT/GET
points improved while later points were mixed. This single before/after observation
shows that request-time security file I/O and duplicate plain-PUT measurement were
not the dominant residual bottleneck; it is not statistically repeated or usable as
a MinIO comparison.

The first RED execution also exposed a concurrent reachability-scan race: GC could
walk a reference temp name while atomic publication consumed it, returning HTTP 500.
Reference mutation now shares a lifecycle read lock and live-manifest reachability
takes the exclusive lock; successful moves no longer perform a second temp delete.
The concurrent reference-store regression and the clean S3 curve both pass.

#### ADR 0064 bounded-reclamation observation recorded on 2026-08-09

Clean revision `93055dea370f434608acc1290c30507bc3646ce6` passed the selected
Cucumber scenario in 213.5 seconds and the 16-module focused reactor in 3:40. The
16 phases completed 34,335 one-MiB operations (33.530 GiB), with zero unexpected
responses, timeouts, admission rejections, or corruptions.

| Operation | Concurrency | Repetition 1: MiB/s / p99 | Repetition 2: MiB/s / p99 |
|---|---:|---:|---:|
| cache-hot GET | 1 | 260.91 / 23 ms | 79.41 / 60 ms |
| cache-hot GET | 4 | 236.20 / 47 ms | 92.01 / 147 ms |
| cache-hot GET | 8 | 198.48 / 76 ms | 130.60 / 116 ms |
| cache-hot GET | 16 | 146.99 / 207 ms | 140.19 / 206 ms |
| PUT | 1 | 81.85 / 18 ms | 86.60 / 15 ms |
| PUT | 4 | 213.07 / 24 ms | 226.50 / 23 ms |
| PUT | 8 | 238.14 / 52 ms | 244.55 / 49 ms |
| PUT | 16 | 238.84 / 110 ms | 239.73 / 109 ms |

The run checksum-verified 20,385 GET bodies and 248 final acknowledged PUT slots,
inspected 249 manifests / whole-object references / payloads with zero EC layouts,
chunks, or temporary files, and verified 40,484 audit decisions / 12,223,644 bytes.
Observed heap reached 499,456,000 bytes (93.03% of `-Xmx512m`) and returned to
51,243,008 bytes after GC; sampled RSS reached 884,133,888 bytes without a cgroup
limit. Runtime credentials, key material, audit, payload root, and the empty runtime
directory were removed.

Against the immediately preceding ADR 0063 observation, all eight matched PUT
points improved by 10.6% to 96.7% and all eight PUT p99 values decreased. GET was
mixed from -21.5% to +6.9%, including a slower repetition-2 concurrency-4 point.
Total operations increased from 28,158 to 34,335 (+21.9%), but this is one ordered
before/after pair: it supports the expected removal of namespace amplification and
does not establish statistical causality, saturation throughput, or competitive
performance.

The ADR 0064 result was bound by SHA-256
`ddd916119f6ef292c95d105025c89aadb58aba6c1cf7c46e726277bdfc7d7b58` before
the current evidence path advanced to ADR 0065.

#### ADR 0065 prepared-read observation recorded on 2026-08-09

Clean revision `c90e46eeaece8365a2991883557ff85276879502` passed the selected
Cucumber scenario in 213.2 seconds and the focused reactor in 3:39. The 16 phases
completed 33,111 one-MiB operations (32.335 GiB), with zero unexpected responses,
timeouts, admission rejections, or corruptions.

| Operation | Concurrency | Repetition 1: MiB/s / p99 | Repetition 2: MiB/s / p99 |
|---|---:|---:|---:|
| cache-hot GET | 1 | 233.46 / 31 ms | 72.35 / 70 ms |
| cache-hot GET | 4 | 217.31 / 53 ms | 123.85 / 73 ms |
| cache-hot GET | 8 | 188.97 / 89 ms | 130.69 / 116 ms |
| cache-hot GET | 16 | 132.46 / 259 ms | 143.89 / 212 ms |
| PUT | 1 | 81.43 / 19 ms | 83.52 / 16 ms |
| PUT | 4 | 180.44 / 32 ms | 220.70 / 23 ms |
| PUT | 8 | 228.86 / 55 ms | 244.60 / 50 ms |
| PUT | 16 | 229.81 / 113 ms | 241.05 / 109 ms |

The run checksum-verified 20,250 GET bodies including warm-up and 248 final PUT
slots, inspected 249 manifests / whole-object references / payloads with zero EC
layouts, chunks, or temporary files, and verified 39,710 audit decisions /
11,985,880 bytes. Heap reached 459,848,704 bytes (85.65% of `-Xmx512m`) and
returned to 51,131,392 bytes after GC; sampled RSS reached 880,455,680 bytes without
a cgroup limit. Runtime credentials, key material, audit, payload root, and the empty
runtime directory were removed.

Against ADR 0064, matched GET rates moved from -10.5% to +34.6%, PUT from -15.3%
to +0.6%, and total operations fell from 34,335 to 33,111 (-3.6%). The lower sampled
heap peak (-7.9%) is likewise one observation. This run provides no throughput or
allocation attribution to prepared reads; it retains the deterministic removal of a
duplicate metadata plan while exposing that residual CPU/copy work dominates this
curve.

The ADR 0065 result was bound by SHA-256
`24f9196e179aaa3585ad6a3a58b73d4063127fa566f2720f889e73e796934ab2` before
the current evidence path advanced to ADR 0066.

#### ADR 0066 single-pass exact-PUT observation recorded on 2026-08-09

Clean revision `c522651c6d81a1d2295bbce23f0c4d6c47f670dc` passed the selected
Cucumber scenario in 213.5 seconds and the focused reactor in 3:40. The 16 phases
completed 35,358 one-MiB operations (34.529 GiB), with zero unexpected responses,
timeouts, admission rejections, or corruptions.

| Operation | Concurrency | Repetition 1: MiB/s / p99 | Repetition 2: MiB/s / p99 |
|---|---:|---:|---:|
| cache-hot GET | 1 | 227.71 / 33 ms | 84.34 / 61 ms |
| cache-hot GET | 4 | 218.30 / 55 ms | 123.62 / 70 ms |
| cache-hot GET | 8 | 188.87 / 87 ms | 131.74 / 113 ms |
| cache-hot GET | 16 | 135.74 / 233 ms | 144.62 / 226 ms |
| PUT | 1 | 90.51 / 16 ms | 92.18 / 14 ms |
| PUT | 4 | 242.58 / 22 ms | 246.83 / 21 ms |
| PUT | 8 | 255.97 / 49 ms | 248.96 / 56 ms |
| PUT | 16 | 256.91 / 102 ms | 251.44 / 104 ms |

The run checksum-verified 20,456 GET bodies including warm-up and 248 final PUT
slots, inspected 249 manifests / whole-object references / payloads with zero EC
layouts, chunks, or temporary files, and verified 42,133 audit decisions /
12,733,710 bytes. Heap reached 512,102,400 bytes (95.39% of `-Xmx512m`) and
returned to 51,212,288 bytes after GC; sampled RSS reached 1,020,760,064 bytes
without a cgroup limit. Runtime credentials, key material, audit, payload root, and
the empty runtime directory were removed.

At the time, matched PUT rates were reported as higher than ADR 0064/0065 and GET remained
mixed. ADR 0067 withdraws that performance attribution because read-observer allocation and
GC could affect the ordered process phases. The semantic single-pass verification evidence
remains valid.

The historical ADR 0066 result was bound by SHA-256
`0ef8526c356912a9eec663660334e4d5ab48a58758a2474094abc83268c4a58c` before
the current evidence path advanced to ADR 0067.

#### ADR 0067 isolated-observer baseline recorded on 2026-08-09

Clean revision `b7ce6857a9715a948a81fef59a47d7c78475a970` passed the selected
Cucumber scenario in 212.4 seconds and the focused reactor in 3:39. The child explicitly
recorded `scenarioEventRecorderEnabled=false`. The 16 phases completed 277,872 one-MiB
operations (271.359 GiB), with zero unexpected responses, timeouts, admission rejections,
or corruptions.

| Operation | Concurrency | Repetition 1: MiB/s / p99 | Repetition 2: MiB/s / p99 |
|---|---:|---:|---:|
| cache-hot GET | 1 | 677.83 / 2 ms | 732.58 / 1 ms |
| cache-hot GET | 4 | 2,410.69 / 2 ms | 2,561.97 / 1 ms |
| cache-hot GET | 8 | 3,329.52 / 3 ms | 3,570.29 / 3 ms |
| cache-hot GET | 16 | 4,065.89 / 5 ms | 4,104.50 / 5 ms |
| PUT | 1 | 89.59 / 14 ms | 93.85 / 14 ms |
| PUT | 4 | 220.62 / 24 ms | 251.58 / 21 ms |
| PUT | 8 | 253.22 / 49 ms | 255.51 / 57 ms |
| PUT | 16 | 252.92 / 103 ms | 255.57 / 105 ms |

The run checksum-verified 263,728 GET bodies including warm-up and 248 final PUT slots,
inspected 249 manifests / whole-object references / payloads with zero EC layouts, chunks,
or temporary files, and verified 285,030 audit decisions / 84,138,436 bytes. Heap reached
174,401,536 bytes (32.48% of `-Xmx512m`) and returned to 28,805,120 bytes after GC;
sampled RSS reached 813,576,192 bytes without a cgroup limit. Runtime credentials, key
material, audit, payload root, and the empty runtime directory were removed.

No numerical product improvement is calculated against the contaminated historical
packets. This is the first isolated cache-hot loopback baseline, not saturation, cold-read,
disk-media, sizing, statistical, causal, or competitive evidence. Corrected diagnostic
profiling identified the filesystem byte array and response conversion copy as the principal
sampled GET allocation boundary; the raw JFR is not published because it can capture process
arguments and environment values.

The historical ADR 0067 result was bound by SHA-256
`6f1244481591a85db1aab5ca0181c6ed3b6bbffffeb0327c9f7d9413b4b122a2` before
the current evidence path advanced to ADR 0068.

#### ADR 0068 response-native local GET observation recorded on 2026-08-09

Clean revision `bd03973d0a3b9dff61c1551d4780b990b2c50f78` passed the selected
Cucumber scenario in 213.0 seconds and the focused reactor in 3:39. The child recorded
`scenarioEventRecorderEnabled=false`. The 16 phases completed 221,643 one-MiB operations
(216.448 GiB), with zero unexpected responses, timeouts, admission rejections, or
corruptions.

| Operation | Concurrency | Repetition 1: MiB/s / p99 | Repetition 2: MiB/s / p99 |
|---|---:|---:|---:|
| cache-hot GET | 1 | 773.11 / 1 ms | 783.84 / 1 ms |
| cache-hot GET | 4 | 2,108.39 / 9 ms | 2,137.80 / 3 ms |
| cache-hot GET | 8 | 1,616.78 / 18 ms | 2,884.06 / 4 ms |
| cache-hot GET | 16 | 3,223.09 / 7 ms | 3,353.62 / 7 ms |
| PUT | 1 | 86.67 / 16 ms | 89.27 / 14 ms |
| PUT | 4 | 226.03 / 24 ms | 223.00 / 25 ms |
| PUT | 8 | 244.90 / 72 ms | 229.48 / 54 ms |
| PUT | 16 | 236.24 / 114 ms | 229.10 / 117 ms |

The run checksum-verified 207,430 GET bodies including warm-up and 248 final PUT slots,
inspected 249 manifests / whole-object references / payloads with zero EC layouts, chunks,
or temporary files, and verified 227,527 audit decisions / 67,213,510 bytes. Heap reached
152,704,000 bytes (28.44% of `-Xmx512m`) and returned to 28,760,064 bytes after GC;
sampled RSS reached 689,188,864 bytes without a cgroup limit. Runtime credentials, key
material, audit, payload root, and the empty runtime directory were removed.

Total operations fell 20.2% versus ADR 0067 and matched GET moved -51.4% to +14.1%, so no
throughput improvement is attributed. The lower heap/RSS samples are also one ordered
observation, not a causal memory claim. A separate diagnostic JFR no longer contained the
response conversion allocation site: sample-weighted allocation moved from 611.5 GB to
355.8 GB and observed GC count from 4,818 to 3,575, leaving the filesystem array at 73.22%.
These estimates are directional architecture evidence, not exact allocation totals or a
statistical comparison; raw recordings are not published.

The historical ADR 0068 result was bound by SHA-256
`f73e4e1987b870e0e6d7798477b81136ad73e5d8c5a17c3c552902587b242d24` before
the current evidence path advanced to ADR 0069.

#### ADR 0069 direct asynchronous local GET observation recorded on 2026-08-09

Clean revision `4a57368f32fe829dbf9a64c7ca53448c98c7ce2c` passed the selected
Cucumber scenario in 212.5 seconds and the focused reactor in 3:39. The child recorded
`scenarioEventRecorderEnabled=false`, four filesystem reader threads, and queue capacity
128. The 16 phases completed 226,097 one-MiB operations (220.798 GiB), with zero unexpected
responses, timeouts, admission rejections, or corruptions.

| Operation | Concurrency | Repetition 1: MiB/s / p99 | Repetition 2: MiB/s / p99 |
|---|---:|---:|---:|
| cache-hot GET | 1 | 722.77 / 2 ms | 825.48 / 1 ms |
| cache-hot GET | 4 | 2,627.82 / 1 ms | 2,514.63 / 1 ms |
| cache-hot GET | 8 | 2,367.97 / 4 ms | 2,677.41 / 4 ms |
| cache-hot GET | 16 | 2,297.36 / 13 ms | 3,189.02 / 7 ms |
| PUT | 1 | 69.18 / 20 ms | 89.10 / 14 ms |
| PUT | 4 | 204.00 / 27 ms | 238.35 / 22 ms |
| PUT | 8 | 249.05 / 52 ms | 248.30 / 52 ms |
| PUT | 16 | 251.79 / 106 ms | 244.98 / 117 ms |

The run checksum-verified 213,301 GET bodies including warm-up and 248 final PUT slots,
inspected 249 manifests / whole-object references / payloads with zero EC layouts, chunks,
or temporary files, and verified 233,775 audit decisions / 69,056,386 bytes. Heap reached
108,789,760 bytes (20.26% of `-Xmx512m`) and returned to 29,003,776 bytes after GC;
sampled RSS reached 683,196,416 bytes without a cgroup limit. Runtime credentials, key
material, audit, payload root, and the empty runtime directory were removed.

Total operations moved +2.0% versus ADR 0068 and matched GET moved -28.7% to +46.5%, so no
throughput or causal memory improvement is attributed. A separate diagnostic JFR no longer
contained either complete-block payload allocation site: sample-weighted allocation moved
from 355.8 GB to 99.4 GB (-72.1%) and observed GC count from 3,575 to 1,317 (-63.2%). All
four named `storage-file-reader-*` workers were visible. These estimates are directional
architecture evidence, not exact allocation totals or a statistical comparison; raw
recordings are not published.

The historical ADR 0069 result was bound by SHA-256
`d46951ca8d5674f1b73a1a95efa30b61e6ead23f196814f2e94ad563f2cb8b11` before
the current evidence path advanced to ADR 0070.

#### ADR 0070 strict local publication observation recorded on 2026-08-09

Clean revision `dc982e2bb130d2157449d8cdfcfa12f6402de046` passed the selected
Cucumber scenario in 212.1 seconds and the focused reactor in 3:38. The child retained the
same exact no-EC mode and completed 275,360 one-MiB operations (268.906 GiB), with zero
unexpected responses, timeouts, admission rejections, or corruptions.

| Operation | Concurrency | Repetition 1: MiB/s / p99 | Repetition 2: MiB/s / p99 |
|---|---:|---:|---:|
| cache-hot GET | 1 | 819.76 / 1 ms | 837.09 / 1 ms |
| cache-hot GET | 4 | 2,612.14 / 1 ms | 2,699.11 / 1 ms |
| cache-hot GET | 8 | 3,520.90 / 3 ms | 3,687.17 / 3 ms |
| cache-hot GET | 16 | 3,915.37 / 5 ms | 4,045.08 / 5 ms |
| PUT | 1 | 49.37 / 27 ms | 46.80 / 30 ms |
| PUT | 4 | 116.85 / 45 ms | 99.73 / 64 ms |
| PUT | 8 | 119.67 / 96 ms | 116.74 / 108 ms |
| PUT | 16 | 118.51 / 237 ms | 113.11 / 252 ms |

The run checksum-verified 273,046 GET bodies including warm-up and 248 final PUT slots,
inspected 249 manifests / whole-object references / payloads with zero EC layouts, chunks,
or temporary files, and verified 283,255 audit decisions / 83,439,038 bytes. Heap reached
110,760,960 bytes (20.63% of `-Xmx512m`) and returned to 28,923,904 bytes after GC;
sampled RSS reached 722,567,168 bytes without a cgroup limit. Runtime credentials, key
material, audit, payload root, and the empty runtime directory were removed.

Versus ADR 0069, all eight PUT observations moved -28.6% to -58.2% with higher p99, GET moved
-0.6% to +70.4%, and aggregate operations moved +21.8%. The PUT direction is consistent with
the newly required synchronous publication work, but this one ordered run provides neither a
causal magnitude nor a throughput distribution. Aggregate movement is especially misleading
because GET dominates operation count. Do not disable payload/manifest/reference/metadata
force operations to recover benchmark throughput.

The historical ADR 0070 result was bound by SHA-256
`0618c579aca21480381024a4546991fa4e554cd634d6a37c963bf888e8966ee7` before
the current evidence path advanced to ADR 0071.

#### ADR 0071 process-local capacity reservation observation recorded on 2026-08-09

Clean revision `73c64dd100b99de28c2733c823577c8f2ded8919` passed the selected
Cucumber scenario in 212.0 seconds and the focused reactor in 3:38. The child retained the
same exact no-EC mode and completed 267,741 one-MiB operations (261.466 GiB), with zero
unexpected responses, timeouts, admission rejections, or corruptions.

| Operation | Concurrency | Repetition 1: MiB/s / p99 | Repetition 2: MiB/s / p99 |
|---|---:|---:|---:|
| cache-hot GET | 1 | 830.60 / 1 ms | 782.80 / 1 ms |
| cache-hot GET | 4 | 2,652.45 / 1 ms | 2,296.04 / 2 ms |
| cache-hot GET | 8 | 3,789.98 / 3 ms | 3,483.66 / 3 ms |
| cache-hot GET | 16 | 4,142.69 / 5 ms | 3,298.72 / 6 ms |
| PUT | 1 | 61.28 / 20 ms | 61.69 / 19 ms |
| PUT | 4 | 139.77 / 40 ms | 144.10 / 38 ms |
| PUT | 8 | 150.63 / 83 ms | 149.43 / 82 ms |
| PUT | 16 | 151.80 / 195 ms | 147.77 / 197 ms |

The run checksum-verified 263,040 GET bodies including warm-up and 248 final PUT slots,
inspected 249 manifests / whole-object references / payloads with zero EC layouts, chunks,
or temporary files, and verified 276,107 audit decisions / 81,383,258 bytes. Heap reached
105,190,400 bytes (19.59% of `-Xmx512m`) and returned to 29,031,424 bytes after GC;
sampled RSS reached 706,859,008 bytes without a cgroup limit. Runtime credentials, key
material, audit, payload root, and the empty runtime directory were removed.

Versus ADR 0070, every PUT observation moved +19.6% to +44.5% with lower p99, GET moved
-18.5% to +7.6%, and aggregate operations moved -2.8%. The PUT direction is consistent with
removing two forced capacity-ledger publications, but this one ordered run provides neither a
causal magnitude nor a throughput distribution. Required committed-capacity and ADR 0070
payload/manifest/reference durability remain enabled.

The current checksummed packet is under
`s3-reactive-api-adapter/target/ep6/results/single-node-no-ec-performance/`.
`result.json` is SHA-256
`731b9f0d6fbda007c85840d6c15b72a0615cbf965dfdfeb9a1b729450fb1e124`;
`evidence.sha256` has SHA-256
`064108a0ccf77ae5e6ef62f38e89fa376bee8ea1da746e280cb25331530b93ef` and verifies every
published file.

#### ADR 0072 reference-derived committed-capacity observation recorded on 2026-08-09

Clean revision `f8281243aebc57506e682e223c19329aa71109bb` passed the selected
scenario in 212.0 seconds and the focused reactor in 3:38. It completed 241,046 one-MiB
operations (235.396 GiB), with zero unexpected responses, timeouts, admission rejections, or
corruptions.

| Operation | Concurrency | Repetition 1: MiB/s / p99 | Repetition 2: MiB/s / p99 |
|---|---:|---:|---:|
| cache-hot GET | 1 | 638.16 / 2 ms | 846.99 / 1 ms |
| cache-hot GET | 4 | 1,601.48 / 3 ms | 2,738.84 / 1 ms |
| cache-hot GET | 8 | 2,542.04 / 4 ms | 3,650.11 / 3 ms |
| cache-hot GET | 16 | 3,265.24 / 6 ms | 3,777.94 / 5 ms |
| PUT | 1 | 61.45 / 21 ms | 68.03 / 18 ms |
| PUT | 4 | 138.94 / 43 ms | 151.51 / 37 ms |
| PUT | 8 | 144.49 / 90 ms | 150.77 / 88 ms |
| PUT | 16 | 138.76 / 239 ms | 146.39 / 212 ms |

The run checksum-verified 235,590 GET bodies including warm-up and 248 final PUT slots,
inspected 249 manifests / whole-object references / payloads with zero EC layouts, chunks,
or temporary files. Heap reached 106,718,208 bytes (19.88% of `-Xmx512m`) and returned
to 29,018,112 bytes after GC; sampled RSS reached 656,674,816 bytes without a cgroup limit.

Versus ADR 0071, PUT moved -8.6% to +10.3%, GET -39.6% to +19.3%, and aggregate
operations -10.0%. Removing the request-time capacity publication is deterministic work
elimination, but the observation has no consistent throughput direction and supplies no causal
magnitude.

The current `result.json` SHA-256 is
`d8bd3cc01102f6bd359777f700d856127b622e8c98c1aa3f2b8c7a8e03e498a0`;
`evidence.sha256` is
`7c5b9ba8366eaf30f37144f485f6cb83d1dc96f1e60084d1391f31e8dd599bb8`.
#### ADR 0073 fenced background-retirement observation recorded on 2026-08-09

The one-retirer candidate did not meet its 180-second convergence deadline and was rejected.
Clean four-retirer revision `ad44f5d22392bcea7904cacb544dfa9ee61bb673` passed the
selected scenario in 235.2 seconds and the focused reactor in 4:01. It completed 260,478
one-MiB operations (254.373 GiB), with zero unexpected responses, timeouts, admission
rejections, or corruptions.

| Operation | Concurrency | Repetition 1: MiB/s / p99 | Repetition 2: MiB/s / p99 |
|---|---:|---:|---:|
| cache-hot GET | 1 | 814.58 / 1 ms | 627.70 / 4 ms |
| cache-hot GET | 4 | 2,670.59 / 1 ms | 2,423.69 / 2 ms |
| cache-hot GET | 8 | 2,188.70 / 7 ms | 3,608.15 / 3 ms |
| cache-hot GET | 16 | 2,719.03 / 8 ms | 4,113.57 / 5 ms |
| PUT | 1 | 93.26 / 13 ms | 74.61 / 21 ms |
| PUT | 4 | 238.89 / 42 ms | 227.50 / 36 ms |
| PUT | 8 | 401.40 / 41 ms | 403.84 / 40 ms |
| PUT | 16 | 573.83 / 92 ms | 500.49 / 93 ms |

The run checksum-verified 237,488 GET bodies including warm-up and 248 final PUT slots.
After measured phases, four finite retirement workers reached exact 249-reference / 249-manifest /
249-payload representation with zero pending markers in 22,166 ms. Heap reached 99,910,656
bytes (18.61% of `-Xmx512m`) and returned to 30,487,552 bytes after GC; sampled RSS reached
701,161,472 bytes without a cgroup limit.

Versus ADR 0072, all eight PUT observations moved +9.7% to +313.5%, GET moved -25.9% to
+66.8%, and aggregate operations +8.1%. The consistent PUT direction is compatible with
removing acknowledgement-time global serialization, but this one ordered run provides neither
a causal magnitude nor a throughput distribution.

The current `result.json` SHA-256 is
`a078da46259f2a71d996e40d234c3d969a1274432aa91331c1e7a6955be97405`;
`evidence.sha256` is
`1b86cec583508a16f6914797dbf3ec8ab059ceee1d1991ed4a087ef122330779`.
No MinIO ratio is published until both products run the same pinned-image, filesystem, SigV4,
payload, concurrency, warm-up, and phase-order harness under the host-unrestricted condition
required by ADR 0109: no imposed CPU, memory, swap, PID, heap, collector, or active-processor
ceiling on either product, each product's effective runtime policy recorded, and no foreign
CPU-active process during a measured phase. ADR 0074's equal 4-CPU / 768 MiB / 512-PID envelope is
retained as a bounded-behavior characterization per product; ratios measured under it are labelled
constrained-envelope observations and are not product efficiency, because a memory ceiling drives
the JVM's container-derived maximum heap and collector choice without an equal effect on the Go
runtime.

The interference sampler is part of the harness contract, not an operator note. Its TSV must declare a
`foreignProcesses` column and, in every sample, name each CPU-active process that is not the product
under test, its client, or the harness as `name=pid=cpuPercent` entries separated by `;`, with an
empty cell when nothing foreign is CPU-active. The runner rejects a file without the naming column,
rejects malformed or non-positive CPU entries, and records every sample with its epoch milliseconds
beside the phase windows that the cgroup phase observer now records, so a contaminated phase is
identified from the evidence rather than argued after the fact. Historical packets whose sampler
recorded only a count stay in the evidence reports and cannot satisfy the current contract.

### Interference sampler and the comparison of record

Start the sampler before the measured run and stop it afterwards. The runner consumes its TSV
through `-Dmatched.host-interference-file` and rejects the file unless the header declares
`foreignProcesses`, so the sampler is a harness input, not an operator note:

```bash
python3 scripts/ka6_host_interference_sampler.py \
  --output /tmp/ka6-host-interference.tsv --interval 5 --duration 1500 &
SAMPLER_PID=$!
mvn -B --no-transfer-progress -Pka6-host-unrestricted-put-abba \
  -pl s3-reactive-api-adapter -am \
  -Dtest=HostUnrestrictedPutAbbaCucumberIT \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dmatched.host-interference-file=/tmp/ka6-host-interference.tsv \
  -Dmatched.unbounded-resources=true -Dmatched.put-only=true \
  -Dmatched.unique-put-keys=true test
kill $SAMPLER_PID
```

The ABBA profile runs both pairs (`magrathea-first`, then `minio-first`) inside one execution, so a
single sampler file must span the whole window; that is why each sample carries epoch milliseconds
and each measured phase records its own start and end window. The sampler measures a utime+stime
delta over the interval rather than `ps %CPU`, names each CPU-active foreign process as
`name=pid=cpuPercent`, and excludes only the product containers (`magrathea-matched-performance`,
`minio-matched-performance`), the container runtime, kernel worker threads, and the sampler's own
process tree together with the Maven/Surefire client. It does not judge significance; the runner
vetoes. A duration of 1500 seconds covers the ten-second warm-up plus three twelve-second
repetitions at four concurrencies for two products in two pairs, with startup, deferred integrity
reads, and cleanup.

The naming scope is userland. A kernel worker thread — a direct descendant of `kthreadd`, which is how
the sampler classifies one — is machine-level CPU accounting that acts identically on both products, so
it is not a foreign workload and is not named; `napi/<iface>`, `kcompactd<N>`, `kworker/<cpu>:<id>`,
`ksmd`, and `jbd2/*` therefore never appear in the naming column. Everything else that consumes CPU is
named, including operating-system services, desktop services, and tracing agents. A host whose only remaining CPU
consumers are kernel threads is clean by definition, but that is not the eligibility test: on a
general-purpose host some userland process always ticks, and a rule that voids a phase for 0.4
percent of one core voids every phase on every host that also serves a person.

Eligibility is therefore decided by *materiality*, declared in the requirement text before any
observation and measured twice: a ninety-second preflight sampler run on the candidate host, and the
per-phase windows recorded during the run itself. A phase is invalidated when one named foreign
process reaches at least half of one CPU core in a sample overlapping either product window, or when
the named foreign total averages at least one whole core across the phase; wins, the geometric mean
and the exact sign probability are then computed over surviving observations only. The observed `.161` preflight at revision `67a83f89` named `accounts-daemon`,
`rtkit-daemon`, `xdg-desktop-por…`, `cosmic-settings`, `wpa_supplicant`, `pop-system-upda`,
`system76-power`, `system76-scheduler` and its child `execsnoop-bpfcc` in thirty of thirty
three-second samples with the project containers and `llama-router` stopped — `30/30`, not `0/30`.
`execsnoop-bpfcc` runs as root for weeks under `com.system76.Scheduler.service` and traces every
`execve`, so it contaminates timing as well as naming itself. Two harness defects were found the same
way and are worth checking before trusting any older packet: `docker ps` needs the `{{.ID}}` template
on Docker 29, and the sampler must resolve each product container's init pid and process subtree,
because a private cgroup namespace hides the container id from `/proc/<pid>/cgroup`. If either fails,
the measured product itself is named as foreign interference and every phase is voided for a reason
unrelated to measurement; the sampler now reports such a failed daemon query on stderr instead of
silently emitting an empty naming column. On a general-purpose desktop image that
residue is unavoidable, which is why the bar is materiality and not absence: the first admissible
comparison of record ran on `.161` with `llama-router`, Prometheus, Grafana and the desktop session
all left running, recorded background interference between 0.2 and 0.6 percent of one core, and still
produced twenty-four interference-valid observations because nothing material competed with either
product. A preflight that names daemons at sub-percent load therefore does not block the window; a
preflight that names a process at tens of percent of a core does, and so does any phase window that
later contains one.

The host gate is `systemctl --user is-active llama-router.service` together with
`pgrep -c llama-server`, because that unit lives in the user manager: a system-manager query that
reports `inactive` while two `llama-server` processes exist is not a valid preflight. Long-lived
third-party containers must also be absent or provably CPU-idle for the whole window — under ADR
0109 a named CPU-active foreign process inside any product phase window vetoes the paired
observation, and a vetoed observation makes the predeclared criterion unsatisfiable rather than
merely weaker.

### Pinned same-host MinIO comparison (KA-6 opt-in)

This is an invasive load test. Run it only on a designated test host (`192.168.5.157` or
`192.168.5.161`), never on the development machine. Use clean source, Docker/cgroup v2, Java 21,
and Maven 3.9.16. On a fresh Docker host, pre-pull and inspect the two exact image digests before
starting. A valid result discovers 14 Cucumber examples, executes 2, skips 12 by tag, and publishes
checksummed evidence; a zero-test `BUILD SUCCESS` is invalid.

```bash
docker pull quay.io/minio/minio@sha256:a1ea29fa28355559ef137d71fc570e508a214ec84ff8083e39bc5428980b015e
docker pull public.ecr.aws/docker/library/eclipse-temurin@sha256:d2b9f8f12212cadcfdf889461531784e8fd097feade954d65b31ee7a71c473ec

JAVA_HOME=/usr/lib/jvm/java-21-openjdk \
  mvn -B --no-transfer-progress \
  -Pka6-matched-minio-comparison \
  -pl s3-reactive-api-adapter -am \
  -Dtest=MatchedMinioComparisonCucumberIT \
  -Dsurefire.failIfNoSpecifiedTests=false test
```

The profile runs current Magrathea and pinned MinIO sequentially in host-network containers.
Each receives exactly 4 CPUs, 768 MiB memory/swap ceiling, and 512 PIDs; both use one transient
bucket-scoped SigV4 credential, compiled client, deterministic payload set, warm-up, phase order,
and integrity checks. Magrathea uses `PLAIN`, replication 1 and no EC; MinIO uses one standalone
drive and parity zero. The local host-network fallback is mandatory on this kernel because `veth`
creation is unavailable and is applied identically to both products.

Evidence is written to `target/ka6/results/matched-minio-comparison/`. Publish only ratios pairing
the same operation, repetition, and concurrency. Clean revision `f84ffdc` passed with 249,551
Magrathea and 327,003 MinIO operations, zero failures/corruptions/OOMs/restarts, exact physical
representation, PUT ratios 1.553–2.999, and GET ratios 0.905–1.807. Result SHA-256 is
`006b6a37e61825c1d67db6ecec5799ad94a5113d45ccda57f377f20b5c30786b`; evidence-manifest SHA-256
is `3ad564b6fc2cbe65a09753bb5722d85895466ced1662082eaa3aa09837c464fa`. Public MinIO numbers and
the earlier provisional local diagnostic are not evidence for this gate.

The clean ADR 0075 follow-up at revision `800e017` also passed with zero failures and exact
convergence, but movement was inconsistent: 241,983 Magrathea versus 330,537 MinIO operations,
PUT ratios 1.817–3.978, and GET ratios 0.907–1.769. Result SHA-256 was
`269aceed8e262701d11a12407ade58f584762707899b23564799a5070e41e5ff`; evidence-manifest SHA-256
was `0b7793ea795e686e95634a5fbecf1eabff27ffad103571944f71909391a35a99`. Do not attribute a
single-run magnitude to marker removal.

A separate 185-second profiling-only Magrathea run at `d4909df` was deliberately blocked from
evidence publication. It observed 1,228 threshold-crossing `FileForce` events, 10.700 seconds of
slow manifest-directory force, 10.678 seconds of slow payload-directory force, 40.4 seconds of
cgroup throttling, 2,093 garbage collections, and 67.867 GiB sampled allocation weight. ADR 0076
addresses only concurrent directory-force storms. The raw JFR is transient and must be deleted
after sanitized aggregates are recorded.

Clean ADR 0076 revision `6669cb6` passed with 237,999 Magrathea and 268,705 MinIO operations,
zero failures, exact 105-ms convergence, PUT ratios 1.547–3.480, and GET ratios 0.781–1.189.
Both Magrathea concurrency-8 PUT phases improved to 321.32/323.82 MiB/s and 320/364 ms p99,
but other phase/aggregate movement remained mixed. Result SHA-256 was
`3d8f1b12f87528f7346240c32594f4cd189eab17acab5921d5237069b9ffcb6c`; evidence-manifest SHA-256
was `c272b66e59db2532c7d465e799001057b1153544282032e87febe0f6081aadd4`. Treat the movement as
directional only.

Clean ADR 0077 revision `1cb00f0` passed with zero failures, zero per-version object-index files,
and exact 10-ms physical convergence. Magrathea completed 236,816 operations / 231.266 GiB and
MinIO 300,850 / 293.799 GiB. PUT observations (`MiB/s / p99 ms`) were:

| Concurrency | Magrathea repetition 1 | Magrathea repetition 2 | MinIO repetition 1 | MinIO repetition 2 |
|---:|---:|---:|---:|---:|
| 1 | 93.51 / 14 | 92.92 / 15 | 170.11 / 7 | 168.85 / 7 |
| 4 | 250.22 / 22 | 256.39 / 21 | 495.34 / 12 | 525.73 / 10 |
| 8 | 355.26 / 56 | 349.36 / 73 | 659.83 / 20 | 981.44 / 11 |
| 16 | 392.99 / 455 | 382.53 / 510 | 727.70 / 57 | 766.24 / 64 |

Current PUT ratios are 1.817–2.809; GET ratios are 0.724–1.449. Versus initial matched revision
`f84ffdc`, all six concurrency-4/8/16 Magrathea rates improved 12.9–57.9% and p99 fell
22.0–91.5%. Result SHA-256 is
`f390ff57ff818e89b9002aa753ecebf9755c85eec067050178aa702e0a5896df`; evidence-manifest SHA-256
is `b17b479a8e51c51d681a94d917b131e2a91edb555aca8ee8b84809d0716b156d`. These are directional
single-pair observations, not isolated causal magnitudes.

ADR 0078 subsequently short-circuits safe-field hashing/span allocation when no recorder exists and
reuses finite low-cardinality Micrometer instruments. ADR 0079 extends the startup liveness scan
with committed sizes and removes the admission-time `referenceStore.find` that preceded the later
locked authoritative commit read. Their semantic, capacity, and restart gates pass. Two consecutive clean same-revision
(`343d3a6`) matched runs also pass with zero failures and exact 11-ms convergence:

| Run | Magrathea ops | MinIO ops | PUT ratio range | GET ratio range | Result SHA-256 | Evidence-manifest SHA-256 |
|---|---:|---:|---:|---:|---|---|
| 1 | 213,482 | 295,200 | 2.066–3.490 | 0.943–1.592 | `2ef5d15f5366354d7ac441b8aa4d13a1c5967906ff32f1b5c85190d211da6d62` | `474f98177c5290abda3b374e3408539b7adaaa011bad23b1245a6a63a5d36f5f` |
| 2 | 234,832 | 282,836 | 1.321–2.740 | 0.871–1.428 | `08e198c83e6d0efd66ac1cc6cde2dd56204f5089af1b91281ace28b83dba3517` | `79633c75c2e59f30ffc48a45f5451fe4683f78580749c978ebe5eea0af085e6d` |

Magrathea totals differed by 10.0% at one revision and individual phases moved more widely;
therefore do not assign either ADR an isolated throughput magnitude or use either pair as a new
universal baseline. The latest packet on disk is run 2.

ADR 0080 adds fail-closed reversed order and phase cgroup telemetry. Run the reverse pair with:

```bash
mvn -Pka6-matched-minio-comparison -pl s3-reactive-api-adapter -am \
  -Dmatched.product.order=minio-first \
  -Dtest=MatchedMinioComparisonCucumberIT \
  -Dsurefire.failIfNoSpecifiedTests=false test
```

Each `ProductResult.phaseResources` entry is keyed by the existing phase ID and records CPU-use,
throttling, block-read/write, memory, and PID boundary counters. These are whole-container deltas,
not method attribution or client CPU.

The first clean reversed packet at `f60520f` passes with 190,642 Magrathea / 305,137 MinIO
operations, PUT ratios 1.861–2.556, GET ratios 1.211–1.788, zero failures, and 32 phase records.
Across PUT phases, Magrathea records 7,645 CPU µs and 47.99 block writes per successful operation;
MinIO records 3,605 µs and 22.10 writes. Throttled time is similar (1,262 versus 1,244 µs/op) and
both concurrency-1 PUT phases report zero throttling. Treat boundary I/O as phase-correlated because
delayed filesystem writes can cross a boundary.

- Result SHA-256: `724e7f6c052dfd35462b9c1d4dc7d39d284b4e371eecba966007782f919d31af`
- Evidence-manifest SHA-256: `953de1b3a0eb5d1d261aacbde6bdae53d1ee2620124f508051b5df5582ef429d`

`REQ-PERF-026` is implemented and validated. Same-revision ABBA/randomized repetitions remain
necessary before product-order or causal interpretation.

ADR 0081 / `REQ-PERF-027` then removes three concrete close/reopen cycles: checksum sidecar,
manifest, and latest-reference temp bytes are fully written and `force(true)` is issued through that
same channel. No force barrier is removed or coalesced, and the payload's persisted SHA-256 reread
is unchanged. Focused, broad S3, and clean MinIO-first matched gates pass at `5b2cb12`. The packet records
233,917 Magrathea / 313,218 MinIO operations, PUT ratios 1.724–3.938, and GET ratios
0.901–1.841. Aggregate Magrathea PUT CPU changes from 7,645 to 7,482 µs/op versus the previous
reversed packet, while writes change from 47.99 to 51.66/op and repetitions move in opposite
directions; no CPU, I/O, or throughput magnitude is attributable.

- Result SHA-256: `7531b1ab56a8ec518a7b9b0b4717a338700303f2dc3ed79d2fb140b0d12ee646`
- Evidence-manifest SHA-256: `975f1da7e213720ab94d58ae8a88cd08b9fe200b327fb9b2fde4b915086173bc`

A profiling-only post-ADR-0081 run sampled 60.711 GiB allocation weight and 1,744 GCs in 185
seconds. `S3ReactiveAuthorizationManager.selectedResource` was the first application frame for
19.54% of allocation weight and 11.03% of execution samples. ADR 0082 / `REQ-PERF-028` preserves
route-owned IAM and sole `S3PathRouter` authority but shares one exchange-scoped route outcome
between authorization and dispatch and builds default message readers once. Focused and broad signed security gates pass. The clean MinIO-first packet at `a147dc7` records
216,661 Magrathea / 233,132 MinIO operations, PUT ratios 1.513–2.215, GET ratios 0.295–1.871,
and zero failures. A post-change profiling-only run records 54.160 GiB sampled allocation and
1,557 GCs versus 60.711 GiB / 1,744 immediately before (-10.8% / -10.7%); the previous
`selectedResource` and default-codec allocation signatures leave the reported top frames. Raw JFR
is deleted. Treat both profiling and throughput movement as directional, not isolated causal
magnitude.

- Result SHA-256: `e198942f3ca1b765dc887c0fd96d154ecb604a1e2136d44555092b9e7b35bdc0`
- Evidence-manifest SHA-256: `db5326ef48caba01bed90d3b6e832a0a45ed136b04e2bb7bfccaee30d4b27721`

The post-ADR-0082 profile then identifies manifest deserialization as the largest application
family: 7.226 GiB (13.34%) sampled allocation and 7.36% of execution samples, with
`Properties$LineReader` at 4.810 GiB. ADR 0083 / `REQ-PERF-029` retains the current file read and
SHA-256 verification but reuses a parsed immutable manifest only on a matching ID+verified checksum
in a fixed 1,024-slot direct map. Tamper/deletion, broad S3, and clean matched gates pass. The
`f4934f3` packet records 222,430 Magrathea / 279,862 MinIO operations, PUT ratios 1.414–3.036,
GET ratios 0.852–1.602, and zero failures. Post-change profiling records 39.967 GiB sampled
allocation / 1,150 GCs versus 54.160 GiB / 1,557 (-26.2% / -26.1%); manifest deserialize leaves
top frames and `Properties$LineReader` falls 83.6%. Raw JFR is deleted, and phase variability still
prevents a throughput magnitude claim.

- Result SHA-256: `f1ede090e4fc900ac72d122bc233e4ff22c8f840324a22e685f279187ddf9c1e`
- Evidence-manifest SHA-256: `a53f98ca3a4dcb0cb15e2bf90e6b4522e7197aa26bbe34adf1f4dc50f1be4f69`

After parse reuse, the profile still attributes 1.771 GiB to `String.encodeUTF8` and 2.791 GiB
to manifest checksum/find frames because cache hits decoded the complete file and encoded it again
for SHA-256. ADR 0084 / `REQ-PERF-030` hashes the exact byte prefix and constructs the whole
manifest String only on a verified cache miss. Integrity, broad S3, and clean matched gates pass.
The `ffada5c` packet records 222,139 Magrathea / 291,929 MinIO operations, PUT ratios
1.513–2.593, GET ratios 0.903–1.504, and zero failures. Profiling reduces
`String.encodeUTF8` 52.7% and manifest checksum/find allocation signatures 53.6%; whole-run
allocation/GC nevertheless rises from 39.967 GiB / 1,150 to 44.358 GiB / 1,276 under run
variation, so no total-allocation or throughput magnitude is claimed.

- Result SHA-256: `75dfbd491a912fe6b82975b1d000a4ec7adf13db0de8d5ca62bde701e557b106`
- Evidence-manifest SHA-256: `e67d31886cb2df92e296b0409307e287a9358ceedb7bdf06162cb4050c020d01`

The post-ADR-0084 profile identifies manifest serialization at 1.569 GiB allocation / 4.94% of
execution samples and reference serialization at 0.478 GiB, with `Properties.saveConvert`,
`store0`, and `BufferedWriter` visible. ADR 0085 / `REQ-PERF-031` emits sorted, fully escaped,
comment-free compatible Properties text through module-local writers; at that revision existing readers and
publication barriers remained. Compatibility, broad S3, and clean matched gates pass. The `5030305`
packet records 245,046 Magrathea / 321,288 MinIO operations, PUT ratios 1.680–2.750, GET ratios
0.857–1.691, and zero failures. Profiling reduces the serializer family 51.7% in sampled
allocation and 62.3% in execution samples; `saveConvert`, `store0`, and `BufferedWriter` leave top
frames. Whole-run allocation/GC moves -4.8%/-4.6%, but both products' operation totals move about
10% versus the prior pair, so no throughput magnitude is assigned.

- Result SHA-256: `f62078d211b11a4d4ecc9e92702b1b95c871ec2b5a553e37455f1642d92cd3a6`
- Evidence-manifest SHA-256: `cd6941a3fad000533d78b7ce7c691782b2196fe9fe53a497a3911a2399517e43`

ADR 0086 / `REQ-PERF-032` changes the current payload baseline after that packet. One
caller-owned `AsynchronousFileChannel` is composed through Spring `DataBufferUtils.write` with no
application `subscribe` or `subscribeOn`; completed/discarded buffers are released, persisted bytes
remain SHA-256 verified, and checksum-first/data-last rename retains runtime visibility. Local
payload/checksum file force and their parent-directory force are removed. This is Spring write
completion, not a power-loss durability claim. Focused write/fault/pooled-lifecycle tests pass
10/10, storage infrastructure 100/100, static Phase 3 19 applicable, broad WebTestClient 234,
signed AWS CLI 9+4, repository 40/40, and packaged normal restart 1/1.

The clean MinIO-first packet at `0d5ff5a` passes with 274,336 / 326,248 operations, PUT ratios
2.151–5.340, GET ratios 0.865–1.196, and zero request/integrity/OOM/restart failures. Average
PUT-correlated CPU is 7,640 / 3,592 microseconds per operation and block-write operations are
35.68 / 21.65. Compared with ADR 0085, GET phases improve enough to raise Magrathea's aggregate,
but no PUT phase improves and several high-concurrency phases regress materially. Do not attribute
a causal magnitude to one pair.

- Result SHA-256: `f173e1674c9fc874ccbcf68886a0fbe50360979295fa943215d7633754027c37`
- Evidence-manifest SHA-256: `6d31082c6ae2e12630f3b4387bcb7c921360e358b87999802de5267044ebe6b0`

A profiling-only ADR 0086 run then samples 66,330,287,368 bytes of allocation weight, including
21,527,965,320 bytes / 32.46% at `HeapByteBuffer.<init>` from the per-block Spring verification
reader. ADR 0087 / `REQ-PERF-033` replaces that reader with one reused 64 KiB ByteBuffer on one
caller-owned asynchronous channel while retaining exact length/SHA-256 gating. Storage
infrastructure 103/103, focused write/fault/pooled lifecycle 13/13, static Phase 3 20 applicable,
broad WebTestClient 234+9+7 applicable, signed AWS CLI 9+4, repository 40/40, and normal restart
1/1 pass.

The clean MinIO-first packet at `539330d` passes with 273,095 / 320,649 operations, zero
request/integrity/OOM/restart failures, exact 249-reference/manifest/payload convergence in 6 ms,
and complete cleanup/redaction. PUT ratios are 2.315–3.156, GET ratios 0.889–1.190, and Magrathea
PUT p99 231–781 ms. Average PUT-correlated CPU is 6,871 / 3,682 microseconds per operation and
block-write operations are 32.66 / 21.75 for Magrathea/MinIO. Versus ADR 0086, Magrathea PUT
phases move -9.2% to +74.6%, GET -3.1% to +0.7%, average PUT CPU -10.1%, and block-write
operations -8.5%; the mixed phase movement and one ordered pair prohibit a causal magnitude or
performance-improvement claim.

- Result SHA-256: `9bc28e1ea44747ab91bfffb499714124ccb4975a32fd987f76c732f680fd11bc`
- Evidence-manifest SHA-256: `8e89a830dd274e524dbf2e640536ecb3b62a7a55cedf57e5ea880ee12fbde911`

A separate 185-second profiling-only run is blocked from evidence publication by design. Sampled
allocation weight moves from 66,330,287,368 to 46,526,275,328 bytes, while
`HeapByteBuffer.<init>` moves from 21,527,965,320 bytes / 32.46% to 1,358,817,064 bytes / 2.92%
(-93.69% sampled weight). Its first application frame is the intended once-per-artifact
`AsynchronousChecksumReader` constructor. These sampled weights are directional rather than exact
allocation or isolated causal evidence. Both raw JFR recordings are deleted. `REQ-PERF-033` is
implemented and validated for this bounded allocation/lifecycle contract.

ADR 0088 / `REQ-PERF-034` next replaces request-time manifest `FileChannel` write/file force and
manifest-directory force with one caller-owned `AsynchronousFileChannel`, one reused ByteBuffer,
exact byte completion, and same-directory atomic visibility. Manifest atomic/integrity/lifecycle
12/12, storage 106/106, static Phase 3 21 applicable, broad WebTestClient 234+9+7, signed AWS CLI
9+4, repository 40/40, and normal restart 1/1 pass.

The clean MinIO-first packet at `988327b` passes with 279,428 / 328,562 operations, zero
request/integrity/OOM/restart failures, exact 249-reference/manifest/payload convergence in 7 ms,
and complete cleanup/redaction. PUT ratios are 1.964–4.425, GET ratios 0.865–1.169, and Magrathea
PUT p99 257–673 ms. Average PUT-correlated CPU is 7,295 / 3,573 microseconds per operation and
block-write operations are 29.59 / 21.45 for Magrathea/MinIO. Versus ADR 0087, seven Magrathea PUT
phases move +12.3% to +39.6%, one moves -32.7%, and GET moves +0.2% to +4.1%; CPU moves +6.2%,
block-write operations -9.4%, and throttled time +92.8%. One mixed pair establishes no causal or
general performance/resource improvement.

- Result SHA-256: `29b26196e126ed192dbc159553a13dfcad21d2f0f8b51ca9461365bfefaa445a`
- Evidence-manifest SHA-256: `ae39db5d44f45e0f52ca453dd99f2ae9312cfb099b0d85981f58d06b8d8114d6`

A separate 185-second profiling-only recording is blocked from publication by design. Manifest temp
files fall from 26 to zero among the reported top 60 force paths, confirming the targeted source
boundary. Total `jdk.FileForce` events nevertheless rise 547→764, manifest-directory events rise
147→184, sampled allocation weight rises 46,526,275,328→50,082,981,240 bytes, and GC events rise
1,341→1,443 under other-force/run variation. No aggregate force/allocation or causal throughput
reduction is claimed. Raw JFR is deleted. At that revision latest-reference and retirement force
were unchanged; `REQ-PERF-034` is implemented and validated only for its declared manifest slice.

Historical ADR 0089 / `REQ-PERF-035` replaced request-time latest-reference reread, blocking
`ReentrantLock`, global `boundedElastic` scheduling, temporary-file force, and parent-directory
force. ADR 0091 now supersedes its dedicated-executor decision; the following packet remains
revision-bound evidence only. One startup scan reconstructs exact current references; a bounded cancellation-aware reactive
lease serializes same-key mutation; one caller-owned asynchronous channel completes deterministic
bytes; and four lifecycle-owned workers plus a 256-task queue own unavoidable open/rename/delete/
cleanup calls. Focused lifecycle/concurrency 14/14, repository 39/39, static Phase 3 22 applicable,
shared WebTestClient 9+7, and shared AWS CLI 9+4 pass.

The exact source tree `b0a33d8c5c04daab77dd357040308bbd26567bcd` (local snapshot `8a98b5e`,
clean remote commit `d2619d5`) then passed the MinIO-first matched profile on the dedicated
`192.168.5.161` Ryzen AI 9 HX 370 host with ext4/NVMe, Docker 29.1.3, no background containers,
and the declared 4-CPU/768-MiB/512-PID envelope. The runner discovered 14 examples, executed 2,
skipped 12 by tag, and reported zero request/integrity/OOM/restart failures. Magrathea completed
122,155 operations and converged to exactly 249 references/manifests/payloads with no temporary or
pending files in 17 ms; MinIO completed 173,135 operations. PUT throughput was 66.03–228.80 MiB/s
for Magrathea and 119.90–769.70 MiB/s for MinIO, with MinIO/Magrathea ratios 1.182–4.046 and p99
ranges 290–900 ms versus 12–47 ms. GET ratios were 0.714–1.909. PUT-correlated CPU was 10,827
versus 3,842 microseconds per successful operation, while block-write operations were 9.97 versus
21.25; these are phase-correlated cgroup counters, not method attribution.

- Result SHA-256: `952f24e7937305785c4641d1487d778c8cbe1e7cac6d00978c614160011a3398`
- Evidence-manifest SHA-256: `77d19c64bb5d9efd4c8c8b4312a414989048fd996b2b1213f753592266776032`

The preceding ADR 0088 packet ran on a different host, and both products moved materially across
hosts. Therefore this packet characterizes the current Magrathea/MinIO gap but supplies no
cross-revision, causal, or general performance improvement. No JFR, cold-media, saturation, or
statistical packet was run. Multipart, capacity rejection/configuration, retirement, and other
metadata remain separate scopes.

ADR 0090 / `REQ-PERF-036` subsequently replaces exact signed PutObject verifier
`DataBuffer.toByteBuffer()` copies with scoped `readableByteBuffers()` component views. The same
storage-demanded buffers still contribute once to terminal SHA-256 verification without read-position
mutation or ownership transfer. Verifier 4/4, Phase 3 static 23 applicable, EP-1 services 19
applicable, WebTestClient 15/15, real AWS CLI 15/15, and clean matched gates pass.

The clean MinIO-first packet at source revision `8ec152d5478204506732dfc8c37daba315e2ad05`
passes 2 applicable scenarios with 12 tag-filtered and zero failures. It records 170,586 / 142,938
Magrathea/MinIO operations, exact convergence in 7 ms, PUT ratios 1.061–4.003, and GET ratios
0.498–0.830. Six of eight Magrathea PUT phases move +0.1% to +17.8% and two move
-2.2%/-4.9% versus the preceding same-host packet; changed MinIO totals and one ordered pair
prohibit a causal throughput magnitude.

- Result SHA-256: `c2d55dfaf0e4cac888d88db95fb6fce6c7a4e6901d29d298fd4f63ff9134aee2`
- Evidence-manifest SHA-256: `8ab70737aa2a3fc89d88e7906731e3909eb08c94a2bc2f33e163836573726501`

A separate 185-second profiling-only run reports no verifier-site owned `DirectByteBuffer` or
deallocator sample after the change. Read-only views, component arrays, digest scratch, and normal
reactive allocations remain. Whole-run sampled allocation and GC differ materially, so the evidence
supports only removal of the targeted payload-copy signature, not zero allocation or a causal
throughput magnitude. The raw JFR was deleted after sanitised extraction.

ADR 0091 revises `REQ-PERF-035` and adds `REQ-PERF-037`. Successful latest-reference replacement
no longer enters `BoundedReferenceIoExecutor`, while successful process-local capacity reserve,
resize, commit, release, and lookup add no Scheduler/executor dispatch. Durable rejection/quota
publication and reference deletion remain outside that successful path. Capacity 6/6, reference
14/14, repository 47/47, static 24 applicable, WebTestClient/AWS CLI upload-filesystem 9+7/9+4,
and capacity 3+3 pass.

A first MinIO-first attempt ran only on the authorized `pop@192.168.5.161` host and passed the two
applicable runner scenarios. It was rejected as quantitative evidence because an unrelated
`llama-server` was simultaneously consuming about 180% CPU and 19.6% memory. Do not publish or
compare that packet's operation totals, ratios, p99, CPU, I/O, or memory values. No causal
performance improvement is claimed for ADR 0091.

ADR 0092 / revised `REQ-SEC-022` / `REQ-PERF-038` removes the remaining application Scheduler
awaited by signed request security. One provider-owned `AsynchronousFileChannel` and a finite
1,024-entry reactive FIFO retain exact SHA-256 chain order, one-buffer partial writes, visible
saturation, startup tail recovery, and awaited failure without `ExecutorService`, `subscribeOn`, or
`publishOn`. Focused 4/4, EP-1 Ability 19 applicable, WebTestClient 15/15, and AWS CLI 15/15 pass.

At the user's explicit direction, exact source revision
`8cb3a16cefa9f82b27d8c26763c8970f7e2451a1` completed another MinIO-first matched run on
`.161` despite that known contamination. The runner discovered 14 examples, executed 2, filtered
12, and reported zero request, integrity, OOM, restart, representation, cleanup, or redaction
failure. External five-second sampling observed PID 53064 `llama-server` in all 87 samples at
171–178% CPU and 19.3–19.5% memory. The packet therefore establishes functional runner completion
only and is rejected as quantitative performance evidence; a clean-host rerun remains required.

- Result SHA-256: `e78a7a2499136fe547801d8767a722ad6cab17aca8a047e38f7564cb4cf069db`
- Evidence-manifest SHA-256: `2c80aa1e90faec06b392317d8c9be701e2cb4f50b868949d072953e078c03426`

Do not use its throughput, p99, CPU, I/O, memory, ratio, or operation-count observations for a
cross-revision, parity, sizing, or causal claim.

A separate Magrathea-first profiling-only recording at exact revision
`bb8616074c921d0fadfbc92a19bad6f60c85698f` ran for 185 seconds to re-audit current thread
placement. No sampled filesystem native method ran on a `reactor-http-*` event-loop thread. The JDK
default AIO provider started 33 unnamed workers and owned sampled payload/audit/metadata
`pwrite0`, persisted-verification `pread0`, `open0`, and `rename0` work. Detached artifact
retirement was the only thresholded `FileForce` source: 196 events, 10.759 seconds total, 74.552 ms
maximum. The same unrelated `llama-server` occupied 186–187% CPU and 19.5–19.8% memory, the
profiling runner correctly refused comparison publication, and its MinIO administration phase also
failed. Use this packet only for sampled thread placement; it is neither a successful matched
comparison nor quantitative performance evidence. Raw JFR and expanded events were deleted after
aggregate extraction.

### Foreground-only no-retirement diagnostic (`REQ-PERF-039`)

Use this invasive mode only on the designated performance host with a fresh disposable root and
ample free space:

```bash
JAVA_HOME=/usr/lib/jvm/java-21-openjdk \
  mvn -B --no-transfer-progress \
  -Pep6-single-node-no-retirement-diagnostic \
  -pl s3-reactive-api-adapter -am \
  -Dtest=SingleNodeNoRetirementPerformanceCucumberIT \
  -Dsurefire.failIfNoSpecifiedTests=false test
```

This section records the historical ADR 0093 invocation. ADR 0098 removes the retirement property,
service, workers, retry timer, and request submissions. Current foreground performance children use
`storage.health.enabled=false` together with explicit
`storage.health.readiness-required=false`, which constructs no health timer/worker, documents that
the foreground-only child does not enforce calendar freshness, and retains complete obsolete
manifest/payload generations until evidence inspection and root removal. Production instead uses one
calendar-owned bounded GC task. Neither mode is persistent S3 versioning or Object Lock enforcement;
a current-revision comparative run remains pending.

Candidate tree `209774442f29bd50d19267d0c6da52d3c2c6e15f` passed the dedicated scenario on `.161`:
16 discovered / 1 executed / 15 filtered, zero request/integrity failures, zero retirement workers,
249 latest references, 85,673 complete manifest/payload generations, 85,424 retained obsolete
generations, zero pending/temp/chunk/EC artifacts, and complete credential/root cleanup. The run
temporarily consumed about 85 GiB, so verify capacity before starting it.

Unrelated `llama-server` remained present in all 48 samples at 39.8–49.2% CPU and 7.1% memory.
Accordingly, publish only the functional isolation facts above. Reject its throughput, p99, CPU,
I/O, memory, cross-revision movement, and causal retirement-cost interpretation.

- Result SHA-256: `8496f223084b1e3bf57719a3c36d0c96886beaf59c3a79758883f7f6ed8cfefd`
- External packet-manifest SHA-256: `f2e20e1243e2621e2e3085c0ec013420d5ac8b6b6cac62445ea8e7846c27a5b3`

### Historical create-only unrestricted observation

At user direction, temporary revision `d74bebfa32603f6f5ebcacf30857038a75054704` (tree
`54a1391f00160a1da1fbe53292ea3244df8ccb65`) replaced every
measured overwrite with a never-reused key. It ran pinned MinIO first and no-retirement Magrathea
second, sequentially without Docker CPU/memory/swap/PID limits or JVM processor/heap overrides.
All created objects were deleted through signed S3 only after measured phases, deletion was
sampled as not-found, and both roots were then removed. The temporary Maven profile, Cucumber
scenario/runner, and helper code were removed from the final project; do not present this as a
currently runnable profile.

The clean `.161` run passed 1 executed / 16 filtered scenarios in 439.8 seconds. All 90 external
samples recorded zero `llama-server` processes. Magrathea/MinIO completed 223,050 / 216,873
measured operations, created and deleted 57,951 / 54,956 unique objects, and reported zero request,
integrity, OOM, restart, deletion, cleanup, or redaction failure. Magrathea recorded zero retirement
workers, obsolete generations, pending markers, and temporary files before cleanup.

PUT observations were 181.11–1,172.60 MiB/s / 6–859 ms p99 for Magrathea and
75.09–1,279.22 MiB/s / 8–43 ms p99 for MinIO. MinIO/Magrathea ratios were 0.267–7.063 for PUT and
0.743–1.115 for cache-hot GET. Magrathea was faster in six of eight PUT phases; MinIO led both
concurrency-16 phases. Peak CPU/RSS/PIDs were 932.98% / 3,666,828,328 B / 138 versus
613.44% / 2,618,856,308 B / 41. PUT-correlated CPU was 7,400 / 3,896 µs per operation, cgroup
throttling was zero, and block-write operations were 10.97 / 10.48. The wide repetition and
concurrency-16 movement prohibits statistical parity, general superiority, causal, or sizing claims.

- Result SHA-256: `c23c88f5240c4b3042ae24f512558fbbad3db0148c45e71e15012c03d1086cb7`
- Runner evidence-manifest SHA-256: `34917a72387a26262f994f8fc1e3d77845aa7e9902df9a491a680508d18232e6`
- External packet-manifest SHA-256: `668a91233ae3bd548df612b8154f9bbf89404e990b5c622759d7f1aab3dbd982`

### Historical PUT-only execution-resource census (`REQ-PERF-040`)

This user-directed diagnostic isolated signed create-only PUT after ADR 0094. Its temporary scenario,
profile, runner, JVM-dump parser, and phase observer are not retained; do not present it as a
currently runnable Maven profile. Recreate it only in an isolated worktree and preserve these
mandatory controls:

1. run only on authorized `pop@192.168.5.161`, never `.157`;
2. stop `llama-router.service`, require zero `llama-server` process and zero other container before
   starting, then restore and verify the unit, `192.168.5.161:8080`, and authenticated `/v1/models`;
3. use Maven 3.9.16, pinned MinIO first, Magrathea second, sequential products, fresh roots, and the
   same unrestricted Docker/JVM resource policy;
4. use unique signed one-MiB PUT keys, ten seconds of warm-up, three twelve-second repetitions at
   concurrency 1/4/8/16, and no GET inside timed PUT phases;
5. capture idle, post-warm-up, and post-phase JVM census only outside phase timing; distinguish JVM
   threads from cgroup OS tasks and delete raw dumps after sanitized classification; and
6. run deferred integrity GETs and signed deletion only after all measured PUT phases, verify
   not-found, remove roots/credentials/containers, checksum/redact the packet, and remove remote
   source/runtime material.

The accepted temporary revision was `8d97e06730b457ea7d08d8b3c0cc8426810e4860`, tree
`95123042e4733ed7e41ae7002f4de1db023c012b`. It passed 1 executed / 18 filtered in 355.3 seconds,
with zero request, timeout, admission, integrity, OOM, restart, cleanup, or interference failure.
Compared with the preceding same-protocol `fd73f627` census, maximum JVM dump threads moved
127→80 and maximum container OS tasks 130→92. The accepted census found zero default Reactor
parallel workers, zero default unnamed JDK AIO workers, exactly 16/16 shared AIO workers, one
request-deadline timer, and no post-warm-up bounded-elastic/default-AIO growth. Netty reached 17 and
G1 GC remained 26; neither is classified as an unused job.

Magrathea/MinIO completed 81,404 / 38,157 timed PUTs and created/signed-deleted 87,345 / 43,466
objects. Magrathea phase throughput was 220.22–1,331.75 MiB/s with 7–280 ms p99. Seven of twelve
Magrathea phase rates rose and five fell versus the preceding packet; median/geometric phase ratios
were 1.026/1.016 and total PUTs moved +4.06%, while MinIO total PUTs moved -3.97% between the same
two independent runs. Treat these values as variability-aware characterization only, not causal
throughput, statistical superiority, parity, saturation, production sizing, or evidence about EC
healing, GET design, or JVM GC tuning.

- Result SHA-256: `31f429885361fa12a6b13a1a9b9f1033d21b3bb5a164bcf3494c2a32ba1ac5df`
- Runner evidence-manifest SHA-256: `c96d366d1cf99d6e7fe338a6c16ac42acd669b0d279b5a162479596951294846`
- External packet-manifest SHA-256: `77c6544c3865d2f872a654fee2d6c2d259b74438b17ad24742eacfead803c7f8`

#### Current-main MinIO-first repeat

A user-requested repeat used production sources identical to current main
`51a5560c2e64a92e30c1e916bb0938cf85415ce4`; temporary revision
`54b5b72f6bdb16c82ca3deaf6a56daa0e9eabbfb`, tree
`e8d22a7d18b01321c38b5e85123d76aacf0e2438`, added only the six isolated harness files. The exact
protocol above passed in 360.3 seconds with 1 executed / 18 filtered scenarios, zero request,
timeout, admission, corruption, OOM, restart, topology, terminal-cleanup, redaction, or interference
failure, and zero llama in all 180 external samples.

Magrathea/MinIO completed 111,040 / 39,118 measured PUTs. Magrathea led all twelve throughput
phases by 1.360–5.480× (median 3.311×; geometric mean 2.930×) and had lower p99 in eight phases.
This did not represent equal resource consumption: peak CPU/RSS/OS tasks were
1,180.54% / 5,709,085,278 B / 93 versus 396.86% / 2,335,388,467 B / 44, while phase CPU was
6,604.5 / 4,550.7 µs per PUT. Block-write operations were 11.23 / 10.12 per PUT and throttling was
zero. Report this only as an unrestricted same-host directional throughput observation; it is not
resource efficiency, statistical superiority, saturation, or production sizing.

Signed cleanup removed all 117,079 / 44,447 created objects. Magrathea cleanup retried 230 deletes
outside measured phases and ended with zero failure, zero authoritative object, and complete root
removal.

- Result SHA-256: `277ce877549a7353c71d4f2f2f99cd1f5a5544cab8cf1219c2033164c65f4416`
- Runner evidence-manifest SHA-256: `02ca1c9364f6da6c33daaa1a02584e0e3104fe1d2c869bcc53dc5606d2c307aa`
- External packet-manifest SHA-256: `cff9daef39cc0e7bd27f361631bde91fca98e4bc124b2aea128557ea524ecb6a`

#### ADR 0098 equal-resource calendar-isolation repeat

Exact clean revision `f053383413a307d3ea1f6fae9c41edbdb550e17c` passed the MinIO-first matched
profile on authorized `.161` with Maven 3.9.16, no llama process or background container during the
run, 2 executed / 16 filtered, and zero response, timeout, admission, corruption, OOM, restart,
cleanup, or redaction failure. Health maintenance stayed disabled through all measured phases; after
the foreground container stopped, the exact timer-free production GC task ran in bounded 4,096-record
pages and reached 249 references/manifests/payloads with zero pending/temp files in 45,204 ms.

Magrathea/MinIO completed 184,424 / 193,334 operations. MinIO/Magrathea PUT ratios were
0.764–2.824 (median 2.029, geometric mean 1.799; Magrathea led 1/8). GET ratios were 0.710–1.107
(median 0.949, geometric mean 0.906; Magrathea led 5/8). Under identical 4-CPU/768-MiB/512-PID
limits, peak memory was 579,652,812 / 795,974,041 bytes, peak PIDs 62/38, and peak sampled CPU
429.52% / 416.23%. Current evidence therefore shows competitive/faster cache-hot GET and lower peak memory only
inside this imposed equal-resource envelope. It is capacity characterization: the 4-CPU/768-MiB
cap can itself bottleneck the reactive JVM, so the result is neither the signed PUT-only fast-path
gate nor Java natural-footprint evidence. It neither confirms the earlier unrestricted 12/12 PUT
lead nor establishes ABBA non-inferiority, Rust parity, saturation, or sizing.

- Result SHA-256: `2bcb2a49a3e1d6e5cea92969ce43de85a06e3f076e3a5c59fea9045218e5f327`
- Summary SHA-256: `5f62bb2b406c253b335d8231c672201866056b2ecc7200675689baa7b1aca9dc`
- External sanitized packet: `/home/paperboy/workspace/.tmp/objectstorage-f0533834-minio-evidence`

#### Current host-unrestricted signed PUT product-order ABBA gate

`REQ-PERF-042` is the current cross-product PUT throughput gate. Exact revision
`e26af4f961da25d28e29738a449567733645bcc9` passed on authorized `.161` with Maven 3.9.16 in
28:20. The runner used pinned MinIO digest
`sha256:a1ea29fa28355559ef137d71fc570e508a214ec84ff8083e39bc5428980b015e`, fresh roots, one
compiled SigV4 client, never-reused one-MiB keys, a 10-second warm-up, and three 12-second phases at
each concurrency. Products ran sequentially in counterbalanced Magrathea–MinIO–MinIO–Magrathea
order. Docker and JVM inspection confirmed zero CPU, memory, swap, PID, heap, collector, or active-
processor cap; 1,635 full-run host samples contained zero llama, and each published pair observed no
background container.

The criterion was declared before execution: Magrathea must lead all six matched repetitions at each
concurrency. All four independent per-concurrency sign checks passed:

| Concurrency | Magrathea wins | Exact one-sided sign probability | Geomean Magrathea/MinIO | Observed range |
|---:|---:|---:|---:|---:|
| 1 | 6/6 | 0.015625 | 2.683× | 1.166–3.449× |
| 4 | 6/6 | 0.015625 | 2.834× | 1.307–3.831× |
| 8 | 6/6 | 0.015625 | 2.035× | 1.177–2.933× |
| 16 | 6/6 | 0.015625 | 1.502× | 1.003–2.018× |

Measured PUTs totaled 169,280 / 84,731 descriptively. Latency does not support an unqualified “better
in every dimension” statement: Magrathea p99 was lower in 12/24 phases and higher in 12/24. Peak
sampled CPU/RSS/tasks were 965.29% / 3,832,184,569 B / 90 for Magrathea and 399.15% /
1,916,629,155 B / 44 for MinIO. Measured CPU cost was 6,951.1 / 4,587.2 µs per PUT. Keep these
resource observations separate from the throughput verdict.

After timing, signed S3 cleanup deleted all 180,925 / 92,276 created objects. Magrathea had 169
out-of-timing cleanup retries and zero terminal failure. With the foreground server stopped, the exact
timer-free production maintenance task ran in bounded 4,096-record pages and reached zero physical
object artifacts in both pairs. Request, integrity, OOM, restart, redaction, and checksum checks all
passed. The four pre-existing services and `llama-router` were restored.

- Result SHA-256: `3cdd8cb02dc37f0587bf024453a2a83c29e8885bf77a07142f959dfd17260d16`
- Summary SHA-256: `ed4281ff878b709ce9371dde5ab53fe76efcbca79cd0aade4c5d1966cbf2f010`
- External packet-manifest SHA-256: `231f04721caea95f6e4b05943117abf6cdbae52cafaf4216acc5ccd7f351262a`
- Sanitized packet: `/home/paperboy/workspace/.tmp/objectstorage-e26af4f9-abba-evidence`

This establishes workload-specific signed unique-key one-MiB PUT throughput superiority. It does not
establish resource efficiency, a lower natural footprint, universal product superiority, saturation,
Rust parity, production sizing, or candidate-versus-baseline causal non-regression.

### Separate container-GC ergonomics inspection

Do not infer the collector used by the unrestricted PUT census from the production compose policy.
A no-workload Java 21 inspection at revision `302bc843cef5f3e68b8528920a9652aff354bb5b`
used the exact compose envelope (`--cpus 2`, 768 MiB memory and swap, 512 PIDs,
`-Xms128m -Xmx512m`). Cgroup v2 reported exactly two effective processors and 768 MiB limits, but
HotSpot selected **Serial GC** ergonomically. Explicit alternatives were accepted with these startup
worker settings:

| Collector flag | Startup worker topology under the exact envelope |
|---|---|
| no collector flag | Serial GC; no parallel/concurrent GC worker pool |
| `-XX:+UseG1GC` | 2 parallel + 1 concurrent worker; 200 ms default pause target |
| `-XX:+UseParallelGC` | 2 parallel workers |
| `-XX:+UseZGC` | 1 dynamic GC worker + 2 runtime workers |

This was `java -version`, `-XshowSettings:system`, `-XX:+PrintFlagsFinal`, and
`-Xlog:gc+init=info` only. It contains no allocation, pause, CPU, RSS, OOM, signed request, or
throughput observation and justifies no collector change. In particular, the unrestricted
`REQ-PERF-040` process used a different no-limit envelope, while the fixed-HA3 soak already reached
98.71% of its 768-MiB limit.

Before changing `MAGRATHEA_JAVA_TOOL_OPTIONS`, run a separate ABBA collector experiment only on
`.161`: stop/verify/restore llama as for other invasive work; use the same image, fresh roots,
2-CPU/768-MiB/512-PID/128–512-MiB JVM bounds, signed create-only PUT phases, identical phase order,
and complete cleanup for every variant; record GC pause/count/cause, allocation, CPU, throttling,
RSS/native memory, OS tasks, OOM/restart/integrity outcomes, and phase p99/throughput. Retain only
sanitized aggregates and delete raw JFR/GC logs. Serial, explicit G1, and at most one throughput- or
latency-oriented alternative should pass semantic and memory gates before any ADR or default change.

## Evidence format

Each load run writes under:

```text
s3-reactive-api-adapter/target/ep6/results/<mode>/
├── child.log
├── representation-evidence.json
├── result.json
├── rss-samples.jsonl
├── summary.md
└── evidence.sha256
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
