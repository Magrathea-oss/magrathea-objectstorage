# ADR 0074: Pinned same-host Magrathea/MinIO comparison

- Status: Accepted; clauses 2 and 3 partially superseded on 2026-09-27 by ADR 0109 for
  cross-product ratio publication only. The equal-ceiling envelope is not a neutral comparison
  condition, because a memory ceiling drives JVM heap and collector ergonomics without an equal
  effect on the Go runtime. The protocol mechanics in the remaining clauses stay in force.
- Date: 2026-08-09
- Requirement: `REQ-PERF-022` (rescoped non-comparative by ADR 0109), `REQ-PERF-042`

## Context

Historical Magrathea no-EC observations and public MinIO numbers were not comparable. They used
different hosts, clients, payloads, resource controls, durability/layout modes, warm-up, phase
order, and integrity checks. Even a local diagnostic MinIO run could only identify likely hot-path
direction because Magrathea was a host JVM while MinIO was cgroup-limited.

After ADR 0073 removed the largest confirmed acknowledgement-time serialization, a controlled
same-host comparison is useful. It must not turn one cache-hot loopback pair into a general
competitive, saturation, cold-media, or production-sizing claim.

## Decision

1. `REQ-PERF-022` is opt-in under Maven profile `ka6-matched-minio-comparison`; the shared
   maintainer Ability remains the executable source of methodology.
2. The runner requires clean source and runs the products sequentially, never concurrently, from
   clean roots on the same filesystem and loopback host. Product and phase order are recorded.
3. Both servers run in host-network Docker containers with exactly 4 CPUs, 768 MiB memory and
   swap ceiling, and 512 PIDs. Magrathea additionally uses `-Xmx512m` and
   `-XX:ActiveProcessorCount=4`. Docker inspect verifies the configured limits; periodic Docker
   stats record observed CPU, memory, and PID maxima, OOM state, and restart count.
   *(Partially superseded by ADR 0109: this ceiling is a bounded-behavior characterization
   envelope, not a condition under which a cross-product ratio may be published. "Magrathea
   additionally uses" is the asymmetry that makes the ceiling non-neutral. Ratios belong to the
   host-unrestricted gate, `REQ-PERF-042`.)*
4. MinIO is pinned to
   `quay.io/minio/minio@sha256:a1ea29fa28355559ef137d71fc570e508a214ec84ff8083e39bc5428980b015e`
   (`RELEASE.2025-04-22T22-12-26Z`). Magrathea runs the exact current Maven test classpath inside
   pinned Temurin 21.0.11 image digest
   `sha256:d2b9f8f12212cadcfdf889461531784e8fd097feade954d65b31ee7a71c473ec`.
5. One transient access/secret pair is installed as a scoped SigV4 principal in both products.
   MinIO root credentials exist only for bootstrap of the bucket, user, and bucket policy. Both
   products use one compiled HTTP/1.1 SigV4 client, the same deterministic one-MiB fixtures and
   overwrite slots, exact body checksums, 10-second warm-up, two 12-second repetitions,
   concurrency 1/4/8/16, and the same GET→PUT / PUT→GET order.
6. Magrathea runs `PLAIN`, replication factor 1, EC/dedup/compression/encryption disabled. MinIO
   runs standalone on one drive with standard/RRS parity configured to zero. Evidence records
   actual Magrathea reference/manifest/payload convergence and MinIO `xl.meta`/part layout plus
   sanitized `mc admin info` output.
7. Results pair only identical `(operation, repetition, concurrency)` phases. They report
   Magrathea and MinIO rates/p99 plus MinIO-to-Magrathea throughput and Magrathea-to-MinIO p99
   ratios. No mixed aggregate ratio is a competitive conclusion.
8. Credentials, policy/bootstrap roots, data roots, containers, and raw authorization values are
   removed before evidence publication. Result, summary, sanitized logs, MinIO admin info, and a
   checksum manifest remain under `target/ka6/results/matched-minio-comparison/`.
9. Local host networking is explicit because this kernel cannot create `veth` pairs. Both products
   use the same fallback, so it does not create a product-side transport difference; the report
   still records the limitation and other already-running host containers.

## Validation

Clean revision `f84ffdcb3a584ef437be1af0b70f26c1e273e1b2` passed the canonical Java 21 profile in
429 seconds reactor time: 13 Cucumber cases discovered, the one tagged `REQ-PERF-022` scenario
executed, and 12 unrelated scenarios skipped. The paired observation recorded:

- Magrathea: 249,551 operations / 243.703 GiB; 236,078 checksummed GET bodies and 248 sampled
  PUT slots; zero request failures, timeouts, admission rejections, checksum corruptions, OOM kills,
  or restarts; 573.00 MiB maximum container memory; exact 249-reference/manifest/payload physical
  convergence with no marker/temp remainder in 81 ms;
- MinIO: 327,003 operations / 319.227 GiB; 287,638 checksummed GET bodies and 248 sampled PUT
  slots; the same zero-failure conditions; 754.00 MiB maximum container memory; exact 249
  `xl.meta` and 249 `part.1` observations with no temp remainder, one pool/set/drive, and parity zero;
- PUT MinIO/Magrathea throughput ratios from 1.553 to 2.999 across the eight matching phases;
  Magrathea throughput/p99 ranged from 86.01 MiB/s / 16 ms to 338.69 MiB/s / 654 ms, while
  MinIO ranged from 146.25 MiB/s / 7 ms to 805.22 MiB/s / 14 ms (with concurrency-16 p99 of
  147/200 ms);
- GET ratios from 0.905 to 1.807: Magrathea led both concurrency-1 phases and was within
  1.019–1.182 at concurrency 4/8, while the widest difference appeared at concurrency 16;
- result SHA-256 `006b6a37e61825c1d67db6ecec5799ad94a5113d45ccda57f377f20b5c30786b` and evidence
  manifest SHA-256 `3ad564b6fc2cbe65a09753bb5722d85895466ced1662082eaa3aa09837c464fa`.

`REQ-PERF-022` is `implemented-and-validated` for this bounded methodology. The large
Magrathea PUT p99 at concurrency 4–16 is now the primary measured hot-path target.

## Consequences

- This method can quantify the remaining local one-MiB distance without borrowing public or
  unmatched MinIO observations.
- Runtime implementation, metadata layout, storage-class token, and audit design necessarily
  remain product-specific and are listed as such. Matching resource and workload inputs does not
  assert identical internal durability algorithms.
- The observed 1.553–2.999 PUT distance and 0.905–1.807 GET distance apply only to this exact
  clean revision, pinned product, host, resource envelope, and phase order. They are not parity or
  a general competitive result.
- One sequential pair remains order-sensitive and non-statistical. Repeated ABBA ordering,
  randomized phases, cold-media runs, object-size matrices, range/HEAD/DELETE/multipart, and
  saturation curves remain later work.
- Raw credentials and product roots are intentionally non-evidence. A failed cleanup invalidates
  the comparison gate.
