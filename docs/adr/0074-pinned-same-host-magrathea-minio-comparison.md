# ADR 0074: Pinned same-host Magrathea/MinIO comparison

- Status: Accepted
- Date: 2026-08-09
- Requirement: `REQ-PERF-022`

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

- The profile, Cucumber runner, shared curve, container orchestration, cgroup inspection, physical
  representation checks, redaction, cleanup, and evidence writer compile under canonical Java 21.
- A clean paired execution is pending. `REQ-PERF-022` remains `partial`; no ratio is publishable
  until the exact profile passes and its evidence is reviewed.

## Consequences

- This method can quantify the remaining local one-MiB distance without borrowing public or
  unmatched MinIO observations.
- Runtime implementation, metadata layout, storage-class token, and audit design necessarily
  remain product-specific and are listed as such. Matching resource and workload inputs does not
  assert identical internal durability algorithms.
- One sequential pair remains order-sensitive and non-statistical. Repeated ABBA ordering,
  randomized phases, cold-media runs, object-size matrices, range/HEAD/DELETE/multipart, and
  saturation curves remain later work.
- Raw credentials and product roots are intentionally non-evidence. A failed cleanup invalidates
  the comparison gate.
