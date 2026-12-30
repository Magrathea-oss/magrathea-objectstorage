# ADR 0148: Upstream `ceph/s3-tests` Conformance Validation and Zero-JVM Native 3-Node HA3 Ratis mTLS Failover & Anti-Entropy Verification

- **Status:** Accepted & Verified (`v0.6.0`)
- **Date:** 2026-12-30
- **Supersedes / Extends:** [ADR 0145](0145-s3-tests-conformance-five-checksums-and-sustained-scientific-benchmarks.md), [ADR 0147](0147-graalvm-25-native-single-binary-arm64-and-airgap-validation.md)

## Context

After compiling and verifying the single-node GraalVM CE 25 native server (`v0.5.0` / `v0.5.1`), two higher-assurance external validations were needed before promoting the native runtime for clustered and third-party S3 workloads:

1. **Unmodified upstream `github.com/ceph/s3-tests` (`pytest` + `boto3`):** Running the actual third-party Ceph S3 conformance suite directly against the compiled native server (`magrathea-objectstorage`) to surface real protocol/XML edge-case gaps rather than relying only on in-repo smoke checks.
2. **Zero-JVM Native 3-Node HA3 Ratis mTLS Cluster Failover & Disk-Wipe Recovery:** Compiling a cluster-capable GraalVM 25 native executable (`-Pnative,native-cluster`, `SPRING_PROFILES_ACTIVE=storage-engine,cluster`) and proving end-to-end 3-voter Apache Ratis 3.3.1 consensus, UUID-bound RSA-3072 mutual TLS 1.3 control + data planes, `SIGKILL` + total volume loss on Node B (`REQ-CLUSTER-052`), degraded `W=2` write continuity, rejoin, and bounded calendar anti-entropy healing without any JVM installed.

## Decisions & Fixes Implemented

### 1. Upstream `ceph/s3-tests` Conformance Fixes (`s3-reactive-api-adapter`)
Running `github.com/ceph/s3-tests` (`commit 5b39871`) against `v0.5.1` surfaced three real S3 wire-protocol gaps that caused `209 passed, 228 failed, 126 teardown errors`:

- **`ListObjects` v1 `delimiter` & `CommonPrefixes` (`ListObjectsQuery`, `S3BucketOperationsHandler`):** Implemented delimiter grouping (`pageWithDelimiter`) and `<Delimiter>` / `<CommonPrefixes>` XML emission on `ListObjects` v1 (matching `ListObjectsV2`).
- **RFC 3986 `?encoding-type=url` on `ListObjects` v1 & v2 (`ListObjectsQuery`, `ListObjectsV2Query`, `S3BucketOperationsHandler`):** Added `<EncodingType>url</EncodingType>` with RFC 3986 URL-encoding of `<Key>`, `<Prefix>`, `<Delimiter>`, `<Marker>`, `<NextMarker>`, `<StartAfter>`, and `<CommonPrefixes>` (plus `400 InvalidArgument` for unsupported `encoding-type` values).
- **Strict `PutObjectLockConfiguration` Validation (`S3BucketConfigHandler`):** Enforced AWS S3 XML validation (`ObjectLockEnabled != "Enabled"` -> `400 MalformedXML`, invalid retention `Mode` -> `400 MalformedXML`, both or neither `Days`/`Years` -> `400 MalformedXML`, non-positive `Days`/`Years` -> `400 InvalidArgument`, `Years -> Days * 365` conversion) while preserving `REQ-S3-007-C` backward compatibility. Eliminated all `126` cascading WORM bucket teardown errors (`126 -> 0`).

### 2. Zero-JVM Native HA3 Cluster Compilation (`-Pnative,native-cluster`)
Compiling the full `storage-engine,cluster` profile with GraalVM CE 25.0.2 (`-march=native`) uncovered and resolved five concrete Native Image integration issues across Apache Ratis 3.3.1 and shaded Netty/gRPC:

- **Shaded Netty `ResourceLeakDetector.addExclusions` & `@Skip` Handler Reflection (`MagratheaNativeRuntimeHints`):** `ratis-thirdparty-misc` bundles unshaded `META-INF/native-image/io.netty/` metadata (excluded in `bootstrap-application/pom.xml`). Registered `AbstractByteBufAllocator`, `AdvancedLeakAwareByteBuf`, `ReferenceCountUtil` (declared methods), `NativeLibraryUtil`, epoll channels, and all shaded Ratis Netty/gRPC handler classes (`org.apache.ratis.thirdparty.io.netty.{handler,channel,bootstrap}.**`, `org.apache.ratis.thirdparty.io.grpc.netty.**`) without build-time class loading.
- **Ratis Dynamic `ReflectionUtils` Targets & Protobuf Reflection (`MagratheaNativeRuntimeHints`):** Registered `ServerImplUtils`, `StorageImplUtils`, `ClientImplUtils`, `LogAppenderDefault`, `TransactionContextImpl`, `GrpcLogAppender`, `GrpcFactory`, `DisabledDataStream*Factory`, `MetricRegistriesImpl`, `org.apache.ratis.proto.**`, `org.apache.ratis.protocol.exceptions.**`, and `ratis-version.properties`.
- **Ratis gRPC Exception Java Serialization (`MagratheaNativeRuntimeHints`):** Registered `Throwable`, `Exception`, `RuntimeException`, `IOException`, `StackTraceElement[]`, collection wrappers, `UUID`, `RaftPeer*`/`RaftGroup*`, `ByteString`, and all `org.apache.ratis.protocol.exceptions.*` for SubstrateVM Java serialization used by `GrpcUtil.wrapException` (`NotLeaderException`, `LeaderNotReadyException`, etc.).
- **Zero-JNI Native TLS 1.3 (`RatisTlsConfig`):** Ratis `GrpcUtil.buildSslContextForServer` defaults to `SslProvider.OPENSSL` (`libnetty_tcnative`) when `sslProvider` is unset. In GraalVM Native Image (`org.graalvm.nativeimage.imagecode != null`), `RatisTlsConfig` selects `SslProvider.JDK` (Java 25 hardware-accelerated SunJSSE TLS 1.3 with zero `.so`/JNI extraction), matching `grpc-netty-shaded`'s automatic JDK fallback and preserving identical behavior on JVM.
- **Automatic Atomic MPSC Queues (`SingleNodeRatisVoter`):** In GraalVM Native Image, `SingleNodeRatisVoter.baseProperties()` automatically sets `org.apache.ratis.thirdparty.io.netty.noUnsafe=true` unless overridden, routing shaded Netty event loops to `jctools` `Mpsc*Atomic*` queues (which require zero `Unsafe.objectFieldOffset` field offsets) with zero manual CLI flags.

## Measured Verification Evidence (`linux/amd64`, 2026-12-30)

### A. Upstream `github.com/ceph/s3-tests` (`commit 5b39871`, `pytest 9.2.0` + `boto3`) against Live Native Server

| Suite Selection | Before (`v0.5.1`) | After (`v0.6.0` Native `-march=native`) | Delta & Transparent Failure Breakdown |
| :--- | :---: | :---: | :--- |
| Core Functional (`test_s3.py`, non-WORM, `534` tests) | `209 passed, 228 failed, 126 errors` | **`260 passed, 274 failed, 1 skipped, 0 errors`** (`90.98 s`) | **`+51` passes, `0` teardown errors**. Remaining failures are transparently categorized: `65` multi-tenant ACL/owner isolation (test harness `alt` user configured with wildcard allow), `38` browser HTML `POST /{bucket}` form uploads, `37` external `SSE-KMS` key manager, `34` multipart edge cases, `9` listing edge cases, `9` versioning edge cases, `8` lifecycle/tagging, `6` CORS, `68` misc AWS quirks. |
| Targeted Delimiter + URL Encoding + Object Lock (`34` tests) | — | **`27 / 34 PASS`** (`11.87 s`) | Only `delimiter=%` URL-decoding (`2`) and strict object-lock-on-create-only (`5`, intentionally relaxed per `REQ-S3-007-C`) remain. |
| In-Repo S3 Conformance & 5-Checksum Suite | `34 / 34 PASS` | **`34 / 34 PASS`** (`0.796 s`) | 100% pass across all 10 core categories & all 5 S3 flexible checksum algorithms. |

### B. Zero-JVM 3-Node Native HA3 Ratis mTLS Failover & Total Disk-Wipe Healing (`magrathea-objectstorage-cluster`)

Topology: 3 independent native OS processes (`Node A` `19001/19101/18001/18441`, `Node B` `19002/19102/18002/18442`, `Node C` `19003/19103/18003/18443`), `-Xmx512m` SubstrateVM cap per node, RSA-3072 internal CA + UUID-bound SAN mTLS certificates (`deploy/ha3/generate-runtime-secrets.sh`), `replica-n3-w2-v1`, zero JVM installed/invoked.

| Phase / Metric | Measured Native HA3 Result (`v0.6.0`) | Reference Comparison |
| :--- | :--- | :--- |
| Native Cluster Executable (`-Pnative,native-cluster`, `-march=native`) | **`302.9 MiB`** (`317,656,136 bytes`) | Zero JVM; zero manual `-D` flags |
| 3-Node Cold Boot -> Healthy Ratis mTLS Quorum (`3/3`, `degraded=false`) | **`1,158.4 ms`** (`1.16 s`) | Single node Spring/Ratis boot `~267 ms` |
| 3-Node Idle Total Resident Memory (`VmRSS`) | **`869.40 MiB`** (`A: 288.09`, `B: 298.80`, `C: 282.51 MiB`) | **`5.3×` less RAM** vs. `4,608 MiB` (`3 × 1,536 MiB`) JVM HA3 profile |
| Phase 1 — Healthy `3/3` Quorum Writes (`40 × 64 KiB` SigV4 PUTs across A/B/C) | **`234.8 ms`** (`5.87 ms/PUT`), **`40 / 40`** cross-node SHA-256 GETs PASS | `0` errors |
| Phase 2 — Fault Injection (`SIGKILL` Node B + Complete `node-B/objects` Wipe) | `0` files left on Node B; A & C immediately confirmed `quorum=true, degraded=true` | Simulates catastrophic NVMe failure (`REQ-CLUSTER-052`) |
| Phase 3 — Degraded `W=2` Quorum Writes (`30 × 64 KiB` PUTs across A+C) | **`139.7 ms`** (`4.66 ms/PUT`), **`70 / 70`** SHA-256 GETs verified on A+C | `0` errors, `0` data loss |
| Phase 4 — Node B Rejoin -> Ratis Quorum Ready | **`1,751.6 ms`** (`1.75 s`) | Automatic Raft log replay + mTLS peer auth |
| Phase 4 — Bounded Calendar Anti-Entropy Healing (over mTLS Data-Plane gRPC) | **`0 -> 40` physical files healed** on Node B (`40` repairs published, `backlog=0`, `degraded=false`) in **`36.22 s`** | Full disk reconstruction with zero manual intervention |
| Phase 5 — Post-Heal End-to-End Integrity Verification | **`40 / 40`** healed objects SHA-256 verified directly on Node B + **`30 / 30`** degraded `W=2` objects verified on A+C = **`70 / 70` (`100%`) PASS** | `0` corruptions, `0` errors |
| 3-Node Post-Failover + Anti-Entropy Final Total `VmRSS` | **`1,084.66 MiB`** (`A: 391.71`, `B: 340.35`, `C: 352.60 MiB`) | **`4.25×` less RAM** than JVM HA3 profile under live rebuild |

## Consequences

- Magrathea Object Storage now compiles and runs **both** standalone single-node (`-Pnative,native-tuned`) and full 3-node HA3 Ratis mTLS clustered (`-Pnative,native-cluster`) deployments as zero-JVM GraalVM 25 native executables.
- Upstream `github.com/ceph/s3-tests` results are tracked transparently with exact pass/fail counts and root-cause categories, establishing an honest external baseline for iterative S3 edge-case closure.
