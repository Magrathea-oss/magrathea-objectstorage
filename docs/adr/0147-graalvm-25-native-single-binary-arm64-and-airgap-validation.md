# ADR 0147: GraalVM 25 Native Single-Binary Compilation, ARM64 (Raspberry Pi) Support, and Offline Air-Gap Verification

- **Status:** Accepted & Verified (`v0.5.0`)
- **Date:** 2026-12-30
- **Supersedes / Extends:** [ADR 0144](0144-unified-cli-magrathea-drive-sync-protocol-and-native-airgap-distribution.md), [ADR 0145](0145-s3-tests-conformance-five-checksums-and-sustained-scientific-benchmarks.md)

## Context

To deploy Magrathea Object Storage cleanly on embedded / edge / single-board Linux nodes (including **Raspberry Pi 4 / 5 `linux/arm64`**) and air-gapped environments without installing a JVM, both the 31-module server (`magrathea-objectstorage`) and the unified CLI (`magrathea`) must compile and run as standalone GraalVM Native Images.

Live compilation and smoke testing surfaced four concrete engineering facts:

1. **Spring Boot 4.2 AOT requires GraalVM 25+:** `SpringApplication$NativeImageRequirementsException` enforces `JavaVersion.TWENTY_FIVE` inside native executables. Compiling with GraalVM 21 fails at boot even when AOT metadata is translated. Using the official `ghcr.io/graalvm/native-image-community:25-muslib` builder (`GraalVM CE 25.0.2+10.1`) satisfies Spring Boot 4.2 natively and reads unified `reachability-metadata.json` directly.
2. **AOT reflection hints across all 31 modules & resource hygiene:** Jackson 3 YAML/XML/JSON DTOs and internal persistence records (`StoragePolicyYaml`, `BucketStore$StoredBucket`, S3 XML `command`/`query` DTOs, Iceberg/Sync/Admin DTOs) require build-time registration via `MagratheaNativeRuntimeHints` (`@ImportRuntimeHints`). Registering specific `static/` UI/manual resource patterns (explicitly excluding bulky `static/docs/cucumber-json/**` test artifacts) reduced the server binary from `1.36 GB` to **`275 MB`** (`75.7 MB` machine code + `130.5 MB` embedded Web Console & 5-language User Manual assets + `69 MB` runtime heap/metadata).
3. **GraalVM 25 SubstrateVM + Jackson 3.1.8 primitive `boolean` field `MethodHandle` bug:** Jackson 3 `MethodProperty$SetterHolder` uses `MethodHandles.lookup().unreflectSetter(Field)` for public fields without setters. In GraalVM CE 25.0.2, `LambdaForm` interpretation boxes `boolean` as `Integer` before calling `UnsafeBooleanFieldAccessorImpl.set`, throwing `IllegalArgumentException`. Adding boxed `public void setEnabled(Boolean)` setters on `StoragePolicyYaml` nested DTOs routes Jackson through `unreflect(Method)` and resolves the bug while preserving 100% source compatibility with existing public fields.
4. **Dynamic glibc linking for `zstd-jni` vs. static musl for CLI:** A fully static musl executable (`--static --libc=musl`) cannot `dlopen()` the JNI shared library `libzstd-jni-1.5.7-9.so` (`linux/amd64` and `linux/aarch64`), causing `ZSTD_ARCHIVE` / `ENCRYPTED_STANDARD` / `PARANOID_MODE` writes to crash when loading Zstandard JNI. Linking `magrathea-objectstorage` dynamically against standard Linux `glibc` (`libc.so.6` + `libz.so.1`, present on Debian, Ubuntu, Raspberry Pi OS, Fedora, RHEL, Arch) makes `zstd-jni` and Netty native epoll work at full native speed while keeping the `magrathea` CLI (`32 MB`) 100% statically linked with `musl`.

## Decision

1. **Dual-Profile Native Compilation (`bootstrap-application/pom.xml`, `magrathea-cli/pom.xml`, `Dockerfile.native`):**
   - `magrathea` CLI compiles with `-Pnative,native-musl` (`32 MB`, `statically linked, stripped`, zero runtime library dependencies).
   - `magrathea-objectstorage` compiles with `-Pnative` on GraalVM 25 + glibc (`275 MB`, depends only on `libc.so.6` and `libz.so.1`).
   - `Dockerfile.native` uses `TARGETARCH`-aware Node.js (`amd64 -> x64`, `arm64 -> arm64`) and `public.ecr.aws/docker/library/debian:bookworm-slim` as the zero-JVM runtime stage for both `linux/amd64` and `linux/arm64` (Raspberry Pi 4/5).
2. **Hardened Systemd Service & Air-Gap Offline Bundle (`deploy/systemd/magrathea-objectstorage.service`, `scripts/build-airgap-bundle.sh`):**
   - Ship a hardened `systemd` unit (`User=magrathea`, `ProtectSystem=strict`, `NoNewPrivileges=true`) targeting `/opt/magrathea-objectstorage/bin/magrathea-objectstorage`.
   - `scripts/build-airgap-bundle.sh` packages both native binaries, JVM fallback JARs, YAML policy/device/disk-set catalogs, systemd unit, Helm chart, Grafana dashboard, `install-airgap.sh`, and deterministic `SHA256SUMS` into `airgap-install.tar.zst`.

## Measured Zero-JVM Verification Evidence (`linux/amd64`, 2026-12-30)

| Check / Metric | Measured Result |
| :--- | :--- |
| Native Server Binary (`magrathea-objectstorage`) | `275.12 MB` ELF64 (`libc.so.6`, `libz.so.1` only; zero JVM) |
| Native CLI Binary (`magrathea`) | `32 MB` ELF64 (`statically linked, stripped`; `--help` in `5 ms`) |
| Cold Boot Time (all 31 modules, Spring Boot 4.2 AOT) | **`122 ms`** |
| Idle Resident Memory (`VmRSS` after boot) | **`158.7 MiB`** (`162,544 kB`) |
| Post-Conformance Resident Memory (`VmRSS`) | **`279.2 MiB`** (`285,932 kB`) vs. `1,221 MiB` on JVM (`4.4×` lower) |
| S3 Conformance & 5-Checksum Suite (`scripts/conformance/run-s3-conformance-suite.sh`) | **`34 / 34` (`100.0%`)** in **`0.796 s`** |
| All 5 Storage Policies (`PUT` + `GET` byte-identical) | **`5 / 5` PASS**: `PLAIN`, `STANDARD` (`EC 4+2`), `ZSTD_ARCHIVE` (`ZSTD JNI + EC 4+2`), `ENCRYPTED_STANDARD` (`DEDUP + ZSTD + AES-256-GCM + EC 4+2`), `PARANOID_MODE` (`DEDUP + ZSTD + ML-KEM-1024/ML-DSA-87/AES-256-GCM + EC 4+2 + STRICT_FSYNC`) |
| Multi-Protocol Adapters Live on Native Binary | S3 Tables `/tables` (`200`), Iceberg REST `/iceberg/v1/config` (`200`), Magrathea Drive `/sync/v1/.../changes` (`200`), Admin SPA `/` + `/admin/health` (`200`), Native CLI `perf` (`64/64` ops, `0` errors) |
| Air-Gap Offline Bundle (`airgap-install.tar.zst`) | `263 MB` (`zstd -19`), SHA-256 `516df2766fa272393ffe61146f083e86af40d1e1e3ceb59efbaf96f737c0ee91`; isolated `install-airgap.sh` + `sha256sum -c SHA256SUMS` + standalone boot (`122 ms`) + CLI `perf` (`0` errors) **PASS** |
| Server `ERROR` / `UnsatisfiedLinkError` / `UnsupportedFeatureError` Lines | **`0`** |

## Consequences

- Operators on Raspberry Pi 4/5 (`linux/arm64`) or x86_64 edge nodes can deploy Magrathea Object Storage by extracting `airgap-install.tar.zst` (or running the `Dockerfile.native` image) with `~160–280 MiB` RAM and `~120 ms` startup, with zero JVM installation required.
- Note on Spring AOT conditional adapters: adapters disabled by default at AOT build time (e.g. `webdav.api.enabled=false`) must be enabled when building an AOT image if WebDAV is required in native mode, or enabled in the JVM runtime.
