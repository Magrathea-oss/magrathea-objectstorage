# Magrathea ObjectStore

[![Java](https://img.shields.io/badge/Java-21-blue)](https://openjdk.org/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.2-green)](https://spring.io/)
[![License](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

An AWS S3-compatible multi-protocol object storage server built with **Spring Boot 4.2 WebFlux**,
**Java 21**, Domain-Driven Design, and hexagonal architecture. Exposes one unified namespace across
**S3** (`s3-reactive-api-adapter`), **WebDAV** (`webdav-reactive-api-adapter`), **SMB / Samba VFS**
(`samba-vfs-gateway-grpc-adapter`), and **Native Apple Time Machine** (`timemachine-reactive-api-adapter`),
paired with an embedded **Storage Console & Admin Control Plane** (`admin-api-adapter` / `magrathea-ui`).

> **Status:** Active development (Spring Boot 4.2.0 platform baseline; see [ADR 0136](docs/adr/0136-canonical-roadmap-closure-local-eventing-abac-inventory-and-ha3-soak.md), [ADR 0137](docs/adr/0137-sb27-operational-telemetry-prewarmed-pools-and-ha3-v2-soak-closure.md), [ADR 0138](docs/adr/0138-native-apple-timemachine-mdns-durable-handles-and-active-adapter-closure.md), and [ADR 0139](docs/adr/0139-post-quantum-only-paranoid-mode-mlkem-mldsa-and-modular-pipeline-manual.md)).
> In the 111-operation S3 matrix ([docs/api-coverage.md](docs/api-coverage.md)), **`97`** operations are
> `@implemented-and-validated`, **`0`** are `@partial` (including `REQ-CLUSTER-055` 900-second 3-node
> Fixed-HA3 soak validation under `ha3-soak-bounded-jvm-v2` with live `SB-27` JVM telemetry), and **`14`**
> external AWS Cloud-only operations remain `@config-only`. Previous status notes are preserved in
> [docs/reports/legacy-readme-status.md](docs/reports/legacy-readme-status.md).

## Features

- **Unified S3, WebDAV, SMB & Native Apple Time Machine namespace** — non-blocking WebFlux S3 API (CRUD, versioning, Object Lock WORM, conditional writes/copies, streaming S3 Select, local webhook/sink notifications, ABAC, and CSV/JSON bucket inventories) sharing 1:1 buckets with WebDAV, Samba VFS, and a zero-Samba pure-Java Apple Time Machine SMB3 + `AAPL` + mDNS/Bonjour (`_adisk._tcp.local.`) responder with Durable Handle v2 (`DH2Q`/`DH2C`) recovery.
- **Durable Storage Engine & Reversible Transforms** — atomic filesystem manifests (Schema-4), streaming 64 KiB SSE-S3/SSE-C & Vault Transit KMS, GZIP/ZSTD/LZ4 compression, systematic Reed-Solomon $GF(2^8)$ (`k+m`) erasure coding, and Post-Quantum-only `PARANOID_MODE` v2 (`DEDUP → COMPRESS → ML-KEM-1024 + ML-DSA-87 + AES-256-GCM → Reed-Solomon EC`) with concurrent GC pin fencing.
- **Clean hexagonal DDD** — zero-dependency pure-Java domain modules separated from reactive application ports, protocol adapters, and infrastructure.
- **Fixed-HA3 Cluster & Calendar Maintenance** — embedded Apache Ratis consensus control plane, UUID-bound mTLS gRPC replica data path, and request-isolated UTC maintenance calendar (scrub, GC, anti-entropy, multipart expiry).
- **Evidence-based verification** — 1,017 Gherkin scenarios across 68 feature files, JavaSpec, WebTestClient, AWS CLI probes, Playwright UI checks, OWASP NVD scan, and 21-module CycloneDX SBOMs.

## Quick Start

```sh
./mvnw -B --no-transfer-progress clean verify
./mvnw -pl bootstrap-application -am -DskipTests package
```

For reproducible Maven/container builds, pass `SOURCE_DATE_EPOCH=$(git show -s --format=%ct HEAD)`
and `-Dproject.build.outputTimestamp="$SOURCE_DATE_EPOCH"` (see
[arc42 §4 Solution Strategy](docs/arc42/src/04_solution_strategy.adoc) and
runbooks indexed in [arc42 Appendices](docs/arc42/src/13_appendices.adoc)).

## Documentation

- **[User Manual](docs/usermanual/en/index.adoc)** — Scenario-driven Admin Control Plane, Modular Saving Pipeline (`storageClassId` + `parameterHash` YAML policies), S3 Tables / Apache Iceberg Lakehouse, ACLs & Post-Quantum Cryptography, and User Workspace guide with live UI screenshots ([IT](docs/usermanual/it/index.adoc) · [ES](docs/usermanual/es/index.adoc) · [DE](docs/usermanual/de/index.adoc) · [CN](docs/usermanual/cn/index.adoc); screenshots in `docs/usermanual/images/`).
- **[API, S3 Tables, ACL & Cryptographic Reference](docs/api-reference.adoc)** — Complete AWS-style reference for every S3 REST operation, S3 Tables (`/tables`) & Iceberg REST Catalog v1 (`/iceberg/v1`), Canned/XML ACLs, regulatory WORM `LegalHold`, Magrathea Drive (`/sync/v1`), WebDAV, SMB/Time Machine, STS, and classical + NIST Post-Quantum cryptographic choices.
- **[Architecture (arc42)](docs/arc42/arc42-template.adoc)** — modular AsciiDoc architecture documentation, C4 views, ADRs ([ADR 0146](docs/adr/0146-pipeline-parameter-hash-interchangeability-all-yaml-config-and-worm-legal-hold-separation.md)), quality requirements, risks, glossary, and appendices (requirements, suite traceability, roadmap, API coverage, runbooks, audits, and test reports).

## License

MIT — see [LICENSE](LICENSE).
