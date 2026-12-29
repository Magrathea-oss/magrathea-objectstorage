# Magrathea ObjectStore

[![Java](https://img.shields.io/badge/Java-21-blue)](https://openjdk.org/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.2-green)](https://spring.io/)
[![License](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

An AWS S3-compatible object storage service built with **Spring Boot 4.2 WebFlux**,
**Java 21**, Domain-Driven Design, and hexagonal architecture. Provides the
public S3 REST API (`s3-reactive-api-adapter`) alongside a separate internal
Admin JSON API and Vue.js UI (`admin-api-adapter` / `magrathea-ui`).

> **Status:** Active development (Spring Boot 4.2.0 platform baseline).
> Single-node durable `storage-engine` is the default product backend; cluster
> HA, transforms, and remaining S3 semantic gaps are tracked in the appendices
> and roadmap. Previous detailed status notes are preserved in
> [docs/reports/legacy-readme-status.md](docs/reports/legacy-readme-status.md).

## Features

- **S3-compatible reactive API** — non-blocking WebFlux streaming for object CRUD, multipart uploads, and bucket configuration.
- **Durable Storage Engine** — filesystem-persisted metadata and content with atomic temp-file/rename commits.
- **Clean hexagonal DDD** — zero-dependency domain modules separated from adapters and infrastructure.
- **Cluster & fault-injection foundations** — Ratis control plane, gRPC replica data path, and bounded EC reconstruction.
- **Evidence-based verification** — JavaSpec, Cucumber BDD, WebTestClient, AWS CLI probes, and JaCoCo coverage (`-Pcoverage`).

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

- **[User Manual](docs/usermanual/en/index.adoc)** — Scenario-driven Admin Control Plane and User Workspace guide with live UI screenshots ([IT](docs/usermanual/it/index.adoc) · [ES](docs/usermanual/es/index.adoc) · [DE](docs/usermanual/de/index.adoc) · [CN](docs/usermanual/cn/index.adoc); screenshots in `docs/usermanual/images/`).
- **[Architecture (arc42)](docs/arc42/arc42-template.adoc)** — modular AsciiDoc architecture documentation, C4 views, ADRs, quality requirements, risks, glossary, and appendices (requirements, suite traceability, roadmap, API coverage, runbooks, audits, and test reports).

## License

MIT — see [LICENSE](LICENSE).
