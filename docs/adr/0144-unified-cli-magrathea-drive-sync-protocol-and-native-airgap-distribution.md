# ADR 0144: Wave 5 (`KA-5`) Scoped Admin API Tokens, Unified `magrathea` CLI, 5th Protocol `Magrathea Drive` (`/sync/v1`), and Native Air-Gap Distribution

- **Status:** Accepted
- **Date:** 2026-12-30
- **Requirements:** `REQ-NEW-03`, `REQ-SYNC-001..003`, `REQ-CLI-001..002`, `REQ-PKG-001..006`

## Context

To match and surpass the operational immediacy of `mc` (MinIO), `garage` (GarageHQ), and `rc` (RustFS) while promoting the 5th protocol (**Magrathea Drive**) from `...incoming` to `Active` (`5/5` active protocols), Magrathea Object Storage requires:
1. **Scoped Admin API Tokens (`REQ-NEW-03`)** on the Admin control plane (`admin:read`, `bucket:manage`, `admin:write`) usable by homelab operators, OpenTofu/CI scripts, and the CLI without requiring an external OIDC IdP, while strictly preserving `AdminRouter`'s canonical 31-route inventory and `ADR 0056`'s OAuth2 Resource Server JWT boundary contract.
2. **A Unified Zero-Dependency CLI (`magrathea-cli` / `scripts/magrathea`)** providing single-command operations (`status`, `token issue`, `bucket create|list|quota|policy`, `key create|allow|list|revoke`, `table list|inspect`, `replicate configure|status`, `perf`, `sync push|pull|hydrate|move|rewind`) compilable both as a standalone JAR and as a single GraalVM native binary.
3. **The 5th Sibling Protocol Adapter (`sync-control-reactive-api-adapter` — Magrathea Drive `/sync/v1`)** mounted directly onto the untouched `object-store-reactive-application` (`ReactiveBucketService` + `ReactiveObjectService`) with zero compile coupling to sibling protocol adapters (`S3`, `WebDAV`, `SMB`, `Time Machine`).
4. **Native GraalVM 25 (`native-musl`) Single-Binary & Air-Gap Distribution (`KA-5`)** accompanied by Kubernetes Helm deployment templates (`deploy/helm/magrathea-objectstorage`), Prometheus/Grafana multi-protocol dashboard (`deploy/grafana/magrathea-objectstorage-dashboard.json`), and a deterministic SHA-256-verified `airgap-install.tar.zst` offline installer (`scripts/build-airgap-bundle.sh`).

## Decision

1. **Scoped Admin API Tokens (`ScopedAdminTokenService` + `ScopedAdminTokenWebFilter`):**
   - `POST /admin/security/session` accepts optional `scopes` and `ttlSeconds` parameters and mints HMAC-SHA384-signed `mgt_adm_<payload>.<sig>` tokens carrying `jti`, `sub`, `exp`, and explicit scopes (`admin:read`, `bucket:manage`, `admin:write`) plus instant JTI revocation.
   - `ScopedAdminTokenWebFilter` intercepts `Bearer mgt_adm_...` tokens strictly on the Admin boundary (`admin.server.port` or `/admin/**` when enabled), enforcing fine-grained route authorization (`admin:read` for `GET`/`HEAD` diagnostics; `bucket:manage` for bucket quota and S3 access-key lifecycle; `admin:write` for key-ring rotation, storage policy validation, and cluster membership) while delegating non-`mgt_adm_` bearer tokens unchanged to Spring Security's OAuth2 JWT decoder (`ADR 0056`).
2. **5th Protocol `sync-control-reactive-api-adapter` (`/sync/v1`):**
   - `SyncDeltaCursorHub` assigns monotonic delta cursors with `< 1 ms` direct push fan-out on `/sync/v1` writes and a lightweight `< 250 ms` differential watcher over `ReactiveObjectService` (`0%` idle CPU when unwatched) so changes originating from **S3**, **SMB3**, **WebDAV**, or **Apple Time Machine** stream to connected Drive clients in `< 1 s` via `/sync/v1/{bucket}/stream` (`text/event-stream`).
   - `SyncReactiveHandler` implements `/sync/v1/status`, `/sync/v1/auth/token`, `/sync/v1/{bucket}/changes`, `/sync/v1/{bucket}/stream`, `/sync/v1/{bucket}/files/{*key}` (`If-Match` HTTP 412 conflict detection + `Range` HTTP 206 Files On-Demand partial hydration via `prepareIntegrityVerifiedRangeContent`), `/sync/v1/{bucket}/move` (`O(1)` zero-copy server-side file/folder rename via `ReactiveObjectService.renameObject`), `/sync/v1/{bucket}/versions/{*key}`, and `/sync/v1/{bucket}/rewind/{*key}`.
   - Web Console (`UserWorkspacePage.vue` + `MagratheaDrivePanel.vue`) exposes `/workspace?section=drive` for interactive delta-stream monitoring, conflict-safe push, Files On-Demand Range hydration, zero-copy move, and 1-click Version Rewind.
3. **Unified `magrathea-cli` & `MagratheaDriveSyncEngine`:**
   - Pure-Java 21 `java.net.http.HttpClient` module with zero third-party runtime dependencies: `MagratheaDriveSyncEngine` implements selective folder pull (`--on-demand` `.magrathea-stub.json` 0-byte placeholders), partial/full byte-range hydration, conflict-preserving push (`.conflict-local` copy before download on HTTP 412), zero-copy server-side move, and 1-click version rewind, alongside full bucket/key/table/replication/self-benchmark (`perf`) commands in `MagratheaCli`.
4. **Native & Air-Gap Packaging (`Dockerfile.native`, Helm, Grafana, `build-airgap-bundle.sh`):**
   - All 31 reactor modules (including `table-store-*`, `s3tables-reactive-api-adapter`, `identity-access-*`, `sync-control-reactive-api-adapter`, and `magrathea-cli`) are registered in `Dockerfile`, `Dockerfile.native`, `coverage-report/pom.xml`, and `scripts/check-module-layering.sh`, and `scripts/build-airgap-bundle.sh` produces a self-verifying `airgap-install.tar.zst` archive.

## Consequences

- All **5/5 protocols** (`S3`, `SMB3`, `WebDAV`, `Apple Time Machine`, `Magrathea Drive`) are now `Active` over the untouched reactive application core, paired with a single-command `magrathea` CLI, scoped homelab/automation Admin API tokens, and air-gapped deployment artifacts.
