# ADR 0123: Reactive WebDAV Ingress Adapter, Protected Basic, and Bounded Non-Servlet SPNEGO

- **Status:** Accepted (2026-12-26, G10)
- **Extends:** ADR 0023, ADR 0121, ADR 0122

## Context

Legacy and desktop clients require WebDAV access to Magrathea Object Storage over the exact same durable buckets, objects, metadata, and authorization rules as S3 HTTP. Because Magrathea Object Storage is built on Spring Boot 4.2 WebFlux / Reactor Netty, mounting a Servlet-based Kerberos/SPNEGO filter into the reactive chain is invalid and would violate event-loop safety.

## Decision

1. **Dedicated Reactive Adapter Module (`webdav-reactive-api-adapter`)**:
   - Exposes WebDAV under a configurable prefix (default `/webdav`, disabled by default via `webdav.api.enabled=false`) using Spring Boot auto-configuration (`WebDavAutoConfiguration`) and a dedicated `@Order(10)` `SecurityWebFilterChain` matching `/webdav` and `/webdav/**`.
   - Routes directly onto `ReactiveBucketService` and `ReactiveObjectService` with zero parallel filesystem or metadata store and zero dependencies on `cluster-*` or `storage-engine-*`.
2. **Unified Application Authorization**:
   - Every WebDAV method authorizes through `ObjectStoreApplicationAuthorizer` with `ingressChannel="webdav"`, mapping WebDAV operations onto canonical S3 actions (`s3:ListAllMyBuckets`, `s3:ListBucket`, `s3:CreateBucket`, `s3:DeleteBucket`, `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`).
   - Any S3 allow/deny policy (including explicit prefix denies) blocks WebDAV with `403 Forbidden` identically to S3 HTTP without mutating storage.
3. **Explicit Non-POSIX WebDAV Contract**:
   - Supported methods: `OPTIONS` (`DAV: 1, 2`), `PROPFIND` (Depth `0` and `1`; `Depth: infinity` rejected with `403`), `MKCOL` (bucket or zero-byte directory marker), `HEAD`, `GET` (including streaming `Range` -> `206 Partial Content` / `416`), `PUT` (streaming), `DELETE` (object or empty bucket/prefix; non-empty prefix rejected `409 Conflict`), `MOVE` (same-bucket single object with `Overwrite`; cross-bucket rejected `409 Conflict`; recursive directory move rejected `501 Not Implemented`), `LOCK`/`UNLOCK` (bounded TTL advisory write locks in `WebDavLockRegistry`, enforcing `423 Locked` on conflicting writes).
   - Path traversal (`..`, `.`, `\`, NUL, control chars) is rejected with `400 Bad Request`. No POSIX symlink, hardlink, inode, or chmod semantics are promised.
4. **Authentication (Protected Basic, Bounded Reactive SPNEGO, D17 Developer Profile)**:
   - **Protected HTTP Basic**: verifies against `S3CredentialStore` in constant time and rejects plaintext HTTP Basic fail-closed (`401` + `WWW-Authenticate`) unless served over HTTPS, trusted `X-Forwarded-Proto: https`, or explicit loopback opt-in.
   - **Non-Servlet Reactive SPNEGO**: `BoundedSpnegoAuthenticator` offloads blocking JGSS/Kerberos verification (`GssApiSpnegoTokenVerifier`) onto a dedicated bounded `ThreadPoolExecutor` (`magrathea-spnego-verify-*`) with strict concurrency, queue capacity, timeout, fail-closed `503` on saturation, and `DisposableBean`/`AutoCloseable` cleanup.
   - **D17 `developer` profile**: explicit opt-in fallback (`webdav.api.developer-profile-enabled=true`) for standalone homelab/LAN use; disabled by default.

## Consequences

- Real WebDAV clients (`curl`, Finder, DAV clients) and SigV4 S3 clients observe identical bytes, custom `x-amz-meta-*` metadata, and authorization denials on the same durable Storage Engine root.
- Client-specific quirks (such as Windows WebClient requiring TLS or registry tuning for Basic auth and non-atomic recursive folder renames) remain explicitly documented rather than masked behind fake POSIX behavior.
