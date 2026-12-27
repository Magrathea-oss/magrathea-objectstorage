# ADR 0134: Dual-Profile Security Posture, Full AWS IAM/Bucket Policy Condition Engine, 64 KiB Streaming SSE-C, and Pluggable KMS Port

## Status

Accepted — 2026-12-27

## Context

Following Wave 1 (`ADR 0132` and `ADR 0133`), Magrathea Object Storage still carried four security-posture gaps before reaching enterprise and standalone LAN/homelab production readiness:

1. **Dual deployment posture (`production` vs `developer`):**
   - Enterprise deployments require a strict fail-closed startup posture under `SPRING_PROFILES_ACTIVE=storage-engine,production` that refuses anonymous S3 or Admin boundaries, refuses auto-bootstrap shortcuts, refuses ephemeral `/tmp` or `target/` storage/key directories, refuses empty active credential stores, and validates external KMS configuration before accepting traffic.
   - Conversely, standalone LAN/homelab operators (`SPRING_PROFILES_ACTIVE=storage-engine,developer`) require zero external dependencies (no external OIDC IdP, no external Vault/KMS) while still running real SigV4 authentication, durable encrypted credentials, hash-chained audit logging, and full 5 GiB PUT / 5 TiB Multipart backup capacity out of the box.
2. **Incomplete IAM and S3 Bucket Policy evaluation:**
   - Prior to this decision, `S3ReactiveAuthorizationManager` evaluated stored S3 Bucket Policies only as coarse `Action`/`Resource` `Deny` filters (treating `Allow` statements as non-granting and treating all `Principal` and `Condition` blocks as conservatively matching on `Deny` per `REQ-SEC-019`), and `S3SecurityAuthorizer` evaluated only flat prefix allow/deny tuples without JSON IAM policies, policy variables (`${aws:username}`), or typed `Condition` operators.
3. **Opaque metadata-only `SSE-C` handling:**
   - `x-amz-server-side-encryption-customer-*` headers were echoed as metadata without validating customer 256-bit keys or encrypting object payloads with customer-supplied keys.
4. **Hardcoded local-file master key storage:**
   - `LocalS3KeyManagementService` wrote raw Base64 256-bit DEKs directly to `s3-local-master.key` without an envelope-wrapping port for external enterprise KMS engines such as HashiCorp Vault / OpenBao Transit.

## Decision

1. **Dual-Profile Security (`S3DualProfileSecurityValidator` & `S3DeveloperBootstrapInitializer`):**
   - **`production` profile (`application-production.properties`):** Enables `s3.security.enabled=true`, `s3.security.fail-closed-validation=true`, `s3.security.auto-bootstrap=false`, `admin.security.enabled=true`, and `storage.engine.integrity.scrub.repair-policy=QUARANTINE`. `S3DualProfileSecurityValidator` fails startup closed if `production` and `developer` are simultaneously active, if S3 or enabled Admin security is disabled, if `auto-bootstrap` is enabled, if `storage.engine.filesystem.root` or local `s3.security.key-file` points to an ephemeral path (`target/`, `/tmp`, or `java.io.tmpdir`, unless `s3.security.allow-ephemeral-root=true` is explicitly set for isolated test harnesses), if zero active S3 credentials exist, or if external KMS settings are incomplete.
   - **`developer` profile (`application-developer.properties`):** Enables `s3.security.enabled=true`, `s3.security.auto-bootstrap=true`, `admin.security.enabled=false`, and `webdav.api.developer-profile-enabled=true` (converged in `WebDavAutoConfiguration`). On first boot when no credentials exist, `S3DeveloperBootstrapInitializer` provisions `${storage.engine.filesystem.root}/metadata/security/` containing `s3-local-master.key`, encrypted `s3-credentials.tsv` (`homelab-admin`, `arn:aws:iam::000000000000:root`), `s3-policies.tsv`, `s3-audit.tsv`, and an owner-only (`0600`) receipt `homelab-root-credentials.properties` (adopting `MAGRATHEA_ROOT_ACCESS_KEY` / `MAGRATHEA_ROOT_SECRET_KEY` when supplied or generating cryptographic credentials), then reloads them idempotently across restarts.

2. **Full AWS IAM & S3 Bucket Policy Evaluation Engine (`S3IamPolicyEngine`):**
   - Evaluates JSON IAM identity policies (`s3.security.principal-policies`) and stored S3 Bucket Policies across `Effect` (`Allow`/`Deny`), `Principal`/`NotPrincipal` (wildcard `*`, 12-digit AWS account IDs, `:root` account delegation ARNs, IAM user/role wildcard ARNs, and local principal names), `Action`/`NotAction` (case-insensitive wildcards), `Resource`/`NotResource` with `${aws:username}`, `${aws:userid}`, `${aws:PrincipalAccount}`, `${aws:PrincipalArn}` policy variable interpolation, and typed `Condition` operators:
     - `StringEquals`, `StringNotEquals`, `StringEqualsIgnoreCase`, `StringNotEqualsIgnoreCase`, `StringLike`, `StringNotLike`
     - `ArnEquals`, `ArnNotEquals`, `ArnLike`, `ArnNotLike`
     - `NumericEquals`, `NumericNotEquals`, `NumericLessThan`, `NumericLessThanEquals`, `NumericGreaterThan`, `NumericGreaterThanEquals`
     - `DateEquals`, `DateNotEquals`, `DateLessThan`, `DateLessThanEquals`, `DateGreaterThan`, `DateGreaterThanEquals`
     - `Bool`, `Null`
     - `IpAddress`, `NotIpAddress` via a pure numeric IPv4/IPv6 literal & CIDR matcher (never calling `InetAddress.getByName`, guaranteeing zero blocking DNS lookups on Netty event-loop threads)
     - Set prefixes `ForAnyValue:` / `ForAllValues:` and `...IfExists` suffixes.
   - Enforces authentic AWS S3 policy combination (`Explicit Deny > IAM Allow || Bucket Policy Allow > Implicit Deny`) while honoring `PublicAccessBlock.restrictPublicBuckets()` on wildcard `Allow` statements and preserving `REQ-SEC-019` fail-closed `Deny` behavior whenever a legacy local short principal carries no mapped `principalArn` or `accountId`.

3. **Bounded 64 KiB Streaming `SSE-C` (`MAGSSEC1\0STRM1` & `S3CustomerEncryptionSupport`):**
   - Validates `x-amz-server-side-encryption-customer-algorithm=AES256`, exact 32-byte Base64 `customer-key`, and constant-time matching 16-byte Base64 `customer-key-MD5` (rejecting invalid parameters or mixing with `x-amz-server-side-encryption` with HTTP `400`).
   - Streams `PUT`, `GET`, ranged `GET`, versioned `GET`, and `CopyObject` (source decryption and/or destination encryption) through bounded 64 KiB AES-256-GCM authenticated frames (`MAGSSEC1\0STRM1` + 16-byte key-MD5 + 12-byte random `streamId`, binding `bucket`, `key`, `keyMd5`, `streamId`, `frameOrdinal`, and `finalFlag` in AAD).
   - Strips raw customer key headers downstream and persists only `x-magrathea-internal-ssec=1` and `x-magrathea-internal-ssec-key-md5=<base64Md5>` in object metadata — raw customer key bytes never touch disk, metadata manifests, or audit logs. Missing customer keys on `GET`/`HEAD`/`CopyObject` fail with HTTP `400 InvalidRequest`; wrong customer keys fail with HTTP `403 AccessDenied`. Unsecured header-echo compatibility (`REQ-SINGLENODE-PUTHDR-010`, algorithm-only `PUT` when `s3.security.enabled=false`) remains intact.

4. **Pluggable KMS Master-Key Port (`S3MasterKeyProvider` & `HttpVaultTransitS3MasterKeyProvider`):**
   - Introduces `S3MasterKeyProvider` with default standalone `local` (`0600` Base64 keyring) and `vault-transit` (`POST /v1/{mount}/encrypt/{keyName}` and `POST /v1/{mount}/decrypt/{keyName}` via `X-Vault-Token`).
   - Envelope wrap/unwrap executes only on keyring startup load and explicit Admin key rotation (`rotate()`), persisting `vault-transit:vault:v...` envelopes on disk while keeping unwrapped DEKs in memory so per-object S3 `PUT`/`GET` hot paths incur zero external KMS network round-trips.

## Consequences

- **Positive:**
  - `production` deployments cannot accidentally boot anonymously or on ephemeral storage, while `developer` LAN/homelab deployments auto-bootstrap real SigV4 + local KMS + durable audit security with zero external infrastructure.
  - Multi-tenant S3 Bucket Policies and IAM Policies enforce real AWS conditions (CIDR allowlists, TLS enforcement, home-prefix `${aws:username}` isolation, SSE upload mandates, temporal windows) without DNS blocking.
  - `SSE-C` encrypts and authenticates multi-frame objects in bounded 64 KiB windows with zero raw customer key persistence and zero heap accumulation.
  - Default `PLAIN` hot-path performance (`ADR 0109`) is completely untouched when SSE headers and bucket encryption are absent.
- **Boundaries & Verification:**
  - Verified by `S3IamPolicyEngineAndKmsProviderTest` (`REQ-SEC-WAVE2` unit & mock Vault Transit envelope rotation suite) and `Wave2SecurityIamSseCKmsAcceptanceTest` (`REQ-SEC-WAVE2-001..004` live HTTP Gherkin scenarios), alongside existing `Ep1SecurityServicesSpecsCucumberTest` and `PhaseEp1SecurityIdentityRequirementsCucumberTest`.
