# ADR 0056 — Independently switchable Spring Security Reactive Admin boundary

Date: 2026-08-08

## Status

Accepted — implemented and validated for `REQ-ADMIN-038..044`.

## Context

Magrathea intentionally exposes the S3 Data Plane and Admin Control Plane through
separate reactive listeners. They have different protocols, identities, privileges,
and deployment exposure. Operators must be able to disable either boundary without
moving its routes onto the other listener.

The S3 adapter already uses Spring Security Reactive for SigV4 authentication and
policy authorization. The dedicated Admin listener, however, previously converted
`AdminRouter` directly with `RouterFunctions.toHttpHandler`. That preserved port
separation but did not apply a Spring Security chain. In addition, `AdminRouter`
returned its routes from an `@Bean` method, allowing Spring Boot's main WebFlux server
to discover the same Admin routes. Packaged static Admin assets could also be exposed
by the main server's automatic welcome-page mapping.

A replacement must preserve ADR 0005's functional `RouterFunction` style, ADR 0023's
Spring Security Reactive authority, the existing separate listener, and independent
activation. It must not introduce a parallel token parser, custom authentication
framework, controller annotations, or an alternate object API.

## Decision

### Independent activation

The supported properties are:

- `s3.api.enabled` / `S3_API_ENABLED` for S3 route and S3 security auto-configuration;
- `admin.api.enabled` / `ADMIN_API_ENABLED` for the dedicated Admin listener and its
  security configuration; and
- `admin.security.enabled` / `ADMIN_SECURITY_ENABLED` for trusted-mode versus OAuth2
  Resource Server behavior on the enabled Admin listener.

Disabling the Admin boundary creates no `AdminNettyWebServer` and binds no Admin port.
Before choosing the primary Spring `ApplicationContext` type, the production bootstrap
reads `s3.api.enabled` from the fully prepared Environment. A disabled S3 boundary uses
a non-web application context, creates no `s3Routes` `RouterFunction`, and binds no
primary HTTP port. The independently managed Admin listener can still run from that
context. In Admin-only mode the bootstrap also enables Spring's process keep-alive so
Reactor Netty's daemon event loops cannot let the JVM exit before lifecycle shutdown.
Both boundaries may be disabled without binding either configured port.

### RouterFunction and port isolation

`AdminRouter.adminRoutes()` remains the sole functional Admin route definition but is
not a general application-context `RouterFunction` bean in the combined bootstrap.
`AdminServerConfig` obtains that router explicitly and hosts it only on the Admin
listener. `AdminApiApplication` exposes the same router as a bean only in explicit
standalone Admin mode. Its highest-precedence boundary marker applies the same Admin
security chain without creating an S3 route or listener.

The main WebFlux server disables automatic static-resource and welcome-page mappings.
Admin UI assets remain available through the explicit functional routes assembled by
`AdminServerConfig`; they are not implicitly published on the S3 port.

### Spring Security Reactive composition

The Admin listener applies a standard `SecurityWebFilterChain` by using Spring
Security's `WebFilterChainProxy`. Its `HttpHandler` is assembled with the same
`HandlerStrategies`, exception handlers, locale resolver, and functional WebFlux
semantics used by `RouterFunctions.toHttpHandler`.

When `admin.security.enabled=true`, Spring Security OAuth2 Resource Server validates
JWT bearer tokens through a configured `ReactiveJwtDecoder`:

- `/admin/health`, `/admin/live`, and `/admin/ready` are orchestration probes and remain
  anonymously callable;
- GET and HEAD Admin resources require `SCOPE_magrathea.admin.read` or
  `SCOPE_magrathea.admin.write`; and
- mutating methods require `SCOPE_magrathea.admin.write`.

Missing issuer/JWK/decoder configuration fails application startup. Secured mode never
downgrades to trusted mode. Trusted mode remains an explicit configuration for local or
otherwise isolated environments; it is not an enterprise exposure claim.

The Admin listener marks its exchanges with an internal boundary attribute before its
`WebFilterChainProxy`. The Admin chain matches only marked exchanges, so its higher
bean order cannot challenge or authorize requests arriving on the S3 listener. The S3
chain remains the Spring Security authority for S3 requests and is conditional on
`s3.api.enabled`.

## Validation

The shared Business Need in
`s3-reactive-api-adapter/src/test/features/requirements/phase-ep7-admin-panel.feature`
is reused by the in-process `PhaseEp7AdminServerBoundaryCucumberTest` and the
black-box `PhaseEp7PackagedBoundaryCucumberIT`. The packaged runner is bound to Maven
Failsafe after Spring Boot repackaging and starts the resulting JAR with an isolated
filesystem root and environment. It validates all four combined-bootstrap activation
states:

- enabled S3 with disabled Admin;
- disabled S3 with enabled Admin, no bound S3 port, and explicit process keep-alive;
- both boundaries disabled with neither reserved port bound; and
- both enabled with route and static-asset isolation between real ephemeral ports.

The in-process real-listener runner reuses those scenarios and additionally validates
secured standalone Admin deployment with no S3 listener, Admin security challenges that
do not leak onto S3, anonymous/reader/operator JWT behavior, and fail-closed startup
without a `ReactiveJwtDecoder`.

For each disabled boundary the packaged harness retains an exclusive loopback port
reservation during startup. Any accidental listener bind therefore fails startup
rather than escaping a polling window. All four combined-bootstrap activation states
are executed as separate JVMs; the listenerless state must exit successfully, while
S3-only, Admin-only, and dual-listener processes remain live until test lifecycle
shutdown. The two S3-enabled states additionally execute AWS CLI `s3api list-buckets`
against the real packaged endpoint and verify the isolated bucket collection.

The local Java 21 Maven `verify` lifecycle executes four selected packaged scenarios
with no failures and produces
`bootstrap-application/target/cucumber-json/phase-ep7-packaged-boundary.json`. The
canonical CI workflow now runs the same post-repackage gate and retains Cucumber,
Failsafe, process-log, and AWS CLI evidence for 30 days; no remote result is claimed
until that workflow executes this revision. Existing Admin API contract
scenarios, EP-1 SigV4 scenarios, storage-engine Admin integration, and quota
integration remain independent regression evidence.

## Consequences

- The two HTTP boundaries retain independent lifecycle and exposure.
- Admin authentication and authorization use Spring Security extension points rather
  than bespoke bearer processing.
- Existing deployments that rely on Admin routes through the S3 port must move to the
  documented Admin port; that accidental duplicate exposure is intentionally removed.
- Browser OIDC login/PKCE, external issuer interoperability, TLS termination, token
  revocation policy, and organization-specific claim mapping require separate
  requirements and deployment validation. This ADR does not claim them.

## Related decisions

- [ADR 0005 — RouterFunction functional WebFlux pattern](0005-routerfunction-functional-webflux-pattern.md)
- [ADR 0023 — Reactive Spring Security for S3 Security](0023-reactive-spring-security-for-s3-security.md)
- [ADR 0026 — Magrathea Product Shell and Product Extension contracts](0026-magrathea-product-shell-and-product-extension-contracts.md)
