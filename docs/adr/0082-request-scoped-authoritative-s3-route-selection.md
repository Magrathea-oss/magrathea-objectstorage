# ADR 0082: Request-scoped authoritative S3 route selection

- Status: Accepted
- Date: 2026-08-10
- Requirement: `REQ-PERF-028`
- Preserves: ADR 0005 sole `S3PathRouter` authority; ADR 0058 route-owned IAM metadata;
  ADR 0023 Spring Security Reactive authorization

## Context

The post-ADR 0081 profiling-only 185-second run sampled 60.711 GiB of allocation weight and 1,744
garbage collections. `S3ReactiveAuthorizationManager.selectedResource` was the first application
frame for 19.54% of sampled allocation weight and 11.03% of execution samples. Source inspection
confirmed two avoidable costs on every authenticated request:

1. authorization evaluated the complete authoritative `RouterFunction` over an isolated exchange
   to resolve IAM metadata, then WebFlux handler mapping evaluated the same tree again; and
2. authorization called `HandlerStrategies.withDefaults()` per request, rebuilding default codec
   strategy structures even though route selection only needs a stable reader list.

Authorization must continue using metadata attached to the exact selected handler. Replacing it
with an HTTP method/path classifier or second route table would violate ADRs 0005 and 0058.

## Decision

1. The `s3Routes` bean wraps `S3PathRouter.s3Routes()` in `S3RouteSelectionMemoizer`. The wrapper is
   transparent memoization, not a route authority and not an action/resource classifier.
2. On first route demand for one `ServerWebExchange`, the wrapper defers to the authoritative
   router and caches the selected-handler `Mono`, including an empty outcome, in that exchange's
   attributes. A later `RouterFunctionMapping` request over the same exchange reuses the signal.
3. `S3ReactiveAuthorizationManager` routes the actual exchange rather than an isolated attribute
   map. Route-predicate attributes and URI variables selected during authorization therefore remain
   available to dispatch together with the cached handler.
4. The cache key is private to the implementation and cache state lives only in exchange
   attributes. No static/global request map, method/path key, bucket/key, principal, authorization
   header, or body is retained. Two exchanges always evaluate independently.
5. Missing routes retain `s3:NoMatchingRoute`; selected handlers without route metadata retain
   `s3:UnclassifiedRoute`; both remain denied by default.
6. The authorization manager creates the default immutable message-reader list once in its
   constructor and reuses it for `ServerRequest` views. It does not rebuild codec strategies per
   request.
7. Security-disabled requests still route correctly: handler mapping performs the first selection
   and receives the same transparent wrapper semantics.

## Validation

- `S3RouteSelectionMemoizerTest`: 3/3 pass, proving one delegate evaluation for two requests over
  one exchange, cached empty selection, and cross-exchange isolation.
- EP-1 security-services Cucumber passes 19 applicable scenarios (21 / 2), including source-level
  sole-router, fail-closed, actual-exchange, message-reader reuse, and memoization contracts.
- Clean revision `a147dc7` passes 15 in-process security requirements, 15 signed EP-1 AWS CLI,
  234 applicable broad WebTestClient, and Phase 1/2 AWS CLI 9+4 with zero failures.
- Its clean MinIO-first matched packet passes all 32 phase-resource records, zero request/integrity
  failures, no OOM/restart, exact convergence, cleanup/redaction, and checksums. It records 216,661
  Magrathea / 233,132 MinIO operations; PUT ratios are 1.513–2.215 and GET 0.295–1.871. The
  unusually wide product/operation movement remains non-statistical and is not a throughput claim.
- A post-change profiling-only run over the same 185-second workload observes 54.160 GiB sampled
  allocation weight and 1,557 GCs versus 60.711 GiB / 1,744 immediately before the change
  (-10.8% / -10.7%). `selectedResource` falls from 19.54% of allocation weight and 11.03% of
  execution samples to below the reported top-50 application allocation and execution frames;
  default-codec construction classes also leave the top allocation list. This is directional
  profiling evidence, not an isolated throughput magnitude.
- Result SHA-256:
  `e198942f3ca1b765dc887c0fd96d154ecb604a1e2136d44555092b9e7b35bdc0`;
  evidence-manifest SHA-256:
  `db5326ef48caba01bed90d3b6e832a0a45ed136b04e2bb7bfccaee30d4b27721`.

`REQ-PERF-028` is `implemented-and-validated`; raw JFR recordings are deleted after sanitization.

## Consequences

- Authenticated dispatch evaluates the route tree once rather than twice and avoids per-request
  default codec-strategy construction.
- The cached `Mono` and first `ServerRequest` are exchange-scoped and become collectible with the
  completed request; there is no namespace-sized cache.
- Any routing side effect now intentionally occurs during authorization on the real exchange. The
  same authoritative outcome is dispatched, so security metadata and handler identity cannot
  diverge between two evaluations.
