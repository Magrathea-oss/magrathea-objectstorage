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
- Broad signed S3/AWS CLI and clean matched phase-resource evidence remain pending.
  `REQ-PERF-028` is `partial`; profiling attribution does not predict throughput magnitude.

## Consequences

- Authenticated dispatch evaluates the route tree once rather than twice and avoids per-request
  default codec-strategy construction.
- The cached `Mono` and first `ServerRequest` are exchange-scoped and become collectible with the
  completed request; there is no namespace-sized cache.
- Any routing side effect now intentionally occurs during authorization on the real exchange. The
  same authoritative outcome is dispatched, so security metadata and handler identity cannot
  diverge between two evaluations.
