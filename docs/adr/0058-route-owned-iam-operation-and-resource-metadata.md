# ADR 0058 — Route-owned IAM operation and resource metadata

Date: 2026-08-09

## Status

Accepted — route-owned metadata remains implemented and validated for the selected core,
object-tagging, and multipart routes by `REQ-SEC-015` and `REQ-SEC-016`. ADR 0082 supersedes
only the isolated/double route-selection mechanism with request-scoped authoritative memoization.

## Context

S3 authorization previously derived actions from only HTTP method and path depth.
That approximation classified every object GET as `s3:GetObject`, even when
`S3PathRouter` had selected GetObjectTagging, GetObjectAcl, ListParts, or another
query-specific operation. A bucket PUT could similarly be mistaken for CreateBucket.
The resulting policy and audit action could disagree with the handler that actually
executed.

ADR 0005 makes `S3PathRouter` the sole HTTP route authority. Adding a second method,
path, header, and query classifier inside security would inevitably drift from its
ordered predicates. Spring Security authorization normally executes before WebFlux
functional handler mapping, so the selected handler is not yet available on the
original exchange.

## Decision

### Carry IAM metadata on the actual route handler

`S3PathRouter` wraps selected handler functions with `S3RouteAuthorization.iam(...)`.
The wrapper carries:

- the exact IAM action, such as `s3:GetObjectTagging` or `s3:GetObject`; and
- one resource scope: service, bucket, or object.

Object and bucket identifiers are resolved from the path variables produced by the
selected route predicate. Security does not split or reinterpret the raw URI.
Initially classified routes cover service listing, core bucket lifecycle/listing,
core object lifecycle, object tagging, and multipart initiation/part/list/complete/
abort operations. A selected handler without metadata receives the explicit
`s3:UnclassifiedRoute` action, which fails closed for granular policies. A deliberate
wildcard policy may still authorize it.

### Ask the same RouterFunction which handler is selected

`S3ReactiveAuthorizationManager` receives the `s3Routes` bean and invokes
`RouterFunction.route(...)` before making its Spring Security decision. This evaluates
the exact ordered route predicates declared by `S3PathRouter`; it introduces no second
route table or action classifier and never invokes the handler.

Spring route predicates mutate request attributes while combining path patterns. A
first implementation reused the live exchange and caused the later independent handler
mapping to capture `bucket` twice, returning HTTP 500. The initial correction routed
against an isolated attribute map. ADR 0082 now supersedes that mechanism: authorization
routes the real exchange through `S3RouteSelectionMemoizer`, and later handler mapping
reuses the same selected-handler signal instead of evaluating the predicates again.

The selected resource and expected-owner header are passed to
`S3SecurityAuthorizer`. Existing explicit-deny-before-allow behavior remains unchanged.
Audit events record the selected action, bucket, and key. The secured bucket-policy
and versioning configuration routes subsequently gained their specific bucket-scoped
actions; this does not imply complete IAM or object-versioning semantics.
Bucket-tag GET uses `s3:GetBucketTagging`, while both PUT and DELETE use
`s3:PutBucketTagging`. The DELETE mapping follows the AWS
[DeleteBucketTagging API permission](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteBucketTagging.html)
consulted on 2026-10-31; it is not a separate `s3:DeleteBucketTagging` action.
Bucket-CORS GET uses `s3:GetBucketCORS`, while PUT and DELETE use
`s3:PutBucketCORS`; the latter mapping follows AWS's
[DeleteBucketCors API permission](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteBucketCors.html),
consulted on 2026-10-31.

## Validation

The shared Business Need `REQ-SEC-015` uses the same object path and HTTP GET method
for two operations. A reader granted only `s3:GetObjectTagging` can retrieve the exact
`classification=internal` tag, while ordinary GetObject is denied. Audit evidence
records `s3:GetObjectTagging`/allow and `s3:GetObject`/deny for the same bucket and key.
The scenario passes independently through WebTestClient and actual AWS CLI runners.

The partial shared `REQ-SEC-020` and `REQ-SEC-021` scenarios additionally exercise
secured policy retrieval and independent bucket-versioning configuration read/write
permissions through both clients. The latter checks configuration state only, not
object versioning behavior. Partial `REQ-SEC-022` exercises the bucket-tag actions,
including read-only denial of deletion, preservation of the prior tag, authorized
deletion, and the corresponding per-principal audit decisions. Partial
`REQ-SEC-023` exercises equivalent CORS configuration authorization and audit
behavior; it does not establish browser preflight or full CORS compatibility in
secured mode.

The maintainer Ability `REQ-SEC-016` verifies that the production router attaches
metadata to the actual GetObject and GetObjectTagging handlers, that the reactive
manager asks the injected RouterFunction for the selected handler, that it contains no
HTTP method/path action classifier, and that unclassified handlers use the fail-closed
action.

The focused EP-1 gate passes 34 executions with zero failures: 14 WebTestClient
requirements, 14 AWS CLI requirements, and 6 security-service Ability scenarios. The
validation also corrected `TaggingQuery` XML nesting so AWS CLI receives the exact tag
keys and values rather than empty tag objects.

## Consequences

- `S3PathRouter` remains the sole route-selection authority.
- IAM policies and audit records can distinguish operations sharing method and path.
- Adding a supported granular route requires colocated IAM metadata; omission is
  visible and fail-closed rather than silently mapped to a coarse action.
- Under ADR 0082, route selection and handler behavior are each evaluated once; the
  exchange-scoped selected-handler signal is not a second route table or namespace cache.
- The selected initial set is not a claim that all mapped S3 operations have complete
  IAM semantics. Remaining routes require requirement-first classification.

## Related decisions

- [ADR 0005 — RouterFunction functional WebFlux pattern](0005-routerfunction-functional-webflux-pattern.md)
- [ADR 0023 — Reactive Spring Security for S3 Security](0023-reactive-spring-security-for-s3-security.md)
- [ADR 0056 — Independently switchable Admin boundary](0056-independent-spring-security-reactive-admin-boundary.md)
