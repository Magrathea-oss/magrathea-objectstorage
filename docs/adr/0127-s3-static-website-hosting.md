# ADR 0127: S3 Static Website Hosting Endpoint (IndexDocument, ErrorDocument, Redirects)

- **Status:** Accepted
- **Date:** 2026-12-27
- **Scope:** G07 (`s3-reactive-api-adapter`, `bootstrap-application`)

## Context

`PutBucketWebsite`, `GetBucketWebsite`, and `DeleteBucketWebsite` persisted `BucketWebsiteConfiguration`, but no live HTTP route served static websites from stored bucket objects.

## Decision

1. **Dedicated Website Hosting Handler (`S3WebsiteHandler`):**
   - Mounted ahead of the REST API routes in `S3ApiConfig.s3Routes` on both:
     - Path-hosted prefix: `GET`/`HEAD` `/_website/{bucket}`, `/_website/{bucket}/`, `/_website/{bucket}/{*path}` (LAN/homelab friendly without custom DNS).
     - Virtual-hosted website endpoints: `GET`/`HEAD` matching `Host: {bucket}.s3-website.*`.
   - Enforces path traversal rejection (`..`) and blocks internal `.magrathea-internal/` keys.
2. **Full AWS S3 Website Serving Semantics:**
   - `RedirectAllRequestsTo` -> `301 Moved Permanently` preserving path and configured protocol.
   - `IndexDocument` -> serves real stored `{prefix}{indexDocument}` on root and trailing-slash directories, and returns `302 Found` trailing-slash redirect when a non-slash path matches `{path}/{indexDocument}`.
   - Object-level `x-amz-website-redirect-location` header persisted on `PutObject` -> `301 Moved Permanently` to target location.
   - `ErrorDocument` -> streams the real stored error document bytes with HTTP `404 Not Found` and extension-derived `Content-Type` (`text/html`, etc.).
   - Deleting the website configuration via `DeleteBucketWebsite` immediately returns `404 NoSuchWebsiteConfiguration`.

## Consequences

- Upgrades `PutBucketWebsite`, `GetBucketWebsite`, and `DeleteBucketWebsite` to `implemented-and-validated` with full restart durability on `storage-engine`.
- Leaves S3 REST API routes (`GET /{bucket}` = `ListObjects`, `GET /{bucket}/{key}` = `GetObject`) completely unaffected.
