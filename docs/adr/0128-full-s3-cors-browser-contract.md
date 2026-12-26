# ADR 0128: Full S3 CORS Browser Interoperability and Credential Boundary Contract

- **Status:** Accepted
- **Date:** 2026-12-27
- **Scope:** G07 (`s3-reactive-api-adapter`, `bootstrap-application`)

## Context

`REQ-S3-009-M` remained `@validation-pending` while individual CORS facets were tested in isolation. In addition, `S3CorsHandler.allowedOrigin` preferred `"*"` even when the same rule also declared an explicit matching origin.

## Decision

1. **Origin Precedence Fix (`S3CorsHandler.allowedOrigin`):**
   - Prefer explicit or subdomain-wildcard origin matches (returning the request `Origin` and `Access-Control-Allow-Credentials: true`) before falling back to a global `"*"` match.
   - Global `"*"` rules return `Access-Control-Allow-Origin: *` and **never** emit `Access-Control-Allow-Credentials: true`, strictly conforming to Fetch/S3 credential boundaries.
2. **Executable Full-Contract Verification (`REQ-S3-009-M` & `REQ-S3-G07-CORS-001`):**
   - Implement executable Cucumber steps for `REQ-S3-009-M` in `Phase5S3SemanticCompatibilitySteps` and add `S3G07CorsFullContractAcceptanceTest` on `storage-engine` across full server restart verifying ordered rules (explicit, subdomain wildcard, global wildcard), all five S3 methods (`GET`, `PUT`, `HEAD`, `POST`, `DELETE`), documented multi-header S3 requests (`Authorization`, `Content-Type`, `x-amz-*`), `ExposeHeaders`, `MaxAgeSeconds`, `Vary`, and zero permission header leakage on denied exchanges.

## Consequences

- Closes `REQ-S3-009-M` as `@implemented-and-validated` with full end-to-end verification across restarts.
