@ka5-cli-drive-and-tokens @adr-0144 @requirement
Feature: Wave 5 (KA-5) Scoped Admin API Tokens, Unified magrathea CLI, 5th Protocol Magrathea Drive (/sync/v1), and Air-Gap Bundle

  @REQ-NEW-03 @functional-requirement @security-requirement @implemented-and-validated
  Scenario: Scoped Admin API Tokens enforce admin:read, bucket:manage, and admin:write authority and fail closed on missing or revoked tokens
    Given a Magrathea server booted with S3 SigV4 security, Admin boundary scoped-token enforcement, and the 5th protocol Magrathea Drive enabled
    When an unauthenticated client calls "/admin/backend-status" on the Admin port
    Then the Admin boundary rejects the request fail-closed with HTTP 401
    When the operator issues three scoped Admin tokens via "magrathea token issue" for "admin:read", "bucket:manage", and "admin:write"
    Then the "admin:read" token succeeds on "GET /admin/backend-status" and is rejected with HTTP 403 on "PUT /admin/buckets/drive-space/quota"
    And the "bucket:manage" token succeeds on "PUT /admin/buckets/drive-space/quota" and "POST /admin/security/access-keys" and is rejected with HTTP 403 on "POST /admin/security/s3-keys/rotate"
    And the "admin:write" token succeeds on "POST /admin/security/s3-keys/rotate" and fails closed with HTTP 401 immediately after its JTI is revoked

  @REQ-SYNC-001 @REQ-SYNC-002 @REQ-SYNC-003 @functional-requirement @implemented-and-validated
  Scenario: 5th protocol Magrathea Drive (/sync/v1) delivers sub-second cross-protocol push deltas, Files On-Demand HTTP 206 Range hydration, If-Match conflict preservation, zero-copy move, and 1-click Version Rewind
    Given a Magrathea server booted with S3 SigV4 security, Admin boundary scoped-token enforcement, and the 5th protocol Magrathea Drive enabled
    And versioned bucket "drive-team" is created via "magrathea bucket create"
    When a Magrathea Drive client opens a live "/sync/v1/drive-team/stream" push connection while an S3 client uploads "docs/architecture.md"
    Then the Drive stream receives the cross-protocol delta cursor notification for "docs/architecture.md" in under 1000 milliseconds
    When workstation A pushes "notes/plan.txt" v1 via "magrathea sync push", an S3 client updates "notes/plan.txt" to v2, and workstation A modifies "notes/plan.txt" offline and pushes again
    Then "magrathea sync push" detects the If-Match precondition conflict and preserves workstation A's offline edit as "notes/plan.txt.conflict-local" without overwriting v2
    When workstation B pulls "drive-team" with "--on-demand" and hydrates bytes "0-15" of "docs/architecture.md"
    Then workstation B receives a 0-byte ".magrathea-stub.json" placeholder followed by an exact 16-byte HTTP 206 Range slice
    When the Drive client executes a zero-copy move from "docs/architecture.md" to "published/architecture.md" and rewinds "notes/plan.txt" to its initial v1 versionId
    Then "published/architecture.md" is immediately readable with identical bytes and "notes/plan.txt" head content equals v1

  @REQ-CLI-001 @REQ-CLI-002 @REQ-PKG-006 @functional-requirement @operational-requirement @implemented-and-validated
  Scenario: Unified magrathea CLI executes status, bucket, key, table, replicate, and perf self-benchmark commands and air-gap packaging produces a SHA-256-verified bundle
    Given a Magrathea server booted with S3 SigV4 security, Admin boundary scoped-token enforcement, and the 5th protocol Magrathea Drive enabled
    When the operator runs "magrathea status", "magrathea bucket list", "magrathea key create/allow/list/revoke", "magrathea table list", "magrathea replicate configure/status", and "magrathea perf"
    Then every unified CLI command exits with status 0 and "magrathea perf" reports positive throughput with zero errors
    When "scripts/build-airgap-bundle.sh" packages the offline distribution into a staging directory
    Then the generated air-gap archive and its internal "SHA256SUMS" manifest verify cleanly alongside Helm chart and Grafana dashboard assets
