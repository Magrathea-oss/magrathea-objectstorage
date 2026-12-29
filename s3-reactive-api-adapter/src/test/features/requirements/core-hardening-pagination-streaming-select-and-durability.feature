@business-need @requirement @core-hardening @s3-api @storage-engine
Business Need: Core Hardening — Cursor-Paginated Listings, Streaming S3 Select, and Opt-In Policy Durability Profiles
  To sustain multi-million-object namespaces, large analytical objects, and regulated crash-consistency policies
  without regressing the default PLAIN hot path (ADR 0109, ADR 0133),
  Magrathea Object Storage executes ListObjects v1 and ListObjectVersions through bounded cursor pages,
  streams SelectObjectContent over Flux<DataBuffer> without whole-object DataBufferUtils.join buffering,
  and enforces opt-in GROUP_COMMIT_FSYNC and STRICT_FSYNC barriers per storage policy.

  Background:
    Given a live storage-engine Object Storage server for core hardening validation

  @REQ-HARDEN-001 @functional-requirement @non-functional-requirement @webclient-required @implemented-and-validated
  Scenario: REQ-HARDEN-001 Cursor-paginated ListObjects v1 and ListObjectVersions walk multi-version namespaces in O(maxKeys) pages
    When the client populates versioned and unversioned keys in bucket "harden-bucket" including a delete marker and walks ListObjects v1 and ListObjectVersions with max-keys 2
    Then ListObjects v1 returns non-overlapping lexicographical pages using marker and NextMarker with exact current keys and ETags, ListObjectVersions traverses every version and delete marker using key-marker and version-id-marker without omission or duplication, and specifying version-id-marker without key-marker fails with HTTP 400 "InvalidArgument"

  @REQ-HARDEN-002 @functional-requirement @non-functional-requirement @webclient-required @implemented-and-validated
  Scenario: REQ-HARDEN-002 Streaming SelectObjectContent evaluates multi-chunk CSV, GZIP CSV, and >200 KiB JSON Lines without whole-object buffering
    When the client uploads a multi-chunk CSV object with headers, a GZIP-compressed CSV object, and a 260000-byte JSON Lines object and executes streaming SelectObjectContent queries
    Then header-projected CSV with LIMIT 2 short-circuits cleanly, GZIP CSV decompresses and projects matching rows incrementally, and the large JSON Lines query emits multiple bounded 64 KiB Records EventStream frames followed by accurate Stats and End frames

  @REQ-HARDEN-003 @functional-requirement @non-functional-requirement @webclient-required @implemented-and-validated
  Scenario: REQ-HARDEN-003 Opt-in GROUP_COMMIT_FSYNC and STRICT_FSYNC storage policies enforce fsync barriers while default PLAIN remains zero-force
    When the client uploads objects under "PLAIN", "COMPLIANCE_GROUP", and "COMPLIANCE_STRICT" storage classes and restarts the server
    Then PolicyDurabilityEnforcer records zero sync forces for "PLAIN", fdatasync plus batched directory force for "COMPLIANCE_GROUP", and full metadata force(true) plus committed manifest durability.profile "STRICT_FSYNC" for "COMPLIANCE_STRICT", and all three objects read back byte-for-byte after restart
