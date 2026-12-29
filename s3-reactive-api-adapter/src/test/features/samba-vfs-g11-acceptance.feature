@business-need @requirement @magrathea @g11 @samba @grpc @webdav @s3-api @storage-engine
Feature: Magrathea Object Storage G11 Samba VFS Dedicated gRPC Gateway and 3-Way Cross-Ingress Parity

  @REQ-G11-001 @functional-requirement @non-functional-requirement @implemented-and-validated
  Scenario: Dedicated Samba VFS gRPC gateway enforces dual identity, shared S3 policies, 3-way S3/WebDAV/SMB parity, cross-ingress locking, and restart durability
    Given a live storage-engine Object Storage server with SigV4 S3, WebDAV, and dedicated Samba VFS gRPC gateway enabled
    When a Samba VFS gRPC client proves native C HMAC delegation parity and writes an object on behalf of alice
    Then both a real SigV4 S3 client and a real curl WebDAV client read the exact same bytes and metadata
    When the real curl WebDAV client writes a second object into the shared bucket
    Then the Samba VFS gRPC client observes it via Stat, ListDir, and ReadRange with exact bytes
    And an untrusted gateway is rejected with UNAUTHENTICATED and a trusted gateway attempting arbitrary user impersonation is rejected with PERMISSION_DENIED
    And an S3 explicit-deny policy blocks the restricted prefix across Samba gRPC, WebDAV, and S3 without persisting any side effect
    When Samba acquires an exclusive advisory lock on an object
    Then WebDAV writes without the lock token fail with HTTP 423 and succeed once Samba releases the lock
    When Samba renames an object, deletes another, and the full server and gRPC gateway restart on the same durable root
    Then a freshly reconnected Samba VFS gRPC client and SigV4 S3 client observe all durable post-restart state with zero parallel storage authority
