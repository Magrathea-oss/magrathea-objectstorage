@business-need @requirement @magrathea @g10 @webdav @security @s3-api @storage-engine
Feature: Magrathea Object Storage G10 WebDAV, Protected Basic, and Bounded Reactive SPNEGO

  @REQ-G10-001 @functional-requirement @non-functional-requirement @implemented-and-validated
  Scenario: Real curl WebDAV client and SigV4 S3 client share data, metadata, policies, locking, and bounded SPNEGO
    Given a live storage-engine Object Storage server with SigV4 security, WebDAV, Protected Basic, and bounded reactive SPNEGO enabled
    When a real curl WebDAV client attempts plaintext Basic authentication without TLS
    Then the server rejects plaintext Basic with HTTP 401 and a WWW-Authenticate challenge
    When the real curl WebDAV client executes OPTIONS, MKCOL, PUT, and PROPFIND over protected transport
    Then a real SigV4 S3 client reads the exact same bytes and custom metadata written through WebDAV
    When the real SigV4 S3 client writes a second object into the shared bucket
    Then the real curl WebDAV client lists it via PROPFIND and reads an exact byte slice via HTTP Range
    And an S3 explicit-deny policy blocks writes and reads to the restricted prefix on both S3 and WebDAV with HTTP 403
    When the real curl WebDAV client exercises LOCK, un-tokened write conflict, tokened write, UNLOCK, same-bucket MOVE, cross-bucket MOVE conflict, and DELETE
    Then every WebDAV operation enforces its explicit non-POSIX contract and updates the underlying S3 store
    And reactive SPNEGO authentication executes strictly on the dedicated bounded worker pool off Netty event loops and fails closed under saturation
