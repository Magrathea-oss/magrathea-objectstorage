@business-need @requirement @magrathea @g04 @security @s3-api
Feature: G04 Object Storage unified magrathea-security authorization matrix and standalone developer profile

  @REQ-G04-001 @functional-requirement @non-functional-requirement @implemented-and-validated
  Scenario: S3 SigV4, delegated gateway, federated OIDC, workload, revocation, and Admin enforce unified policies with zero persistence on denial
    Given an Object Storage security setup with SigV4 credentials, bucket policies, explicit deny, and Admin scopes
    When a native SigV4 client signs a valid GET request for an allowed object
    Then SigV4 verification succeeds and the unified ObjectStoreApplicationAuthorizer allows the read
    And an authenticated read-only principal is denied on "s3:PutObject" with zero persistent writes
    And a delegated Samba VFS gateway ingress and a WebDAV ingress cannot bypass the S3 explicit-deny policy
    And a workload identity is allowed for authorized bucket writes until revoked, after which writes are denied with zero persistence
    And an OIDC federated Admin caller with read-only scope can read admin state but is denied admin mutations with zero persistent effects
    And standalone LAN homelab operation succeeds only when the developer profile is explicitly enabled while default mode fails closed
