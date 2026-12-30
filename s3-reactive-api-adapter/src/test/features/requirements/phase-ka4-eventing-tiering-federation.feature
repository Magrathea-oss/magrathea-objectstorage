@ka4-wan-tiering-and-federation @adr-0143 @requirement
Feature: Wave 4 (KA-4) Multi-Site WAN S3 Replication, ILM Remote Cold Tiering, and Enterprise Identity Federation

  @REQ-MULTISITE-001 @REQ-MULTISITE-002 @functional-requirement @implemented-and-validated
  Scenario: Asynchronous multi-site WAN S3-to-S3 replication survives WAN blackout via durable LSM WAL and prevents Active-Active loops
    Given two independent secured Magrathea sites "site-a" and "site-b" configured for bidirectional Active-Active WAN replication on bucket "geo-shared"
    When "site-a" uploads "alpha.json" and "site-b" uploads "beta.json" while both sites are online
    Then both sites converge with "COMPLETED" origin status, "REPLICA" replica status, and zero infinite ping-pong replication loops
    When "site-b" goes offline during a WAN blackout while "site-a" uploads "blackout-1.bin", uploads "blackout-2.bin", and deletes "alpha.json"
    Then "site-a" retains the pending mutations in its durable LSM WAL queue with "PENDING" replication status until "site-b" returns online and automatically drains all queued mutations to "COMPLETED"

  @REQ-TIER-001 @REQ-TIER-002 @functional-requirement @implemented-and-validated
  Scenario: ILM Lifecycle Transition offloads cold NVMe payloads to verified PQC-sealed cold stubs and rehydrates transparently upon RestoreObject
    Given a secured Magrathea server with bucket "ilm-cold-bucket" configured with a Lifecycle Transition rule to "GLACIER"
    When a 131072-byte dataset "archive/q4.bin" is uploaded and the ILM cold-tier transition sweep executes
    Then hot NVMe payload bytes drop to zero while HeadObject reports storage class "GLACIER" and Content-Length 131072 and GetObject rejects unrestored reads with HTTP 403 "InvalidObjectState"
    When the client invokes S3 RestoreObject on "archive/q4.bin"
    Then the Post-Quantum stub seal and SHA-256 digest verify cleanly and subsequent GetObject and HeadObject return "x-amz-restore" with byte-identical 131072-byte content

  @REQ-FED-001 @REQ-FED-002 @REQ-FED-003 @functional-requirement @security-requirement @implemented-and-validated
  Scenario: Standalone developer homelab profile supports OIDC AssumeRoleWithWebIdentity, LDAP, and Kerberos SPNEGO STS federation with fail-closed X-Amz-Security-Token enforcement
    Given a standalone Magrathea server booted in developer and storage-engine profiles with S3 SigV4 security and WebDAV enabled and zero external servers
    When a client exchanges a Post-Quantum ML-DSA-65 signed OIDC WebIdentityToken via AWS STS "AssumeRoleWithWebIdentity" while an expired OIDC token is rejected fail-closed
    Then the issued temporary "ASIA" credentials succeed on SigV4 PutObject and GetObject with "X-Amz-Security-Token" and fail closed with HTTP 403 "InvalidToken" when "X-Amz-Security-Token" is missing or tampered
    And built-in LDAP bind "/sts/ldap-token" and offline Kerberos KDC SPNEGO "/sts/kerberos-token" plus WebDAV "Authorization: Negotiate" authenticate end-to-end
