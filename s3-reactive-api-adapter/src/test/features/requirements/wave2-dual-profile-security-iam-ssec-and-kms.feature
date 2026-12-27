@requirement @security @iam @bucket-policy @ssec @kms @profiles
Business Need: Dual-profile production and homelab security posture, full AWS IAM and Bucket Policy condition evaluation, 64 KiB streaming SSE-C, and pluggable KMS envelope protection
  As an enterprise platform engineer or standalone LAN homelab operator running Magrathea Object Storage,
  I want the production profile to fail closed on any anonymous, ephemeral, or uncredentialed configuration while the developer profile auto-bootstraps zero-dependency local SigV4 security, full IAM and Bucket Policy conditions, and 64 KiB streaming SSE-C without persisting customer keys,
  So that Magrathea delivers enterprise multi-tenant security and zero-dependency homelab autonomy without regressing its reactive streaming hot path.

  Rule: Production profile fails startup closed on insecure posture while developer profile auto-bootstraps durable standalone LAN/homelab security

    @implemented-and-validated @REQ-SEC-WAVE2-001 @functional-requirement @non-functional-requirement @security @profiles @production
    Scenario: Production profile rejects conflicting developer activation, disabled S3 security, ephemeral storage paths, and empty active credentials
      Given a storage-engine deployment harness for dual-profile security validation
      When the operator attempts to boot the "production" profile with conflicting "developer" profile, disabled S3 security, an ephemeral storage root, or zero active S3 credentials
      Then every invalid "production" boot attempt fails closed before opening traffic with an explicit startup validation error

    @implemented-and-validated @REQ-SEC-WAVE2-002 @functional-requirement @non-functional-requirement @security @profiles @developer @homelab
    Scenario: Developer profile auto-provisions owner-only root SigV4 credentials, local AES-256-GCM keyring, and durable audit store without external IdP or KMS
      Given a fresh standalone storage directory with zero external OIDC IdP or external KMS configured
      When the server starts under the "storage-engine,developer" profile, serves signed S3 bucket and object operations using the generated owner-only receipt credentials, and restarts
      Then unsigned S3 requests are rejected with HTTP 403, the generated owner-only receipt credentials authenticate and persist objects durably across the restart, and the durable hash-chained audit file passes integrity verification

  Rule: S3 Bucket Policies and IAM JSON Policies enforce Principal, policy variables, and typed Condition blocks over live SigV4 HTTP requests

    @implemented-and-validated @REQ-SEC-WAVE2-003 @functional-requirement @security @authorization @iam @bucket-policy
    Scenario: IAM home-prefix policy variables and Bucket Policy IpAddress and SSE conditions combine with Explicit Deny overriding Allow
      Given a live secured storage-engine server with mapped ARN principals "alice" and "bob"
      When "alice" accesses her "${aws:username}/" prefix via IAM policy and a Bucket Policy grants "bob" access to "shared/" only from CIDR "10.77.0.0/16" while denying unencrypted PutObject uploads without "x-amz-server-side-encryption"
      Then "alice" can write encrypted objects under "alice/" but is denied under "bob/", "bob" is allowed from "10.77.4.12" when supplying "x-amz-server-side-encryption: AES256" and denied from "192.168.9.9" or when omitting the encryption header

  Rule: Streaming SSE-C encrypts multi-frame objects in bounded 64 KiB AES-256-GCM windows without persisting customer keys

    @implemented-and-validated @REQ-SEC-WAVE2-004 @functional-requirement @non-functional-requirement @s3-api @security @encryption @ssec @streaming
    Scenario: Multi-frame 190000-byte SSE-C objects stream through 64 KiB MAGSSEC1 frames, reject missing or wrong customer keys, never persist customer keys, and support CopyObject re-encryption
      Given a live secured storage-engine server for streaming SSE-C validation
      When the client uploads a 190000-byte object "ssec/secret-archive.bin" with a 256-bit SSE-C customer key A, probes HeadObject and GetObject without a key and with wrong key B, reads full and ranged bytes with key A, and copies the object to "ssec/rotated-copy.bin" under customer key B
      Then the stored disk artifact carries the "MAGSSEC1" streaming header with zero plaintext markers and zero raw customer key bytes anywhere under the storage root, missing-key probes return HTTP 400, wrong-key probes return HTTP 403, full and ranged reads return exact bytes, and "ssec/rotated-copy.bin" decrypts exclusively with customer key B
