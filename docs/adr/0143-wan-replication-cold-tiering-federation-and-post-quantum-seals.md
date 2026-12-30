# ADR 0143: Wave 4 (`KA-4`) Multi-Site WAN Replication, ILM Remote Cold Tiering, Identity Federation, and NIST FIPS 203/204/205 Post-Quantum Seals

- **Status:** Accepted
- **Date:** 2026-12-30
- **Requirements:** `REQ-MULTISITE-001..002`, `REQ-TIER-001..002`, `REQ-FED-001..003`, `REQ-PQC-001..004`

## Context

Enterprise, Defense, Healthcare, and Geo-Distributed deployments require:
1. **Asynchronous Multi-Site WAN S3-to-S3 Replication** that tolerates high-latency links and prolonged WAN blackouts without stretching low-latency Raft consensus across continents, supporting both Active-Passive and loop-free Active-Active topologies.
2. **ILM Remote Cold Tiering** (`<Transition>` Lifecycle rules) moving cold payloads off hot NVMe onto cold archive storage while preserving verified stubs and canonical `RestoreObject` (`x-amz-restore`) rehydration.
3. **Identity & Access Federation (`identity-access` Bounded Context)** supporting AWS STS `AssumeRoleWithWebIdentity` (OIDC), LDAP/Active Directory, Kerberos/SPNEGO (`GSSAPI`), and `CertificateProvisioningPort` (`LocalCaCertificateProvisioningAdapter` in standalone `developer` homelab profile; HTTP integration with **Magrathea PKI**) while preserving 100% standalone 1-command boot with zero mandatory external services.
4. **End-to-End Post-Quantum Cryptography (NIST FIPS 203 `ML-KEM`, FIPS 204 `ML-DSA`, FIPS 205 `SLH-DSA`, CNSA 2.0)** protecting against *"Harvest Now, Decrypt Later"* attacks across `PARANOID_MODE` (strictly Post-Quantum-only, fail-closed), tamper-evident Audit / WORM / Iceberg checkpoints, WAN transport sessions (`X25519MLKEM768`), and zero-copy DEK header key-ring rotation.

## Decision

1. **Pure Hexagonal `identity-access` Bounded Context:**
   - `identity-access-domain` (zero production dependencies): `StsTemporaryCredentials`, `WebIdentityTokenClaims`, `LdapAuthenticatedEntry`, `KerberosServiceTicket`, `ProvisionedCertificate`, `PostQuantumSealReceipt`, `HybridKemSessionAgreement`, and domain exceptions.
   - `identity-access-application`: `OidcTokenVerifierPort`, `EnterpriseDirectoryAndKerberosPort`, `CertificateProvisioningPort`, `PostQuantumTrustSealPort`, and `ReactiveIdentityFederationService`.
   - `identity-access-infrastructure`:
     - `NistPostQuantumCryptoEngine` (`org.bouncycastle:bcprov-jdk18on:1.85` lightweight PQC primitives, zero global JCA provider mutation, GraalVM 25 `native-musl` safe): hybrid `Ed25519 + ML-DSA-65` + optional stateless hash-based `SLH-DSA-SHA2-128s` seals; `X25519MLKEM768-HKDF-SHA384` session key exchange; zero-copy `Classical AES-256-GCM -> Hybrid X25519 + ML-KEM-1024 + ML-DSA-87` DEK header re-wrapping; deterministic FIPS 203 KAT vector verifier.
     - `BuiltInOidcTokenVerifierAdapter`: verifies `EdDSA`, `RS256`, and Post-Quantum `ML-DSA-65` OIDC JWTs with built-in local homelab JWKS support.
     - `BuiltInLdapAndKerberosKdcAdapter`: PBKDF2-HMAC-SHA384 embedded LDAP directory (with external `ldap://`/`ldaps://` delegation) + offline Kerberos v5 KDC & RFC 4178 GSS-API `0x60` SPNEGO ticket verifier bridged into WebDAV `SpnegoTokenVerifier`.
     - `LocalCaCertificateProvisioningAdapter` & `MagratheaPkiHttpAdapter`: standalone ECDSA P-384 X.509 v3 Root CA with composite `ML-DSA-65` subject-key binding in homelab `developer` profile and HTTP adapter for **Magrathea PKI**.
2. **STS Temporary Credentials (`ASIA...`) & Fail-Closed SigV4 `X-Amz-Security-Token`:**
   - `S3CredentialStore` and `S3SigV4Verifier` validate TTL-bounded `ASIA...` credentials and enforce constant-time `X-Amz-Security-Token` verification (`InvalidToken` / `ExpiredToken` HTTP 403 fail-closed).
3. **Crash-Safe Asynchronous WAN Replicator (`DurableWanReplicationEngine`):**
   - Persists outbound WAN `PUT`/`DELETE` replication tasks in a dedicated `OrderedDiskReferenceIndex` WAL (`<storageRoot>/wan-replication-wal`), negotiates `X25519MLKEM768` hybrid transport MACs alongside canonical AWS SigV4 headers, applies exponential backoff across WAN blackouts, prevents Active-Active loops via `REPLICA` / `X-Magrathea-Wan-Replica` stamping, and transitions source `x-amz-replication-status` from `PENDING` to `COMPLETED`.
4. **ILM Cold Tiering (`IlmRemoteColdTierEngine`):**
   - Extends `BucketLifecycleConfiguration` with `<Transition>` rules, offloads aged payloads to remote S3 or cold-tier archive volumes, replaces local hot NVMe data with a 0-byte stub sealed via `Ed25519 + ML-DSA-65`, enforces `403 InvalidObjectState` until `RestoreObject`, and verifies both SHA-256 and the PQC seal fail-closed upon rehydration.

## Consequences

- Magrathea achieves geo-distributed WAN resilience, enterprise IAM/Kerberos/OIDC federation, and full NIST FIPS 203/204/205 Post-Quantum protection while retaining 100% standalone LAN/homelab autonomy and Wave 1.5 zero-waste S3 hot-path efficiency.
