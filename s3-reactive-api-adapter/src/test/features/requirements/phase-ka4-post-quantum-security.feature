@ka4-post-quantum-security @adr-0143 @requirement
Feature: Wave 4B NIST FIPS 203/204/205 Post-Quantum Cryptography, Hybrid Transport, Tamper-Evident Seals, and Zero-Copy Key-Ring Re-Wrapping

  @REQ-PQC-001 @REQ-PQC-002 @functional-requirement @security-requirement @implemented-and-validated
  Scenario: NIST FIPS 203 ML-KEM-768/1024 deterministic KATs, X25519MLKEM768 hybrid transport handshake, and PARANOID_MODE Post-Quantum-only policy gate enforce fail-closed quantum resistance
    Given a live Magrathea server exposing NIST FIPS 203/204/205 Post-Quantum services and "/admin/storage-policies/validate"
    When deterministic FIPS 203 KAT vectors run for "ML-KEM-768" and "ML-KEM-1024" and a client negotiates an "X25519MLKEM768" hybrid session against "/sts/pqc/hybrid-bundle"
    Then exact shared secrets match, tampered ML-KEM ciphertexts trigger implicit rejection, and "/admin/storage-policies/validate" rejects non-PQC "PARANOID_MODE" algorithms fail-closed while accepting "ML_KEM_1024_AES_256_GCM"

  @REQ-PQC-003 @REQ-PQC-004 @functional-requirement @security-requirement @implemented-and-validated
  Scenario: Hybrid Ed25519 + ML-DSA-65 + SLH-DSA-SHA2-128s audit seals reject tampering on every cryptographic component and zero-copy key-ring rotation re-wraps DEK headers to Hybrid ML-KEM-1024
    Given a live Magrathea server recording tamper-evident S3 security audit events
    When "/sts/pqc/audit-seal" seals the live audit chain tip with hybrid "Ed25519+ML-DSA-65+SLH-DSA-SHA2-128s"
    Then "/sts/pqc/verify-seal" verifies the authentic seal and rejects single-bit tampering on the payload, classical Ed25519 signature, FIPS 204 ML-DSA-65 signature, or FIPS 205 SLH-DSA-SHA2-128s anchor fail-closed with HTTP 403
    And "/sts/pqc/keyring-rewrap" rotates a classical AES-256-GCM DEK header into "X25519+ML-KEM-1024+AES-256-GCM+ML-DSA-87" with zero bulk ciphertext bytes rewritten and "/sts/pki/provision" issues an ML-DSA-65 bound X.509 certificate
