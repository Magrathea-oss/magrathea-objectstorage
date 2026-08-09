# ADR 0060: Versioned authenticated local S3 encryption envelopes

- Status: Accepted
- Date: 2026-08-09
- Requirements: `REQ-SEC-009`, `REQ-SEC-013`, `REQ-SEC-017`, `REQ-SEC-018`

## Context

The EP-1 local key service encrypted SSE-S3 object bytes with AES-CTR and a nonce
deterministically derived from `bucket/key`. Rewriting the same key reused the same
keystream, and neither object nor credential ciphertext carried an authentication tag.
The HTTP filter also let the handler calculate object size and ETag over ciphertext.
Those properties were incompatible with an enterprise-production confidentiality and
integrity boundary even though the earlier bounded requirement proved only that a small
plaintext was absent at rest and readable after restart.

The local key service remains a bounded built-in provider. It is not an external KMS,
and the SSE filter still retains complete PUT and GET bodies. Those separate rotation,
streaming, bulkhead, and provider risks were not closed by this decision; ADR 0061
subsequently adds bounded additive local-key rotation.

## Decision

1. New SSE-S3 object ciphertext uses AES-256-GCM with a fresh 96-bit `SecureRandom`
   nonce for every encryption operation and a 128-bit authentication tag.
2. The binary `MAGSSE1` envelope is `magic || nonce || ciphertext-and-tag`. The GCM
   associated data binds the envelope version, bucket length/name, and object-key
   length/value. Moving ciphertext to another S3 resource therefore fails closed.
3. New encrypted credential values use
   `gcm1:Base64(MAGSEC1 || nonce || ciphertext-and-tag)` and bind a distinct credential
   context as associated data. A modified envelope, nonce, ciphertext, or tag is rejected
   without returning plaintext.
4. Existing random-nonce AES-CTR credential records remain readable for migration through
   the normal durable credential upsert path. Magic-less AES-CTR object ciphertext is not
   auto-detected: fallback after a damaged object magic would create a cryptographic
   downgrade oracle. A future upgrade from any pre-candidate object dataset requires an
   explicit offline migration procedure.
5. The SSE filter applies only to ordinary object PUT/GET paths, not query subresources or
   CopyObject request bodies. It carries trusted plaintext length and MD5 ETag measurements
   through an exchange attribute so persisted S3 metadata remains about client plaintext,
   not envelope bytes.
6. `REQ-SEC-017` validates two identical overwrites through both WebTestClient and real AWS
   CLI: both succeed and read back, while the captured committed envelopes have the
   versioned magic, contain no plaintext, and differ. `REQ-SEC-018` validates envelope,
   nonce, ciphertext, tag, bucket binding, key binding, credential tamper rejection, and
   restart decryption through the production key service.

## Consequences

- Deterministic nonce reuse and unauthenticated local object/credential encryption are
  removed for new data.
- A ciphertext integrity or resource-binding failure is a typed fail-closed
  `S3EncryptionException`; messages contain no plaintext.
- The raw 256-bit local master-key file format remains compatible across this change.
- Complete-body SSE buffering, synchronous inspection-copy I/O, external KMS/HSM
  integration, online re-encryption, key retirement, and explicit legacy-object migration
  remain open production-hardening work. ADR 0061 separately governs additive local-key
  rotation; this ADR itself makes no streaming or external-provider completion claim.
