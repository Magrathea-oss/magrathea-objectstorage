# ADR 0061: Durable local S3 key-ring rotation through the Admin Control Plane

- Status: Accepted
- Date: 2026-08-09
- Requirements: `REQ-SEC-019/020`, `REQ-ADMIN-045/046`

## Context

ADR 0060 authenticated new local object and credential ciphertext, but one unversioned
raw master key remained authoritative. Replacing that file directly would make existing
data unreadable, and no operator endpoint distinguished read-only status from a privileged
rotation operation. Rotation has no S3 API equivalent, so it belongs on the Admin Control
Plane and must not create an alternate object API.

## Decision

1. A new installation retains the compatible Base64 256-bit raw key file and writes
   `MAGSSE1`/`MAGSEC1` authenticated envelopes. The first explicit rotation atomically
   upgrades the file to a line-oriented `MAGKEY1` key ring.
2. The key ring records a monotonic rotation generation, one current key identifier, the
   original version-1 decrypt key identifier, and every retained 256-bit decrypt key. Key
   identifiers are the first 128 bits of SHA-256 over key material, rendered as 32 lowercase
   hexadecimal characters; they identify a key but are not key material.
3. Rotation is synchronized in process, generates a fresh 256-bit current key, fsyncs a
   mode-0600 temporary file, atomically replaces the ring, fsyncs the parent directory where
   supported, and only then publishes the immutable in-memory ring. Existing decrypt keys
   are never silently removed. Loading an existing POSIX key file first inspects its mode and
   avoids `chmod` when permissions are already no broader than owner read/write, so a
   pre-hardened deployment secret may be mounted read-only; actual rotation still requires a
   writable key file and parent directory.
4. Post-rotation objects use `MAGSSE2`; credentials use
   `gcm2:Base64(MAGSEC2...)`. Both envelopes carry and authenticate the current key ID.
   Version-1 data remains bound to the original retained key. Unknown or malformed key IDs
   fail closed before plaintext is returned.
5. The Admin adapter exposes only:
   - `GET /admin/security/s3-keys` for provider, algorithm, envelope version, current key ID,
     decrypt-key count, generation, and rotation support; and
   - `POST /admin/security/s3-keys/rotate` for one durable rotation.
   Raw key bytes and the key-ring path never appear in responses or operation errors.
6. Spring Security Reactive's existing Admin boundary grants GET to
   `magrathea.admin.read` or `magrathea.admin.write`, and POST only to
   `magrathea.admin.write`. Neither route is mounted on the S3 listener. Bootstrap owns the
   adapter between the S3 key service and the Admin port, avoiding a production dependency
   from the S3 adapter back into the Admin adapter. The adapter is explicitly excluded
   under the `cluster` profile: node-local rotation is unsafe until key-ring authority is
   consensus-coordinated, so fixed HA3 returns provider-not-configured instead.
7. With no real provider, both routes return truthful HTTP 503
   `s3-key-management-provider-not-configured` responses without invented status.

## Validation

- `REQ-SEC-019` encrypts version-1 object and credential values, rotates, writes version-2
  values, restarts from the durable ring, decrypts all four values exactly, and rejects an
  unknown key ID. Its immutable-secret scenario proves that loading an already owner-only
  file does not change file metadata. A production-bridge HA3 run additionally proves that
  the same loader starts from the mode-0600 read-only secret volume.
- `REQ-ADMIN-045` validates status, rotation, restart persistence, response redaction, route
  inventory, and fail-closed absence through the production `AdminRouter` contract.
- `REQ-ADMIN-046` starts real separate S3/Admin listeners with JWT security and production
  bootstrap composition. The reader can inspect status but receives 403 for rotation; the
  writer rotates successfully; neither Admin response is exposed on the S3 listener.
- `REQ-SEC-020` starts focused Spring composition contexts and proves the provider exists in
  `storage-engine` profile and is absent in `cluster` profile.

## Consequences

- Operators can rotate the built-in local encryption key without stranding previously
  encrypted objects or credentials.
- Rotation is additive. Key retirement, cryptographic deletion, maximum retained-key
  policy, online re-encryption, external KMS/HSM providers, multi-node key-ring
  coordination, backup escrow/restore rehearsal, and pre-candidate magic-less object
  migration remain separate requirements. Rotation is deliberately unavailable in cluster
  profile until that authority exists.
- The local key ring is sensitive runtime state and must be backed up and protected like
  object data. API status is deliberately metadata-only.
- Complete-body SSE buffering and synchronous inspection-copy I/O remain unchanged by this
  decision and continue to block a production-ready security claim.
