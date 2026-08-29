# Local S3 encryption key rotation

Status: validated procedure for the built-in **single-node** secured profile under
`REQ-SEC-019` and `REQ-ADMIN-045/046/048`. This is not an external KMS procedure. The
`cluster` profile deliberately does not register the node-local rotation provider; fixed
HA3 returns HTTP 503 until key-ring authority is consensus-coordinated.

## Preconditions

- `s3.api.enabled=true`, `s3.security.enabled=true`, and the Admin listener are enabled.
- Admin JWT security is enabled outside a trusted isolated network.
- The caller has `magrathea.admin.write`; read-only status accepts either Admin read or
  write scope.
- `s3.security.key-file` is on durable storage, owned by the service account, mode 0600,
  included in encrypted backup, and excluded from source control and ordinary logs. For
  rotation, both the file and its parent directory must be writable by that account so the
  service can atomically replace and fsync the ring. An already owner-only read-only secret
  mount is valid for decryption/startup only, not for this rotation procedure.
- At least one pre-rotation object and credential validation fixture is known.

Never paste the key-ring file, raw Base64 key values, runtime environment, or bearer token
into tickets or retained evidence.

## 1. Record status

```bash
curl --fail --silent --show-error \
  --header "Authorization: Bearer ${ADMIN_READER_TOKEN}" \
  "https://${ADMIN_HOST}:9101/admin/security/s3-keys" | jq .
```

For an interactive check, open `/admin/security/s3-keys` in the Object Storage Admin application. The page uses the same GET endpoint and renders only the allowlisted status fields; it must show the `Local S3 keys` Admin-tools context.

Record only `provider`, `algorithm`, `envelopeVersion`, `currentKeyId`,
`decryptKeyCount`, and `rotationGeneration`. A fresh compatible raw key reports generation
0 and one decrypt-capable key.

HTTP 503 `s3-key-management-provider-not-configured` means this runtime does not own the
local single-node provider. Do not work around it by editing or replacing the key file.

## 2. Protect recovery material

Take an encrypted, access-controlled backup of the complete key file before rotation.
Coordinate it with the object-data backup policy. Verify backup readability and mode, but
do not print its content.

Restoring an older ring after any version-2 write can strand those new objects. The backup
is disaster-recovery material, not an online rollback mechanism.

## 3. Rotate once

```bash
curl --fail --silent --show-error \
  --request POST \
  --header "Authorization: Bearer ${ADMIN_OPERATOR_TOKEN}" \
  "https://${ADMIN_HOST}:9101/admin/security/s3-keys/rotate" | jq .
```

Require all of the following:

- `currentKeyId` changed;
- `rotationGeneration` increased by exactly one;
- `decryptKeyCount` increased by exactly one;
- `envelopeVersion` is `MAGSSE2`;
- no response contains a filesystem path or key material.

For an interactive rotation, use `/admin/security/s3-keys`, review the additive-retention and backup warning, select the explicit confirmation, and activate **Rotate local S3 key**. The action sends the same bodyless POST, disables duplicate submission while pending, and replaces the displayed metadata only with the authoritative response.

Do not retry blindly after a timeout. Re-read status first; the atomic ring may already be
committed. A 403 means the session lacks `magrathea.admin.write`; the UI preserves the last authorized status and does not imply that rotation occurred.

## 4. Validate old and new data

1. Read the chosen pre-rotation object through the S3 endpoint and compare exact bytes.
2. Write a new SSE-S3 object, read it back, and compare exact bytes/ETag.
3. Exercise one configured credential encrypted before rotation.
4. Restart the application normally.
5. Re-read Admin status and both objects; require the same current key ID, generation,
   decrypt-key count, and exact payloads.

Unknown key IDs or authentication failures are incidents. Preserve the current ring and
object evidence; do not delete keys or substitute a backup while writes continue.

## 5. Evidence and alerts

Retain only timestamps, non-secret key IDs, generation/count transitions, HTTP status,
object fixture hashes, and restart results. Alert on:

- an unexpected generation or current-key change;
- HTTP 503/5xx from a configured single-node provider;
- `InvalidObjectState` or unknown-key failures;
- key-file permission/backup failures; or
- any attempt to call rotation in cluster profile.

## Unsupported operations

There is currently no supported key retirement, cryptographic deletion, online
re-encryption, multi-node rotation, external KMS/HSM provider, or magic-less legacy-object
migration. Do not hand-edit `MAGKEY1` records.
