# ADR 0097: CRYPT authenticated-encryption codec and envelope

- Status: Accepted — implementation-informed (CRYPT subset of `REQ-TRANSFORM-001` remote-validated GREEN, Slice 2, 2026-08-16; CRYPT+EC validated Slice 5, 2026-08-25; COMPRESS+EC validated Slice 6, 2026-08-25/26, evidence report `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S6-001.md`); REQ-TRANSFORM-001 stays @partial (7 of 8 examples validated: NONE/PLAIN, COMPRESS, CRYPT, ERASURE_CODING, COMPRESS+CRYPT, CRYPT+EC, COMPRESS+EC); only PARANOID_MODE remains @not-implemented
- Date: 2026-08-16
- Requirements: `REQ-TRANSFORM-001` (CRYPT example, `transform-crypt-v1` / `TRANSFORM_CRYPT`); `REQ-TRANSFORM-005` (schema-4 authority, @not-implemented/planned)
- Relates to: ADR 0095 (manifest-authoritative reversible storage-transform composition), ADR 0060 (versioned authenticated local S3 encryption envelopes), ADR 0061 (additive local-key rotation)

## Context

ADR 0095 §5 defines storage-policy CRYPT as authenticated encryption behind a storage-engine
application port, following ADR 0060's security properties: AES-256-GCM, a versioned envelope,
96-bit nonce uniqueness, a 128-bit authentication tag, and framed encryption that binds associated
data before plaintext is released downstream. ADR 0095 also requires a non-secret key
identifier/generation from a key provider, historical-decrypt retention, a committed inverse plan
in the manifest, and a fail-closed taxonomy. CRYPT must be a real authenticated-encryption codec,
not a pass-through no-op that an orchestrator could label `EXECUTED` with equal input/output hashes.

The CRYPT subset of `REQ-TRANSFORM-001` (Slice 2) is now implemented and remote-validated GREEN
(`EV-REQ-TRANSFORM-001-S2-001`, 2026-08-16) for `transform-crypt-v1` / `TRANSFORM_CRYPT` on both
the WebTestClient and AWS CLI runners, plus physical `MAGCRYP1` ciphertext-envelope evidence and
nonce-uniqueness evidence. This ADR records the concrete codec and envelope decisions that make
that physical authenticated behavior durable and reversible, and the exact framing/AAD/key
contracts that the mechanism tests now pin.

## Decision

### 1. AES-256-GCM via the JDK `javax.crypto` API

The CRYPT codec uses AES-256-GCM through the JDK `javax.crypto` `Cipher`/GCM API (`AES/GCM/NoPadding`)
with a 256-bit key and a 128-bit authentication tag. This introduces **no new dependency** — the
JDK-only path supplies the cipher. The domain algorithm value is `EncryptionAlgorithm.AES_GCM`,
and the YAML catalog maps an `AES_GCM` mode to that domain algorithm (not to `SSE_S3`, which would
contradict the resolver's CRYPT-preservation condition).

### 2. Versioned `MAGCRYP1` ciphertext-envelope layout

The physical whole-object artifact is a versioned authenticated ciphertext envelope with a
big-endian `uint32` length prefix:

```text
uint32-BE length prefix || "MAGCRYP1" || 96-bit SecureRandom nonce || ciphertext-and-tag
```

- Length prefix: big-endian `uint32` of the envelope/frame length.
- Magic: the fixed `MAGCRYP1` marker distinguishes the versioned envelope from any pass-through or
  legacy representation.
- Nonce: a fresh 96-bit `SecureRandom` nonce per encryption operation; never reused.
- Ciphertext-and-tag: AES-256-GCM output including the 128-bit authentication tag.

Physical evidence: the committed whole-object artifact begins `0001 0024 4d41 4743 5259 5031`
(= length `0x00010024` 65668, then `MAGCRYP1`, then the nonce), proving a real enveloped
ciphertext rather than pass-through.

### 3. Framed encryption

Encryption is framed and bounded: `frameDecodedLimit` 65536 and `frameCount` 64 for a 4 MiB object
(`decodedLength` 4194304). Each frame is authenticated before its plaintext is released downstream;
the decoder enforces the committed decoded length and rejects output beyond it. No codec path
aggregates the complete object (bounded-memory requirement, ADR 0095 §8).

### 4. Per-frame AAD ordinal rule

Associated data binds each frame's **1-based ordinal in emission order**, not the running total
frame count. The encoder uses a dedicated per-frame ordinal counter; the decoder reconstructs the
same 1-based ordinal with a matching `incrementAndGet()`. AAD binds the envelope version, the
immutable object/manifest identity, the frame ordinal, and the committed resource binding — never
key material. (The partial encoder's `frameCount.get()` made every frame share the same ordinal
after the whole input buffer was consumed and failed the GCM tag on multi-frame streams; the fixed
dedicated counter and matched decoder ordinal make multi-frame streams authenticate.)

### 5. Key provider

`AesGcmKeyProvider` returns a **non-secret** key `id`/`generation` — for this slice
`crypt-key-001` / generation 1 — and retains old generations as decrypt-capable for historical
decrypt. Keys never enter manifests, logs, metrics, test packets, or filenames. Runner fixture key
material lives only in runner glue (`transform-crypt-v1.keys.properties` + runner-only constants),
never in the shared feature text.

### 6. Non-secret `EncryptionDescriptor` in the existing schema-2 manifest

The manifest persists a non-secret `EncryptionDescriptor` (keyId `crypt-key-001`, generation 1,
algorithm `AES_GCM`, envelopeVersion 1, tagSize 128, framing `MAGCRYP1|nonce(12)|ciphertext-and-tag;
uint32-BE-length-prefix`, binding, frameDecodedLimit 65536, decodedLength 4194304, encodedLength
4196864, frameCount 64, decoded/encoded SHA-256 checksums) **under its own self-checksum** in the
EXISTING schema-2 manifest (`schemaVersionFor` emits TYPED_ARTIFACT_SCHEMA_VERSION=2 for this
non-EC transformed object). This satisfies REQ-TRANSFORM-001's acceptance criteria (RQR-006
reconciliation). Schema-4 manifest authority remains **@not-implemented/planned** under
REQ-TRANSFORM-005 and is NOT claimed for this slice.

### 7. Fail-closed taxonomy

The inverse decrypt fails closed — without returning unauthenticated plaintext — when:

- the committed key generation is missing;
- the resource binding changed (AAD mismatch fails the GCM tag);
- the envelope is malformed (length, magic, or layout contradiction);
- nonce/layout evidence contradicts committed metadata;
- the authentication tag fails; or
- output exceeds the committed decoded length.

These failures surface as typed fail-closed errors and never emit unauthenticated bytes.

### 8. Nonce uniqueness

Two writes of identical input produce **different** ciphertext (fresh 96-bit nonce), and both
artifacts remain decryptable after restart, each with its own committed binding (copy artifacts
carry a different object-key binding and must be decrypted with that binding, not the primary's).

## Consequences

- A physical authenticated ciphertext-envelope artifact is published for CRYPT objects, never
  pass-through: whole-object bytes begin with the `MAGCRYP1` envelope and the committed
  `encodedChecksum` matches the stored artifact.
- Nonce-uniqueness evidence exists: two identical writes yield two distinct ciphertext artifacts
  (WebTestClient and AWS CLI roots), both independently decryptable to the exact 4 MiB plaintext.
- Diagnostics carry no plaintext, key material, or nonce secret: the `encryption` descriptor is
  non-secret, and the scenario-root scan asserts no artifact equals the raw plaintext and no
  `.properties` file embeds key material.
- Authenticated encryption always adds envelope/tag overhead (`encodedLength` 4196864 vs
  `decodedLength` 4194304 for the 4 MiB fixture); reports expose real stored length, not the
  plaintext length.
- Historical decrypt is possible only while the named key generation is retained as decrypt-capable
  (ADR 0095 §3); rotation keeps old generations.
- The CRYPT subset (Slice 2), the ERASURE_CODING / `EC_4_2` subset (Slice 3), the CRYPT+EC
  combined subset (Slice 5), and the COMPRESS+EC combined subset (Slice 6) are implemented and
  remote-validated GREEN; `REQ-TRANSFORM-001` remains `@partial` — 7 of 8 examples validated
  (NONE/PLAIN, COMPRESS, CRYPT, ERASURE_CODING, COMPRESS+CRYPT, CRYPT+EC, COMPRESS+EC) — and only
  the combined subset `PARANOID_MODE` is not implemented.

## Alternatives considered

### Pass-through no-op encryption

Rejected. It leaves bytes unchanged while an orchestrator could synthesize an `EXECUTED` outcome
with equal input/output hashes, failing `ENABLED_TRANSFORM_NOT_APPLIED`; the physical
`MAGCRYP1` envelope and `encodedChecksum` evidence rule it out.

### Legacy `AesGcmEncryptionAdapter` with unrelated random keys

Rejected. It generates unrelated random keys for encryption and decryption, so it is not a
persistent reversible storage format and is not connected to the active write/read pipeline
(ADR 0095). The new `AesGcmKeyProvider` + committed descriptor + decoder make CRYPT durable and
reversible.

### Encrypting EC shards after coding

Rejected. It changes inverse order, multiplies independent key/nonce metadata, and makes EC
survivor validation depend on per-shard decrypt before reconstruction (ADR 0095 §5/§6). EC follows
encryption so parity protects the exact authenticated representation that must be recovered before
decryption.

### Aggregating the complete object for codec simplicity

Rejected. It violates the existing bounded-memory streaming requirement and makes the supported
object envelope unsafe under concurrency (ADR 0095 §8). CRYPT is framed (`frameDecodedLimit` 65536,
`frameCount` 64) and never collects an object-sized body.

## Validation plan

- Shared feature `s3-reactive-api-adapter/src/test/features/requirements/storage-policy-transform-round-trip.feature`,
  CRYPT example (`transform-crypt-v1` / `TRANSFORM_CRYPT`), validated through both WebTestClient
  (`TransformCryptWebTestClientRequirementsCucumberTest`) and AWS CLI
  (`TransformCryptAwsCliRequirementsCucumberTest`) runners — each 1/1 GREEN on
  `paperboy@192.168.5.157` (Java 21 + Maven 3.9.16 + AWS CLI 2.34.32), remote-only semantic
  validation; local runs limited to `test-compile` and fast mechanism iteration.
- `AesGcmCodecMechanismTest` (9 cases): exact authenticated round trip; envelope layout + `MAGCRYP1`
  magic; nonce uniqueness (two identical writes differ, both decrypt); tag tamper fails closed with
  no plaintext; missing key generation fails closed; changed associated-data binding fails the GCM
  tag; AAD binds version/ordinal/object/keyId (never key material); high-entropy input physically
  enveloped and exactly reversible; output beyond committed decoded length rejected.
- Regression guard: `TransformCompressWebTestClientRequirementsCucumberTest` still 1/1 GREEN after
  moving the CRYPT runners into sibling glue packages (`...crypttransform` / `...cryptawscli`), so
  each Cucumber Spring runner loads exactly one `@CucumberContextConfiguration`.
- The shared feature status is `@partial` — the CRYPT (Slice 2), ERASURE_CODING / `EC_4_2`
  (Slice 3), CRYPT+EC (Slice 5), and COMPRESS+EC (Slice 6) examples are validated; only the
  combined subset `PARANOID_MODE` remains `@not-implemented`, so the full requirement is NOT
  `@implemented-and-validated`. Schema-4 authority is @not-implemented/planned under
  REQ-TRANSFORM-005.

## Related decisions

- ADR 0095 — manifest-authoritative reversible storage-transform composition (§5 physical CRYPT
  contract; schema-2-recorded CRYPT descriptor; schema-4 authority planned/@not-implemented under
  REQ-TRANSFORM-005; bounded-memory framing).
- ADR 0060 — versioned authenticated local S3 encryption envelopes (AES-256-GCM, versioned
  envelope, 96-bit nonce uniqueness, 128-bit tag; CRYPT follows these properties behind the
  storage-engine port).
- ADR 0061 — additive local-key rotation (historical-decrypt retention for named key generations).
- ADR 0096 — GZIP compression level fixed at the JDK default 6 (COMPRESS subset, implementation-informed).
