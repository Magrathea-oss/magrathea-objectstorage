# ADR 0095: Manifest-authoritative reversible storage-transform composition

- Status: Proposed — requirement-first; COMPRESS subset is implemented and remote-validated GREEN (Slice 1, 2026-08-14); CRYPT subset is implemented and remote-validated GREEN (Slice 2, 2026-08-16); ERASURE_CODING (EC_4_2) subset is implemented and remote-validated GREEN (Slice 3, 2026-08-21, both WebTestClient and AWS CLI runners, physical explicit 4+2 shard-set evidence, evidence report `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S3-001.md`); COMPRESS+CRYPT subset is implemented and remote-validated GREEN (Slice 4, 2026-08-23, both WebTestClient and AWS CLI runners 1/1 each, authorized host paperboy@192.168.5.157, evidence report `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S4-001.md`); CRYPT+EC subset is implemented and remote-validated GREEN (Slice 5, 2026-08-25, both WebTestClient and AWS CLI runners 1/1 each, authorized host paperboy@192.168.5.157, evidence report `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S5-001.md`); COMPRESS+EC subset is implemented and remote-validated GREEN (Slice 6, 2026-08-25/26, both WebTestClient and AWS CLI runners 1/1 each plus regression 12/12 GREEN, evidence report `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S6-001.md`); REQ-TRANSFORM-001 stays @partial (7 of 8 examples validated: NONE/PLAIN, COMPRESS, CRYPT, ERASURE_CODING, COMPRESS+CRYPT, CRYPT+EC, COMPRESS+EC); the remaining combined subset (PARANOID_MODE) remains @not-implemented
- Date: 2026-08-11
- Requirements: `REQ-TRANSFORM-001` through `REQ-TRANSFORM-008`, `REQ-PERF-041`
- Relates to: ADR 0025 conditional chunking, ADR 0032/0039 local EC, ADR 0060 authenticated local S3 encryption, and ADR 0094 bounded signed PUT execution

## Context

The signed `PLAIN` PutObject path is now characterized with a stateless SigV4 boundary and one
bounded filesystem AIO budget. The next requested characterization covers compression, encryption,
and erasure coding, individually and in every combination. Performance evidence is meaningful only
if each selected transform is physical, reversible, restart-safe, and validated through the S3 API.

The current source cannot yet support that claim:

- `StorageEnginePipelineConfig` supplies `NoOpCompressionStep` and `NoOpEncryptionStep` to the
  active `DataProcessingPipeline`;
- enabling compression or encryption in YAML can therefore leave bytes unchanged while the
  orchestrator synthesizes an `EXECUTED` outcome with equal input/output hashes;
- the class named `ZstdCompressionAdapter` uses JDK `Deflater`, not ZSTD, and is not connected to
  the active write/read pipeline;
- the legacy `AesGcmEncryptionAdapter` generates unrelated random keys for encryption and
  decryption, so it is not a persistent reversible storage format and is not connected to the
  active write/read pipeline;
- the read pipeline verifies and concatenates typed artifacts but has no generic inverse
  compression or storage-policy decryption stage; and
- `FixedStripeErasureCodingStep` is physical and `REQ-PIPELINE-015` already validates local EC-only
  persistence/readback, but this does not validate composition with compression or encryption.

S3 SSE-S3 is a separate external feature. `S3ServerSideEncryptionWebFilter` uses the authenticated
local key service but currently buffers complete request/response bodies. It must not be substituted
for the storage-policy `CRYPT` stage in a transform benchmark or silently composed into double
encryption.

The owner further decided that every subset of COMPRESS, CRYPT, and EC must be reversible, and that
the versioned all-enabled profile is named `PARANOID_MODE`. A future version will also enable DEDUP.
That requires a single generic composition model rather than eight hand-written read paths.

## Decision

### 1. Ordered transform algebra

The initial forward representation order is:

```text
logical object
  -> optional COMPRESS
  -> optional CRYPT
  -> optional ERASURE_CODING
  -> STORE
```

The inverse is derived mechanically by reversing only the steps recorded as physically applied:

```text
verified stored artifacts
  -> optional EC_REASSEMBLY or EC_RECONSTRUCTION
  -> optional DECRYPT
  -> optional DECOMPRESS
  -> logical object response
```

The complete three-transform power set is therefore:

| COMPRESS | CRYPT | EC | Forward representation | Inverse read |
|---|---|---|---|---|
| off | off | off | `NONE` | `NONE` |
| on | off | off | `COMPRESS` | `DECOMPRESS` |
| off | on | off | `CRYPT` | `DECRYPT` |
| off | off | on | `ERASURE_CODING` | `EC_REASSEMBLY` |
| on | on | off | `COMPRESS, CRYPT` | `DECRYPT, DECOMPRESS` |
| on | off | on | `COMPRESS, ERASURE_CODING` | `EC_REASSEMBLY, DECOMPRESS` |
| off | on | on | `CRYPT, ERASURE_CODING` | `EC_REASSEMBLY, DECRYPT` |
| on | on | on | `COMPRESS, CRYPT, ERASURE_CODING` | `EC_REASSEMBLY, DECRYPT, DECOMPRESS` |

Compression precedes encryption because authenticated ciphertext is intentionally
incompressible. EC follows encryption so parity protects the exact authenticated representation
that must be recovered before decryption. Systematic EC with all data shards present may reassemble
without matrix reconstruction, but it remains the EC inverse stage and must enforce committed shard
identity, length, checksum, geometry, ordering, and transformed logical length. Missing shards use
the existing bounded reconstruction boundary only when the committed survivor rules allow it.

An absent transform is absent: it creates no adapter, codec state, key operation, scheduler,
workspace, file, or synthetic `EXECUTED` outcome.

### 2. DEDUP and `PARANOID_MODE`

`PARANOID_MODE` is the reserved storage-profile/storage-class name for the immutable profile version
that enables every transformation supported by that version. It is not a special code branch.
Other `TRANSFORM_*` names in the shared requirement matrix are validation-catalog selectors, not
new promised public storage-class names.

The first publishable version may enable `COMPRESS, CRYPT, ERASURE_CODING` only after all three are
physical and reversible. When DEDUP is added, it is introduced by a new immutable profile version,
not by mutating the meaning of an already committed version. Its forward position is before the
byte transforms:

```text
DEDUP -> COMPRESS -> CRYPT -> ERASURE_CODING -> STORE
```

DEDUP owns window segmentation; no universal pre-dedup chunking stage is reintroduced. The future
inverse operates on each committed logical unit in reverse and then restores manifest order:

```text
EC_REASSEMBLY -> DECRYPT -> DECOMPRESS -> DEDUP_REASSEMBLY
```

A dedup hit may reuse a transformed artifact set only when the complete workflow-compatibility key
matches, including immutable policy version, dedup scope/windowing, compression format and level,
encryption provider/key generation/envelope format, EC geometry, and device configuration. This
prevents ciphertext, codec, or geometry incompatibility from being hidden behind a matching
plaintext fingerprint. Equality leakage and cross-owner reuse remain governed by the explicit
dedup scope; `PARANOID_MODE` does not weaken that boundary by name alone.

### 3. Manifest schema 4 is the inverse authority

New transformed writes require manifest schema 4. Current schema-2 typed whole objects and schema-3
EC objects remain readable under their existing rules. They are never upgraded by inference.

*Implementation-informed reconciliation (RQR-006, 2026-08-14):* COMPRESS Slice 1
(`transform-compress-v1` / `TRANSFORM_COMPRESS`) does NOT write schema 4. `schemaVersionFor` emits
TYPED_ARTIFACT_SCHEMA_VERSION=2 for this non-EC transformed object, and the repository supports
manifest schemas through 3 only; schema 4 is never emitted. The compression descriptor is recorded
in that existing schema-2 manifest, which satisfies REQ-TRANSFORM-001's acceptance criteria.
Schema-4 authority is @not-implemented/planned under REQ-TRANSFORM-005 and is NOT claimed for this
slice. The schema-4 text above is the planned full-transform contract, not implemented evidence.

Schema 4 adds a manifest-authoritative, ordered representation plan. At minimum it records:

- effective policy identifier and immutable version;
- client logical object length and plaintext ETag separately from representation/stored lengths;
- each applied step identifier in forward order;
- transform format/schema version and exact algorithm;
- safe algorithm parameters such as compression level, frame size, expansion bound, encryption
  envelope version, tag size, and EC geometry;
- exact input/output lengths and SHA-256 values for every adjacent transform boundary;
- non-secret encryption provider, key identifier, and key generation needed for historical decrypt;
- encryption framing and nonce evidence sufficient for uniqueness and deterministic parsing, but no
  key material;
- EC stripe/shard indexes, `k`, `m`, parity role, transformed logical stripe length, padding/stored
  length, checksum, and transport-neutral location; and
- the final typed artifact identities and checksums.

Reads load this committed plan. They do not rediscover it from current YAML, the current
`PARANOID_MODE` version, storage-class name, filename, artifact order, or which beans happen to be
available after restart. A policy catalog may change or remove a profile without reinterpreting old
objects. Historical decryption remains possible only while the named key generation is retained as
decrypt-capable.

The existing `<artifact>.sha256` sidecar continues to protect the final physical bytes beside one
artifact. It is not a transform descriptor: it cannot explain compression, hold a key reference,
state logical length, or relate EC shards. The manifest links logical and intermediate boundaries;
the sidecar and final manifest checksum protect the bytes actually stored.

Contradictory order, missing algorithm/key/geometry facts, adjacent checksum or length disagreement,
unknown format versions, and impossible frame/stripe layouts fail during read planning before an
inverse step guesses.

### 4. Physical COMPRESS contract

A production compression step must use the algorithm and level pinned by the policy and schema-4
descriptor. An implementation based on one algorithm cannot be labelled as another; in particular,
JDK Deflater output is not ZSTD evidence.

Compression and decompression are framed and bounded. A frame records exact encoded and decoded
lengths and checksums. The decoder enforces the committed logical length, per-frame limit, total
object limit, and configured maximum expansion. It cannot allocate from an attacker-controlled
unbounded length or aggregate the whole object. Compressible and high-entropy inputs are both
required validation/performance fixtures because one compression ratio cannot characterize the
codec.

An enabled compressor that returns an unframed unchanged representation fails publication with
`ENABLED_TRANSFORM_NOT_APPLIED`; it is not recorded as successful performance or an executed step.
A legitimate encoded representation may be larger than its input for incompressible data, so
physical activation is proven by valid codec framing and exact reversible evidence rather than a
"stored size must shrink" assertion.

The exact initial codec implementation, pinned library version, and default level must be selected
and supply-chain validated before implementation. Every performance packet records them; no
simulated codec may use a production algorithm name.

*Implementation-informed (Slice 1, 2026-08-14):* The initial COMPRESS codec is now implemented and
remote-validated GREEN for the `transform-compress-v1` / `TRANSFORM_COMPRESS` subset
(`EV-REQ-TRANSFORM-001-S1-001`, both WebTestClient and AWS CLI runners plus physical framed-GZIP
evidence). The GZIP level is fixed at the JDK default 6: `GZIPOutputStream` has no level constructor
(javap-verified), so the policy's `compression.level: 6` records the actual applied level and must
not be treated as a configurable parameter. See ADR 0096. CRYPT and EC-composition codecs are not
yet implemented.

For this slice the COMPRESS descriptor is recorded in the EXISTING schema-2 manifest (RQR-006):
`schemaVersionFor` emits TYPED_ARTIFACT_SCHEMA_VERSION=2 for this non-EC transformed object, and the
repository supports manifest schemas through 3 only. Schema-4 authority is @not-implemented/planned
under REQ-TRANSFORM-005 and is NOT claimed here (RQR-006); the schema-4 descriptor is the planned
full-transform contract, not the storage format actually published by COMPRESS Slice 1.

### 5. Physical CRYPT contract

Storage-policy CRYPT is authenticated encryption behind a storage-engine application port. The
initial local target follows ADR 0060's security properties: AES-256-GCM, a versioned envelope,
96-bit nonce uniqueness, and a 128-bit authentication tag. Framed encryption binds associated data
to at least the envelope version, immutable object/manifest identity, logical-unit identity, frame
ordinal, and committed resource binding. Each frame is authenticated before its plaintext is
released downstream.

The key provider returns a non-secret key identifier/generation and retains old generations for
historical decrypt. Keys never enter manifests, logs, metrics, test packets, or filenames. Two
writes of identical input produce different valid ciphertext through unique nonce evidence and both
remain decryptable after restart and supported key rotation. Missing keys, changed resource
binding, malformed envelope, nonce/layout contradiction, or tag failure fail closed without
returning unauthenticated plaintext.

The active S3 SSE filter remains a separate concern. A request that would apply both SSE-S3 and
storage-policy CRYPT must be rejected as unsupported until an explicit external requirement defines
whether that is intentional double encryption or one mapped policy operation. Performance tests
cannot silently replace one with the other.

*Implementation-informed (Slice 2, 2026-08-16):* The CRYPT subset of `REQ-TRANSFORM-001` is now
implemented and remote-validated GREEN (both runners + physical `MAGCRYP1` envelope evidence,
`EV-REQ-TRANSFORM-001-S2-001`). The codec uses AES-256-GCM via the JDK `javax.crypto` API with no
new dependency; the versioned `MAGCRYP1` envelope is `magic || 96-bit SecureRandom nonce ||
ciphertext-and-tag` with a 128-bit authentication tag; encryption is framed per frame with a
1-based frame-ordinal AAD binding the envelope version + object/manifest identity + frame ordinal +
committed resource binding. `AesGcmKeyProvider` returns a non-secret keyId/generation
(`crypt-key-001` / generation 1) and retains old generations for historical decrypt. The manifest
persists a non-secret `EncryptionDescriptor` (keyId, generation, algorithm `AES_GCM`, envelopeVersion,
tagSize 128, framing) under its own self-checksum, with no key material. Two identical writes differ
via unique nonce evidence and both remain decryptable. Inverse decrypt fails closed on missing
key/generation, changed binding, malformed envelope, nonce/layout contradiction, tag failure, or
output beyond the committed decoded length. See ADR 0097. The CRYPT descriptor is recorded in the
EXISTING schema-2 manifest (RQR-006); schema-4 authority is @not-implemented/planned under
REQ-TRANSFORM-005 and is NOT claimed here.

*Implementation-informed (Slice 4, 2026-08-23):* The COMPRESS+CRYPT combined subset of
`REQ-TRANSFORM-001` is now implemented and remote-validated GREEN with both WebTestClient and AWS CLI
runners 1/1 each on authorized host paperboy@192.168.5.157 (evidence report
`docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S4-001.md`). The committed manifest records both
non-secret inverse descriptors (COMPRESS + CRYPT), and the inverse chain DECRYPT then DECOMPRESS is
driven by those committed descriptors.

*Implementation-informed (Slice 5, 2026-08-25):* The CRYPT+EC combined subset is now implemented and
remote-validated GREEN (see §6 and the Validation plan, `EV-REQ-TRANSFORM-001-S5-001.md`). The
remaining combined subsets (COMPRESS+EC, PARANOID_MODE) remain not implemented.

### 6. EC composition contract

EC consumes the exact output stream of the preceding transform, not the original-object length by
assumption. The manifest therefore distinguishes:

- client logical length;
- compressed length, when applicable;
- authenticated-envelope length, when applicable;
- transformed logical length per EC stripe;
- fixed stored shard length, padding, and parity; and
- total physical bytes.

Transform overhead can move a nominal four-MiB object across an EC stripe boundary. That is real
representation amplification and must be reported, not hidden by truncating ciphertext or using the
plaintext length for EC planning. Reconstruction validates committed final shard bytes before
rebuilding the preceding representation. It grants no healing, replacement, reference publication,
or cluster authority.

*Implementation-informed (Slice 5, 2026-08-25):* The CRYPT+EC subset of `REQ-TRANSFORM-001`
(`transform-crypt-ec-v1` / `TRANSFORM_CRYPT_EC`) is now implemented and remote-validated GREEN
(`EV-REQ-TRANSFORM-001-S5-001.md`, HEAD `18f3c2c6`, authorized host paperboy@192.168.5.157).
`FixedStripeErasureCodingStep.apply` now consumes any whole-object unit's data stream
(`FileUnit`/`CompressedFileUnit`/`EncryptedFileUnit`) and EC-shards the (possibly encrypted) stream via
the generic `shardWholeObject(StorageUnit)`, so EC shards the ciphertext rather than passing
`EncryptedFileUnit` through unchanged. `AesGcmEncryptionStep` completes the full `EncryptionDescriptor`
at its own forward boundary (encodedLength 4196864, encoded SHA-256 measured from the emitted
ciphertext) and calls `evidence.completeEncryption(...)`; `FileSystemStorePort` reads the completed
descriptor from evidence and validates `encodedLength==storedSize` and
`encodedChecksum==fingerprint`; and `ReactiveStorageOrchestrator.buildDescriptors` /
`validateEcTraceSet` derive the EC input length from the encryption descriptor
(`encryption.encodedLength` 4196864) instead of the plaintext `objectSize` (4194304), falling back to
`objectSize` when no CRYPT descriptor is present. The CRYPT+EC committed manifest records the ordered
forward chain CRYPT then ERASURE_CODING, the non-secret encryption descriptor (encodedLength 4196864,
frameCount 64), and the EC shard layout: artifactCount=12, totalOriginalSize=4196864 (EC input =
ciphertext), totalStoredSize=12582912 (12 × 1MiB shards), 2 stripes (stripe0 4194304 = 6 shards,
stripe1 2560 = 6 shards), 4 data + 2 parity per stripe. Filesystem inspection proves the encrypted
erasure-coded artifact: 12 × 1MiB shards in `nodes/node-001/chunks/`, the first data shard beginning
with the `MAGCRYP1` authenticated ciphertext envelope. The inverse chain EC_REASSEMBLY then DECRYPT was
already correct. CRYPT+EC itself is `@implemented-and-validated`; REQ-TRANSFORM-001 stays `@partial`
(6 of 8 examples validated).

### 7. Integrity and publication order

A successful write publishes only after:

1. each enabled transform emits complete physical output;
2. every adjacent input/output length and checksum links exactly;
3. temporary final artifacts are reread and SHA-256 verified;
4. their checksum sidecars and typed artifacts become atomically visible under the existing local
   visibility protocol;
5. the schema-4 manifest containing the complete inverse plan is published; and
6. the latest S3 object reference commits that manifest.

No pass-through result may be upgraded by an enum, policy flag, class name, or synthetic no-op
outcome. Failure or cancellation cleans every unpublished output in reverse ownership order.

*Implementation-informed reconciliation (RQR-006, 2026-08-14):* Steps 1-4 and 6 are satisfied for
COMPRESS Slice 1 (`transform-compress-v1`): complete physical output, exact adjacent
length/checksum links, reread-and-verify of temporary final artifacts, atomic sidecar/typed-artifact
visibility, and commit of the latest S3 object reference. Step 5 (schema-4 manifest publication) is
NOT satisfied — Slice 1 publishes the EXISTING schema-2 manifest (`schemaVersionFor` emits
TYPED_ARTIFACT_SCHEMA_VERSION=2 for this non-EC object). Schema-4 publication is part of the
planned full-transform contract under REQ-TRANSFORM-005 and is NOT claimed for this slice.

On read, final artifact integrity precedes EC, authenticated decryption precedes decompression, and
all decoded lengths remain bounded by committed metadata. If failure is known before the HTTP
response is committed, the S3 adapter returns a deterministic XML error. If a later bounded frame
fails after streaming began, the response terminates as failed; no unauthenticated frame or output
beyond committed expansion/length bounds is emitted.

### 8. Backpressure, memory, and execution ownership

Neither direction may collect an object-sized body. Compression/encryption work is framed; EC owns
one configured stripe and `k+m` shard workspaces; prefetch and queues are finite. Cancellation stops
upstream demand, cancels in-flight asynchronous operations, releases pooled buffers and codec state,
and removes unpublished artifacts.

Filesystem byte I/O continues to use ADR 0094's shared bounded AIO executor. CPU codecs must not run
blocking or long-running work on Reactor Netty event loops or silently use Reactor's global
schedulers. Their lifecycle-owned bounded execution budget and overload mapping require semantic
and resource tests before production defaults are accepted; this ADR does not invent worker counts
from the PLAIN result.

### 9. Requirement-first performance characterization

`REQ-PERF-041` admits a mode into timing only after semantic preflight proves:

- exact signed PUT/full-GET and restart round trip;
- a self-sufficient committed inverse plan;
- physical codec/cipher/shard evidence for every enabled step;
- exact logical, intermediate, and stored lengths/checksums; and
- no pass-through COMPRESS/CRYPT implementation.

The planned diagnostic runs PLAIN plus all seven non-empty subsets sequentially and alone on the
authorized `pop@192.168.5.161` host. It reuses stateless SigV4, never-reused keys, fresh roots,
PUT-only timed phases, post-phase integrity GETs, three twelve-second repetitions at concurrency
1/4/8/16, and complete cleanup/restoration. It adds both compressible and seeded high-entropy
four-MiB fixtures and records logical throughput separately from persisted throughput, transformed
length, compression ratio, encryption expansion, EC stripe/padding/parity amplification, CPU, RSS,
JVM threads, OS tasks, block I/O, latency, and failures.

This is an intra-Magrathea characterization. MinIO has no matched custom-policy contract in this
scope. Results cannot claim saturation, production sizing, causal improvement, cross-product
superiority, stable-media durability, ranged/multipart performance, distributed EC performance, or
healing performance.

### 10. Scope boundaries

This decision covers single-node ordinary PutObject and full GetObject. It does not complete:

- ranged GET over transformed representations;
- multipart transformation or transformed CopyObject;
- S3 SSE/storage-policy double-encryption semantics;
- external KMS/HSM custody or key retirement;
- online re-encryption/recompression or manifest migration;
- distributed EC placement, repair, healing, rebalance, or retirement;
- dedup integration before the future `PARANOID_MODE` version;
- power-loss/stable-media durability; or
- a performance result before implementation and semantic validation.

## Consequences

- Every current transform subset has one explicit forward/inverse contract and one generic planning
  model instead of combination-specific read code.
- Reads remain stable across profile changes because manifests, not mutable catalogs, own inverse
  semantics.
- Schema 4 and transform framing add metadata, checksum, parsing, and per-frame overhead.
- Compression can reduce or expand bytes; authenticated encryption always adds envelope/tag
  overhead; EC adds parity and sometimes a stripe-boundary cliff. Reports must expose all three.
- A future DEDUP-enabled `PARANOID_MODE` version is possible without reintroducing universal
  chunking or reinterpreting old objects, but compatibility-key and equality-leakage rules become
  mandatory.
- The COMPRESS subset (Slice 1), the CRYPT subset (Slice 2), the ERASURE_CODING subset
  (Slice 3), the COMPRESS+CRYPT subset (Slice 4), the CRYPT+EC subset (Slice 5), and the
  COMPRESS+EC subset (Slice 6) are implemented and remote-validated GREEN (7 of 8
  REQ-TRANSFORM-001 examples validated: NONE/PLAIN, COMPRESS, CRYPT, ERASURE_CODING,
  COMPRESS+CRYPT, CRYPT+EC, COMPRESS+EC); the remaining combined subset (PARANOID_MODE) remains
  explicitly @not-implemented. The existing no-op wiring, simulated adapter, synthetic outcomes,
  and SSE filter cannot upgrade their status.
- *Implementation-informed (Slice 4, 2026-08-23):* the cleaner per-step forward-boundary
  descriptor-capture refactor keeps transform boundary evidence self-contained. `GzipCompressionStep`
  computes the complete `FramedCompressionDescriptor` at its own forward boundary; the manifest
  records both non-secret descriptors (COMPRESS + CRYPT); `EncryptedFileUnit` no longer carries a
  `compressionEncodeRef` cross-step coupling; a per-write bounded `TransformBoundaryEvidence`
  accumulator carries boundary evidence; and `FileSystemStorePort` drops implicit reconstruction and
  reads the already-complete descriptor (thin store adapter).
- *Implementation-informed (Slice 5, 2026-08-25):* the CRYPT+EC composition fix makes EC consume the
  exact representation the preceding CRYPT step emits. `FixedStripeErasureCodingStep.apply` shards any
  whole-object unit's stream (including the authenticated ciphertext); the CRYPT descriptor is completed
  at its own forward boundary so a CRYPT+EC manifest records it even though the store never writes one
  whole-object ciphertext; the store validates the completed descriptor against stored bytes; and EC
  planning uses the ciphertext length (4196864), not the plaintext objectSize (4194304). The inverse
  chain EC_REASSEMBLY then DECRYPT was already correct.
- *Implementation-informed (Slice 6, 2026-08-25/26):* the COMPRESS+EC composition fix makes EC consume
  the exact compressed-framed representation the preceding COMPRESS step emits. An empirical probe
  (temporary `CompressEcProbe`, removed after) confirmed `FixedStripeErasureCodingStep.apply` already
  shards `CompressedFileUnit` (the Slice 5 EC composition fix already consumed `CompressedFileUnit`),
  but exposed a real orchestration defect: `ReactiveStorageOrchestrator.buildDescriptors` /
  `validateEcTraceSet` derived the EC input length from the plaintext `objectSize` (4194304) when no
  CRYPT descriptor was present, causing a 500 error ("Persisted EC stripe logical length contradicts
  its explicit stripe index") on the single 38528-byte compressed stripe. The fix extends the
  `ecInputLength` derivation to prefer `encryption.encodedLength` (CRYPT), then
  `compression.encodedLength` (COMPRESS+EC), then falls back to `objectSize` — exactly analogous to the
  Slice 5 CRYPT+EC fix. The COMPRESS descriptor is completed at its own forward boundary
  (`GzipCompressionStep` measures `encodedLength=38528` from the emitted framed stream) and carried by
  the persisted shard traces before EC splits; natural reactive cardinality is preserved; no
  `StepSpec`/`EffectivePolicyResolver`/domain code changed. The inverse chain EC_REASSEMBLY then
  DECOMPRESS was already correct. The COMPRESS+EC physical round trip is exact: signed full GetObject
  returns exactly 4194304 bytes (SHA-256 `575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45`,
  plaintext ETag `6571ec0aad63dcd09f50e76da3cb20cd`); the committed manifest records the ordered forward
  chain COMPRESS then ERASURE_CODING, the compression descriptor (decodedLength 4194304, encodedLength
  38528, frameCount 64, GZIP level 6, encodedChecksum `8eae25800035666047264909d423ff0915ce99048c1efecbbc6300cc47cc16bd`,
  artifactCount=6, totalOriginalSize=38528), and the EC shard layout (4 data + 2 parity,
  stripeLogicalLength 38528). Filesystem inspection proves the compressed erasure-coded artifact
  (6 shards × 1048576 bytes; the first data shard begins with the uint32-BE length prefix `00000256`
  then the RFC-1952 GZIP magic `1f8b`), never pass-through. COMPRESS+EC is `@implemented-and-validated`;
  REQ-TRANSFORM-001 stays `@partial` (7 of 8 examples validated).
- *Implementation-informed read-snapshot refinement (2026-08-30):* exact revision `f798390b`
  replaces three independent `findBy` / COMPRESS-descriptor / CRYPT-descriptor calls with one
  `CommittedManifestSnapshot` port result. `FileSystemManifestRepository` reads one current
  checksum-bearing byte sequence, verifies it once, parses manifest plus both optional inverse
  descriptors from one `Properties` instance, and caches that complete immutable snapshot in the
  existing 1,024-entry ID+checksum bound. Every lookup still reads current bytes before cache use,
  preserving deletion/tamper detection. All twelve already validated COMPRESS/CRYPT/EC single and
  pair WebTestClient/AWS CLI runners pass at the exact revision. This does not promote the shared
  `REQ-TRANSFORM-001` power-set scenario beyond `@partial`, implement PARANOID_MODE/DEDUP/schema 4,
  or make a throughput/allocation claim.
- Current EC-only requirements and ADRs remain valid; composition with other transforms is new
  work.

## Alternatives considered

### Benchmark the current policy flags

Rejected. They exercise pass-through COMPRESS/CRYPT code and would publish misleading numbers.

### Infer inverse steps from the current policy catalog

Rejected. Policy evolution, rollback, and removed profiles would make old objects unreadable or
silently reinterpret bytes.

### Implement eight dedicated read branches

Rejected. Branches drift, omit combinations, and make future DEDUP extension combinatorial. One
ordered descriptor list supports the power set mechanically.

### Encrypt before compressing

Rejected. Authenticated ciphertext removes useful redundancy and makes compression ineffective.

### Encrypt each EC shard after coding

Rejected for the initial composition. It changes inverse order, multiplies independent key/nonce
metadata, and makes EC survivor validation depend on per-shard decrypt before reconstruction. The
selected order protects one authenticated representation with EC.

### Aggregate the complete object for codec simplicity

Rejected. It violates the existing bounded-memory streaming requirement and makes the 256-MiB
supported object envelope unsafe under concurrency.

### Mutate `PARANOID_MODE` in place when DEDUP arrives

Rejected. Profile evolution creates a new immutable version; old manifests retain their committed
plan.

## Validation plan

The following shared Gherkin sources precede implementation:

- `requirements/storage-policy-transform-round-trip.feature` — S3-visible exact round trip,
  restart/profile evolution, and fail-closed behavior through WebTestClient and AWS CLI;
- `specs/storage-policy-transform-composition.feature` — power-set ordering, schema-4 authority,
  physical-evidence gates, bounded processing, and future DEDUP-enabled `PARANOID_MODE`;
- `specs/storage-policy-transform-performance.feature` — semantic admission and the isolated
  resource-aware performance matrix.

Every new scenario is `@not-implemented`. No implementation, runner result, performance number, or
completion status is claimed by this ADR. Promotion requires production code plus all declared
semantic validation modes; performance execution follows, never substitutes for, those gates.

*Implementation-informed (Slice 1, 2026-08-14):* The COMPRESS subset of `REQ-TRANSFORM-001` is now
implemented and remote-validated GREEN with both runners and physical framed-GZIP evidence
(`docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S1-001.md`). This is a superseded historical snapshot:
the shared feature status was `@partial` — only the COMPRESS example was validated at that point;
CRYPT, ERASURE_CODING / `EC_4_2`, COMPRESS+CRYPT, and CRYPT+EC were subsequently validated
(Slices 2/3/4/5), while COMPRESS+EC and `PARANOID_MODE` remain `@not-implemented`, so the full
requirement is NOT `@implemented-and-validated`.

*Implementation-informed (Slice 2, 2026-08-16):* The CRYPT subset of `REQ-TRANSFORM-001` is now
implemented and remote-validated GREEN with both runners and physical `MAGCRYP1` envelope evidence
(`docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S2-001.md`).

*Implementation-informed (Slice 4, 2026-08-23):* The COMPRESS+CRYPT combined subset of
`REQ-TRANSFORM-001` is now implemented and remote-validated GREEN with both WebTestClient and AWS CLI
runners 1/1 each on authorized host paperboy@192.168.5.157 (evidence report
`docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S4-001.md`). This is a superseded historical snapshot:
the shared feature status was `@partial` at that point (NONE/PLAIN, COMPRESS, CRYPT, ERASURE_CODING,
COMPRESS+CRYPT validated). The adjacent Slice 5 snapshot records the corrected current status of
6 of 8 examples validated, with CRYPT+EC validated in Slice 5. COMPRESS+EC and `PARANOID_MODE` remain
`@not-implemented`, so the full requirement is NOT `@implemented-and-validated`.

*Implementation-informed (Slice 5, 2026-08-25):* The CRYPT+EC subset of `REQ-TRANSFORM-001` is now
implemented and remote-validated GREEN with both WebTestClient
(`TransformCryptEcWebTestClientRequirementsCucumberTest`, line 81) and AWS CLI
(`TransformCryptEcAwsCliRequirementsCucumberTest`, line 93) runners 1/1 each on authorized host
paperboy@192.168.5.157 (evidence report `docs/bdd-java-baseline/EV-REQ-TRANSFORM-001-S5-001.md`), with
regression COMPRESS/CRYPT/EC/COMPRESS+CRYPT all 8/8 GREEN (combined surefire `Tests run: 8, Failures:
0, Errors: 0, Skipped: 0`). The shared feature status stays `@partial` — 6 of 8 examples validated
(NONE/PLAIN, COMPRESS, CRYPT, ERASURE_CODING, COMPRESS+CRYPT, CRYPT+EC); CRYPT+EC itself is
`@implemented-and-validated`. The remaining combined subsets COMPRESS+EC and `PARANOID_MODE` remain
`@not-implemented`, so the full requirement is NOT `@implemented-and-validated`.

## Related decisions

- ADR 0025 — conditional chunking and typed storage-artifact taxonomy.
- ADR 0032 — bounded local fixed EC reconstruction.
- ADR 0039 — bounded parameterized local erasure coding.
- ADR 0060 — versioned authenticated local S3 encryption envelopes.
- ADR 0061 — additive local-key rotation.
- ADR 0086–0088 — asynchronous payload verification and immutable publication baseline.
- ADR 0090 — zero-copy exact signed payload hashing.
- ADR 0094 — stateless SigV4 and shared bounded filesystem AIO.
- ADR 0096 — GZIP compression level is fixed at the JDK default 6 (COMPRESS subset, implementation-informed).
- ADR 0097 — CRYPT authenticated-encryption codec and envelope (CRYPT subset, implementation-informed).
