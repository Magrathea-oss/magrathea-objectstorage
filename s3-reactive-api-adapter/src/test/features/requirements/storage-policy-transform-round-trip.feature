@requirement @business-need @storage-policy @transformation @s3-api @single-node
Business Need: Reversible storage-policy transformations preserve S3 object bytes
  As an S3 client and storage operator,
  I want every supported combination of compression, authenticated encryption, and erasure coding
  to return the exact bytes that were accepted by PutObject,
  So that storage-policy changes alter only the internal representation and never the S3 object value.

  These scenarios cover ordinary signed PutObject and full GetObject through the single-node
  storage-engine backend. They are the shared requirement source for WebTestClient and AWS CLI
  validation. Runner-specific policy catalogs, process control, filesystem inspection, and key
  material belong in glue and fixtures rather than duplicated feature text.

  The COMPRESS subset (GZIP via transform-compress-v1 / TRANSFORM_COMPRESS), the CRYPT subset
  (AES-256-GCM authenticated encryption via transform-crypt-v1 / TRANSFORM_CRYPT), the
  ERASURE_CODING subset (explicit 4+2 data/parity shards via transform-ec-4-2-v1 / EC_4_2), the
  COMPRESS+CRYPT subset (transform-compress-crypt-v1 / TRANSFORM_COMPRESS_CRYPT), the CRYPT+EC
  subset (transform-crypt-ec-v1 / TRANSFORM_CRYPT_EC), and the COMPRESS+EC subset
  (transform-compress-ec-v1 / TRANSFORM_COMPRESS_EC) are implemented and
  remote-validated GREEN on both S3 runners (WebTestClient and AWS CLI) against the single-node
  storage-engine backend on authorized host paperboy@192.168.5.157 (evidence
  EV-REQ-TRANSFORM-001-S5-001.md and EV-REQ-TRANSFORM-001-S6-001.md), and PARANOID_MODE plus transform-none-v1 are validated across WebTestClient and AWS CLI, so REQ-TRANSFORM-001 and REQ-TRANSFORM-002 are @implemented-and-validated (all 8 examples validated).
  The `TRANSFORM_*`
  storage-class values below are validation-catalog selectors rather than promised public names;
  `PARANOID_MODE` is the reserved product profile name. No combination in this feature may be
  promoted from @not-implemented until every enabled transformation changes the
  physical representation as declared, the inverse chain is executable, and both S3 runners pass.

  The initial scope excludes ranged GET, CopyObject, multipart transformation, distributed EC
  placement/healing, power-loss durability, and silent composition with the separate S3 SSE filter.
  Those capabilities require their own executable requirements.

  Background:
    Given the S3 API uses the single-node filesystem storage-engine backend
    And SigV4 authentication is stateless with transient scoped credentials
    And fixture "target/test-fixtures/transforms/round-trip-4m.bin" contains 4194304 bytes defined by byte formula "(absoluteOffset * 31 + 17) & 0xff", SHA-256 "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45", and MD5/ETag "6571ec0aad63dcd09f50e76da3cb20cd"

  Rule: Every transform subset has one exact forward and inverse S3 result
    The enabled transform list is an ordered composition, not a collection of independent flags.
    Write order is COMPRESS, then CRYPT, then ERASURE_CODING. Full-object read applies the exact
    committed inverse order: EC reassembly or reconstruction, then authenticated decryption, then
    decompression. A missing step is skipped without changing the order of the remaining steps.

    # Status: @implemented-and-validated. The COMPRESS subset (transform-compress-v1 / TRANSFORM_COMPRESS), the CRYPT
    # subset (transform-crypt-v1 / TRANSFORM_CRYPT), the ERASURE_CODING subset (transform-ec-4-2-v1
    # / EC_4_2), the COMPRESS+CRYPT subset (transform-compress-crypt-v1 / TRANSFORM_COMPRESS_CRYPT),
    # the CRYPT+EC subset (transform-crypt-ec-v1 / TRANSFORM_CRYPT_EC), and the COMPRESS+EC subset
    # (transform-compress-ec-v1 / TRANSFORM_COMPRESS_EC)
    # are implemented and remote-validated GREEN on authorized host paperboy@192.168.5.157
    # via both WebTestClient and AWS CLI runners 1/1 each, with physical evidence
    # EV-REQ-TRANSFORM-001-S5-001.md and EV-REQ-TRANSFORM-001-S6-001.md (COMPRESS: GZIP level 6
    # framed 38528-byte artifact, exact 4194304-byte round trip; CRYPT: AES-256-GCM MAGCRYP1
    # versioned envelope, nonce uniqueness, manifest keyId/generation, exact 4194304-byte round trip;
    # ERASURE_CODING: explicit 4+2 data/parity shard set, exact 4194304-byte round trip;
    # COMPRESS+CRYPT: encrypted-compressed artifact, exact 4194304-byte round trip;
    # CRYPT+EC: EC shards of authenticated ciphertext, exact 4194304-byte round trip;
    # COMPRESS+EC: EC shards of the compressed framed GZIP representation, exact 4194304-byte round trip).
    # All 8 of 8 examples are validated: NONE (PLAIN), COMPRESS, CRYPT, ERASURE_CODING,
    # COMPRESS+CRYPT, CRYPT+EC, COMPRESS+EC, and PARANOID_MODE (COMPRESS,CRYPT,ERASURE_CODING)
    # across both WebTestClient and AWS CLI runners.
    @REQ-TRANSFORM-001 @functional-requirement @non-functional-requirement @integrity @restart-safety @compression @encryption @erasure-coding @webclient-required @awscli-required @filesystem-inspection-required @implemented-and-validated
    Scenario Outline: Signed PutObject and GetObject preserve bytes for one transform combination
      Given validation mode "<validation_mode>" is selected for requirement "REQ-TRANSFORM-001"
      And versioned validation policy "<policy_profile>" enables forward chain "<forward_chain>" and inverse chain "<inverse_chain>"
      And that policy is selected by request storage class "<storage_class>"
      And its compression algorithm and level, encryption algorithm and non-secret key reference, and EC geometry are explicit whenever their step is enabled
      And bucket "transform-round-trip" exists on fresh filesystem root "target/storage-engine-it/REQ-TRANSFORM-001-<validation_mode>-<policy_profile>"
      When the selected S3 client sends signed PutObject for key "transforms/2026/<policy_profile>/round-trip-4m.bin" with the fixture and storage class "<storage_class>"
      Then PutObject succeeds with plaintext ETag "6571ec0aad63dcd09f50e76da3cb20cd"
      And the committed manifest records policy identity and version, logical length 4194304, the exact ordered forward chain "<forward_chain>", and sufficient non-secret inverse metadata
      And filesystem inspection finds representation "<representation>" and proves that every enabled step is physical rather than a pass-through outcome
      When the selected S3 client sends signed full GetObject for that key
      Then GetObject returns exactly 4194304 bytes with SHA-256 "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45"
      And the response metadata describes the client plaintext rather than compressed bytes, ciphertext-envelope bytes, EC padding, or parity bytes
      And no plaintext, key material, nonce secret, or unbounded decoded body is written to diagnostic evidence

      @webclient
      Examples: WebTestClient transform matrix
        | validation_mode | policy_profile             | storage_class             | forward_chain                    | inverse_chain                    | representation                                      |
        | webclient       | transform-none-v1          | PLAIN                     | NONE                             | NONE                             | one typed whole-object artifact                     |
        | webclient       | transform-compress-v1      | TRANSFORM_COMPRESS        | COMPRESS                         | DECOMPRESS                       | compressed framed artifact                          |
        | webclient       | transform-crypt-v1         | TRANSFORM_CRYPT           | CRYPT                            | DECRYPT                          | authenticated ciphertext-envelope artifact          |
        | webclient       | transform-ec-4-2-v1        | EC_4_2                    | ERASURE_CODING                   | EC_REASSEMBLY                    | explicit 4+2 data/parity shard set                  |
        | webclient       | transform-compress-crypt-v1| TRANSFORM_COMPRESS_CRYPT  | COMPRESS,CRYPT                   | DECRYPT,DECOMPRESS               | encrypted compressed representation                 |
        | webclient       | transform-compress-ec-v1   | TRANSFORM_COMPRESS_EC     | COMPRESS,ERASURE_CODING          | EC_REASSEMBLY,DECOMPRESS         | EC shards of the compressed representation          |
        | webclient       | transform-crypt-ec-v1      | TRANSFORM_CRYPT_EC        | CRYPT,ERASURE_CODING             | EC_REASSEMBLY,DECRYPT            | EC shards of authenticated ciphertext               |
        | webclient       | paranoid-mode-v1           | PARANOID_MODE             | COMPRESS,CRYPT,ERASURE_CODING    | EC_REASSEMBLY,DECRYPT,DECOMPRESS | EC shards of authenticated compressed representation|

      @awscli
      Examples: AWS CLI transform matrix
        | validation_mode | policy_profile             | storage_class             | forward_chain                    | inverse_chain                    | representation                                      |
        | awscli          | transform-none-v1          | PLAIN                     | NONE                             | NONE                             | one typed whole-object artifact                     |
        | awscli          | transform-compress-v1      | TRANSFORM_COMPRESS        | COMPRESS                         | DECOMPRESS                       | compressed framed artifact                          |
        | awscli          | transform-crypt-v1         | TRANSFORM_CRYPT           | CRYPT                            | DECRYPT                          | authenticated ciphertext-envelope artifact          |
        | awscli          | transform-ec-4-2-v1        | EC_4_2                    | ERASURE_CODING                   | EC_REASSEMBLY                    | explicit 4+2 data/parity shard set                  |
        | awscli          | transform-compress-crypt-v1| TRANSFORM_COMPRESS_CRYPT  | COMPRESS,CRYPT                   | DECRYPT,DECOMPRESS               | encrypted compressed representation                 |
        | awscli          | transform-compress-ec-v1   | TRANSFORM_COMPRESS_EC     | COMPRESS,ERASURE_CODING          | EC_REASSEMBLY,DECOMPRESS         | EC shards of the compressed representation          |
        | awscli          | transform-crypt-ec-v1      | TRANSFORM_CRYPT_EC        | CRYPT,ERASURE_CODING             | EC_REASSEMBLY,DECRYPT            | EC shards of authenticated ciphertext               |
        | awscli          | paranoid-mode-v1           | PARANOID_MODE             | COMPRESS,CRYPT,ERASURE_CODING    | EC_REASSEMBLY,DECRYPT,DECOMPRESS | EC shards of authenticated compressed representation|

  Rule: A committed manifest, not the current catalog, owns inverse transformation
    Existing objects must remain readable after policy evolution. A profile update creates a new
    immutable policy version for new writes; it never rewrites the transform chain of an existing
    manifest. PARANOID_MODE is the reserved all-enabled profile name. Adding deduplication later
    creates a new profile version and does not reinterpret objects written before dedup was present.

    @REQ-TRANSFORM-002 @functional-requirement @non-functional-requirement @restart-safety @compatibility @manifest @policy-versioning @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: Restart reads an old PARANOID_MODE object from its committed transform plan
      Given validation mode "<validation_mode>" is selected for requirement "REQ-TRANSFORM-002"
      And PARANOID_MODE policy version 1 enables "COMPRESS,CRYPT,ERASURE_CODING"
      And signed PutObject committed fixture "target/test-fixtures/transforms/round-trip-4m.bin" as bucket "transform-policy-history" key "paranoid/history/v1.bin" under that version
      And the committed manifest pins policy version 1, codec formats, non-secret key identity, representation lengths, checksums, and EC geometry
      When PARANOID_MODE policy version 2 is published with future DEDUP before "COMPRESS,CRYPT,ERASURE_CODING"
      And the application restarts against the same filesystem root and decrypt-capable key provider
      And the selected S3 client sends signed GetObject for "paranoid/history/v1.bin"
      Then the exact version-1 inverse chain returns SHA-256 "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45"
      And no read step infers transformations from PARANOID_MODE version 2, current YAML, filename, artifact order, or storage-class name alone
      And a later PutObject under version 2 records a distinct immutable plan without rewriting the version-1 manifest

      @webclient
      Examples: WebTestClient policy evolution
        | validation_mode |
        | webclient       |

      @awscli
      Examples: AWS CLI policy evolution
        | validation_mode |
        | awscli          |

  Rule: Inverse transformation fails closed at the exact damaged boundary
    Final persisted checksums are validated before inverse processing. EC accepts only committed
    checksum-valid shards, authenticated encryption verifies a frame before releasing its plaintext,
    and decompression enforces the committed output length and configured expansion bound.

    @REQ-TRANSFORM-003 @functional-requirement @non-functional-requirement @integrity @failure-handling @compression @encryption @erasure-coding @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: GetObject rejects damaged or unavailable transform evidence
      Given validation mode "<validation_mode>" is selected for requirement "REQ-TRANSFORM-003"
      And bucket "transform-failure" key "transforms/failure/<failure_id>.bin" has committed forward chain "<forward_chain>"
      And failure "<failure>" is present after the object reference was committed
      When the selected S3 client sends signed full GetObject for that key
      Then inverse processing stops at boundary "<boundary>"
      And no unauthenticated plaintext frame, decompression output beyond the committed logical length, inferred EC byte, or fabricated transform metadata is returned
      And the client receives a deterministic S3 failure if the response is uncommitted, otherwise the response stream terminates as failed
      And the manifest, current reference, and healthy sibling artifacts remain unchanged

      @webclient
      Examples: WebTestClient inverse failure matrix
        | validation_mode | failure_id              | forward_chain                    | failure                                       | boundary      |
        | webclient       | compressed-frame        | COMPRESS                         | compressed frame checksum is wrong            | DECOMPRESS    |
        | webclient       | missing-key-generation  | CRYPT                            | committed decrypt key generation is absent    | DECRYPT       |
        | webclient       | modified-auth-tag       | CRYPT                            | authenticated ciphertext tag is modified      | DECRYPT       |
        | webclient       | insufficient-survivors  | ERASURE_CODING                   | fewer than k checksum-valid shards survive    | EC_REASSEMBLY |
        | webclient       | combined-inner-damage   | COMPRESS,CRYPT,ERASURE_CODING    | reconstructed ciphertext fails authentication | DECRYPT       |

      @awscli
      Examples: AWS CLI inverse failure matrix
        | validation_mode | failure_id              | forward_chain                    | failure                                       | boundary      |
        | awscli          | compressed-frame        | COMPRESS                         | compressed frame checksum is wrong            | DECOMPRESS    |
        | awscli          | missing-key-generation  | CRYPT                            | committed decrypt key generation is absent    | DECRYPT       |
        | awscli          | modified-auth-tag       | CRYPT                            | authenticated ciphertext tag is modified      | DECRYPT       |
        | awscli          | insufficient-survivors  | ERASURE_CODING                   | fewer than k checksum-valid shards survive    | EC_REASSEMBLY |
        | awscli          | combined-inner-damage   | COMPRESS,CRYPT,ERASURE_CODING    | reconstructed ciphertext fails authentication | DECRYPT       |
