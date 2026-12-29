@spec @storage-engine @transformation @reactive-pipeline @single-node
Ability: Compose and reverse storage transformations from committed evidence
  As a storage-engine maintainer and reviewer,
  I want one manifest-authoritative transform model for every optional-step combination,
  So that write and read paths cannot diverge into ad-hoc branches or report pass-through code as physical transformation.

  The forward representation order is optional DEDUP segmentation, optional COMPRESS, optional
  authenticated CRYPT, optional ERASURE_CODING, then STORE. The ordinary inverse order is artifact
  verification, EC reassembly or reconstruction, authenticated DECRYPT, DECOMPRESS, and ordered
  logical-unit assembly. DEDUP remains future work for PARANOID_MODE and must not be inferred from
  content-addressed names or enabled silently in an existing profile version.

  The active production composition currently uses NoOpCompressionStep and NoOpEncryptionStep.
  The legacy adapter called ZstdCompressionAdapter is Deflater-based rather than ZSTD, the legacy
  encryption adapter does not retain a decryptable key, and neither adapter is in the active read
  pipeline. These classes are not acceptance evidence for any scenario in this feature.

  Rule: One generic composition supports all subsets in reverse order

    @REQ-TRANSFORM-004 @functional-requirement @non-functional-requirement @composition @compression @encryption @erasure-coding @pipeline-unit-required @implemented-and-validated
    Scenario Outline: The inverse plan is the exact reverse of the committed physical plan
      Given validation mode "pipeline-unit" is selected for requirement "REQ-TRANSFORM-004"
      And an effective policy enables compression "<compress>", authenticated encryption "<crypt>", and erasure coding "<ec>"
      When the transform planner builds the physical forward representation
      Then its ordered forward steps are "<forward_chain>"
      And the committed inverse steps are "<inverse_chain>"
      And disabled steps allocate no codec, key operation, EC workspace, scheduler, file, or manifest outcome
      And the planner uses one ordered descriptor model rather than a dedicated branch for this subset

      Examples: Complete three-transform power set
        | compress | crypt | ec  | forward_chain                    | inverse_chain                    |
        | disabled | disabled | disabled | NONE                       | NONE                             |
        | enabled  | disabled | disabled | COMPRESS                   | DECOMPRESS                       |
        | disabled | enabled  | disabled | CRYPT                      | DECRYPT                          |
        | disabled | disabled | enabled  | ERASURE_CODING             | EC_REASSEMBLY                    |
        | enabled  | enabled  | disabled | COMPRESS,CRYPT             | DECRYPT,DECOMPRESS               |
        | enabled  | disabled | enabled  | COMPRESS,ERASURE_CODING    | EC_REASSEMBLY,DECOMPRESS         |
        | disabled | enabled  | enabled  | CRYPT,ERASURE_CODING       | EC_REASSEMBLY,DECRYPT            |
        | enabled  | enabled  | enabled  | COMPRESS,CRYPT,ERASURE_CODING | EC_REASSEMBLY,DECRYPT,DECOMPRESS |

  Rule: The manifest contains sufficient immutable inverse metadata
    Reads must not consult the current policy catalog to rediscover how committed bytes were made.
    The manifest owns the ordered representation plan while every final artifact and checksum
    sidecar protects the exact stored bytes. The sidecar alone is not a codec plan and cannot carry
    a key, compression setting, logical length, or EC relationship.

    @REQ-TRANSFORM-005 @functional-requirement @non-functional-requirement @manifest @schema-evolution @integrity @restart-safety @pipeline-unit-required @filesystem-inspection-required @implemented-and-validated
    Scenario: A transformed manifest is self-sufficient without containing secrets
      Given one object was written with forward chain "COMPRESS,CRYPT,ERASURE_CODING"
      When the immutable manifest is serialized and reloaded in a new application process
      Then it retains the effective policy identifier and immutable version
      And it retains ordered transform descriptors with step identifier, format version, algorithm, safe parameters, input length, output length, input SHA-256, and output SHA-256
      And CRYPT metadata retains only the provider identifier, non-secret key identifier and generation, envelope format, framing facts, nonce or nonce-derivation evidence, and authentication-tag size required for decryption
      And EC metadata retains geometry, stripe index, shard index, parity role, transformed logical stripe length, stored shard length, checksum, and transport-neutral location
      And the object logical length and plaintext ETag remain distinct from transformed representation length, EC padding, parity, and stored bytes
      And no encryption key, credential, plaintext, compressed excerpt, or filesystem path is serialized
      And changing or removing the current policy catalog does not alter the reloaded inverse plan

    @REQ-TRANSFORM-005 @functional-requirement @non-functional-requirement @manifest @integrity @failure-handling @pipeline-unit-required @implemented-and-validated
    Scenario Outline: Contradictory transform metadata fails before an inverse step guesses
      Given a committed transformed manifest has contradiction "<contradiction>"
      When the read planner validates its representation plan
      Then planning fails with stable reason "<reason>"
      And no decoder, decryptor, decompressor, filesystem payload stream, or response body is opened

      Examples:
        | contradiction                                            | reason                              |
        | inverse order is not the reverse of forward order        | TRANSFORM_ORDER_INVALID             |
        | compression algorithm or format version is absent        | COMPRESSION_DESCRIPTOR_INCOMPLETE   |
        | encrypted representation has no key generation           | ENCRYPTION_DESCRIPTOR_INCOMPLETE    |
        | authenticated frame length exceeds representation length | ENCRYPTION_FRAME_LAYOUT_INVALID     |
        | EC shard geometry differs within one stripe              | EC_LAYOUT_CONTRADICTORY             |
        | adjacent step output and input checksums differ           | TRANSFORM_CHECKSUM_CHAIN_BROKEN     |
        | decoded logical length exceeds committed object length    | TRANSFORM_LENGTH_INVALID            |

  Rule: Every enabled step must produce physical evidence
    Configuration, an EXECUTED enum, an unchanged checksum pair, or an adapter class name is not
    proof that transformation occurred. Publication succeeds only after the actual output is
    complete and its evidence agrees with the next step and final persisted artifacts.

    @REQ-TRANSFORM-006 @functional-requirement @non-functional-requirement @integrity @fail-closed @pipeline-unit-required @filesystem-inspection-required @implemented-and-validated
    Scenario Outline: An enabled pass-through transform is rejected before manifest publication
      Given effective policy step "<step>" is enabled
      And the supplied production adapter returns input bytes unchanged without a format-defined transformed representation
      When the write pipeline evaluates physical transformation evidence
      Then the operation fails with reason "ENABLED_TRANSFORM_NOT_APPLIED"
      And no manifest marks step "<step>" as EXECUTED
      And no latest object reference or S3 success response is published
      And all unpublished output artifacts and sidecars are removed

      Examples:
        | step     |
        | COMPRESS |
        | CRYPT    |

    @REQ-TRANSFORM-006 @functional-requirement @non-functional-requirement @compression @encryption @erasure-coding @integrity @pipeline-unit-required @implemented-and-validated
    Scenario: Physical evidence links every enabled forward boundary
      Given a complete forward chain "COMPRESS,CRYPT,ERASURE_CODING" processes a deterministic logical stream
      When each transform completes under downstream demand
      Then COMPRESS records a real framed codec output with exact input and output lengths and checksums
      And CRYPT records authenticated ciphertext whose envelope differs across two writes of identical input while both decrypt through their committed key generation
      And ERASURE_CODING records exactly k data plus m parity shards for each transformed stripe with explicit padding-free logical length
      And each step output checksum and length equal the next step input checksum and length
      And STORE final checksums equal the checksum sidecars and committed artifact bytes

  Rule: Forward and inverse processing remain bounded and demand-driven

    @REQ-TRANSFORM-007 @non-functional-requirement @streaming @backpressure @bounded-memory @compression @encryption @erasure-coding @pipeline-unit-required @implemented-and-validated
    Scenario: Combined transformation retains only one bounded codec and EC window
      Given a 256 MiB request body uses forward chain "COMPRESS,CRYPT,ERASURE_CODING"
      And transform frame size, maximum compression expansion, EC stripe size, per-request prefetch, and executor queues are finite configuration values
      When a demand-controlled subscriber requests the transformed persistence stream one artifact at a time
      Then the request body is never collected into one object-sized byte array or DataBuffer list
      And compression and encryption retain at most their configured frame workspace
      And EC retains at most one configured stripe and k+m shard workspaces plus bounded codec overhead
      And downstream cancellation stops upstream demand, cancels in-flight asynchronous operations, releases pooled buffers, and removes unpublished artifacts
      And CPU codecs do not run blocking work on Reactor Netty event-loop threads

    @REQ-TRANSFORM-007 @non-functional-requirement @streaming @backpressure @bounded-memory @compression @encryption @erasure-coding @failure-handling @pipeline-unit-required @implemented-and-validated
    Scenario: Inverse processing verifies each bounded unit before releasing dependent output
      Given a committed object uses inverse chain "EC_REASSEMBLY,DECRYPT,DECOMPRESS"
      When a demand-controlled GetObject subscriber requests response buffers
      Then final persisted shard checksums are verified before their bytes enter EC processing
      And reconstructed or reassembled ciphertext frames are authenticated before their plaintext is exposed
      And decompression cannot emit beyond the committed frame and object logical lengths or configured expansion bound
      And downstream cancellation releases shard, ciphertext, plaintext, and decompressor state without reading the remaining object

  Rule: PARANOID_MODE is a versioned all-enabled profile, not a hard-coded branch
    PARANOID_MODE is the reserved storage profile name for every physical transformation enabled by
    its published version. Its first publishable version enables COMPRESS, CRYPT, and EC only after
    all three pass semantic gates. A later version may add DEDUP as the first forward mechanism;
    old manifests retain the earlier chain and remain readable.

    @REQ-TRANSFORM-008 @functional-requirement @non-functional-requirement @storage-policy @policy-versioning @paranoid-mode @deduplication @compression @encryption @erasure-coding @pipeline-unit-required @implemented-and-validated
    Scenario: Future deduplication extends PARANOID_MODE through a new immutable version
      Given PARANOID_MODE version 1 has committed forward chain "COMPRESS,CRYPT,ERASURE_CODING"
      And version-1 manifests are readable from their own committed inverse metadata
      When a future PARANOID_MODE version 2 enables DEDUP
      Then version 2 forward order is "DEDUP,COMPRESS,CRYPT,ERASURE_CODING"
      And deduplication alone owns its window segmentation and ordered logical-unit identities
      And version 2 inverse order is "EC_REASSEMBLY,DECRYPT,DECOMPRESS,DEDUP_REASSEMBLY"
      And a dedup hit may reuse a transformed artifact set only when policy version, dedup scope, compression format, encryption key generation, EC geometry, device configuration, and complete workflow compatibility key match
      And publishing version 2 neither rewrites version-1 manifests nor makes version-1 reads consult the new policy
      And no PARANOID_MODE version is advertised as supported while one enabled step is pass-through, lacks inverse execution, or lacks both WebTestClient and AWS CLI validation
