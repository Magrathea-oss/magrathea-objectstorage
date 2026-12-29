@spec @phase-3 @reactive-pipeline @storage-engine
Ability: Phase 3 staged reactive read and write pipeline
  As a storage-engine operator, S3-compatible client, and system owner,
  I want object writes and reads to flow through explicit reactive stages with shared
  context and typed events,
  So that large objects are persisted and streamed with bounded memory, deterministic
  failure handling, cleanup on cancellation, and independently observable stage behavior.

  This feature is the single source of truth for Phase 3 reactive pipeline requirements.
  It complements the Phase 1 upload and Phase 2 filesystem reliability requirements; it
  does not restate their normal-restart persistence or checksum contracts. Instead, it defines the
  staged pipeline contracts required to satisfy those externally visible S3 behaviors
  without a monolithic orchestrator or whole-object aggregation.

  The Phase 3 implementation must introduce the production abstractions StorageStage,
  StorageContext, and StorageEvent. StorageContext carries request identity, object
  metadata, conditional segmentation decisions, resource handles, and cleanup state
  between stages. StorageEvent records stage start, success, failure, retry, cleanup,
  cancellation, and timing without carrying object payload bytes.

  Pipeline-unit scenarios may be promoted independently when production
  StorageStage/StorageContext/StorageEvent behavior is executable through a focused runner.
  End-to-end promotion additionally requires WebTestClient evidence that the storage-engine
  S3 adapter delegates through the same staged pipeline and publishes committed artifacts.
  Keep every requirement ID with the REQ-PIPELINE-* prefix unchanged when scenarios become executable.

  Validation roles:
    - Pipeline unit runner validates StorageStage ordering, StorageContext evolution,
      backpressure, cancellation, failure propagation, and StorageEvent sequences using
      reactive test publishers and StepVerifier-style demand control.
    - WebTestClient runner validates S3-observable PutObject and GetObject behavior
      through RouterFunction endpoints with streaming request and response bodies.
    - Storage-engine filesystem inspection validates temporary chunk files, committed
      manifests, object references, and cleanup artifacts in the configured storage root.
    - Instrumentation observer captures typed StorageEvent records and validates that
      observers can be attached per stage without changing payload demand or object bytes.

  Required write pipeline stage order:
    | order | stage name               | purpose                                                                    |
    | 1     | validation               | validate bucket, key, headers, metadata, checksum declarations, and length  |
    | 2     | policy-resolution        | resolve storage backend, storage policy, chunk size, and durability options |
    | 3     | chunking                 | pass through a plain object, or segment only for multipart, dedup, or EC     |
    | 4     | dedup-lookup             | identify dedup chunks only when deduplication is enabled                     |
    | 5     | chunk-persistence        | persist whole units or allowed segmented artifacts with bounded demand       |
    | 6     | manifest-persistence     | publish a manifest only after every referenced storage artifact is complete and verified |
    | 7     | object-index-persistence | publish only policy-required optimization indexes after the manifest         |

  Required read pipeline stage order:
    | order | stage name         | purpose                                                                    |
    | 1     | validation         | validate bucket, key, range and conditional headers where applicable        |
    | 2     | policy-resolution  | resolve storage backend, storage policy, and read options                   |
    | 3     | read-planning      | load and verify the object reference and manifest before reading chunks     |
    | 4     | chunk-reading      | read verified chunks according to the manifest order                        |
    | 5     | response-streaming | stream response bytes and metadata to the S3 HTTP response with backpressure |

  Reusable fixtures for Phase 3 pipeline requirements:
    | fixture id              | resource path                                      | project path                                                       | intended content                                  |
    | small-object            | fixtures/upload/small-object.txt                  | s3-reactive-api-adapter/src/test/resources/fixtures/upload/small-object.txt | UTF-8 text: Hello durable Magrathea!              |
    | corruptible-object      | fixtures/upload/corruptible-object.bin            | s3-reactive-api-adapter/src/test/resources/fixtures/upload/corruptible-object.bin | deterministic 4 KiB repeating-byte binary payload |
    | generated-large-object  | target/test-fixtures/pipeline/large-object-256m.bin | target/test-fixtures/pipeline/large-object-256m.bin                | deterministic 256 MiB binary payload generated by the validation runner |

  Reusable storage-engine filesystem root pattern:
    | purpose             | path                                                        |
    | scenario filesystem | target/storage-engine-it/<requirement-id>-<validation-mode> |

  Requirement buckets, nested object keys, and fixture choices:
    | requirement      | bucket                         | key                                             | fixture resource path                                      |
    | REQ-PIPELINE-001 | pipeline-stage-order-bucket    | pipeline/2026/write/stage-order-object.txt      | fixtures/upload/small-object.txt                          |
    | REQ-PIPELINE-002 | pipeline-backpressure-bucket   | pipeline/2026/write/large-streamed-object.bin   | target/test-fixtures/pipeline/large-object-256m.bin        |
    | REQ-PIPELINE-003 | pipeline-read-order-bucket     | pipeline/2026/read/manifest-ordered-object.bin  | target/test-fixtures/pipeline/large-object-256m.bin        |
    | REQ-PIPELINE-004 | pipeline-failure-bucket        | pipeline/2026/failure/stage-failure-object.bin  | fixtures/upload/corruptible-object.bin                    |
    | REQ-PIPELINE-005 | pipeline-cancellation-bucket   | pipeline/2026/cancel/cancelled-object.bin       | target/test-fixtures/pipeline/large-object-256m.bin        |
    | REQ-PIPELINE-006 | pipeline-instrumentation-bucket | pipeline/2026/events/instrumented-object.txt    | fixtures/upload/small-object.txt                          |

  Background:
    Given the S3 API is configured with profile "storage-engine-it" and backend "storage-engine"
    And the storage engine stores bytes, manifests, and object references on a real filesystem
    And each scenario uses a clean storage-engine filesystem root "target/storage-engine-it/<scenario-id>"
    And reactive pipeline event capture is enabled for the selected validation mode

  Rule: Upload commit verifies completed temporary-file bytes
    Before any whole-object, dedup, or EC artifact becomes visible, persistence MUST
    re-read the temporary file incrementally and compare its SHA-256 with the digest
    calculated from the incoming stream. A mismatch MUST fail before artifact rename,
    manifest publication, object-reference publication, or the S3 success response.
    This observed-byte verification is an integrity gate, not power-loss evidence.

    @implemented-and-validated @REQ-PIPELINE-016 @functional-requirement @non-functional-requirement @integrity @streaming @static-architecture-required
    Scenario: Atomic artifact publication verifies temporary-file bytes before commit
      Given validation mode "static-architecture" is selected for requirement "REQ-PIPELINE-016"
      And production source path "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/FileSystemStorePort.java" implements atomic streaming artifact persistence
      When the static architecture runner inspects method "streamToStore" in the production source path
      Then artifact persistence compares the incoming digest with an incremental temporary-file SHA-256 before atomic commit
      And temporary-file verification uses a bounded 65536-byte block instead of whole-artifact materialization

    @implemented-and-validated @REQ-PIPELINE-016 @functional-requirement @non-functional-requirement @integrity @pipeline-unit-required @pipeline-unit
    Scenario: Corrupted temporary artifact never becomes a committed object
      Given validation mode "pipeline-unit" is selected for requirement "REQ-PIPELINE-016"
      And the storage engine operator uses filesystem root "target/storage-engine-it/REQ-PIPELINE-016-unit"
      And bucket "pipeline-verified-write-bucket" exists
      And an S3 client has object content from fixture file "fixtures/upload/corruptible-object.bin" for bucket "pipeline-verified-write-bucket" and key "pipeline/2026/write/verified-temp.bin"
      And the persistence fault injector corrupts temporary artifact bytes before verification
      When the pipeline unit runner submits the upload to verified artifact persistence
      Then chunk-persistence fails because temporary-file bytes do not match the incoming digest
      And no committed artifact, manifest, or object reference remains in filesystem root "target/storage-engine-it/REQ-PIPELINE-016-unit"

  Rule: Plain uploads remain whole-object storage units
    A single-object PutObject with multipart, deduplication, and erasure coding disabled
    MUST remain one streamed whole-object storage unit. It MUST NOT be split into fixed
    windows or create dedup-index entries, EC shards, or multipart parts. The current
    chunk-compatible manifest naming is tracked separately from this no-forced-splitting
    regression contract.

    @REQ-PIPELINE-014 @functional-requirement @non-functional-requirement @streaming @pipeline-unit-required @pipeline-unit @implemented-and-validated
    Scenario: Plain pipeline processing does not reintroduce forced upload chunking
      Given validation mode "pipeline-unit" is selected for requirement "REQ-PIPELINE-014"
      And the storage engine operator uses filesystem root "target/storage-engine-it/REQ-PIPELINE-014-no-split-unit"
      And bucket "plain-storage-unit-bucket" exists
      And storage class "PLAIN" disables multipart, deduplication, and erasure coding
      And fixture file "target/test-fixtures/pipeline/plain-object-8m.bin" is a deterministic 8 MiB object
      When the pipeline unit runner uploads the plain fixture to key "pipeline/2026/plain/whole-object.bin"
      Then the chunking stage records a whole-object pass-through decision
      And persistence receives one FileUnit for the complete 8 MiB stream rather than fixed-size ChunkUnit windows
      And no dedup content-address entry, EC shard, or multipart part is created
      And exact streamed readback matches the 8 MiB fixture

    @REQ-PIPELINE-014 @functional-requirement @non-functional-requirement @storage-layout @schema-migration @pipeline-unit-required @pipeline-unit @implemented-and-validated
    Scenario: Plain manifest uses a versioned typed whole-object artifact reference
      Given validation mode "pipeline-unit" is selected for requirement "REQ-PIPELINE-014"
      And the storage engine operator uses filesystem root "target/storage-engine-it/REQ-PIPELINE-014-typed-manifest"
      And bucket "plain-storage-unit-bucket" exists
      And storage class "PLAIN" disables multipart, deduplication, and erasure coding
      And fixture file "target/test-fixtures/pipeline/plain-object-8m.bin" is a deterministic 8 MiB object
      When the pipeline unit runner uploads the plain fixture to key "pipeline/2026/plain/typed-manifest.bin"
      Then the committed manifest uses schema version 2 and typed artifact properties
      And the manifest references one artifact of kind "WHOLE_OBJECT" and zero chunk properties
      And the typed manifest remains readable through the production read path

    @REQ-PIPELINE-014 @functional-requirement @non-functional-requirement @storage-layout @pipeline-unit-required @webclient-required @implemented-and-validated
    Scenario Outline: Plain filesystem layout uses an explicit whole-object namespace
      Given validation mode "<validation_mode>" is selected for requirement "<requirement_id>"
      And the storage engine operator uses filesystem root "<storage_root>"
      And bucket "plain-storage-unit-bucket" exists
      And storage class "PLAIN" disables multipart, deduplication, and erasure coding
      And fixture file "target/test-fixtures/pipeline/plain-object-8m.bin" is a deterministic 8 MiB object
      When the selected validation runner uploads the plain fixture to key "pipeline/2026/plain/whole-object.bin"
      Then the chunking stage records a whole-object pass-through decision
      And the manifest references one whole-object storage unit and zero chunk artifacts
      And the whole-object namespace contains one data file with its SHA-256 sidecar while the chunk namespace is empty
      And no dedup content-address entry, EC shard, or multipart part is created
      And the S3 client reads the exact 8 MiB fixture bytes through the production read path

      @pipeline-unit
      Examples: Pipeline unit validation
        | requirement_id     | validation_mode | storage_root                                        |
        | REQ-PIPELINE-014   | pipeline-unit   | target/storage-engine-it/REQ-PIPELINE-014-unit     |

      @webclient
      Examples: WebTestClient validation
        | requirement_id     | validation_mode | storage_root                                        |
        | REQ-PIPELINE-014   | webclient       | target/storage-engine-it/REQ-PIPELINE-014-webclient |

  Rule: Erasure coding owns stripe and shard chunking
    When erasure coding is enabled, segmentation MUST be derived from the EC policy and
    produce ordered data/parity shard artifacts. EC-disabled plain uploads MUST produce no
    EC chunks, and modeled plans alone MUST NOT be reported as physical shard persistence.
    Exact readback of a committed EC manifest MUST use the production bounded reconstruction
    port on a lifecycle-owned finite scheduler; missing decoder wiring MUST fail loudly.

    @REQ-PIPELINE-015 @functional-requirement @non-functional-requirement @integrity @erasure-coding @storage-layout @streaming @pipeline-unit-required @webclient-required @implemented-and-validated
    Scenario Outline: EC-enabled PutObject persists policy-derived data and parity shards
      Given validation mode "<validation_mode>" is selected for requirement "<requirement_id>"
      And the storage engine operator uses filesystem root "<storage_root>"
      And bucket "ec-storage-unit-bucket" exists
      And storage class "EC_4_2" selects four data shards and two parity shards
      And fixture file "target/test-fixtures/pipeline/ec-object-8m.bin" is a deterministic 8 MiB object
      When the selected validation runner uploads the EC fixture to key "pipeline/2026/ec/sharded-object.bin"
      Then two bounded 4 MiB stripes persist eight ordered 1 MiB data shards and four parity shards
      And the manifest distinguishes EC data and parity shards from dedup chunks and whole-object units
      And every shard checksum is validated before exact S3 readback through the bounded EC reconstruction port

      @pipeline-unit
      Examples: Pipeline unit validation
        | requirement_id     | validation_mode | storage_root                                        |
        | REQ-PIPELINE-015   | pipeline-unit   | target/storage-engine-it/REQ-PIPELINE-015-unit     |

      @webclient
      Examples: WebTestClient validation
        | requirement_id     | validation_mode | storage_root                                        |
        | REQ-PIPELINE-015   | webclient       | target/storage-engine-it/REQ-PIPELINE-015-webclient |

  Rule: Local EC reconstruction is explicit, bounded, and fail-closed
    Before distributed placement or self-healing can use erasure-coded artifacts, a
    transport-neutral local decoder MUST receive unambiguous committed stripe and shard
    facts. CPU-intensive GF(256) work MUST execute on an explicitly supplied bounded
    scheduler rather than a Reactor caller thread. The decoder may produce verified
    reconstruction output for one bounded stripe, but it MUST NOT publish artifacts or
    claim any daemon, filesystem, cluster, Ratis, rebalance, cleanup, or chaos behavior.

    @REQ-PIPELINE-017 @functional-requirement @non-functional-requirement @erasure-coding @integrity @bounded-memory @reconstruction @pipeline-unit-required @pipeline-unit @implemented-and-validated
    Scenario: Schema 3 binds every EC artifact to unambiguous reconstruction facts
      Given validation mode "pipeline-unit" is selected for requirement "REQ-PIPELINE-017"
      And the storage engine operator uses filesystem root "target/storage-engine-it/REQ-PIPELINE-017-unit"
      And fixture file "target/test-fixtures/pipeline/ec-object-8m.bin" is the deterministic 8 MiB EC source from REQ-PIPELINE-015
      And storage class "EC_4_2" selects four data shards and two parity shards in each bounded 4 MiB stripe
      And a new EC write and legacy schema compatibility probes prepare these manifest versions:
        | schema | prepared manifest                                                 |
        | 0      | readable legacy whole-object manifest                                                       |
        | 1      | readable legacy chunk manifest                                                              |
        | 2      | readable typed whole-object manifest plus typed EC metadata without reconstruction layout   |
        | 3      | typed EC manifest with explicit reconstruction layout                                        |
      When the pipeline unit runner submits the prepared manifest and survivor set to the transport-neutral bounded EC reconstruction decoder
      Then the new EC write uses manifest schema 3 and every typed EC artifact explicitly binds these committed facts:
        | committed fact       | required binding                                                                 |
        | artifact kind        | EC_DATA_SHARD or EC_PARITY_SHARD                                               |
        | stripe index         | zero-based index of the artifact's bounded stripe                              |
        | shard index          | unique zero-based index 0 through 5 within that stripe                         |
        | k                     | 4                                                                             |
        | m                     | 2                                                                             |
        | parity flag and kind | both identify data indices 0 through 3 or parity indices 4 through 5 consistently |
        | logical data length  | exact logical byte length represented by the artifact's stripe                 |
        | stored length        | exact committed artifact byte length                                            |
        | stored checksum      | committed lowercase SHA-256 of the stored artifact bytes                       |
        | locations            | non-empty ordered transport-neutral node or device identities; this local gate binds node-001 |
      And filesystem inspection separately finds every chunk-id data file beneath "target/storage-engine-it/REQ-PIPELINE-017-unit/nodes/node-001/chunks"
      And manifest construction rejects an EC storage trace that omits explicit layout or contradicts the selected k and m
      And schemas 0, 1, and the non-EC schema 2 probe remain readable through their compatibility paths
      And schema-2 EC metadata remains parseable but is rejected for reconstruction without inferring artifact order

    @REQ-PIPELINE-017 @functional-requirement @non-functional-requirement @erasure-coding @integrity @bounded-memory @reconstruction @pipeline-unit-required @pipeline-unit @implemented-and-validated
    Scenario: EC 4+2 reconstructs exactly one or two unavailable shards from any four checksum-valid survivors
      Given validation mode "pipeline-unit" is selected for requirement "REQ-PIPELINE-017"
      And the storage engine operator uses filesystem root "target/storage-engine-it/REQ-PIPELINE-017-unit"
      And fixture file "target/test-fixtures/pipeline/ec-object-8m.bin" is the deterministic 8 MiB EC source from REQ-PIPELINE-015
      And schema-3 stripe 0 has committed 4+2 shard metadata and these independently evaluated survivor cases:
        | case                        | missing shard indices | corrupt shard indices | checksum-valid survivor indices | expected regenerated indices |
        | one missing data shard      | 1                     | none                  | 0,2,3,4                         | 1                            |
        | one corrupt parity shard    | none                  | 5                     | 0,1,2,3                         | 5                            |
        | one missing and one corrupt | 0                     | 4                     | 1,2,3,5                         | 0,4                          |
        | two corrupt shards          | none                  | 1,5                   | 0,2,3,4                         | 1,5                          |
      When the pipeline unit runner submits the prepared manifest and survivor set to the transport-neutral bounded EC reconstruction decoder
      Then each case reconstructs exactly its expected one or two unavailable shard indices from the selected four survivors
      And all 15 four-of-six survivor combinations reproduce both omitted shards byte-for-byte across data/data, data/parity, and parity/parity losses
      And every regenerated shard byte length and SHA-256 match its committed schema-3 manifest facts before output is accepted
      And the reconstructed stripe's logical bytes exactly match the corresponding bytes in fixture file "target/test-fixtures/pipeline/ec-object-8m.bin"

    @REQ-PIPELINE-017 @functional-requirement @non-functional-requirement @erasure-coding @integrity @bounded-memory @reconstruction @pipeline-unit-required @pipeline-unit @implemented-and-validated
    Scenario: A short final stripe preserves logical size within one bounded reconstruction workspace
      Given validation mode "pipeline-unit" is selected for requirement "REQ-PIPELINE-017"
      And the storage engine operator uses filesystem root "target/storage-engine-it/REQ-PIPELINE-017-unit"
      And fixture file "target/test-fixtures/pipeline/ec-object-8m.bin" is the deterministic 8 MiB EC source from REQ-PIPELINE-015
      And a 6291593-byte logical view of the fixture has one full 4 MiB stripe and a 2097289-byte final stripe
      And schema-3 metadata records the exact logical data length, stored length, checksum, and location for all six final-stripe artifacts
      And final-stripe data shard 2 is missing while checksum-valid survivor indices 0,1,3,4 are supplied
      When the pipeline unit runner submits the prepared manifest and survivor set to the transport-neutral bounded EC reconstruction decoder
      Then reconstruction emits exactly 6291593 logical bytes without exposing final-stripe padding
      And retained reconstruction state never exceeds these object-size-independent bounds:
        | retained state                    | bound                                                                                                        |
        | decoder-owned logical assembly    | at most one 4 MiB stripe                                                                                      |
        | decoder-owned shard workspace     | at most six bounded 1 MiB shard buffers                                                                       |
        | immutable boundary snapshots      | four 1 MiB survivor snapshots on input plus one logical stripe and at most two 1 MiB regenerated shards on output |
        | matrix and index workspace        | fixed EC 4+2 matrices and finite index arrays                                                                  |
      And caller-owned source arrays and copies returned by defensive accessors are outside the decoder-owned workspace measurement
      And no earlier stripe or whole 8 MiB fixture is materialized while the final stripe is reconstructed

    @REQ-PIPELINE-017 @functional-requirement @non-functional-requirement @erasure-coding @integrity @bounded-memory @reconstruction @pipeline-unit-required @pipeline-unit @implemented-and-validated
    Scenario: Invalid reconstruction metadata or survivors fail closed without output publication
      Given validation mode "pipeline-unit" is selected for requirement "REQ-PIPELINE-017"
      And the storage engine operator uses filesystem root "target/storage-engine-it/REQ-PIPELINE-017-unit"
      And fixture file "target/test-fixtures/pipeline/ec-object-8m.bin" is the deterministic 8 MiB EC source from REQ-PIPELINE-015
      And the following invalid reconstruction requests are evaluated independently:
        | invalid request                  | prepared defect                                                       |
        | fewer than k valid survivors     | only checksum-valid indices 0,1,4 are available                        |
        | duplicate shard index            | survivor indices are 0,1,1,4                                          |
        | out-of-range shard index         | survivor indices include 6 for EC 4+2                                 |
        | inconsistent k and m             | one artifact declares k=4,m=3 while the stripe declares k=4,m=2        |
        | unsupported EC geometry          | every artifact consistently declares k=9,m=1 outside the bounded local envelope |
        | inconsistent stripe metadata     | one survivor declares a different stripe index or logical data length   |
        | wrong shard size                 | one survivor stored length differs from the committed schema-3 length   |
        | wrong shard checksum             | one survivor SHA-256 differs from the committed schema-3 checksum       |
        | unsupported future schema        | the manifest declares schema 4                                         |
      When the pipeline unit runner submits the prepared manifest and survivor set to the transport-neutral bounded EC reconstruction decoder
      Then every invalid request fails closed with no accepted reconstructed shard or logical stripe
      And no artifact, manifest, object reference, or replacement location is published in filesystem root "target/storage-engine-it/REQ-PIPELINE-017-unit"

    @REQ-PIPELINE-017 @functional-requirement @non-functional-requirement @erasure-coding @integrity @bounded-memory @reconstruction @pipeline-unit-required @pipeline-unit @implemented-and-validated
    Scenario: Decoder output remains local reconstruction planning evidence only
      Given validation mode "pipeline-unit" is selected for requirement "REQ-PIPELINE-017"
      And the storage engine operator uses filesystem root "target/storage-engine-it/REQ-PIPELINE-017-unit"
      And fixture file "target/test-fixtures/pipeline/ec-object-8m.bin" is the deterministic 8 MiB EC source from REQ-PIPELINE-015
      And schema-3 stripe 1 is prepared with missing shard index 2 and checksum-valid survivor indices 0,1,3,5
      When the pipeline unit runner submits the prepared manifest and survivor set to the transport-neutral bounded EC reconstruction decoder
      Then accepted output contains only verified stripe and regenerated-shard reconstruction results
      And reconstruction work leaves a Reactor caller thread and runs on a dedicated scheduler bounded to one worker and 16 queued tasks
      And this requirement makes none of these later-slice claims:
        | excluded claim                     |
        | self-healing scanner or daemon     |
        | filesystem shard replacement       |
        | cluster shard placement or transfer |
        | Ratis repair job, claim, or result |
        | rebalance execution                |
        | orphan cleanup                     |
        | distributed or ADR 0030 chaos      |

  Rule: Parameterized local EC uses a finite MDS geometry envelope before cluster generalization

    @REQ-PIPELINE-018 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @integrity @pipeline-unit-required @pipeline-unit @implemented-and-validated
    Scenario: Storage policy geometry is bounded and explicit
      Given validation mode "pipeline-unit" is selected for requirement "REQ-PIPELINE-018"
      And the parameterized local EC envelope allows k from 2 through 8, m from 1 through 8, and k+m at most 12
      When every boundary and immediately out-of-bound geometry is constructed
      Then every in-envelope geometry is accepted with its exact k, m, total-shard, and stripe-size facts
      And zero, negative, k=9, m=9, and k+m greater than 12 are rejected with the requested geometry
      And fixed EC 4+2 remains backward compatible without becoming the only accepted local geometry

    @REQ-PIPELINE-018 @functional-requirement @non-functional-requirement @erasure-coding @mds @integrity @pipeline-unit-required @pipeline-unit @implemented-and-validated
    Scenario: Every supported survivor matrix is invertible
      Given validation mode "pipeline-unit" is selected for requirement "REQ-PIPELINE-018"
      And all 46 supported k/m geometries in the bounded envelope
      When all 7374 distinct k-of-k+m survivor combinations are evaluated over GF(256)
      Then every combination reconstructs deterministic data shards byte-for-byte
      And the formerly singular k=3,m=4 survivor subset 3,4,6 reconstructs successfully
      And no geometry relies on artifact order or an unvalidated parity-row shortcut

    @REQ-PIPELINE-018 @functional-requirement @non-functional-requirement @erasure-coding @integrity @failure-handling @pipeline-unit-required @pipeline-unit @implemented-and-validated
    Scenario: Every supported geometry rejects invalid survivor identity before reconstruction
      Given validation mode "pipeline-unit" is selected for requirement "REQ-PIPELINE-018"
      And all 46 supported k/m geometries in the bounded envelope
      When each geometry is evaluated with fewer than k, duplicate, and out-of-range selected survivor indices
      Then all 138 invalid attempts fail before reconstructing a missing data shard
      And no matrix result, regenerated shard, or logical stripe is accepted

    @REQ-PIPELINE-018 @functional-requirement @non-functional-requirement @erasure-coding @reconstruction @bounded-memory @pipeline-unit-required @pipeline-unit @implemented-and-validated
    Scenario Outline: Representative parameterized stripes encode and reconstruct exact logical bytes
      Given validation mode "pipeline-unit" is selected for requirement "REQ-PIPELINE-018"
      And local EC geometry k=<k>,m=<m> and one deterministic stripe with logical length <logical_length>
      When all shards are encoded and exactly k checksum-valid survivors reconstruct the omitted shards
      Then the reconstructed logical stripe and every regenerated shard match committed length and SHA-256
      And retained decoder state is bounded by one k-MiB stripe, k+m one-MiB shard slots, and finite k-square matrix workspace

      Examples:
        | k | m | logical_length |
        | 2 | 1 | 1048609        |
        | 3 | 2 | 2097217        |
        | 3 | 4 | 2097289        |
        | 2 | 8 | 1048703        |
        | 6 | 3 | 5243003        |
        | 8 | 4 | 7340189        |

    @REQ-PIPELINE-018 @functional-requirement @non-functional-requirement @erasure-coding @cluster-boundary @failure-handling @pipeline-unit-required @pipeline-unit @implemented-and-validated
    Scenario: Local parameterization does not silently generalize cluster authority
      Given validation mode "pipeline-unit" is selected for requirement "REQ-PIPELINE-018"
      And parameterized schema-3 metadata and local output-only reconstruction are available within the bounded envelope
      When support status is reported for distributed publication, healing, reads, rebalance, and cleanup
      Then clustered authoritative behavior remains fixed EC 4+2 under REQ-CLUSTER-015 and REQ-CLUSTER-029 through REQ-CLUSTER-032
      And non-4+2 authoritative publication fails closed until acknowledgement, Ratis, restart, and S3 lifecycle evidence exists
      But this local slice adds no dynamic membership, multi-stripe cluster execution, generalized chaos, scale, or production-readiness claim

  Rule: Schema-1 local fault injection is deterministic, bounded, and fails before publication
    ADR 0030 schema 1 permits only two local Storage Engine actions in this slice. The
    production pipeline components, application-owned fault port, deterministic plan and
    evidence codec, pooled DataBuffer leak tracking, real filesystem, and finite executor
    inspection form the validation boundary. No S3, WebTestClient, AWS CLI, acknowledgement,
    Ratis, cluster, or production-readiness behavior is claimed by this internal Ability.

    @REQ-PIPELINE-019 @functional-requirement @non-functional-requirement @deterministic @activation @safety @observability @pipeline-unit-required @implemented-and-validated
    Scenario: Disabled composition is exactly inert and active composition requires both guards
      Given validation mode "production Storage Engine pipeline components with deterministic plan and evidence codec inspection" is selected for requirement "REQ-PIPELINE-019"
      And immutable schema-1 plan "fi-plan-local-001" has one canonical hash on every declared local experiment participant
      When each activation case is composed independently:
        | case                         | profiles active                         | enable property                                           | plan condition                         |
        | ordinary default             | storage-engine                         | absent                                                    | absent                                 |
        | explicit disabled property   | storage-engine                         | magrathea.storage.fault-injection.enabled=false           | absent                                 |
        | fully guarded experiment     | storage-engine,fault-injection-test    | magrathea.storage.fault-injection.enabled=true            | canonical plan present                 |
        | missing profile guard        | storage-engine                         | magrathea.storage.fault-injection.enabled=true            | canonical plan present                 |
        | missing property guard       | storage-engine,fault-injection-test    | absent                                                    | canonical plan present                 |
        | forbidden production profile | production,fault-injection-test        | magrathea.storage.fault-injection.enabled=true            | canonical plan present                 |
        | malformed active plan        | storage-engine,fault-injection-test    | magrathea.storage.fault-injection.enabled=true            | malformed schema-1 plan present        |
        | participant hash mismatch    | storage-engine,fault-injection-test    | magrathea.storage.fault-injection.enabled=true            | two different canonical hashes present |
      Then "ordinary default" and "explicit disabled property" are allocation-free equivalents that return only "NO_FAULT"
      And those disabled cases create no plan, counter, executor, queue, evidence record, action, payload mutation, or filesystem side effect
      And only "fully guarded experiment" creates the bounded active port before the first payload subscription
      And every other requested-active case fails startup or the bound experiment before payload demand, without falling back to the disabled port
      And schema-2 REQ-CLUSTER-028 retains its exact dual-guard activation and disabled behavior

    @REQ-PIPELINE-019 @functional-requirement @non-functional-requirement @deterministic @integrity @streaming @safety @fault-codec-required @implemented-and-validated
    Scenario: Canonical schema 1 has a closed local action matrix and finite identity budgets
      Given validation mode "deterministic schema-1 plan and evidence codec" is selected for requirement "REQ-PIPELINE-019"
      And the immutable active plan has these finite inclusive limits:
        | resource                  | limit |
        | active plans per process  | 1     |
        | rules per plan            | 8     |
        | operations per plan       | 16    |
        | evaluations per plan      | 64    |
        | evidence records per plan | 128   |
        | fires per rule            | 4     |
      Then the schema-1 codec accepts only this local point and action matrix:
        | named representation      | semantic point                                         | action                            | coordinate                                      |
        | LOGICAL_SOURCE_BYTES      | AFTER_SOURCE_CHECKSUM_BEFORE_PERSISTENCE               | FLIP_SOURCE_BIT                   | one-based occurrence, absolute offset, bit index |
        | UNPUBLISHED_TEMP_BYTES    | AFTER_TEMP_WRITE_BEFORE_PERSISTED_BYTE_VERIFICATION    | CORRUPT_UNPUBLISHED_TEMP_BYTE     | one-based occurrence, absolute offset, XOR mask  |
      And plan IDs, rule IDs, operation IDs, event IDs, and optional target IDs are stable validated opaque identifiers
      And each occurrence is one-based and scoped to its plan, rule, operation, point, and target rather than callback or process-global order
      And the canonical UTF-8 representation has one field order, enum spelling, integer form, list order, and no insignificant whitespace
      And its plan hash is the lowercase 64-hex SHA-256 of exactly those canonical bytes
      And decoding and re-encoding the plan is byte-for-byte stable
      But schema 1 enables no wildcard selector, committed-shard action, replica-frame action, generic callback, delay, cancellation, exception, short-I/O, fsync, publication, acknowledgement, or Ratis action
      And the schema-2 REQ-CLUSTER-028 plan, rule, event, decision, outcome, and evidence constructors, serialized forms, canonical hashes, defaults, and behavior remain byte-for-byte exact

    @REQ-PIPELINE-019 @functional-requirement @non-functional-requirement @deterministic @integrity @safety @fault-codec-required @implemented-and-validated
    Scenario Outline: Invalid or cross-version plans fail closed before payload processing
      Given validation mode "deterministic schema-1 plan and evidence codec" is selected for requirement "REQ-PIPELINE-019"
      And an otherwise fully guarded local experiment plan contains "<invalid_plan_fact>"
      When the production plan loader validates and canonically hashes the plan
      Then activation fails with closed plan outcome "<closed_outcome>" before any payload subscription
      And no rule evaluation, fire count, executor task, evidence success claim, byte mutation, or filesystem side effect occurs
      And no wildcard, alternate action, alternate byte, schema fallback, or disabled-port fallback is selected

      Examples:
        | invalid_plan_fact                                                       | closed_outcome                    |
        | unknown schema version 3                                                | REJECTED_UNKNOWN_SCHEMA           |
        | unknown representation or semantic point                               | REJECTED_UNKNOWN_ENUM             |
        | FLIP_SOURCE_BIT at AFTER_TEMP_WRITE_BEFORE_PERSISTED_BYTE_VERIFICATION  | REJECTED_POINT_ACTION_COMBINATION |
        | CORRUPT_UNPUBLISHED_TEMP_BYTE at AFTER_SOURCE_CHECKSUM_BEFORE_PERSISTENCE | REJECTED_POINT_ACTION_COMBINATION |
        | schema-1 committed-shard action from schema 2                           | REJECTED_POINT_ACTION_COMBINATION |
        | schema-2 source or temporary-byte action from schema 1                  | REJECTED_POINT_ACTION_COMBINATION |
        | wildcard operation, occurrence, target, or offset                       | REJECTED_UNBOUNDED_SELECTOR       |
        | integer 9223372036854775808 in a coordinate or budget                   | REJECTED_NUMERIC_OVERFLOW         |
        | zero, negative, or unbounded budget                                     | REJECTED_INVALID_BUDGET           |
        | duplicate plan ID, rule ID, operation ID, or event ID                   | REJECTED_DUPLICATE_ID             |
        | supplied hash differs from canonical SHA-256                            | REJECTED_NON_CANONICAL_HASH       |

    @REQ-PIPELINE-019 @functional-requirement @non-functional-requirement @deterministic @integrity @streaming @backpressure @safety @pipeline-unit-required @pooled-buffer-leak-tracking-required @filesystem-inspection-required @implemented-and-validated
    Scenario: Source-bit injection mutates one exclusively owned frame after the original checksum
      Given validation mode "production Storage Engine pipeline with pooled DataBuffer factory, paranoid leak tracking, and real filesystem inspection" is selected for requirement "REQ-PIPELINE-019"
      And filesystem root "target/storage-engine-it/REQ-PIPELINE-019-source-flip" is clean
      And generated fixture "target/test-fixtures/pipeline/fault-one-mib-plus-tail.bin" is exactly 1048593 bytes formed by repeating unsigned bytes 0..255 for 1048576 bytes and appending final bytes 0..16, has lowercase SHA-256 "198fe22858bf90dd34cba065bf3e3d4680918f930e94ce51807b9b3055f2eb1e", and has pristine byte 17 at offset 65553
      And the source emits 65536-byte frames under downstream demand and is subscribed exactly once
      And active schema-1 plan "fi-plan-local-source-001" binds rule "source-flip-001", operation "fi-op-local-0001", event "fi-event-source-000017", occurrence 17, absolute offset 65553, bit index 3, and representation "LOGICAL_SOURCE_BYTES"
      When the production source-checksum boundary processes the selected frame and applies "FLIP_SOURCE_BIT"
      Then the pristine byte at absolute offset 65553 contributes exactly once to the expected source length and SHA-256 before mutation
      And only the selected second frame is copied into exclusive ownership, bit 3 at in-frame offset 17 is flipped exactly once, and the original pooled frame is released exactly once
      And the original expected source length and SHA-256 remain unchanged while the mutated copy alone continues to temporary persistence
      And incremental persisted-byte verification observes the exact SHA-256 mismatch and rejects the write
      And no final artifact, manifest, object reference, or content-address entry exists beneath "target/storage-engine-it/REQ-PIPELINE-019-source-flip"
      And cleanup disposition "DELETE_UNPUBLISHED_TEMP" leaves no temporary or quarantined artifact and is observable in one closed pipeline outcome
      And leak tracking reports zero retained pooled buffers, one source subscription, no whole-payload aggregation, and no payload byte in evidence

    @REQ-PIPELINE-019 @functional-requirement @non-functional-requirement @deterministic @integrity @streaming @safety @pipeline-unit-required @filesystem-inspection-required @executor-inspection-required @implemented-and-validated
    Scenario: Temporary-byte corruption completes durably before verification and prevents publication
      Given validation mode "production Storage Engine temporary persistence with real filesystem and finite executor inspection" is selected for requirement "REQ-PIPELINE-019"
      And filesystem root "target/storage-engine-it/REQ-PIPELINE-019-temp-corruption" is clean
      And generated fixture "target/test-fixtures/pipeline/fault-one-mib-plus-tail.bin" is exactly 1048593 bytes formed by repeating unsigned bytes 0..255 for 1048576 bytes and appending final bytes 0..16, has lowercase SHA-256 "198fe22858bf90dd34cba065bf3e3d4680918f930e94ce51807b9b3055f2eb1e", and has pristine byte 255 at offset 1048575
      And active schema-1 plan "fi-plan-local-temp-001" binds rule "temp-corrupt-001", operation "fi-op-local-0002", event "fi-event-temp-000001", occurrence 1, absolute offset 1048575, XOR mask 90, and representation "UNPUBLISHED_TEMP_BYTES"
      When the complete intended representation is written to one unpublished temporary artifact
      Then action "CORRUPT_UNPUBLISHED_TEMP_BYTE" changes exactly the byte at offset 1048575 by non-zero XOR mask 90
      And the mutation future and its durability force complete before the persisted-byte verifier opens the artifact
      And the verifier incrementally observes the exact length with a SHA-256 different from the original expected SHA-256 and rejects the write
      And the ordinary verified-file fsync stage, atomic publication, manifest publication, and object-reference publication never start
      And cleanup disposition "DELETE_UNPUBLISHED_TEMP" removes exactly the unpublished temporary artifact and leaves the filesystem root without a final artifact, manifest, object reference, quarantine entry, or leaked file handle

    @REQ-PIPELINE-019 @functional-requirement @non-functional-requirement @deterministic @integrity @safety @observability @pipeline-unit-required @filesystem-inspection-required @implemented-and-validated
    Scenario Outline: A coordinate outside the finite representation is skipped without retargeting
      Given validation mode "production Storage Engine pipeline with deterministic evidence and real filesystem inspection" is selected for requirement "REQ-PIPELINE-019"
      And a 1048593-byte representation named "<representation>" is bound to operation "fi-op-local-skip-0001"
      And the schema-1 rule selects <absolute_offset> as its absolute offset
      When the exact local semantic point evaluates the rule
      Then the decision is "SKIPPED" with closed reason "COORDINATE_OUT_OF_RANGE"
      And no lower, modulo, last, next, or otherwise alternate byte is selected
      And no fire budget is consumed, no payload byte changes, and the ordinary non-fault pipeline result remains exact
      And bounded evidence records the requested coordinate without a payload excerpt or filesystem path

      Examples:
        | representation           | absolute_offset |
        | LOGICAL_SOURCE_BYTES     | 1048593         |
        | UNPUBLISHED_TEMP_BYTES   | 1048593         |

    @REQ-PIPELINE-019 @functional-requirement @non-functional-requirement @deterministic @integrity @backpressure @safety @observability @pipeline-unit-required @implemented-and-validated
    Scenario: Replay and parallel evaluation preserve logical isolation rather than callback order
      Given validation mode "deterministic plan replay with finite operation, evaluation, evidence, and fire-budget inspection" is selected for requirement "REQ-PIPELINE-019"
      And one canonical plan contains source and temporary rules for operations "fi-op-local-0101" and "fi-op-local-0102", attempts 1 and 2, occurrences 1 and 2, and offsets 65553 and 1048575
      When the same logical event set is evaluated from pristine state in forward, reverse, and parallel callback order
      Then decisions, action outcomes, closed pipeline outcomes, and canonical evidence ordered by decision ID are byte-for-byte identical
      And operation, retry attempt, scoped occurrence, absolute offset, target, evaluation budget, and fire budget remain isolated
      And re-evaluating one event ID is idempotent and consumes no second evaluation or fire
      But reusing one event ID for different operation, point, coordinate, representation, or action fails with "REJECTED_EVENT_ID_CONFLICT" before mutation
      And no process-global counter, random draw, timestamp, thread name, or callback order participates in a decision

    @REQ-PIPELINE-019 @functional-requirement @non-functional-requirement @deterministic @observability @integrity @safety @fault-codec-required @implemented-and-validated
    Scenario: Evidence is canonical, bounded, redacted, and mandatory for an active experiment
      Given validation mode "deterministic evidence codec with bounded record and queue inspection" is selected for requirement "REQ-PIPELINE-019"
      And one fired source event, one skipped temporary event, and their closed pipeline outcomes are available
      When the evidence codec writes their canonical append-only records
      Then each evaluation contains schema version, plan ID and hash, rule and decision IDs, semantic point, named representation, action, opaque operation and target IDs, scoped occurrence, coordinates, maximum fire count, and fire ordinal
      And the records distinguish "FIRED" and "SKIPPED" with closed reasons and correlate a closed action outcome with a closed detected, rejected, cancelled, failed, committed, or non-committed pipeline outcome
      And canonical evidence never exceeds 128 records or its finite queue capacity
      And it contains no payload or excerpt, bucket, object key, filesystem path, HTTP header, credential, token, certificate, encryption or signing key, secret, free-form exception, wall-clock ordering key, or identifier copied from those values
      When the active experiment cannot enqueue or persist a required decision or outcome record
      Then the experiment fails explicitly as "REQUIRED_EVIDENCE_UNAVAILABLE" without claiming a complete replay trace or successful fault result

    @REQ-PIPELINE-019 @functional-requirement @non-functional-requirement @streaming @backpressure @cancellation @integrity @safety @pipeline-unit-required @pooled-buffer-leak-tracking-required @filesystem-inspection-required @implemented-and-validated
    Scenario Outline: Every reactive terminal path transfers or releases each pooled buffer exactly once
      Given validation mode "production Storage Engine pipeline with pooled DataBuffer factory, paranoid leak tracking, cancellation probes, and real filesystem inspection" is selected for requirement "REQ-PIPELINE-019"
      And a demand-controlled 1048593-byte source emits 65536-byte pooled frames once
      And the active local plan reaches terminal path "<terminal_path>" with expected cleanup disposition "<cleanup_disposition>"
      When the production pipeline terminates through that path
      Then each original or exclusively owned copied frame is transferred or released exactly once
      And no frame is double-released, retained by the plan or evidence layer, aggregated into the whole payload, or requested through a second subscription
      And cancellation and discard stop further upstream demand and cannot detach cleanup into an unbounded subscription
      And filesystem cleanup reaches "<cleanup_disposition>" within the finite pipeline lifecycle
      And leak tracking reports zero retained buffers and executor inspection reports no abandoned task or open file handle

      Examples:
        | terminal_path | cleanup_disposition        |
        | success       | NO_UNPUBLISHED_TEMP_REMAINS |
        | error         | DELETE_UNPUBLISHED_TEMP     |
        | cancellation  | DELETE_UNPUBLISHED_TEMP     |
        | discard       | DELETE_UNPUBLISHED_TEMP     |
        | skipped       | NO_UNPUBLISHED_TEMP_REMAINS |

    @REQ-PIPELINE-019 @non-functional-requirement @streaming @cancellation @safety @pipeline-unit-required @pooled-buffer-leak-tracking-required @filesystem-inspection-required @implemented-and-validated
    Scenario: Cancellation during a queued asynchronous file write releases the in-flight pooled frame
      Given validation mode "production Storage Engine pipeline with pooled DataBuffer factory, paranoid leak tracking, cancellation probes, and real filesystem inspection" is selected for requirement "REQ-PIPELINE-019"
      And a filesystem write executor holds the first asynchronous write before it can run
      When cancellation races the held write and the executor is released
      Then the source terminates, the pooled frame is released, and no unpublished artifact remains within a finite deadline

    @REQ-PIPELINE-019 @non-functional-requirement @streaming @cancellation @safety @pipeline-unit-required @pooled-buffer-leak-tracking-required @filesystem-inspection-required @implemented-and-validated
    Scenario: Cancellation concurrent with source frame emission releases the racing pooled frame
      Given validation mode "production Storage Engine pipeline with pooled DataBuffer factory, paranoid leak tracking, cancellation probes, and real filesystem inspection" is selected for requirement "REQ-PIPELINE-019"
      And an active local fault plan observes a two-frame pooled source that pauses after allocating its second frame
      When cancellation terminates that source before the second frame is delivered
      Then both pooled frames are released and no unpublished artifact remains within a finite deadline

    @REQ-PIPELINE-019 @non-functional-requirement @observability @test-isolation @pipeline-unit-required @implemented-and-validated
    Scenario: A bounded readiness waiter does not report a timeout after observing success
      Given a readiness probe is false on its first poll, true on its second poll, and false on its third poll
      When the bounded waiter observes that readiness probe
      Then it returns on the successful second poll without reporting an early timeout

    @REQ-PIPELINE-019 @non-functional-requirement @streaming @cancellation @safety @pipeline-unit-required @pooled-buffer-leak-tracking-required @filesystem-inspection-required @implemented-and-validated
    Scenario: Repeated first-frame cancellation releases every active-plan pooled buffer
      Given validation mode "production Storage Engine pipeline with pooled DataBuffer factory, paranoid leak tracking, cancellation probes, and real filesystem inspection" is selected for requirement "REQ-PIPELINE-019"
      When 256 separate active-plan writes are cancelled after the first pooled frame reaches the pipeline
      Then each source terminates and all allocated pooled frames and unpublished artifacts are released within a finite deadline

    @REQ-PIPELINE-019 @non-functional-requirement @streaming @cancellation @safety @pipeline-unit-required @pooled-buffer-leak-tracking-required @filesystem-inspection-required @implemented-and-validated
    Scenario: Repeated active-plan cancellations release every pooled frame and unpublished artifact
      Given validation mode "production Storage Engine pipeline with pooled DataBuffer factory, paranoid leak tracking, cancellation probes, and real filesystem inspection" is selected for requirement "REQ-PIPELINE-019"
      When 256 separate active-plan writes are cancelled after at least two pooled frames are emitted
      Then each source terminates without a retained frame or unpublished filesystem artifact

    @REQ-PIPELINE-019 @functional-requirement @non-functional-requirement @streaming @backpressure @cancellation @observability @safety @pipeline-unit-required @executor-inspection-required @implemented-and-validated
    Scenario: Blocking mutation and evidence work use one finite worker and fail explicitly on saturation
      Given validation mode "production Storage Engine event-loop probe with finite executor and queue inspection" is selected for requirement "REQ-PIPELINE-019"
      And temporary mutation and evidence I/O share one adapter-owned blocking worker with queue capacity 4
      When one blocking task occupies the worker and four more tasks fill the queue
      Then those four queued tasks remain bounded and no task executes on a Reactor event-loop thread
      When a fifth task would be queued
      Then submission fails explicitly as "EXECUTION_SATURATED" without blocking the event loop, unbounded buffering, silent evidence loss, another fire, or another payload subscription
      And cancellation removes cancellable queued work and bounded cleanup closes every file handle and worker resource
      But source-bit evaluation and exclusively owned frame copying remain non-blocking and never use the blocking worker

    @REQ-PIPELINE-019 @functional-requirement @non-functional-requirement @deterministic @integrity @streaming @backpressure @cancellation @observability @safety @implemented-and-validated
    Scenario: Local schema-1 evidence leaves replica-frame injection as the next bounded requirement
      Given REQ-PIPELINE-019 has only the two local schema-1 actions and internal validation modes declared by this rule
      When its support boundary is reported
      Then it makes no S3 route, WebTestClient, AWS CLI, durable acknowledgement, quorum, Ratis, cluster, healing, generalized chaos, scale, or production-readiness claim
      And schema-1 action "MUTATE_REPLICA_FRAME_BYTE" at "AFTER_REPLICA_FRAME_RECEIVE_BEFORE_SINK_VERIFICATION" remains not implemented here
      And real grpc-java UUID-bound-mTLS replica-frame behavior remains the strictly subsequent internal Ability "REQ-CLUSTER-040"
      And REQ-CLUSTER-040 may proceed only after this local slice passes its semantic, filesystem, pooled-buffer, cancellation, replay, evidence, and executor saturation gates

  Rule: Write objects pass through explicit stages in a deterministic order
    A PutObject write MUST be composed from StorageStage instances connected by a
    StorageContext. The storage pipeline MUST publish its whole-object unit or allowed
    multipart/dedup/EC artifacts, then the manifest, then any policy-required optimization
    index in that order. The outer S3 repository MUST publish the authoritative latest-object
    reference only after the orchestrator returns the committed manifest identity. Later stages
    and the S3 reference MUST NOT run before their earlier required boundary has succeeded.

    @implemented-and-validated @REQ-PIPELINE-001 @functional-requirement @integrity @stage-ordering @pipeline-unit-required @webclient-required
    Scenario Outline: Write pipeline records the required stage order before publishing an object reference
      Given validation mode "<validation_mode>" is selected for requirement "<requirement_id>"
      And the storage engine operator uses filesystem root "<storage_root>"
      And bucket "<bucket>" exists
      And an S3 client has object content from fixture file "<fixture_file>" for bucket "<bucket>" and key "<object_key>"
      When the selected validation runner submits the fixture stream to the staged PutObject pipeline
      Then the write pipeline is assembled from StorageStage instances named in the required write pipeline stage order
      And a single StorageContext carries bucket "<bucket>", key "<object_key>", request metadata, chunk decisions, manifest identifier, and cleanup handles across those stages
      And StorageEvent records show start and success for the write stages in this exact order:
        | stage name               |
        | validation               |
        | policy-resolution        |
        | chunking                 |
        | dedup-lookup             |
        | chunk-persistence        |
        | manifest-persistence     |
        | object-index-persistence |
      And no manifest is committed before chunk-persistence succeeds for every referenced chunk
      And no object reference is committed before manifest-persistence succeeds
      And no content-address entry is published when the selected policy produces no dedup chunks
      And every committed manifest artifact reference uses a canonical UUID filename with a matching SHA-256 sidecar in its type-specific filesystem namespace
      And a recovery scan of filesystem root "<storage_root>" reports no incomplete chunk artifacts after publication
      And object-index-persistence writes no reconstructible per-version StoredObject record when deduplication is disabled
      And after object-index-persistence and latest-object-reference publication succeed, the selected validation runner reads the committed object through its declared production read entry point and receives the exact bytes from fixture file "<fixture_file>"

      @pipeline-unit
      Examples: Pipeline unit validation
        | requirement_id   | validation_mode | bucket                      | object_key                                | fixture_file                     | storage_root                                   |
        | REQ-PIPELINE-001 | pipeline-unit   | pipeline-stage-order-bucket | pipeline/2026/write/stage-order-object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-PIPELINE-001-unit |

      @webclient
      Examples: WebTestClient end-to-end validation
        | requirement_id   | validation_mode | bucket                      | object_key                                | fixture_file                     | storage_root                                        |
        | REQ-PIPELINE-001 | webclient       | pipeline-stage-order-bucket | pipeline/2026/write/stage-order-object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-PIPELINE-001-webclient |

  Rule: Plain PutObject does not accumulate a duplicate per-version object index
    The immutable manifest already carries object identity, version identity, policy, and artifact
    references; the S3 latest-reference file is visibility authority and restart entry point.
    A plain non-deduplicated write MUST NOT also append a `metadata/objects/.../<version>.json`
    record that no production read or recovery path consumes. Dedup content-address entries remain
    policy-required and separate.

    @implemented-and-validated @REQ-PERF-023 @functional-requirement @non-functional-requirement @performance @durability @restart-safety @filesystem @static-architecture-required
    Scenario: Manifest and latest reference replace the unused per-version StoredObject file
      Given validation mode "static-architecture" is selected for requirement "REQ-PERF-023"
      And the production write-pipeline object-index and S3 latest-reference sources
      When the static architecture runner inspects a plain PutObject with deduplication disabled
      Then object-index-persistence publishes no FileSystemStoredObjectRepository record
      And the immutable manifest retains object and version identity before latest-reference publication
      And the latest S3 reference remains the only visibility and restart authority for the object key
      And dedup-enabled policies still publish their content-address entries after manifest commit
      And focused tests prove plain writes leave zero per-version object-index files while restart reads exact bytes

  Rule: Inactive observability sinks add no per-stage trace work
    Metrics remain mandatory and low-cardinality. Trace-safe bucket/key hashing and span-map
    construction MUST run only when a real span recorder is configured, and repeated stage events
    MUST reuse a finite set of low-cardinality Micrometer instruments rather than rebuilding them.

    @implemented-and-validated @REQ-PERF-024 @non-functional-requirement @performance @observability @bounded-memory @security @static-architecture-required
    Scenario: Pipeline observability pays only for configured sinks and bounded meter identities
      Given validation mode "static-architecture" is selected for requirement "REQ-PERF-024"
      And the production storage observability configuration and listener sources
      When the static architecture runner inspects trace and metric event handling
      Then an absent span recorder installs a no-op listener before safe-field hashing or span allocation
      And a configured recorder retains hashed bucket and object-key fields without raw resource values
      And stage timers and counters reuse finite low-cardinality caches
      And no metric cache key contains bucket, object key, manifest identifier, correlation identifier, or failure text
      And focused tests prove no-recorder short-circuit, configured trace safety, and repeated meter reuse

  Rule: Capacity replacement sizing reuses the reconstructed latest-reference snapshot
    Startup parses every durable latest reference once to reconstruct the exact current reference,
    liveness, and committed size by bucket/key. PutObject admission and the later serialized commit
    MUST reuse that process snapshot and update it only after atomic reference publication. A physical
    reference reread is reserved for explicit post-move uncertainty reconciliation.

    @implemented-and-validated @REQ-PERF-025 @functional-requirement @non-functional-requirement @performance @capacity @durability @restart-safety @filesystem @static-architecture-required
    Scenario: PutObject capacity admission avoids a duplicate latest-reference file read
      Given validation mode "static-architecture" is selected for requirement "REQ-PERF-025"
      And the production S3 reference index and capacity-reservation sources
      When the static architecture runner inspects startup, commit, delete, uncertainty, and reservation sizing
      Then startup builds current-reference, liveness, and committed-size snapshots from the same durable scan
      And successful replacement and delete update the snapshots under the bounded reactive reference lease
      And visible commit uncertainty rereads authority before reconciling both liveness and size
      And capacity reservation reads the process snapshot without calling referenceStore.find
      And focused tests prove startup rebuild, replacement, delete, concurrency, and uncertainty size outcomes

  Rule: Deferred strict metadata force can reuse the writing descriptor
    If strict media-durability mode is reintroduced, a complete checksum, manifest, or latest reference
    SHOULD be written and forced through one owned descriptor rather than closing a convenience writer
    and reopening the same temporary file solely to force it. The current Spring write-completion baseline
    does not claim this stronger mode for payload publication.

    @implemented-and-validated @REQ-PERF-027 @non-functional-requirement @performance @durability @filesystem @metadata @static-architecture-required
    Scenario: Strict temporary checksum and metadata force remains a deferred mode
      Given validation mode "static-architecture" is selected for requirement "REQ-PERF-027"
      And the strict local artifact, manifest, and latest-reference publication sources
      When the static architecture runner inspects temporary checksum and metadata writes
      Then each complete byte sequence is written and forced with FileChannel force true before that channel closes
      And the write path does not close a convenience writer and reopen the same temporary file only to force it
      And a future strict mode retains payload and checksum force, persisted-payload verification, atomic replacement, parent-directory force, and commit-uncertain reconciliation
      And focused durability tests prove complete writes, forced publication, restart visibility, and injected force failure behavior

  Rule: Verified immutable manifest snapshots are reused only after current-byte validation
    Every GetObject MUST still read the current immutable manifest bytes and verify the embedded
    checksum. The resulting snapshot contains the object manifest and its optional committed COMPRESS
    and CRYPT inverse descriptors. When the verified manifest ID and checksum match a bounded process
    entry, repeated Properties parsing MAY be skipped without hiding deletion or tampering.

    @implemented-and-validated @REQ-PERF-029 @functional-requirement @non-functional-requirement @performance @integrity @durability @bounded-memory @filesystem @static-architecture-required
    Scenario: Repeated immutable-manifest reads reuse a checksum-keyed bounded snapshot
      Given validation mode "static-architecture" is selected for requirement "REQ-PERF-029"
      And the production filesystem manifest repository and atomic-write tests
      When the static architecture runner inspects descriptor-aware save, snapshot read, checksum, cache, and deletion ordering
      Then every committed-snapshot read requires a current manifest file and verifies its checksum before consulting parsed state
      And cached state is keyed by manifest identifier plus the verified checksum and retains the manifest with optional COMPRESS and CRYPT descriptors
      And a fixed direct-mapped cache retains at most 1024 immutable manifest snapshots without a namespace map
      And only successful completed descriptor-aware atomic publication installs a newly written snapshot in the cache
      And focused tests prove repeated snapshot reuse while deletion and post-cache tampering still fail closed

  Rule: Manifest integrity verifies current bytes before optional UTF-8 parsing
    A parse-cache hit MUST NOT decode the complete manifest to a String and encode it back to bytes
    merely to compute SHA-256. Integrity MUST be calculated over the exact persisted byte prefix;
    UTF-8 decoding is required only on a verified cache miss.

    @implemented-and-validated @REQ-PERF-030 @functional-requirement @non-functional-requirement @performance @integrity @bounded-memory @filesystem @static-architecture-required
    Scenario: Verified manifest cache hits avoid whole-document text round trips
      Given validation mode "static-architecture" is selected for requirement "REQ-PERF-030"
      And the production filesystem manifest byte-verification source and atomic-write tests
      When the static architecture runner inspects manifest read and checksum ordering
      Then each read locates the checksum trailer and hashes the exact persisted byte prefix
      And checksum failure occurs before parsed-cache lookup or UTF-8 whole-document decoding
      And a matching cached manifest returns without constructing a whole-document String
      But a verified cache miss decodes UTF-8 and retains schema-compatible Properties parsing
      And focused tests retain checksum, tamper, deletion, and repeated-read behavior

  Rule: Hot manifest and reference serialization is deterministic and Properties-compatible
    Production metadata, including optional COMPRESS and CRYPT inverse descriptors, MUST retain the
    existing Properties reader/schema contract, arbitrary UTF-8 values, and escaping semantics without
    allocating a timestamped `Properties.store` writer graph for every PutObject.

    @implemented-and-validated @REQ-PERF-031 @functional-requirement @non-functional-requirement @performance @durability @compatibility @metadata @static-architecture-required
    Scenario: Descriptor-aware manifest and latest-reference writers use deterministic compatible text
      Given validation mode "static-architecture" is selected for requirement "REQ-PERF-031"
      And the production manifest and latest-reference serializers plus their compatibility tests
      When the static architecture runner inspects hot Properties serialization
      Then the descriptor-aware manifest serializer and latest-reference serializer sort property keys and write escaped key-value lines without a timestamp comment
      And spaces, separators, comment markers, backslashes, controls, and arbitrary UTF-8 values round-trip through Properties load
      And manifest snapshot and latest-reference readers retain schema-version and legacy-file compatibility
      And manifest checksum and atomic replacement remain, while latest-reference deterministic bytes, atomic replacement, and commit-uncertain reconciliation remain
      And focused tests prove deterministic output and complete special-character round trips

  Rule: Plain payload persistence composes Spring asynchronous write completion
    The current local baseline MUST return Spring's asynchronous file-write publisher to the owning
    WebFlux chain. Application code MUST NOT start another subscription or move the write through
    subscribeOn. S3 success waits for every DataBuffer write completion and an exact persisted-byte
    verification, but this baseline makes no power-loss or stable-media durability claim and performs
    no payload/checksum file force or parent-directory force.

    @implemented-and-validated @REQ-PERF-032 @functional-requirement @non-functional-requirement @performance @streaming @integrity @reactive @filesystem @static-architecture-required
    Scenario: Spring owns the single local payload-write subscription before S3 completion
      Given validation mode "static-architecture" is selected for requirement "REQ-PERF-032"
      And the production Spring local payload persistence source
      When the static architecture runner inspects the plain asynchronous payload write
      Then one caller-owned AsynchronousFileChannel is passed to DataBufferUtils write
      And the returned Flux is composed to completion without application subscribe or subscribeOn
      And every written DataBuffer is released exactly once after Spring reports its write completion
      And cancellation closes the channel and releases queued or in-flight pooled DataBuffers
      And payload and checksum publication use no FileChannel force or parent-directory force
      And persisted temporary bytes are still checksum-verified before atomic visibility publication
      And the requirement reports Spring write completion rather than unvalidated power-loss durability

  Rule: Persisted-byte verification reuses one bounded asynchronous buffer
    The integrity reread after Spring write completion MUST NOT allocate one new 64 KiB DataBuffer
    for every block of a large temporary artifact. One caller-owned asynchronous read channel MUST
    reuse one bounded byte buffer for the complete incremental SHA-256 pass, close on every terminal
    path, and preserve the same length/digest gate before atomic visibility.

    @implemented-and-validated @REQ-PERF-033 @functional-requirement @non-functional-requirement @performance @allocation @streaming @integrity @reactive @filesystem @static-architecture-required
    Scenario: Temporary-file SHA-256 reread reuses one asynchronous 64 KiB buffer
      Given validation mode "static-architecture" is selected for requirement "REQ-PERF-033"
      And the production Spring local payload persistence source
      When the static architecture runner inspects the asynchronous persisted-byte verifier
      Then one 65536-byte ByteBuffer is allocated for each temporary-artifact verification
      And each successful asynchronous read updates SHA-256 and clears that same buffer before the next read
      And verification does not allocate one Spring DataBuffer for every persisted block
      And completion, error, or cancellation closes the caller-owned verification channel
      And exact persisted length and SHA-256 still gate checksum and payload publication

  Rule: Immutable manifest bytes complete asynchronously before atomic visibility
    Request-time manifest publication MUST write the complete deterministic checksum-bearing bytes
    through one caller-owned AsynchronousFileChannel. The owning publisher MUST retain one ByteBuffer
    across partial completions, close the channel on completion, error, or cancellation, and validate
    the exact byte count before the fault boundary, atomic rename, and parsed-cache installation.
    Manifest publication MUST NOT force the temporary file or parent directory in this baseline.
    Atomic rename provides runtime visibility and normal-restart evidence only, not power-loss durability.

    @implemented-and-validated @REQ-PERF-034 @functional-requirement @non-functional-requirement @performance @streaming @integrity @atomicity @reactive @filesystem @static-architecture-required
    Scenario: Descriptor-aware immutable manifest publication owns one asynchronous write lifecycle
      Given validation mode "static-architecture" is selected for requirement "REQ-PERF-034"
      And the production filesystem manifest repository and atomic-write lifecycle tests
      When the static architecture runner inspects descriptor-aware immutable manifest publication
      Then one caller-owned asynchronous file channel writes the complete manifest and inverse-descriptor bytes
      And partial write completions advance and reuse the same ByteBuffer
      And completion, error, or cancellation closes the manifest channel
      And exact byte completion precedes the manifest fault boundary, atomic rename, and cache installation
      And manifest request-time publication performs no file force or parent-directory force
      And focused tests retain checksum, interrupted-write isolation, cancellation, error, and normal-restart behavior

  Rule: Latest-reference publication is serialized without blocking the WebFlux chain
    The latest S3 object reference remains the local visibility and restart authority, but a normal
    PutObject MUST NOT reread that file, execute its byte write on boundedElastic, or force file and
    directory descriptors. Startup MUST reconstruct one process snapshot, same-key mutations MUST
    acquire a bounded cancellation-aware reactive lease, and each deterministic replacement MUST
    complete through one reactive-chain-owned AsynchronousFileChannel before atomic visibility.
    Latest-reference publication MUST NOT create or dispatch through an application executor,
    Scheduler, subscribeOn, or publishOn boundary. A named lifecycle-owned finite filesystem AIO
    executor MAY be injected solely as the JDK AsynchronousFileChannel provider; channel open,
    byte callbacks, atomic replacement, and cleanup remain composed in the owning publisher.

    @implemented-and-validated @REQ-PERF-035 @functional-requirement @non-functional-requirement @performance @streaming @integrity @atomicity @reactive @filesystem @concurrency @static-architecture-required
    Scenario: Latest-reference replacement composes asynchronous bytes without application dispatch
      Given validation mode "static-architecture" is selected for requirement "REQ-PERF-035"
      And the production S3 latest-reference store and focused lifecycle tests
      When the static architecture runner inspects startup, same-key serialization, byte writing, publication, and cancellation
      Then startup reconstructs the current-reference and committed-size snapshots from one durable scan
      And same-key read-compose-write uses a bounded cancellation-aware reactive lease without blocking a ReentrantLock
      And one reactive-chain-owned AsynchronousFileChannel reuses one ByteBuffer across partial reference writes
      And the successful replacement publisher is composed without application subscribe, scheduler, or executor dispatch
      And the finite shared filesystem AIO executor is passed only to the asynchronous channel provider
      And channel open, atomic replace, and unpublished temporary cleanup remain composed without a detached thread-pool task
      And exact byte completion precedes atomic replacement and process-snapshot publication
      And completion, error, or cancellation closes the channel, releases the lease, and cleans unpublished temporary files
      And latest-reference request-time publication performs no file force or parent-directory force
      And focused tests retain same-key consistency, unrelated-key concurrency, restart reconstruction, cancellation, and asynchronous error behavior
      But completion and atomic visibility make no power-loss or stable-media durability claim

  Rule: Same-key reactive lease depth is bounded by active registrations rather than operation history
    Sustained same-key writers MUST retain FIFO read-compose-write ordering without representing every
    predecessor as a recursively nested Mono chain. Cancelled waiters MUST preserve predecessor order,
    finite per-stripe registration admission MUST remain explicit, and releasing a long queue MUST use
    stack-safe iterative turn handoff. Completed operation history MUST become unreachable once drained.

    @REQ-PERF-043 @functional-requirement @non-functional-requirement @performance @reactive @concurrency @resource-bounds @integrity @static-architecture-required @implemented-and-validated
    Scenario: Sixteen same-key callers drain sixteen hundred serialized commits without recursive subscription
      Given validation mode "focused real-filesystem concurrency plus static architecture" is selected for requirement "REQ-PERF-043"
      And 16 callers each submit 100 read-compose-write increments to one latest-reference coordinate
      When the bounded reactive striped lease serializes all 1600 committed mutations
      Then each registration waits on one stack-safe turn signal rather than a recursively nested predecessor completion chain
      And iterative handoff preserves FIFO order when active or cancelled predecessors release
      And no StackOverflowError, lost increment, saturation rejection, parked worker, or retained registration remains
      And the final committed and cached size is exactly 1600

  Rule: Exact signed payload verification hashes bounded zero-copy views
    Exact SigV4 PutObject verification MUST hash the same bounded DataBuffers consumed by storage
    without allocating a second payload-sized direct or heap buffer. Each readable ByteBuffer view
    MUST remain scoped to one callback, preserve the DataBuffer read position and ownership, and
    contribute exactly once to the terminal SHA-256 decision before publication can succeed.

    @implemented-and-validated @REQ-PERF-036 @functional-requirement @non-functional-requirement @performance @allocation @streaming @integrity @reactive @security @static-architecture-required
    Scenario: Exact payload SHA-256 consumes scoped readable views without copying the body
      Given validation mode "static-architecture" is selected for requirement "REQ-PERF-036"
      And the production exact signed payload verifier and focused pooled-buffer tests
      When the static architecture runner inspects incremental exact payload hashing
      Then each incoming DataBuffer exposes scoped readable ByteBuffer views to SHA-256
      And exact payload hashing does not call DataBuffer toByteBuffer or allocate a payload-sized replacement buffer
      And the original DataBuffer read position, identity, and reference ownership pass unchanged into storage
      And every readable component contributes exactly once before terminal hash comparison
      And focused tests retain backpressure, matching-hash completion, mismatch failure, and pooled-buffer release behavior

  Rule: Dedup chunk persistence preserves backpressure and bounded memory
    When deduplication is enabled, the write pipeline MUST convert object content into
    bounded dedup windows and persist them according to downstream demand. The selected
    policy's chunk size, not the incoming network-buffer size, owns those window boundaries.
    It MUST NOT use a global reduce, collectList, or byte array assembly over the complete
    object body in production object-content paths. This rule does not authorize chunking
    plain uploads.

    @implemented-and-validated @REQ-PIPELINE-002 @non-functional-requirement @streaming @backpressure @bounded-memory @pipeline-unit-required @webclient-required
    Scenario Outline: Large PutObject persists chunks with bounded demand and without whole-object aggregation
      Given validation mode "<validation_mode>" is selected for requirement "<requirement_id>"
      And the storage engine operator uses filesystem root "<storage_root>"
      And bucket "<bucket>" exists
      And fixture file "<fixture_file>" is a deterministic 256 MiB object
      And storage class "PIPELINE" selects the bounded streaming policy for this upload
      And the write pipeline chunk size is "1 MiB" with at most "4" in-flight chunks
      And the upload body is supplied as a demand-controlled stream for bucket "<bucket>" and key "<object_key>"
      When the selected validation runner uploads fixture file "<fixture_file>" through the staged PutObject pipeline
      Then chunking emits exactly 256 ordered 1 MiB policy windows independently of the 64 KiB upload buffers
      And chunk-persistence requests more chunks only as downstream capacity becomes available
      And the number of payload buffers retained in memory never exceeds the configured in-flight chunk limit
      And the measured payload memory retained by the pipeline remains bounded by the configured chunk window plus codec overhead, not by total object size
      And the committed manifest references all chunks in write order with the correct total object length
      And production object-content stages do not perform a global reduce, collectList, or whole-object byte-array assembly over the 256 MiB body
      And the S3 client can read bucket "<bucket>" and key "<object_key>" and receive the exact bytes from fixture file "<fixture_file>"

      @pipeline-unit
      Examples: Pipeline unit validation
        | requirement_id   | validation_mode | bucket                       | object_key                                  | fixture_file                                       | storage_root                                      |
        | REQ-PIPELINE-002 | pipeline-unit   | pipeline-backpressure-bucket | pipeline/2026/write/large-streamed-object.bin | target/test-fixtures/pipeline/large-object-256m.bin | target/storage-engine-it/REQ-PIPELINE-002-unit    |

      @webclient
      Examples: WebTestClient validation
        | requirement_id   | validation_mode | bucket                       | object_key                                  | fixture_file                                       | storage_root                                         |
        | REQ-PIPELINE-002 | webclient       | pipeline-backpressure-bucket | pipeline/2026/write/large-streamed-object.bin | target/test-fixtures/pipeline/large-object-256m.bin | target/storage-engine-it/REQ-PIPELINE-002-webclient |

  Rule: Upload ETag computation and dedup windowing preserve streaming request-body paths
    PutObject MUST pass one bounded incoming DataBuffer stream into the selected repository.
    The repository that commits plain persisted bytes owns the single incremental size/ETag
    measurement and returns that committed aggregate; the handler retains a separate plaintext
    overlay only for SSE ciphertext persistence. The path MUST NOT aggregate the complete request
    body with DataBufferUtils.join or re-wrap a whole-object byte array before calling storage.
    Fixed-window deduplication MUST consume
    FileUnit DataBuffers incrementally and emit configured-size windows without first
    materializing the complete FileUnit.

    @implemented-and-validated @REQ-PIPELINE-007 @functional-requirement @non-functional-requirement @streaming @integrity @bounded-memory @static-architecture-required @s3-api
    Scenario: PutObject computes ETag while teeing the request body into storage
      Given validation mode "static-architecture" is selected for requirement "REQ-PIPELINE-007"
      And production source path "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/adapter/web/S3ObjectOperationsHandler.java" implements the S3 PutObject route
      And bucket "pipeline-backpressure-bucket" exists for key "pipeline/2026/write/large-streamed-object.bin"
      When the static architecture runner inspects method "putObject" in the production source path
      Then method "putObject" does not invoke "DataBufferUtils.join"
      And method "putObject" does not materialize the request body into a whole-object "byte[] bytes" array
      And method "putObject" does not pass storage a Flux created by re-wrapping a whole-object byte array
      And the implementation passes one bounded request DataBuffer stream to repository-owned size and ETag measurement
      And the S3 PutObject response uses the committed repository aggregate without requiring a second full-body aggregation

    @implemented-and-validated @REQ-PIPELINE-008 @non-functional-requirement @streaming @deduplication @bounded-memory @static-architecture-required @storage-engine
    Scenario: Fixed-window deduplication emits configured windows without joining the FileUnit
      Given validation mode "static-architecture" is selected for requirement "REQ-PIPELINE-008"
      And production source path "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/FixedWindowDedupStep.java" implements fixed-window deduplication
      And the configured dedup window size is "1 MiB"
      When the static architecture runner inspects the production source path
      Then FixedWindowDedupStep does not invoke "DataBufferUtils.join"
      And FixedWindowDedupStep does not materialize the complete FileUnit into a whole-object "byte[] allBytes" array
      And FixedWindowDedupStep fingerprints and looks up each configured window as DataBuffers are consumed incrementally
      And emitted ChunkUnit data is bounded by the configured dedup window size rather than total FileUnit size

  Rule: Read objects stream chunks in manifest order without aggregating the object
    GetObject MUST use a staged read pipeline that loads the object reference and manifest,
    verifies read preconditions, reads chunks in manifest order, and streams them to the
    S3 response according to subscriber demand. The read path MUST NOT collect all chunks
    before response streaming begins.

    @implemented-and-validated @REQ-PIPELINE-009 @functional-requirement @non-functional-requirement @streaming @bounded-memory @static-architecture-required @s3-api
    Scenario: Non-range GetObject attaches the content Flux directly to the S3 response without collecting chunks
      Given validation mode "static-architecture" is selected for requirement "REQ-PIPELINE-009"
      And production source path "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/adapter/web/S3ObjectOperationsHandler.java" implements the S3 GetObject route
      When the static architecture runner inspects method "getObject" in the production source path
      Then method "getObject" does not collect object content before a non-range response
      And method "getObject" passes "oc.content()" through the shared finite-demand boundary to "S3ResponseBuilder.okWithBody"
      And range handling streams through the explicit Range header branch

    @implemented-and-validated @REQ-PIPELINE-010 @functional-requirement @non-functional-requirement @streaming @bounded-memory @range @static-architecture-required @s3-api
    Scenario: Ranged GetObject slices the content Flux without collecting the full object
      Given validation mode "static-architecture" is selected for requirement "REQ-PIPELINE-010"
      And production source path "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/adapter/web/S3ObjectOperationsHandler.java" implements the S3 GetObject route
      When the static architecture runner inspects method "getObject" in the production source path
      Then method "getObject" does not invoke "collectList"
      And method "getObject" passes "oc.content()" directly to range helper "serveRange"
      When the static architecture runner inspects the production source path
      Then helper "serveRange" accepts streaming content as "Flux<DataBuffer> content" instead of a collected buffer list
      And helper "serveRange" attaches "S3StreamingBody.sliceRange(content, start, effectiveEnd)" to "BodyInserters.fromDataBuffers"
      And shared helper "S3StreamingBody.sliceRange" emits finite-demand per-buffer range slices without building a full-object array

    @implemented-and-validated @REQ-PIPELINE-003 @functional-requirement @non-functional-requirement @streaming @backpressure @pipeline-unit-required
    Scenario Outline: Pipeline-unit GetObject streams manifest-ordered chunks under controlled demand
      Given validation mode "<validation_mode>" is selected for requirement "<requirement_id>"
      And the storage engine operator uses filesystem root "<storage_root>"
      And bucket "<bucket>" exists
      And storage class "PIPELINE" selects the bounded streaming policy for this upload
      And the write pipeline chunk size is "1 MiB" with at most "4" in-flight chunks
      And a committed object exists in bucket "<bucket>" at key "<object_key>" uploaded from fixture file "<fixture_file>"
      And the committed manifest lists multiple chunks with stable ordinal positions and checksums
      When the selected validation runner reads bucket "<bucket>" and key "<object_key>" through the staged GetObject pipeline
      Then StorageEvent records show start and success for the read stages in this exact order:
        | stage name         |
        | validation         |
        | policy-resolution  |
        | read-planning      |
        | chunk-reading      |
        | response-streaming |
      And chunk-reading emits chunks in the same ordinal order recorded in the committed manifest
      And response-streaming begins after the first bounded filesystem buffer is available, without waiting for every artifact to be read
      And downstream response demand controls how many chunks are read ahead
      And production read stages never globally aggregate object content; ordinary reads collect only immutable prepared handles and EC reads collect at most k survivor arrays for one bounded stripe
      And the streamed S3 response bytes exactly match fixture file "<fixture_file>"

      @pipeline-unit
      Examples: Pipeline unit validation
        | requirement_id   | validation_mode | bucket                     | object_key                                      | fixture_file                                       | storage_root                                      |
        | REQ-PIPELINE-003 | pipeline-unit   | pipeline-read-order-bucket | pipeline/2026/read/manifest-ordered-object.bin | target/test-fixtures/pipeline/large-object-256m.bin | target/storage-engine-it/REQ-PIPELINE-003-unit    |

  Rule: Prepared local reads reuse one verified committed-manifest snapshot
    A storage-engine GetObject MUST resolve its current manifest identity once, read and checksum the
    committed manifest bytes once before response commitment, and parse one immutable snapshot containing
    the object manifest plus optional COMPRESS and CRYPT inverse descriptors. The identity-aware S3 read
    overload MUST preserve bucket/key in the StorageContext and delegate to the shared staged executor,
    so request-scoped observability does not introduce a second manifest lookup or a separate read path.
    Metadata validation may retain one bounded handle per manifest artifact, but it MUST NOT retain
    payload bytes, reread inverse metadata, or repeat the manifest lookup when the HTTP body subscribes.

    @implemented-and-validated @REQ-PERF-016 @non-functional-requirement @performance @streaming @integrity @bounded-memory @static-architecture-required
    Scenario: Storage-engine GetObject prepares one committed snapshot and reuses it for response streaming
      Given validation mode "static-architecture" is selected for requirement "REQ-PERF-016"
      And the production local GetObject preparation boundary sources
      When the static architecture runner inspects the prepared local read lifecycle
      Then the object service asks the query repository for one prepared integrity-verified content stream
      And the storage-engine repository resolves one manifest identity and requests one prepared orchestrator read
      And the identity-aware read overload retains bucket and key in the shared staged read context
      And the orchestrator requests one committed snapshot containing the manifest plus optional COMPRESS and CRYPT inverse descriptors
      And the filesystem repository reads one current manifest byte sequence, verifies it once, and parses or reuses one bounded snapshot
      And ordinary filesystem preparation selects each readable artifact once without opening payload bytes
      And response subscription reuses the prepared snapshot and artifact handles without another manifest or inverse-metadata lookup

  Rule: Local response buffers do not copy each prepared filesystem block
    The local storage adapter MUST use the response-native WebFlux buffer factory for each
    bounded filesystem read so Reactor Netty can reuse the native ByteBuf. It MUST NOT pass
    persisted payload blocks through a static default buffer factory that requires another
    complete block allocation and copy at response conversion.

    @implemented-and-validated @REQ-PERF-018 @non-functional-requirement @performance @streaming @bounded-memory @allocation @static-architecture-required
    Scenario: Storage-engine GetObject hands each bounded block to Reactor Netty without a conversion copy
      Given validation mode "static-architecture" is selected for requirement "REQ-PERF-018"
      And the production local GetObject preparation boundary sources
      When the static architecture runner inspects the local response-buffer handoff
      Then the S3 WebFlux composition provides one named Netty response buffer factory
      And the storage-engine repository supplies its injected factory to prepared payload reads
      And the persisted-payload GetObject path does not use a static default response buffer factory
      And conversion of the configured response buffer reuses its native ByteBuf
      But filesystem payload open remains deferred and each read allocation remains bounded to 64 KiB

  Rule: Ordinary local filesystem reads fill response-native buffers directly
    The prepared ordinary non-EC local read port MUST accept the response buffer factory and fill its
    bounded buffers from an asynchronous file channel under downstream demand. It MUST NOT allocate an
    intermediate payload byte array before creating the response DataBuffer. Cancellation MUST release
    an in-flight buffer and close the channel.

    @implemented-and-validated @REQ-PERF-019 @non-functional-requirement @performance @streaming @bounded-memory @allocation @cancellation @static-architecture-required
    Scenario: Ordinary storage-engine GetObject fills bounded native response buffers without an intermediate array
      Given validation mode "static-architecture" is selected for requirement "REQ-PERF-019"
      And the production local GetObject preparation boundary sources
      When the static architecture runner inspects the filesystem-to-response buffer lifecycle
      Then the prepared chunk-store port accepts a response DataBuffer factory
      And the filesystem node uses demand-driven asynchronous channel reads into 64 KiB DataBuffers
      And the orchestrator ordinary-artifact path preserves DataBuffer ownership through manifest ordering and artifact limits
      And the local repository passes its injected response factory without wrapping payload byte arrays
      And production asynchronous reads use a named finite lifecycle-owned executor with visible rejection
      And cancellation closes the file channel and releases discarded buffers
      But EC reconstruction, cluster, range, and legacy byte-array read paths remain separate bounded contracts

  Rule: Power-loss durability remains deferred until controlled evidence exists
    File and directory force are possible mechanisms, but they are not accepted as product durability
    evidence without controlled storage-cache and power-loss observations. The current Spring baseline
    acknowledges completed asynchronous writes and does not claim stable-media survival. A future strict
    mode must be requirement-first and validated against real failure evidence.

    @implemented-and-validated @REQ-FS-007 @non-functional-requirement @durability @restart-safety @crash-consistency @filesystem @static-architecture-required
    Scenario: Strict power-loss publication remains deferred
      Given validation mode "static-architecture" is selected for requirement "REQ-FS-007"
      And the production local filesystem publication boundary sources
      When the static architecture runner inspects the durable publication protocol
      Then payload and checksum files are forced before same-directory atomic publication
      And manifest and latest-object-reference publication force their final parent directories
      And durable JSON metadata, capacity-ledger, and multipart-part publication use the same strict ordering
      And unsupported atomic move or directory force cannot fall back to a weaker acknowledged commit

  Rule: Concurrent directory-force callers share only a completed durability generation
    A force coordinator MAY group callers for the same directory only after every caller has
    completed its own atomic namespace mutation. The leader MUST snapshot one registered generation,
    force that directory once, and complete only those callers. Arrivals during the force belong to
    the next generation. Failure, interruption, or saturation after a visible rename is commit-uncertain;
    no caller may receive success from an earlier or failed generation.

    @implemented-and-validated @REQ-FS-008 @non-functional-requirement @performance @durability @restart-safety @concurrency @filesystem @static-architecture-required
    Scenario: Deferred strict publications may coalesce concurrent force syscalls
      Given validation mode "static-architecture" is selected for requirement "REQ-FS-008"
      And the production local filesystem directory-force coordinator sources
      When the static architecture runner inspects concurrent payload, manifest, latest-reference, and retirement directory forcing
      Then each caller registers only after its atomic rename or destructive namespace change
      And one leader forces a snapshot generation while arrivals during that force wait for a later generation
      And successful callers return only after their own generation force completes
      And one force failure is propagated to every caller in that generation as commit uncertainty
      And coordinator waiters and directory entries remain explicitly bounded without a background executor
      And focused concurrency tests prove same-generation coalescing, next-generation arrival, and failure fan-out

  Rule: Transient logical-capacity reservations remain process-local
    Capacity reservations exist only to serialize and bound in-flight requests inside one
    process. They MUST disappear on restart and MUST NOT synchronously rewrite the durable
    capacity ledger on reserve, resize, or release. Committed logical usage MUST remain
    restart-safe; the durable-reference authority in REQ-PERF-021 owns how it is reconstructed.

    @implemented-and-validated @REQ-PERF-020 @non-functional-requirement @performance @durability @capacity @filesystem @static-architecture-required
    Scenario: In-flight capacity bookkeeping does not add durable ledger commits to PutObject
      Given validation mode "static-architecture" is selected for requirement "REQ-PERF-020"
      And the production filesystem capacity-ledger source
      When the static architecture runner inspects reservation persistence boundaries
      Then successful reserve, resize, and release operations mutate process memory without calling durable persist
      And quota mutation and rejection accounting retain durable ledger publication
      And the persisted ledger records zero transient reserved bytes for restart recovery

  Rule: Successful capacity bookkeeping adds no scheduler boundary
    Reserve, resize, commit, release, and capacity lookup are bounded process-memory transitions.
    Their successful publishers MUST execute lazily in the subscribing reactive chain without
    `subscribeOn`, `publishOn`, a Reactor Scheduler, or an application executor. Quota mutation and
    rejected-admission telemetry remain durable operations outside this successful fast path.

    @implemented-and-validated @REQ-PERF-037 @functional-requirement @non-functional-requirement @performance @reactive @capacity @filesystem @static-architecture-required
    Scenario: Successful PutObject capacity transitions remain in the caller-owned reactive chain
      Given validation mode "static-architecture" is selected for requirement "REQ-PERF-037"
      And the production filesystem capacity store and its focused scheduler-boundary tests
      When the runners inspect and execute successful reserve, resize, commit, release, and capacity lookup
      Then each successful transition is lazy and contains no scheduler or executor dispatch
      And all successful transitions complete on the subscribing probe thread without durable ledger publication
      But quota configuration and rejected-admission accounting still publish the durable ledger before completion
      And restart reconstruction, quota enforcement, rejection telemetry, and concurrent reservation semantics remain unchanged

  Rule: Durable latest references own committed logical usage
    The capacity ledger owns configured quota and operator-visible rejection telemetry. Its
    used-byte value is a reconstructible snapshot, not a second commit authority: every startup
    MUST calculate exact committed usage from durable latest references before admitting work.

    @implemented-and-validated @REQ-PERF-021 @functional-requirement @non-functional-requirement @performance @durability @capacity @restart-safety @filesystem @static-architecture-required
    Scenario: Successful capacity commit updates derived usage without another filesystem publication
      Given validation mode "static-architecture" is selected for requirement "REQ-PERF-021"
      And the production filesystem capacity-ledger and latest-reference sources
      When the static architecture runner inspects commit, rejection, and startup reconciliation boundaries
      Then successful reserve, resize, commit, and release operations mutate process memory without calling durable persist
      And quota mutation and rejection accounting retain strict durable ledger publication
      And every startup clears cached used bytes and reconstructs them from all durable latest references even when a ledger exists
      And restart cannot retain stale usage from a crash between latest-reference publication and process-local capacity commit

  Rule: HTTP reads validate metadata and stream persisted bytes once
    Upload commit owns durable-byte verification. GetObject MUST validate the manifest and
    artifact references before response commitment, then stream filesystem bytes exactly once
    under downstream demand. It MUST NOT perform a complete payload preflight or calculate a
    second server-side payload checksum; clients validate the returned ETag/checksum contract.
    Periodic at-rest detection and repair belongs to EP-4 scrubbing. Cluster-authoritative EC
    reference selection and repair ordering remain separate cluster requirements and evidence.

    @implemented-and-validated @REQ-PIPELINE-003 @functional-requirement @non-functional-requirement @streaming @backpressure @webclient-required
    Scenario Outline: WebTestClient GetObject starts after metadata validation and reads payload bytes once
      Given validation mode "<validation_mode>" is selected for requirement "<requirement_id>"
      And the storage engine operator uses filesystem root "<storage_root>"
      And bucket "<bucket>" exists
      And storage class "PIPELINE" selects the bounded streaming policy for this upload
      And the write pipeline chunk size is "1 MiB" with at most "4" in-flight chunks
      And a committed object exists in bucket "<bucket>" at key "<object_key>" uploaded from fixture file "<fixture_file>"
      And the committed manifest lists multiple chunks with stable ordinal positions and checksums
      When the selected validation runner reads bucket "<bucket>" and key "<object_key>" through the staged GetObject pipeline
      Then StorageEvent records show start and success for the read stages in this exact order:
        | stage name         |
        | validation         |
        | policy-resolution  |
        | read-planning      |
        | chunk-reading      |
        | response-streaming |
      And chunk-reading emits chunks in the same ordinal order recorded in the committed manifest
      And the HTTP adapter validates one committed manifest and inverse-descriptor snapshot plus ordinary artifact metadata without reading complete payload bytes before response commitment
      And each persisted payload artifact is opened once for the response stream
      And production read stages never globally aggregate object content; ordinary reads collect only immutable prepared handles and EC reads collect at most k survivor arrays for one bounded stripe
      And the streamed S3 response bytes exactly match fixture file "<fixture_file>"

      @webclient
      Examples: WebTestClient validation
        | requirement_id   | validation_mode | bucket                     | object_key                                      | fixture_file                                       | storage_root                                         |
        | REQ-PIPELINE-003 | webclient       | pipeline-read-order-bucket | pipeline/2026/read/manifest-ordered-object.bin | target/test-fixtures/pipeline/large-object-256m.bin | target/storage-engine-it/REQ-PIPELINE-003-webclient |

  Rule: Multipart part persistence streams upload and copy inputs without complete-part aggregation
    UploadPart and UploadPartCopy MUST persist part bytes as a stream while computing the
    part ETag and size incrementally. The multipart part store MUST write and read part
    files as DataBuffer streams so CompleteMultipartUpload can concatenate part streams
    without loading each part file as one byte array.

    @implemented-and-validated @REQ-PIPELINE-011 @functional-requirement @non-functional-requirement @streaming @bounded-memory @multipart @static-architecture-required @s3-api
    Scenario: UploadPart persists request DataBuffers without joining the complete part body
      Given validation mode "static-architecture" is selected for requirement "REQ-PIPELINE-011"
      And production source path "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/adapter/web/S3MultipartHandler.java" implements the S3 multipart handler
      When the static architecture runner inspects method "uploadPart" in the production source path
      Then method "uploadPart" does not invoke "DataBufferUtils.join"
      And method "uploadPart" does not materialize the request body into a whole-object "byte[] bytes" array
      And method "uploadPart" passes "request.bodyToFlux(DataBuffer.class)" directly to multipart part storage
      When the static architecture runner inspects method "uploadPartCopy" in the production source path
      Then method "uploadPartCopy" does not invoke "DataBufferUtils.join"
      And method "uploadPartCopy" streams source content or its bounded byte range to multipart part storage

    @implemented-and-validated @REQ-PIPELINE-012 @non-functional-requirement @streaming @bounded-memory @multipart @static-architecture-required @s3-api
    Scenario: Multipart part store writes and reads part files as bounded DataBuffer streams
      Given validation mode "static-architecture" is selected for requirement "REQ-PIPELINE-012"
      And production source path "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/adapter/web/S3MultipartPartStore.java" implements multipart part body storage
      When the static architecture runner inspects method "savePart" in the production source path
      Then method "savePart" accepts multipart content as "Flux<DataBuffer> content"
      And method "savePart" writes multipart content with "DataBufferUtils.write"
      And method "savePart" computes part measurements incrementally for each DataBuffer
      And method "savePart" does not materialize the request body into a whole-object "byte[] bytes" array
      When the static architecture runner inspects method "readPart" in the production source path
      Then method "readPart" reads multipart content with "DataBufferUtils.read"
      And method "readPart" does not invoke "Files.readAllBytes"

  Rule: Existing S3 streaming boundaries apply a finite runtime demand window
    Before the complete staged StorageStage pipeline is claimed end to end, the existing
    PutObject, GetObject, Range, UploadPart, UploadPartCopy, and multipart part-file
    boundaries MUST apply a shared finite Reactor demand window. Runtime evidence for this
    boundary does not validate stage ordering, manifest publication, or StorageEvent behavior.

    @implemented-and-validated @REQ-PIPELINE-013 @non-functional-requirement @streaming @backpressure @bounded-memory @runtime-backpressure-required @s3-api @multipart
    Scenario: S3 object and multipart streaming boundaries cap upstream DataBuffer demand at runtime
      Given validation mode "runtime-backpressure" is selected for requirement "REQ-PIPELINE-013"
      And a demand-controlled source contains 12 ordered DataBuffers of 65536 bytes
      When the runtime runner streams the source through each production S3 object body boundary
      Then PutObject, GetObject, and ranged GetObject retain at most the shared demand-window number of source DataBuffers
      And each object path emits the expected ordered bytes without whole-body aggregation
      When the runtime runner saves the source through multipart part storage
      Then UploadPart and UploadPartCopy retain at most the shared demand-window number of source DataBuffers
      And multipart part-file reads emit buffers no larger than 65536 bytes and reproduce the expected ordered bytes
      And this evidence does not claim the complete staged StorageStage pipeline

  Rule: Stage failures propagate deterministically and clean up completed resources
    When any required write stage fails, the pipeline MUST emit a typed failure event,
    stop later stages, execute cleanup for resources owned by completed stages, and return
    a deterministic S3 error without publishing a readable object.

    @REQ-PIPELINE-004 @functional-requirement @non-functional-requirement @integrity @failure-propagation @cleanup @pipeline-unit-required @webclient-required @implemented-and-validated
    Scenario Outline: Failed write stage reports one deterministic failure and leaves no published object
      Given validation mode "<validation_mode>" is selected for requirement "<requirement_id>"
      And the storage engine operator uses filesystem root "<storage_root>"
      And bucket "<bucket>" exists
      And no object exists in bucket "<bucket>" for key "<object_key>"
      And an S3 client has object content from fixture file "<fixture_file>" for bucket "<bucket>" and key "<object_key>"
      And the pipeline failure injector causes stage "<failing_stage>" to fail with reason "<failure_reason>"
      When the selected validation runner uploads fixture file "<fixture_file>" through the staged PutObject pipeline
      Then the pipeline emits exactly one StorageEvent failure for stage "<failing_stage>" with reason "<failure_reason>"
      And no stage after "<failing_stage>" emits a success event for this StorageContext
      And cleanup events run for every completed stage that owns temporary files, open buffers, or object publication handles
      And all temporary files created for the failed write are removed or quarantined in filesystem root "<storage_root>"
      And no committed manifest or object reference is published for bucket "<bucket>" and key "<object_key>"
      And the S3 PutObject response exposes a deterministic storage failure rather than a partial success
      And a later S3 GetObject for bucket "<bucket>" and key "<object_key>" reports that the object is absent

      @pipeline-unit
      Examples: Pipeline unit validation
        | requirement_id   | validation_mode | failing_stage       | failure_reason             | bucket                  | object_key                                      | fixture_file                           | storage_root                                      |
        | REQ-PIPELINE-004 | pipeline-unit   | chunk-persistence   | simulated chunk write fault | pipeline-failure-bucket | pipeline/2026/failure/stage-failure-object.bin | fixtures/upload/corruptible-object.bin | target/storage-engine-it/REQ-PIPELINE-004-unit    |
        | REQ-PIPELINE-004 | pipeline-unit   | manifest-persistence | simulated manifest fault    | pipeline-failure-bucket | pipeline/2026/failure/stage-failure-object.bin | fixtures/upload/corruptible-object.bin | target/storage-engine-it/REQ-PIPELINE-004-unit-2  |

      @webclient
      Examples: WebTestClient validation
        | requirement_id   | validation_mode | failing_stage     | failure_reason             | bucket                  | object_key                                      | fixture_file                           | storage_root                                         |
        | REQ-PIPELINE-004 | webclient       | chunk-persistence    | simulated chunk write fault | pipeline-failure-bucket | pipeline/2026/failure/stage-failure-object.bin  | fixtures/upload/corruptible-object.bin | target/storage-engine-it/REQ-PIPELINE-004-webclient          |
        | REQ-PIPELINE-004 | webclient       | manifest-persistence | simulated manifest fault    | pipeline-failure-bucket | pipeline/2026/failure/manifest-failure-object.bin | fixtures/upload/corruptible-object.bin | target/storage-engine-it/REQ-PIPELINE-004-webclient-manifest |

    @REQ-PIPELINE-004 @functional-requirement @non-functional-requirement @integrity @failure-propagation @cleanup @pipeline-unit-required @implemented-and-validated @pipeline-unit
    Scenario: Upstream upload failure removes in-progress atomic chunk artifacts
      Given validation mode "pipeline-unit" is selected for requirement "REQ-PIPELINE-004"
      And the storage engine operator uses filesystem root "target/storage-engine-it/REQ-PIPELINE-004-upstream-unit"
      And bucket "pipeline-upstream-failure-bucket" exists
      And no object exists in bucket "pipeline-upstream-failure-bucket" for key "pipeline/2026/failure/upstream-body-object.bin"
      And an upload body emits one DataBuffer and then fails with reason "simulated upstream body failure"
      When the pipeline unit runner submits the failing upload body to the staged PutObject pipeline
      Then the pipeline emits exactly one StorageEvent failure for stage "chunk-persistence" with reason "simulated upstream body failure"
      And no stage after "chunk-persistence" emits a success event for this StorageContext
      And all temporary files created for the failed write are removed or quarantined in filesystem root "target/storage-engine-it/REQ-PIPELINE-004-upstream-unit"
      And no committed manifest or object reference is published for bucket "pipeline-upstream-failure-bucket" and key "pipeline/2026/failure/upstream-body-object.bin"
      And a later S3 GetObject for bucket "pipeline-upstream-failure-bucket" and key "pipeline/2026/failure/upstream-body-object.bin" reports that the object is absent

  Rule: Cancellation before publication cleans up pipeline-owned resources
    If a client cancels a PutObject stream before manifest or object-reference publication,
    the pipeline MUST propagate cancellation to active stages, release buffers, clean up
    unpublished chunks or temporary files, and leave no readable object behind. Pipeline-unit
    validation MUST hold a demand-controlled upload open after an exact bounded number of atomic
    chunk publications so cancellation does not depend on host timing or a completed request body.

    @REQ-PIPELINE-005 @functional-requirement @non-functional-requirement @streaming @cancellation @cleanup @pipeline-unit-required @webclient-required @implemented-and-validated
    Scenario Outline: Cancelled upload releases resources before manifest or object reference publication
      Given validation mode "<validation_mode>" is selected for requirement "<requirement_id>"
      And the storage engine operator uses filesystem root "<storage_root>"
      And bucket "<bucket>" exists
      And no object exists in bucket "<bucket>" for key "<object_key>"
      And fixture file "<fixture_file>" is a deterministic 256 MiB object
      And storage class "PIPELINE" selects the bounded streaming policy for this upload
      And the write pipeline chunk size is "1 MiB" with at most "4" in-flight chunks
      And a demand-controlled upload remains open after exactly "<persisted_chunk_count>" unpublished chunks are atomically persisted for bucket "<bucket>" and key "<object_key>"
      When the selected validation runner cancels the upload subscription before manifest-persistence starts
      Then the pipeline emits a cancellation StorageEvent for the active StorageContext
      And cancellation cleanup is owned by the reactive pipeline lifecycle rather than a detached subscription
      And active upstream publishers stop receiving additional demand after cancellation
      And all retained DataBuffer instances and open file handles owned by the cancelled pipeline are released
      And cleanup events remove or quarantine unpublished chunks and temporary files in filesystem root "<storage_root>"
      And no manifest is committed for the cancelled upload
      And no object reference is committed for bucket "<bucket>" and key "<object_key>"
      And a later S3 GetObject for bucket "<bucket>" and key "<object_key>" reports that the object is absent

      @pipeline-unit
      Examples: Pipeline unit validation
        | requirement_id   | validation_mode | persisted_chunk_count | bucket                       | object_key                                | fixture_file                                       | storage_root                                      |
        | REQ-PIPELINE-005 | pipeline-unit   | 2                     | pipeline-cancellation-bucket | pipeline/2026/cancel/cancelled-object.bin | target/test-fixtures/pipeline/large-object-256m.bin | target/storage-engine-it/REQ-PIPELINE-005-unit    |

      @webclient
      Examples: WebTestClient validation
        | requirement_id   | validation_mode | persisted_chunk_count | bucket                       | object_key                                | fixture_file                                       | storage_root                                         |
        | REQ-PIPELINE-005 | webclient       | 2                     | pipeline-cancellation-bucket | pipeline/2026/cancel/cancelled-object.bin | target/test-fixtures/pipeline/large-object-256m.bin | target/storage-engine-it/REQ-PIPELINE-005-webclient |

  Rule: Each pipeline stage emits independent typed instrumentation events
    StorageStage implementations MUST emit StorageEvent records for lifecycle and timing
    observations. Event observers MUST be attachable per stage without changing payload
    demand, buffering object bytes, or coupling one stage's instrumentation to another.
    For the single-frame demand probe, a request callback after the frame is emitted
    cannot request additional payload; it remains diagnostic evidence but is not counted
    as demand while payload remains.

    @REQ-PIPELINE-006 @non-functional-requirement @observability @instrumentation @pipeline-unit-required @implemented-and-validated
    Scenario Outline: StorageEvent records allow per-stage instrumentation without observing object payload bytes
      Given validation mode "<validation_mode>" is selected for requirement "<requirement_id>"
      And the storage engine operator uses filesystem root "<storage_root>"
      And bucket "<bucket>" exists
      And an instrumentation observer subscribes only to stage "<observed_stage>"
      And an S3 client has object content from fixture file "<fixture_file>" for bucket "<bucket>" and key "<object_key>"
      When the pipeline unit runner writes and then reads bucket "<bucket>" and key "<object_key>" through the staged pipelines
      Then the observer receives StorageEvent records only for stage "<observed_stage>" and the matching StorageContext correlation identifier
      And each observed StorageEvent includes event type, operation, stage name, bucket, key, timing information, and outcome
      And observed StorageEvent records do not include object payload bytes or complete chunk contents
      And enabling the observer does not increase requested upstream payload demand beyond the demand requested by the storage stages
      And other stages can be observed by adding their own observers without changing the stage implementation or the S3 API behavior
      And the S3 client reads bucket "<bucket>" and key "<object_key>" and receives the exact bytes from fixture file "<fixture_file>"

      @pipeline-unit
      Examples: Pipeline unit validation
        | requirement_id   | validation_mode | observed_stage      | bucket                          | object_key                                  | fixture_file                     | storage_root                                      |
        | REQ-PIPELINE-006 | pipeline-unit   | chunk-persistence   | pipeline-instrumentation-bucket | pipeline/2026/events/instrumented-object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-PIPELINE-006-unit    |
        | REQ-PIPELINE-006 | pipeline-unit   | response-streaming  | pipeline-instrumentation-bucket | pipeline/2026/events/instrumented-object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-PIPELINE-006-unit-2  |

    @REQ-PIPELINE-006 @non-functional-requirement @observability @instrumentation @pipeline-unit-required @pipeline-unit @implemented-and-validated
    Scenario: Repeated stage observation preserves demand for the single-frame fixture
      Given validation mode "pipeline-unit" is selected for requirement "REQ-PIPELINE-006"
      And the storage engine operator uses filesystem root "target/storage-engine-it/REQ-PIPELINE-006-repeat"
      And bucket "pipeline-instrumentation-bucket" exists
      And an instrumentation observer subscribes only to stage "chunk-persistence"
      And an S3 client has object content from fixture file "fixtures/upload/small-object.txt" for bucket "pipeline-instrumentation-bucket" and key "pipeline/2026/events/repeated-object.txt"
      When the pipeline unit runner repeats the observed and unobserved write comparison 256 times
      Then every comparison uses one subscription and an identical request sequence while payload remains
      And the final instrumented read returns the exact fixture bytes

    @REQ-PIPELINE-006 @non-functional-requirement @observability @instrumentation @pipeline-unit-required @pipeline-unit @implemented-and-validated
    Scenario: Repeated stage observation preserves demand and bytes for five-frame uploads
      Given validation mode "pipeline-unit" is selected for requirement "REQ-PIPELINE-006"
      And the storage engine operator uses filesystem root "target/storage-engine-it/REQ-PIPELINE-006-multiframe"
      And bucket "pipeline-instrumentation-bucket" exists
      And an instrumentation observer subscribes only to stage "chunk-persistence"
      And an S3 client has object content from fixture file "fixtures/upload/small-object.txt" for bucket "pipeline-instrumentation-bucket" and key "pipeline/2026/events/five-frame-object.txt"
      When the pipeline unit runner repeats the five-frame upload comparison 128 times
      Then every observed and unobserved upload consumes all five frames through one subscription
      And every pair requests the same upstream demand while payload remains
      And the instrumented read returns the exact fixture bytes
      And the observer receives StorageEvent records only for stage "chunk-persistence" and the matching StorageContext correlation identifier
      And each observed StorageEvent includes event type, operation, stage name, bucket, key, timing information, and outcome
      And observed StorageEvent records do not include object payload bytes or complete chunk contents

    @REQ-PIPELINE-006 @non-functional-requirement @observability @instrumentation @pipeline-unit-required @pipeline-unit @implemented-and-validated
    Scenario: Requests after the only frame is emitted are diagnostic rather than additional payload demand
      Given a demand probe supplies one payload frame
      When a subscriber requests that frame and requests again during delivery and after completion
      Then the probe records only the request made while payload remains
      And the completed source emits exactly one frame and records both later requests separately
