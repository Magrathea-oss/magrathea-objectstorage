@business-need @requirement @phase-ep10 @s3-api @multi-node @cluster @production-candidate
Business Need: Operate the supported S3 data plane through one highly available fixed-cluster endpoint
  As an S3 operator and client,
  I want the supported object and multipart workflows to survive a node process or storage-root loss,
  So that the fixed A/B/C deployment can be evaluated as one operational S3 service rather than three test endpoints.

  These scenarios are the outcome-sized acceptance source for the first S3 HA production candidate. They run
  against three separately isolated packaged Spring Boot JVMs or containers, one client-facing TLS-terminating load-balancer
  endpoint, distinct identity/Ratis/object/temporary/runtime roots, and the production UUID-bound mTLS node
  channel. WebTestClient and AWS CLI reuse this feature and may differ only in client glue. Internal Ratis, gRPC,
  filesystem, and scheduler inspection is supporting evidence and cannot replace the S3/Admin outcomes.

  Core lifecycle continuity, cross-ingress multipart continuity, and fixed-identity reconstruction
  are validated in both packaged client modes for their declared scope. The sustained-load workflow
  remains partial pending its revised resource-profile contract and complete acceptance. Historical
  receipts remain evidence only for their original artifacts and resource profiles.
  Test-only primary beans, excluded maintenance configuration or altered production JARs cannot satisfy
  the packaged startup precondition.

  The fixed deployment remains A/B/C; these requirements do not claim elastic membership. Node-to-node gRPC is
  internal-only and contains no S3 bucket or object API. A successful write still requires W=2 checksum-valid
  durable replicas plus consensus publication, and the runtime must restore the configured N=3 obligation after
  an unavailable node returns. A logical S3 delete must become consensus authoritative before success; physical
  reclamation is separately fenced and may occur later.

  Rule: One load-balanced endpoint preserves a realistic signed core object lifecycle across one node outage

    @REQ-CLUSTER-050 @functional-requirement @non-functional-requirement @availability @durability @integrity @consistency @security @load-balancing @restart-safety @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: Signed core object operations continue through one endpoint while a serving node restarts
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-050"
      And packaged fixed cluster nodes A, B, and C run with distinct persistent roots, stable UUIDs, stable bridge addresses, node certificates, and one identical immutable S3 credential and policy configuration
      And a TLS-terminating load balancer preserves the signed Host and body, exposes only "https://127.0.0.1:19443", and uses passive upstream failure detection with bounded retry across the three S3 listeners
      And Admin cluster status on every node reports fixed members A, B, and C, an available control quorum, and its local replica server
      And generated fixture "target/ep10/production-ha/fixtures/core-a.bin" contains 6291579 deterministic bytes and its recorded SHA-256
      And generated fixture "target/ep10/production-ha/fixtures/core-b.bin" contains 7340189 different deterministic bytes and its recorded SHA-256
      When the signed S3 client uses only the load-balanced endpoint to create bucket "prod-ha-core-archive"
      And it uploads "core-a.bin" as key "customers/acme/2026/core-a.bin"
      Then HeadObject, ListObjectsV2, and GetObject through that endpoint expose the exact size, ETag, key, and byte-for-byte fixture
      When the backend that coordinated that upload is stopped without changing the client endpoint or fixed membership
      Then the surviving two nodes retain control quorum and GetObject still returns the exact committed fixture
      When the client uploads "core-b.bin" through the same endpoint while that node is stopped
      Then the write succeeds only after W=2 durable acknowledgements and one consensus-committed reference
      When the stopped node restarts from its original roots
      Then all three nodes converge on the same active references and the configured N=3 replica obligation is restored without rewriting either object
      When the client deletes key "customers/acme/2026/core-a.bin" through the same endpoint
      Then HeadObject and GetObject return S3 NoSuchKey and ListObjectsV2 contains only "customers/acme/2026/core-b.bin"
      And restarting every node preserves that deletion and the exact bytes, ETag, and SHA-256 of "core-b.bin"
      And no client request uses a Ratis or node-gRPC endpoint

      @webclient
      Examples: Packaged multi-node WebTestClient
        | validation_mode                  |
        | packaged-ha-webtestclient        |

      @awscli
      Examples: Packaged AWS CLI
        | validation_mode             |
        | packaged-ha-aws-cli         |

  Rule: Multipart state and part bytes remain authoritative when requests cross nodes and one participant stops
    Calendar maintenance, including multipart expiry, runs continuously on the cluster while this
    workflow executes. A still-active upload whose latest committed activity is younger than the
    consensus-committed idle age must never be selected for expiry or disrupted by cleanup admission.

    @REQ-CLUSTER-051 @functional-requirement @non-functional-requirement @multipart @availability @durability @integrity @consistency @streaming @restart-safety @young-upload-safety @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: A three-part upload started and continued through different backends completes after one backend stops
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-051"
      And the same packaged fixed cluster and TLS load-balanced endpoint are healthy
      And bucket "prod-ha-multipart-archive" is consensus committed
      And cluster calendar maintenance is active with a consensus-committed multipart idle-age policy of exactly ten seconds
      And deterministic part fixtures are:
        | part | path                                                        | bytes   |
        | 1    | target/ep10/production-ha/fixtures/multipart-part-1.bin     | 5242897 |
        | 2    | target/ep10/production-ha/fixtures/multipart-part-2.bin     | 5243003 |
        | 3    | target/ep10/production-ha/fixtures/multipart-part-3.bin     | 1048613 |
      When the signed client initiates multipart key "exports/2026/quarterly-ledger.bin" through the load-balanced endpoint
      And it uploads parts 1 and 2 over independently balanced connections
      Then ListParts from another connection reports their exact part numbers, sizes, and ETags from consensus-owned upload state
      And no maintenance cycle expires or aborts the still-active upload while its latest committed activity is younger than the committed idle age
      When the backend that accepted part 2 is stopped before completion
      And the client uploads part 3 and completes parts 1, 2, and 3 through the unchanged endpoint
      Then completion returns one multipart ETag and GetObject returns the exact ordered concatenation of all three fixtures
      And the Admin report shows at least one due maintenance cycle ran while the upload was active without expiring it
      And the completed object remains readable with the same bytes and ETag after all three nodes restart
      And ListMultipartUploads no longer reports that upload while a repeated completion cannot create a second object generation
      And no temporary part or internal artifact is exposed by ListObjectsV2 or any public gRPC endpoint

      @webclient
      Examples: Packaged multi-node WebTestClient
        | validation_mode                  |
        | packaged-ha-webtestclient        |

      @awscli
      Examples: Packaged AWS CLI
        | validation_mode             |
        | packaged-ha-aws-cli         |

  Rule: A fixed member can be rebuilt from empty local roots without losing acknowledged S3 data

    @REQ-CLUSTER-052 @functional-requirement @non-functional-requirement @recovery @durability @integrity @availability @consensus @node-identity @anti-entropy @restart-safety @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: Empty-node rebuild catches up control state and restores every configured replica obligation
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-052"
      And the same packaged fixed cluster and TLS load-balanced endpoint are healthy
      And signed S3 requests have committed bucket "prod-ha-recovery-archive" and these realistic objects:
        | key                                      | fixture                                                        | bytes   |
        | recovery/contracts/segment-01.bin        | target/ep10/production-ha/fixtures/recovery-segment-01.bin      | 4194419 |
        | recovery/contracts/segment-02.bin        | target/ep10/production-ha/fixtures/recovery-segment-02.bin      | 6291571 |
        | recovery/contracts/segment-03.bin        | target/ep10/production-ha/fixtures/recovery-segment-03.bin      | 8388731 |
      And every object has one authoritative reference, three configured replica obligations, and at least W=2 checksum-valid durable copies
      When node B stops and validation removes only B's identity, Ratis, object, temporary, and runtime roots
      Then A and C retain the fixed quorum and every acknowledged object remains byte-for-byte readable through the unchanged endpoint
      When B restarts with its declared stable UUID, original addresses, original certificate identity, and empty recreated roots
      Then B rejects any different declared UUID and catches up the committed bucket, object references, multipart terminal states, and deletion tombstones from A and C
      And bounded anti-entropy restores every B replica obligation with exact length and SHA-256 before Admin reports B cluster-ready
      When node A is stopped after B becomes ready
      Then the client reads all three objects through the unchanged endpoint with their original bytes, ETags, lengths, and SHA-256 values
      And a new signed PutObject succeeds through B and C without reduced-durability success or a second external object API
      And the operator evidence identifies control catch-up, replica repair, remaining under-replication, and zero corrupt or partial publications

      @webclient
      Examples: Packaged multi-node WebTestClient recovery
        | validation_mode                  |
        | packaged-ha-webtestclient        |

      @awscli
      Examples: Packaged AWS CLI recovery
        | validation_mode             |
        | packaged-ha-aws-cli         |

  Rule: Sustained signed load remains stable and durable under a predeclared HA capacity profile
    The operator selects adequate resources for the intended HA workload before startup and measurement.
    Stability is assessed against recorded numerical acceptance bounds, not a mandatory small-container size.
    An explicitly unrestricted allocation still requires host headroom and resource-growth evidence.
    This finite HA workflow is neither a MinIO comparison nor a general production-sizing result.

    @REQ-CLUSTER-055 @functional-requirement @non-functional-requirement @availability @durability @integrity @load @soak @bounded-memory @observability @restart-safety @soak-required @ha-soak @implemented-and-validated
    Scenario: Eight signed workers sustain mixed S3 load for 15 minutes while node B restarts
      Given validation mode "packaged-ha-soak" is selected for requirement "REQ-CLUSTER-055"
      And a versioned HA capacity profile is fixed before node startup and retained as "target/ep10/production-ha/evidence/ha3-soak/resource-profile.json" with these declarations:
        | profile fact       | required declaration                                                                                         |
        | identity           | profile identifier, version, SHA-256 and intended eight-worker mixed S3 workload                               |
        | host capacity      | effective CPUs, RAM, swap, filesystem and device facts observed before startup, plus minimum free host memory and headroom |
        | node allocation    | CPU, memory, swap and PID limits for A, B and C, or the explicit absence of each imposed limit                 |
        | JVM policy         | configured JVM arguments or explicit ergonomic defaults, as observed from each node at startup; heap/native-memory measurement remains tracked under SB-27 |
        | observation policy | sampling cadence and startup, steady-state, restart and post-recovery observation windows                     |
        | acceptance bounds  | numerical cgroup-memory-growth, available-host-memory headroom, task-retention and convergence-time bounds    |
      And the packaged A, B and C nodes use that profile with distinct persistent roots and UUID-bound mTLS behind "https://127.0.0.1:19443"
      And missing profile declarations, unavailable required measurements, or insufficient declared host headroom reject the run before starting the workload
      And load seed "ha3-soak-0.1.x" assigns deterministic PutObject, GetObject, HeadObject, ranged GetObject, multipart completion, and DeleteObject work to eight workers
      When the workers use only the TLS load-balanced endpoint for 900 seconds
      And node B is gracefully stopped and restarted once after 300 seconds without changing its UUID, roots, addresses, or certificates
      Then every acknowledged PutObject or completed multipart object in bucket "prod-ha-soak" that was not subsequently deleted or overwritten is byte-for-byte readable through the unchanged endpoint
      And acknowledged object and verified-read counts reconcile without substituting sampled readback for complete retained-write verification
      And every workload failure is classified with zero corruptions, out-of-memory exits, or unexpected container restarts
      And observed cgroup CPU, cgroup memory and PID use are recorded across the declared observation windows; JVM heap and native-memory observability remains tracked under SB-27
      And actual node cgroup limits and JVM arguments match the declared profile, enforced limits are respected, and cgroup memory growth, available-host-memory headroom, task retention and convergence satisfy the predeclared numerical bounds
      And Admin status returns to quorum-available, non-degraded, zero-repair-backlog N=3 convergence on A, B, and C within the predeclared recovery bound
      And a machine-readable manifest records the clean source revision and source-manifest SHA-256, image identity, seed, duration, operation and retry counts, latency summary, restart timing, resource peaks, artifact checksums, and the non-benchmark disclaimer
      And the manifest binds the profile hash, effective resource settings, acknowledged-write verification coverage, required measurements and every acceptance-bound verdict without secrets or post-run threshold changes
