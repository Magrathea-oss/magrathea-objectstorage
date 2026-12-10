@business-need @requirement @phase-ep10 @s3-api @multi-node @cluster
Business Need: Preserve S3 bucket and whole-object behavior across one node loss in a fixed three-node cluster
  As an S3-compatible client,
  I want acknowledged bucket and whole-object writes to remain exact and readable after the coordinating node stops,
  So that the first EP-10 cluster slice proves consensus-selected metadata and quorum-durable replicas without exposing an internal object API.

  This shared feature is the executable source of truth for externally observable S3 behavior in the first
  fixed A/B/C cluster slice. WebTestClient and AWS CLI runners must select the same scenarios and differ only
  through glue, profiles, tags, and validation adapters. Internal root, Ratis, and replica inspection is
  supplementary evidence and cannot replace S3 CreateBucket, PutObject, and GetObject outcomes. The
  implemented-and-validated status applies only to this fixed first slice; it does not claim completion of
  broader EP-10 transfer, lifecycle, or compatibility capabilities. REQ-CLUSTER-019 and REQ-CLUSTER-020
  cover bounded current-generation whole-object repair and are implemented and validated through both
  real-process WebTestClient and AWS CLI modes. They do not authorize orphan cleanup, rebalance, periodic
  anti-entropy, dynamic membership, or erasure coding. A focused REQ-HEALTH-005 workflow separately
  requires a calendar-discovered whole-replica repair job to survive discovery-leader process loss and
  target restart; it does not complete the broader cluster lease, EC health, cleanup, or recovery catalog.

  The first-slice object fixture is the repository file
  "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin": it is 134 bytes,
  has SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800",
  and has whole-object MD5/ETag value "1ae14a405348c337d00821e272868e71".

  The fixed acceptance topology is:
    | node | stable node UUID                     | S3 endpoint            | Ratis control address | replica gRPC address | scenario root                         |
    | A    | 11111111-1111-4111-8111-111111111111 | https://127.0.0.1:19001 | 127.0.0.1:19801       | 127.0.0.1:19901     | target/ep10/three-node/node-a         |
    | B    | 22222222-2222-4222-8222-222222222222 | https://127.0.0.1:19002 | 127.0.0.1:19802       | 127.0.0.1:19902     | target/ep10/three-node/node-b         |
    | C    | 33333333-3333-4333-8333-333333333333 | https://127.0.0.1:19003 | 127.0.0.1:19803       | 127.0.0.1:19903     | target/ep10/three-node/node-c         |

  Every node has separate "identity", "ratis", "objects", "temporary", and "runtime" directories beneath
  its scenario root. The identical bootstrap manifest declares exactly A, B, and C as Ratis voters. Static
  bootstrap is a first-slice constraint, not dynamic membership support. The replicated policy is N=3/W=2,
  and degraded writes are disabled.

  Rule: The fixed control group orders the bucket namespace through the S3 API

    @REQ-CLUSTER-001 @functional-requirement @non-functional-requirement @consistency @consensus @create-bucket @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: A bucket created through node A is resolved through node B
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-001"
      And clean fixed cluster nodes A, B, and C run with the declared UUIDs, ports, roots, and three-voter bootstrap manifest
      And nodes A, B, and C have established one Ratis control group with an available control quorum
      When the S3 client sends an unconditional CreateBucket request for bucket "ep10-quorum-archive" to node A
      Then the S3 response reports successful bucket creation only after its bucket generation is consensus committed
      When the same S3 client sends HeadBucket for "ep10-quorum-archive" to node B
      Then node B reports that bucket "ep10-quorum-archive" exists
      And no direct Ratis or replica-gRPC call is used as S3 behavior evidence

      @webclient
      Examples: Multi-node WebTestClient validation
        | validation_mode           |
        | multi-node-webtestclient  |

      @awscli
      Examples: Multi-node AWS CLI validation
        | validation_mode      |
        | multi-node-aws-cli   |

  Rule: A successful whole-object write remains exactly readable after its coordinator stops

    @REQ-CLUSTER-002 @functional-requirement @non-functional-requirement @durability @integrity @availability @consistency @write-quorum @failover @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: Node B returns exact committed bytes after node A coordinates the write and stops
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-002"
      And clean fixed cluster nodes A, B, and C run with the declared UUIDs, ports, roots, and three-voter bootstrap manifest
      And bucket "ep10-quorum-archive" has a consensus-committed bucket generation
      And fixture "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin" has length 134 and SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800"
      When the S3 client sends an unconditional PutObject to node A for bucket "ep10-quorum-archive" and key "evidence/2026/first-quorum-object.bin" with that fixture
      Then the successful PutObject response is returned only after at least 2 of the 3 selected nodes durably acknowledge checksum-valid immutable replicas
      And one consensus-committed object-reference generation names only durable replicas with length 134 and SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800"
      And the object-reference generation is committed after the replica acknowledgement threshold is met
      And the response ETag is "1ae14a405348c337d00821e272868e71"
      When node A is stopped without changing the fixed membership
      And nodes B and C retain the two-voter control quorum
      And the S3 client sends GetObject for bucket "ep10-quorum-archive" and key "evidence/2026/first-quorum-object.bin" to node B
      Then the response body is byte-for-byte equal to the uploaded fixture
      And its length is 134
      And its SHA-256 is "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800"
      And its ETag is "1ae14a405348c337d00821e272868e71"
      And node B resolves the consensus-committed generation rather than selecting a locally newer or uncommitted reference

      @webclient
      Examples: Multi-node WebTestClient validation
        | validation_mode           |
        | multi-node-webtestclient  |

      @awscli
      Examples: Multi-node AWS CLI validation
        | validation_mode      |
        | multi-node-aws-cli   |

  Rule: The S3 write path fails rather than publishing below either quorum

    @REQ-CLUSTER-003 @functional-requirement @non-functional-requirement @durability @integrity @no-degraded-writes @write-quorum @failure-handling @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: One checksum-valid durable replica cannot satisfy W=2
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-003"
      And nodes A, B, and C have committed policy N=3/W=2 for bucket "ep10-no-degraded-data"
      And only node A can return a checksum-valid durable acknowledgement for key "failure/data-quorum.bin"
      And replica transfer to B exceeds its deadline while C rejects the staged bytes with a checksum mismatch
      When the S3 client sends an unconditional PutObject with the 134-byte fixture to node A
      Then the S3 write fails with an S3-compatible availability or internal failure response
      And no successful PutObject response or reduced-durability warning is returned
      And no object-reference generation for key "failure/data-quorum.bin" is consensus committed
      And GetObject for that key does not expose any staged replica
      And any durable unpublished artifact remains unreachable pending later fenced cleanup

      @webclient
      Examples: Multi-node WebTestClient validation
        | validation_mode           |
        | multi-node-webtestclient  |

      @awscli
      Examples: Multi-node AWS CLI validation
        | validation_mode      |
        | multi-node-aws-cli   |

    @REQ-CLUSTER-004 @functional-requirement @non-functional-requirement @consistency @split-brain-safety @control-quorum @no-degraded-writes @failure-handling @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: Loss of two voters prevents reference publication even after two replicas are durable
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-004"
      And bucket "ep10-no-control-quorum" was committed while A, B, and C were available
      And nodes B and C are stopped so node A is the only available Ratis voter
      And two selected storage targets have durably staged checksum-valid replicas for key "failure/control-quorum.bin"
      When the S3 client sends an unconditional PutObject through node A
      Then the S3 write fails because the object-reference generation cannot reach control quorum
      And no successful PutObject response is returned
      And the two staged replicas remain unreachable through GetObject
      And restarting a voter cannot reveal an object-reference generation that was never consensus committed

      @webclient
      Examples: Multi-node WebTestClient validation
        | validation_mode           |
        | multi-node-webtestclient  |

      @awscli
      Examples: Multi-node AWS CLI validation
        | validation_mode      |
        | multi-node-aws-cli   |

  Rule: Persisted cluster state survives a complete stop and restart

    @REQ-CLUSTER-005 @functional-requirement @non-functional-requirement @durability @restart-safety @node-identity @consensus @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: A complete A B C restart preserves identities control state and the readable object generation
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-005"
      And REQ-CLUSTER-002 has committed bucket "ep10-quorum-archive" and key "evidence/2026/first-quorum-object.bin"
      When nodes A, B, and C stop and discard process memory
      And nodes A, B, and C restart with their original non-empty scenario roots and a reordered seed list "C,A,B"
      Then each node recovers its original stable UUID from its "identity" directory
      And the reordered seeds do not rewrite the persisted three-voter Ratis membership or committed log state
      And the committed bucket and object-reference generations are recovered from persisted control state
      When the S3 client sends GetObject for the committed key to node B
      Then the response body is byte-for-byte equal to the fixture
      And its length, SHA-256, and ETag remain 134, "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800", and "1ae14a405348c337d00821e272868e71"

      @webclient
      Examples: Multi-node WebTestClient restart validation
        | validation_mode                   |
        | multi-node-webtestclient-restart  |

      @awscli
      Examples: Multi-node AWS CLI restart validation
        | validation_mode              |
        | multi-node-aws-cli-restart   |

  Rule: A missing local replica fails the request without activating repair

    @REQ-CLUSTER-019 @functional-requirement @non-functional-requirement @repair @durability @integrity @availability @consistency @request-isolation @calendarization @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: GET through B remains side-effect free until calendar maintenance restores its replica
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-019"
      And clean fixed cluster nodes A, B, and C run with the declared UUIDs, ports, roots, and three-voter bootstrap manifest
      And fixture "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin" has length 134, SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800", and MD5/ETag "1ae14a405348c337d00821e272868e71"
      And current consensus-committed reference generation 7 for bucket "ep10-repair-archive" and key "evidence/2026/current-generation-repair.bin" names immutable whole-object artifact "whole-7f351d76-50d8-4f48-9b86-6f94e777a101" on B and C with those exact facts
      And "target/ep10/three-node/node-c/objects/whole-7f351d76-50d8-4f48-9b86-6f94e777a101.artifact" contains the checksum-valid fixture
      But promised path "target/ep10/three-node/node-b/objects/whole-7f351d76-50d8-4f48-9b86-6f94e777a101.artifact" is missing before response streaming starts
      When the S3 client sends GetObject for that bucket and key to node B
      Then the request fails with typed S3 "ServiceUnavailable" without a successful response body
      And the request creates no repair job, claim, transfer, publication, scheduler signal, worker wake-up, or maintenance cursor change
      When the next admitted system-health calendar cycle discovers B's committed missing obligation
      Then B consensus-commits one deduplicated repair job bound to generation 7, that artifact, and target UUID "22222222-2222-4222-8222-222222222222"
      And the calendar-owned current fenced claim fetches from the different named source C
      And B completely verifies length 134 and SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800" before atomically publishing the target with file and parent-directory fsync
      And unverified or partially transferred bytes are never published or returned
      And current-token completion is consensus committed as "SUCCEEDED" without changing reference generation 7 or its replica set
      When source node C stops and nodes A and B retain control quorum
      And the S3 client sends a later GetObject for the same bucket and key to node B
      Then the later response again returns the exact fixture facts and ETag from B's durable repaired path
      And no remote replica read or unavailable source C is needed for the later response

      @webclient
      Examples: Multi-node WebTestClient repair validation
        | validation_mode          |
        | multi-node-webtestclient |

      @awscli
      Examples: Multi-node AWS CLI repair validation
        | validation_mode     |
        | multi-node-aws-cli  |

  Rule: Corruption discovered during a response pass never schedules maintenance

    @REQ-CLUSTER-020 @functional-requirement @non-functional-requirement @repair @durability @integrity @consistency @single-pass-get @failure-handling @request-isolation @calendarization @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: GET through B reports corruption and a later calendar cycle repairs it
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-020"
      And clean fixed cluster nodes A, B, and C run with the declared UUIDs, ports, roots, and three-voter bootstrap manifest
      And fixture "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin" has length 134, SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800", and MD5/ETag "1ae14a405348c337d00821e272868e71"
      And current consensus-committed reference generation 8 for bucket "ep10-repair-archive" and key "evidence/2026/corrupt-current-generation.bin" names immutable whole-object artifact "whole-a26f054a-b8c4-48ba-8107-e2140e964202" on B and C with those exact facts
      And "target/ep10/three-node/node-c/objects/whole-a26f054a-b8c4-48ba-8107-e2140e964202.artifact" contains the checksum-valid fixture
      But the last byte at "target/ep10/three-node/node-b/objects/whole-a26f054a-b8c4-48ba-8107-e2140e964202.artifact" is changed from 0x0a to 0xf5, preserving length 134 but producing SHA-256 "92fdf1bf738ce40121046269e4db13013e3085208e16de8fce93385cde231180"
      And the repair worker is paused before it can claim newly ensured work
      When the S3 client sends GetObject for that bucket and key to node B
      Then B opens the present local payload once and calculates length and SHA-256 incrementally during that response pass
      And B does not completely preflight-read the payload and then open it a second time
      And the checksum mismatch terminates the current GET as an integrity failure even if response bytes or the expected ETag were already emitted
      And neither validation mode reports a successful 134-byte object or retains corrupt output as a successful download
      And B does not transparently retry source C for the already-started response
      And the corrupt GET creates no repair job, claim, transfer, publication, scheduler signal, worker wake-up, or maintenance cursor change
      And no GET is reported as successful merely because repair remains outstanding
      When the next admitted system-health calendar cycle discovers the corrupt committed obligation
      Then one repair job for generation 8, that artifact, and target B is durably consensus committed
      When the calendar-owned repair task claims that job and durably replaces B's corrupt path from a completely verified named replica on C
      And current-token completion is consensus committed as "SUCCEEDED"
      And the S3 client sends a later GetObject for the same bucket and key to node B
      Then the later response, and not the corrupt request, is the first successful GET after detection
      And its body is byte-for-byte equal to the fixture with length 134, SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800", and ETag "1ae14a405348c337d00821e272868e71"
      And reference generation 8 and its named replica set remain unchanged

      @webclient
      Examples: Multi-node WebTestClient corruption-repair validation
        | validation_mode          |
        | multi-node-webtestclient |

      @awscli
      Examples: Multi-node AWS CLI corruption-repair validation
        | validation_mode     |
        | multi-node-aws-cli  |

  Rule: Calendar-owned whole-replica recovery survives discovery-leader process loss
    This focused workflow uses the current Ratis leader-ready term as discovery admission for one stable
    observation window. The discovered repair job is consensus authority, not the process-local leader
    observation. Target execution remains independently filtered by the committed target UUID. Live
    higher-term fencing and explicit expired-page recovery are separate focused rules below; EC discovery,
    cleanup, and cluster-wide numeric budgeting remain governed by the partial REQ-HEALTH-005 Ability.

    @REQ-HEALTH-005 @functional-requirement @non-functional-requirement @repair @calendarization @request-isolation @leader-election @restart-safety @admin-api @webclient-required @awscli-required @real-process-required @implemented-and-validated
    Scenario Outline: A target-local repair resumes from consensus after its discovery leader process exits
      Given validation mode "<validation_mode>" is selected for requirement "REQ-HEALTH-005"
      And clean fixed cluster nodes A, B, and C run as three isolated JVMs with separate persistent roots, real Ratis networking, and UUID-bound mTLS replica networking
      And every system-health calendar is paused before the repair obligation exists
      And trusted-mode real Admin backend-status listeners identify exactly one leader-ready discovery node and its current Ratis term
      And current consensus generation 21 for bucket "ep10-health-recovery" and key "evidence/2026/calendar-leader-recovery.bin" names immutable whole-object artifact "whole-health-leader-recovery-21" on A, B, and C with the exact 134-byte fixture facts
      But that artifact is missing only from the leader-ready node while the other two nodes retain checksum-valid copies
      And repair execution on that target is paused before any claim can be proposed
      When the S3 client sends GetObject for that bucket and key to the leader-ready node
      Then the request fails with typed S3 "ServiceUnavailable" and creates no repair job, claim, transfer, publication, worker wake-up, or calendar-state change
      When all three lifecycle owners resume for their next independently scheduled UTC calendar instant
      Then only the leader-ready node performs whole-replica discovery in that stable term and consensus-commits one deduplicated READY repair job for its own target UUID
      And leader Admin convergence reports exactly 3 named targets inspected, 2 exact remote targets, 1 missing local target, 0 corrupt targets, and 1 repair obligation ensured
      And both follower Admin task observations report outcome "SKIPPED_NOT_LEADER" without inspecting a reference or invoking target repair for another node
      When the discovery-leader JVM stops before that repair job can be claimed
      Then the remaining two JVMs elect exactly one different leader-ready node in a later Ratis term
      And the consensus repair job remains READY for the stopped target without an S3 or Admin request recreating it
      When the stopped target restarts from its original non-empty identity, Ratis, object, and temporary roots with a new process session
      Then its independently scheduled target-local task claims the persisted job and durably publishes and verifies the exact artifact before consensus completion "SUCCEEDED"
      When one named source JVM stops and the repaired target plus the remaining JVM retain control quorum
      And the S3 client sends a later GetObject for the same bucket and key to the repaired target
      Then the later response body is byte-for-byte equal to the fixture with length 134, SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800", and ETag "1ae14a405348c337d00821e272868e71"
      And real Admin status records leader-scoped discovery, target-local execution after restart, and no simultaneous discovery authority in either observed term
      And no request path signaled maintenance before either independently admitted calendar cycle

      @webclient
      Examples: Multi-node WebTestClient calendar-recovery validation
        | validation_mode          |
        | multi-node-webtestclient |

      @awscli
      Examples: Multi-node AWS CLI calendar-recovery validation
        | validation_mode     |
        | multi-node-aws-cli  |

  Rule: A higher Ratis term fences an old discovery leader that remains alive mid-page
    This focused workflow adds one consensus-backed whole-replica discovery lease and validates its
    term/token fence while all three JVMs remain alive. Non-renewable explicit expired-page recovery is
    covered by the next focused rule; EC or cleanup discovery leases, cluster-wide numeric budgets,
    dynamic membership, and generalized recovery remain outside this rule.

    @REQ-HEALTH-005 @inflight-lease @functional-requirement @non-functional-requirement @repair @calendarization @request-isolation @leader-election @consensus @fencing @admin-api @webclient-required @awscli-required @real-process-required @implemented-and-validated
    Scenario Outline: A later-term lease rejects an old leader ensure and still repairs the missing target
      Given validation mode "<validation_mode>" is selected for requirement "REQ-HEALTH-005"
      And clean fixed cluster nodes A, B, and C run as three isolated JVMs with separate persistent roots, real Ratis networking, and UUID-bound mTLS replica networking
      And every system-health calendar is paused before the repair obligation exists
      And trusted-mode real Admin backend-status listeners identify exactly one leader-ready discovery node and its current Ratis term
      And current consensus generation 22 for bucket "ep10-health-lease" and key "evidence/2026/calendar-inflight-fence.bin" names immutable whole-object artifact "whole-health-inflight-fence-22" on A, B, and C with the exact 134-byte fixture facts
      But that artifact is missing only from one follower target while the old leader and a different successor retain checksum-valid copies
      And repair execution on the missing follower target is paused before any claim can be proposed
      And the old leader discovery checkpoint is armed after its missing-target probe and before repair ensure
      And the successor discovery checkpoint is armed to preserve its replacement lease before repair ensure
      When all three lifecycle owners resume for their next independently scheduled UTC calendar instant
      Then consensus grants the old leader one finite discovery lease bound to the due identity, process session, Ratis term, and monotonic fencing token
      And the old leader reaches that checkpoint with no repair job committed
      When ordinary Ratis leadership transfer moves authority to the different successor while all three JVMs and replica servers remain running
      Then trusted Admin status observes exactly one successor leader in a later term and one newer consensus discovery fencing token
      When the old leader discovery checkpoint is released after that newer token is committed
      Then consensus rejects its old-token repair ensure as "STALE_CYCLE_LEASE" without creating or changing a repair job
      When the successor discovery checkpoint is released under the newer token
      Then the successor's independently scheduled calendar commits exactly one deduplicated READY repair job for the missing follower target
      When repair execution on that target resumes
      Then its target-local calendar task durably publishes and verifies the exact artifact before consensus completion "SUCCEEDED"
      When one checksum-valid source JVM stops and the repaired target plus the remaining JVM retain control quorum
      And the S3 client sends GetObject for that bucket and key to the repaired target
      Then the response body is byte-for-byte equal to the fixture with length 134, SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800", and ETag "1ae14a405348c337d00821e272868e71"
      And real Admin status exposes only sanitized current lease identity, state, term, fencing token, expiry, acquisition outcome, and stale-fence count while preserving the already observed higher-term replacement
      And no S3 or Admin request signaled discovery, repair dispatch, or lease acquisition

      @webclient
      Examples: Multi-node WebTestClient in-flight discovery-fence validation
        | validation_mode          |
        | multi-node-webtestclient |

      @awscli
      Examples: Multi-node AWS CLI in-flight discovery-fence validation
        | validation_mode    |
        | multi-node-aws-cli |

  Rule: A timed-out discovery page requires explicit consensus recovery before later work
    This focused workflow requires the lifecycle coordinator's real wall-clock timeout to cancel one live
    page without extending its deadline. An ordinary later acquisition cannot silently take over expired
    authority: the same stable leader and process session must explicitly recover the exact expired token,
    receive a newer token, and rediscover work on a later UTC due identity. Higher-term replacement remains
    covered separately. This scenario does not claim renewable pages, EC or cleanup leases, cross-owner
    same-term takeover, cluster-wide numeric budgets, generalized recovery, or production readiness.

    @REQ-HEALTH-005 @lease-expiry-recovery @functional-requirement @non-functional-requirement @repair @calendarization @request-isolation @consensus @fencing @deadline @admin-api @webclient-required @awscli-required @real-process-required @implemented-and-validated
    Scenario Outline: A later calendar page explicitly recovers an expired token and repairs the missing target
      Given validation mode "<validation_mode>" is selected for requirement "REQ-HEALTH-005"
      And clean fixed cluster nodes A, B, and C run as three isolated JVMs with separate persistent roots, real Ratis networking, and UUID-bound mTLS replica networking
      And each lifecycle owner uses a one-second UTC calendar and a two-second non-renewable maximum cycle duration
      And every system-health calendar is paused before the repair obligation exists
      And trusted-mode real Admin backend-status listeners identify exactly one leader-ready discovery node and its current Ratis term
      And current consensus generation 23 for bucket "ep10-health-expiry" and key "evidence/2026/calendar-expired-page-recovery.bin" names immutable whole-object artifact "whole-health-expired-page-23" on A, B, and C with the exact 134-byte fixture facts
      But that artifact is missing only from the expiry-recovery follower target while the leader and the other follower retain checksum-valid copies
      And repair execution on the expiry-recovery target is paused before any claim can be proposed
      And the leader expiry checkpoint is armed after its missing-target probe and before repair ensure
      When all three lifecycle owners resume for their next independently scheduled UTC calendar instant
      Then consensus grants the leader active discovery token f1 with a finite deadline and no repair job exists
      When that real deadline passes before the checkpoint is released
      Then the lifecycle coordinator cancels the page, reports one timed-out failed cycle, and leaves token f1 active but expired without a repair job
      When the checkpoint is released only after that cancellation
      Then the cancelled page creates no repair job and does not complete or renew token f1
      When the next independently scheduled page is admitted under the same leader term and process session
      Then its ordinary acquire is refused until explicit recovery cites expired token f1
      And consensus records acquisition outcome "RECLAIMED_EXPIRED" with monotonic token f2 for the later due identity
      And the recovered page commits exactly one deduplicated READY repair job for the expiry-recovery target before completing token f2
      When repair execution on the expiry-recovery target resumes
      Then its target-local calendar task durably publishes and verifies the expiry-recovered artifact before consensus completion "SUCCEEDED"
      When one expiry-recovery source JVM stops and the repaired target plus the remaining JVM retain control quorum
      And the S3 client sends GetObject for the expiry-recovered bucket and key to the repaired target
      Then the response body is byte-for-byte equal to the fixture with length 134, SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800", and ETag "1ae14a405348c337d00821e272868e71"
      And real Admin status preserves sanitized evidence of the observed expiry recovery and timed-out cycle without process session, command, workload, secret, or filesystem data
      And no S3 or Admin request signaled discovery, recovery, repair dispatch, or lease acquisition

      @webclient
      Examples: Multi-node WebTestClient expired-page recovery validation
        | validation_mode                 |
        | multi-node-webtestclient-expiry |

      @awscli
      Examples: Multi-node AWS CLI expired-page recovery validation
        | validation_mode            |
        | multi-node-aws-cli-expiry  |

  Rule: Signed fixed-voter time governs discovery-lease expiry and recovery
    This focused workflow replaces caller-local expiry decisions with a majority proof from the fixed
    A/B/C voters. Each attestation is signed by the voter's mounted control-plane identity, binds the
    exact command and lease facts, and is carried through the internal UUID-bound mTLS channel. A
    coherent majority may exclude one valid but skewed signer. The deterministic Ratis state machine
    validates certificate trust, stable voter identity, signature, command binding, distinct signers,
    quorum size, and finite skew without reading a wall clock. Same-term expired recovery remains
    restricted to the exact owner and process session; process-session loss fails closed until a later
    committed term replaces the authority. This slice does not add lease renewal, Byzantine-clock
    tolerance, external time services, dynamic membership, EC or cleanup leases, distributed budgets,
    or generalized recovery.

    @REQ-HEALTH-005 @signed-quorum-time @functional-requirement @non-functional-requirement @repair @calendarization @request-isolation @consensus @fencing @deadline @security @admin-api @webclient-required @awscli-required @real-process-required @implemented-and-validated
    Scenario Outline: One fast signer cannot recover a discovery page before a coherent voter majority reaches its deadline
      Given validation mode "<validation_mode>" is selected for requirement "REQ-HEALTH-005"
      And clean fixed cluster nodes A, B, and C run as three isolated JVMs with separate persistent roots, real Ratis networking, and UUID-bound mTLS replica networking
      And every system-health calendar is paused before the repair obligation exists
      And each node has a distinct mounted control-plane certificate whose URI SAN binds its fixed voter UUID to the common cluster trust
      And node A's maintenance-time signer is ten minutes fast while B and C remain coherent within one second
      And ordinary Ratis leadership transfer makes A the sole leader-ready discovery node in a recorded committed term
      And current consensus generation 24 for bucket "ep10-health-signed-time" and key "evidence/2026/calendar-signed-time-fence.bin" names immutable whole-object artifact "whole-health-signed-time-24" on A, B, and C with the exact 134-byte fixture facts
      But that artifact is missing only from B while A and C retain checksum-valid copies
      And repair execution on B is paused before any claim can be proposed
      And A's discovery checkpoint is armed after its missing-target probe and before repair ensure
      When all three lifecycle owners resume for their next independently scheduled UTC calendar instant
      Then consensus grants A active discovery token f1 using fresh attestations from coherent voters B and C
      And the signed proof excludes A's valid but incoherent fast sample without trusting A's caller-local time
      And sanitized Admin evidence reports signed fixed-voter quorum, 2 selected signers, 3 presented attestations, bounded skew, and no certificate, signature, process session, or command payload
      When the lifecycle-owned hard deadline passes before A's discovery checkpoint is released
      Then the coordinator cancels the page and token f1 remains active but expired without a repair job, renewal, or replacement
      When the checkpoint is released only after cancellation
      Then the cancelled token-f1 page creates no repair job and cannot complete itself
      When the next independently scheduled page is admitted in the same committed term and process session
      Then ordinary acquisition reports "EXPIRED_RECOVERY_REQUIRED"
      And explicit recovery succeeds only after fresh coherent B-and-C attestations bind the exact expired token, later due identity, owner, process session, term, and finite deadline
      And consensus commits monotonic token f2 with acquisition outcome "RECLAIMED_EXPIRED"
      And the recovered page commits exactly one deduplicated READY repair job for B before completing token f2
      When repair execution on B resumes
      Then B durably publishes and verifies the exact artifact before consensus completion "SUCCEEDED"
      When node C stops and A and B retain control quorum
      And the S3 client sends GetObject for the signed-time bucket and key to B
      Then the response body is byte-for-byte equal to the fixture with length 134, SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800", and ETag "1ae14a405348c337d00821e272868e71"
      And no S3 or Admin request signaled time attestation, discovery, recovery, repair dispatch, or lease acquisition

      @webclient
      Examples: Multi-node WebTestClient signed-time validation
        | validation_mode                      |
        | multi-node-webtestclient-signed-time |

      @awscli
      Examples: Multi-node AWS CLI signed-time validation
        | validation_mode                 |
        | multi-node-aws-cli-signed-time  |

  Rule: Cluster multipart expiry reclaims expired quorum-durable part payloads with consensus and signed-voter time
    This focused workflow extends ADR 0103 signed fixed-voter time to a second consumer: cluster multipart
    expiry. Expiry is decided only from committed consensus multipart state and a coherent fixed-voter
    signed-time majority, never from a caller-local clock. A leader-ready expiry page durably commits a
    terminal abort in consensus before retiring any quorum-durable part reference. Logical reference removal
    is not physical replica deletion: each actually removed local artifact file consumes one deletion unit
    from that node's shared health-cycle budget. Absence, failure, attempted deletion and logical retirement
    have separate outcomes. The fixed-node workflow must reach physical convergence after failure/recovery;
    a tombstone or an unreadable S3 key alone does not establish reclaimed storage.
    Eligibility uses the latest activity recomputed from committed upload state and a consensus-bound idle-age
    policy, strictly before authoritative signed time minus that age. A completed upload is never expired.
    Foreground UploadPart, UploadPartCopy, CompleteMultipartUpload, and AbortMultipartUpload use process-local
    non-waiting admission plus consensus revision fencing across nodes; no distributed mutex is implied.
    Enumeration is bounded before control-plane encoding and decoding, including parts within one upload.
    This slice adds no renewable claim, cross-owner same-term takeover, dynamic trust, EC cleanup authority,
    cluster-wide shared deletion pool, S3 versioning or general object-history retention policy.

    @REQ-CLUSTER-057 @functional-requirement @non-functional-requirement @multipart @terminal-state @consensus @s3-api @webclient-required @awscli-required @real-process-required @implemented-and-validated @terminal-listparts
    Scenario Outline: An aborted cluster multipart upload never exposes retained part metadata
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-057"
      And clean fixed cluster nodes A, B, and C run with the declared UUIDs, ports, roots, and three-voter bootstrap manifest
      And bucket "ep10-cluster-multipart-expiry" has a consensus-committed bucket generation
      And fixture "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin" has length 134 and SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800"
      When the S3 client initiates multipart upload for key "exports/2026/aborted-ledger.bin" through node A
      And the S3 client uploads fixture "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin" with length 134, SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800", and MD5 ETag "1ae14a405348c337d00821e272868e71" as part 1 through node B
      Then ListParts through node C reports part 1 with size 134 and the fixture ETag
      When the S3 client aborts that multipart upload through node A
      Then ListParts through nodes A, B, and C returns S3 "NoSuchUpload" without the retained part ETag, size, or payload
      And each node has durably removed 1 exact tombstoned part artifact and reports 1 local successful deletion across pages capped at two per cycle

      @webclient
      Examples: Aborted multipart visibility through WebTestClient
        | validation_mode        |
        | multi-node-webtestclient |

      @awscli
      Examples: Aborted multipart visibility through AWS CLI
        | validation_mode   |
        | multi-node-aws-cli |

    @REQ-CLUSTER-057 @functional-requirement @non-functional-requirement @multipart @expiry @consensus @security @calendarization @request-isolation @admin-api @s3-api @webclient-required @awscli-required @real-process-required @implemented-and-validated @signed-expiry-visibility
    Scenario Outline: A calendar-expired multipart upload becomes terminal only after signed-voter time
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-057"
      And clean fixed cluster nodes A, B, and C run as three isolated JVMs with separate persistent roots, real Ratis networking, and UUID-bound mTLS replica networking
      And each lifecycle owner uses a one-second UTC calendar and a two-second non-renewable maximum cycle duration
      And every system-health calendar is paused before the multipart obligation exists
      And each node has a distinct mounted control-plane certificate whose URI SAN binds its fixed voter UUID to the common cluster trust
      And node A's maintenance-time signer is ten minutes fast while B and C remain coherent within one second
      And ordinary Ratis leadership transfer makes A the sole leader-ready discovery node in a recorded committed term
      And bucket "ep10-cluster-multipart-expiry" has a consensus-committed bucket generation
      And fixture "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin" has length 134 and SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800"
      When an Admin API client commits multipart expiry policy version 1 with an idle age of exactly ten seconds through node A
      Then nodes B and C report the same committed policy version, idle age, and digest without exposing object keys or payloads
      When the S3 client initiates multipart upload for key "exports/2026/calendar-expired-ledger.bin" through node A
      And the S3 client uploads fixture "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin" with length 134, SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800", and MD5 ETag "1ae14a405348c337d00821e272868e71" as part 1 through node B
      And the S3 client uploads fixture "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin" with length 134, SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800", and MD5 ETag "1ae14a405348c337d00821e272868e71" as part 2 through node C
      And the S3 client uploads fixture "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin" with length 134, SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800", and MD5 ETag "1ae14a405348c337d00821e272868e71" as part 3 through node A
      Then ListParts through node C reports part 1 with size 134 and the fixture ETag
      And ListParts through node C reports part 2 with size 134 and the fixture ETag
      And ListParts through node C reports part 3 with size 134 and the fixture ETag
      When all three lifecycle owners resume for their next independently scheduled UTC calendar instant
      Then the committed expiry result reports a fresh signed B-and-C quorum and excludes A's ten-minute-fast sample
      And after the committed parts have been idle for strictly more than ten seconds, ListParts through nodes A, B, and C returns S3 "NoSuchUpload" without retained part ETags, sizes, or payload
      And each node has durably removed 3 exact tombstoned part artifacts and reports 3 local successful deletions across pages capped at two per cycle

      @webclient
      Examples: Calendar expiry visibility through WebTestClient
        | validation_mode                          |
        | multi-node-webtestclient-multipart-expiry |

      @awscli
      Examples: Calendar expiry visibility through AWS CLI
        | validation_mode                     |
        | multi-node-aws-cli-multipart-expiry  |

    @REQ-CLUSTER-057 @functional-requirement @non-functional-requirement @multipart @expiry @durability @restart-safety @consensus @fencing @deadline @security @calendarization @request-isolation @admin-api @webclient-required @awscli-required @real-process-required @implemented-and-validated
    Scenario Outline: Expired cluster multipart part payloads are reclaimed only after consensus abort and signed-voter time
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-057"
      And clean fixed cluster nodes A, B, and C run as three isolated JVMs with separate persistent roots, real Ratis networking, and UUID-bound mTLS replica networking
      And each lifecycle owner uses a one-second UTC calendar and a two-second non-renewable maximum cycle duration
      And every system-health calendar is paused before the multipart obligation exists
      And each node has a distinct mounted control-plane certificate whose URI SAN binds its fixed voter UUID to the common cluster trust
      And node A's maintenance-time signer is ten minutes fast while B and C remain coherent within one second
      And the agreed test expiry policy is 10 seconds of inactivity while the production default remains seven days
      And generated fixture "target/test-fixtures/ep10/multipart-expiry-part-5m.bin" contains 5242880 bytes defined by byte formula "(absoluteOffset * 31 + 17) & 0xff", SHA-256 "7a08184abed2d0db04944fbd5acc5652f5f52e604c02d525edb74a955bb0731b", and MD5/ETag "4f6667657e4a06f77b553f9e5ebf3744"
      And real S3 UploadPart requests in bucket "ep10-cluster-multipart-expiry" prepare these PLAIN multipart obligations using "target/test-fixtures/ep10/multipart-expiry-part-5m.bin":
        | upload alias   | object key                         | committed parts | initial condition                         |
        | expired-ledger | exports/2026/expired-ledger.bin     | 2               | older than the agreed idle age             |
        | expired-index  | exports/2026/expired-index.bin      | 2               | older than the agreed idle age             |
        | young-ledger   | exports/2026/young-ledger.bin       | 1               | younger than the agreed idle age           |
        | completed      | exports/2026/completed-ledger.bin   | 1               | completed object, regardless of old activity |
      And the four initially expired-upload parts have exact committed artifact replicas beneath the distinct A, B and C object roots
      And S3 clients keep "young-ledger" active within the idle age throughout the observation without initiating maintenance
      And each node offers at most 2 actual artifact deletions per shared health cycle across every upload and provider
      And the expiry query admits at most 64 examined records and 65536 encoded bytes per response while the complete page, decoded records, queued work and copies retain at most 4194304 bytes
      And one foreground UploadPart on a different ingress node holds admission for "expired-ledger" and subsequently commits part number 3 with newer activity before the expiry CAS
      Then stale-revision, legacy caller-supplied-activity, wrong-policy and completed-upload expiry proposals are rejected without changing committed multipart authority or part artifact bytes
      And the next page treats the refreshed upload and "young-ledger" as current until their actual committed activity is strictly older than signed authoritative time minus the agreed age
      And no process-local fence is reported as a cross-node mutex or as proof that cancelled I/O has terminated
      And all five current parts of the two expired uploads have exact replicas on A, B and C before retirement
      When all three lifecycle owners resume for their next independently scheduled UTC calendar instant
      And only the two expired uploads become eligible and the leader commits their abort and logical part-reference retirements
      Then a fresh coherent B-and-C proof supplies authoritative time without accepting A's ten-minute-fast observation
      And Admin evidence distinguishes committed aborts and logical retirements from physical artifact deletions and reports persisted continuation
      And no control-plane response first aggregates all uploads or all parts and then slices the result
      When the expiry leader exits after committed retirement while a target node retains undeleted replica files and one admitted local deletion fails
      Then other live nodes remain within their own remaining deletion budgets and report failure separately from absence
      And no cancelled or failed page reports its unconfirmed side effects as successful physical reclamation
      When a later-term leader and the restarted target resume from their distinct persistent roots through real mTLS listeners
      Then bounded calendar pages resume the exact committed retirement obligations without skipping the stopped upload or deleting a current generation
      And each successfully removed local artifact file consumes one unit on that node, shared across uploads and other health providers, while already-missing files consume zero
      And cumulative successful deletion receipts and filesystem inspection agree on all 15 expired-upload replica artifact files being absent after recovery
      And S3 ListParts for the expired uploads returns NoSuchUpload through every ingress node while "young-ledger" remains usable and GetObject for the completed object remains byte-exact
      And sanitized Admin results expose records, bytes, logical retirements, actual deletions, absence, failures, stop reason and continuation without certificate, signature, process session or command payload
      And no S3 or Admin request signaled time attestation, expiry, physical reclaim or continuation dispatch

      @webclient
      Examples: Multi-node WebTestClient multipart-expiry validation
        | validation_mode                          |
        | multi-node-webtestclient-multipart-expiry |

      @awscli
      Examples: Multi-node AWS CLI multipart-expiry validation
        | validation_mode                     |
        | multi-node-aws-cli-multipart-expiry  |

  Rule: Clustered S3 GET reconstructs the current fixed EC 4+2 generation from authoritative survivors

    @REQ-CLUSTER-030 @functional-requirement @non-functional-requirement @s3-api @erasure-coding @read-availability @integrity @streaming @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: GET through another node returns the exact current one-stripe EC object after one shard becomes unavailable
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-030"
      And clean fixed cluster nodes A, B, and C run with the declared UUIDs, ports, roots, and three-voter bootstrap manifest
      And generated fixture "target/test-fixtures/ep10/ec-read-one-stripe-4m.bin" contains 4194304 bytes defined by byte formula "(absoluteOffset * 31 + 17) & 0xff", SHA-256 "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45", and MD5/ETag "6571ec0aad63dcd09f50e76da3cb20cd"
      And bucket "ep10-ec-read-archive" contains key "evidence/2026/ec/read-one-stripe.bin" as current generation 11 with one 4 MiB logical stripe and six 1 MiB schema-3 shards produced from that fixture
      And the committed EC_4_2 reference assigns A="0,3", B="1,4", and C="2,5" with exact shard lengths, SHA-256 values, and transport-neutral node locations
      But committed shard 0 on A is unavailable before the read begins
      When the S3 client sends GetObject for that bucket and key to node B
      Then B resolves only the current consensus generation and collects exactly four distinct committed checksum-valid survivors from their named locations
      And survivor transfer uses bounded grpc-java/mTLS frames while reconstruction uses the fixed bounded EC worker outside Ratis
      And the response streams exactly 4194304 logical bytes with SHA-256 "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45" and ETag "6571ec0aad63dcd09f50e76da3cb20cd"
      And no payload byte, inferred shard ordering, whole-object fallback, alternate internal object API, or uncommitted location enters the read
      And successful reconstruction does not by itself claim that the unavailable shard was repaired or replaced

      @webclient
      Examples: Clustered EC WebTestClient read validation
        | validation_mode          |
        | multi-node-webtestclient |

      @awscli
      Examples: Clustered EC AWS CLI read validation
        | validation_mode     |
        | multi-node-aws-cli  |

    @REQ-CLUSTER-030 @functional-requirement @non-functional-requirement @s3-api @erasure-coding @integrity @failure-handling @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: GET fails without a partial success when fewer than four committed survivors are valid
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-030"
      And clean fixed cluster nodes A, B, and C run with the declared UUIDs, ports, roots, and three-voter bootstrap manifest
      And generated fixture "target/test-fixtures/ep10/ec-read-one-stripe-4m.bin" contains 4194304 bytes defined by byte formula "(absoluteOffset * 31 + 17) & 0xff", SHA-256 "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45", and MD5/ETag "6571ec0aad63dcd09f50e76da3cb20cd"
      And current generation 12 for bucket "ep10-ec-read-archive" and key "evidence/2026/ec/insufficient-survivors.bin" is a fixed one-stripe EC_4_2 reference
      And an EXPECT_BLOCKED deterministic plan makes exactly three committed shards unavailable before survivor collection
      When the S3 client sends GetObject through node C
      Then fewer than four checksum-valid committed survivors prevent reconstruction
      And the request fails with an integrity or availability outcome without a successful 200 object body, padded output, mixed generation, whole-object fallback, or reference rewrite
      And fault evidence contains no payload, key, filesystem path, credential, certificate, or free-form exception
      And a later read can succeed only after separately validated consensus-owned shard repair restores sufficient current survivors

      @webclient
      Examples: Insufficient-survivor WebTestClient validation
        | validation_mode          |
        | multi-node-webtestclient |

      @awscli
      Examples: Insufficient-survivor AWS CLI validation
        | validation_mode     |
        | multi-node-aws-cli  |

  Rule: Clustered S3 GET reconstructs one representative current parameterized EC 3+4 generation

    @REQ-CLUSTER-036 @functional-requirement @non-functional-requirement @s3-api @erasure-coding @parameterized-geometry @read-availability @integrity @streaming @consistency @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: GET returns the exact current EC 3+4 object from exactly three canonical survivors
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-036"
      And clean fixed cluster nodes A, B, and C run with the declared UUIDs, ports, roots, and three-voter bootstrap manifest
      And generated fixture "target/test-fixtures/ep10/ec-read-parameterized-one-stripe-3m.bin" contains exactly 3145728 bytes defined by byte formula "(absoluteOffset * 31 + 17) & 0xff", SHA-256 "54b6f4536052513c9a4f6aee7b74bfeb9d86c302b4770bc715b87fa96d9f61c3", and MD5/ETag "2b3b5747f773869f340a72bf78648286"
      And the authoritative current reference for bucket "ep10-ec-read-archive" and key "evidence/2026/ec/read-parameterized-3-plus-4.bin" is generation 16, operation "publish-ec-3-4-read-g16", layout "EC_PARAMETERIZED", geometry "EC_3_4" with k=3 and m=4, logical length 3145728, that object SHA-256 and ETag, topology epoch "topology-34", and policy epoch "policy-34"
      And its seven committed schema-3 shard identities belong only to stripe 0, each has stored length 1048576, and the three data shards cover inclusive logical byte range 0-3145727
      And those identities retain exact shard index, data or parity role, artifact, logical data length, SHA-256, and transport-neutral named location with A="0,3,6", B="1,4", and C="2,5"
      But committed shard 0 on A is unavailable before survivor collection
      When the S3 client sends GetObject for that bucket and key to node B without a Range header
      Then B validates the complete authoritative current reference without inferring geometry from the seven candidates
      And B visits candidates in committed stripe and shard order, accepts exactly the three distinct checksum-valid named survivors 1, 2, and 3, and does not read a fourth survivor
      And local filesystem and bounded grpc-java/mTLS reads accept only each survivor's committed artifact, location, length, checksum, stripe, shard index, role, and EC 3+4 geometry
      And the existing dedicated one-worker and four-queue GF(256) scheduler reconstructs exactly 3145728 logical bytes outside Ratis
      And B revalidates the complete unchanged generation 16 reference before survivor collection, around every candidate read, before reconstruction, and before releasing the verified result
      And complete logical SHA-256 verification finishes before any successful S3 body is released
      And the response has Content-Length 3145728, ETag "2b3b5747f773869f340a72bf78648286", Content-Type "application/octet-stream", and no Content-Range header
      And the response body is byte-for-byte equal to the fixture in exactly 48 ordered output frames of 65536 bytes
      And no payload byte enters Ratis and no whole-object fallback or alternate internal object API is used
      And the read creates no repair job, staged or published replacement, reference rewrite, retirement, tombstone, deletion authorization, or other authority mutation
      And generation 16, its EC 3+4 geometry, seven shard facts, and named locations remain unchanged

      @webclient
      Examples: Parameterized EC WebTestClient read validation
        | validation_mode          |
        | multi-node-webtestclient |

      @awscli
      Examples: Parameterized EC AWS CLI read validation
        | validation_mode     |
        | multi-node-aws-cli  |

    @REQ-CLUSTER-036 @functional-requirement @non-functional-requirement @s3-api @erasure-coding @parameterized-geometry @integrity @consistency @failure-handling @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: GET fails closed when canonical candidate evidence leaves fewer than k valid survivors
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-036"
      And clean fixed cluster nodes A, B, and C run with the declared UUIDs, ports, roots, and three-voter bootstrap manifest
      And current generation 17 for bucket "ep10-ec-read-archive" and key "evidence/2026/ec/reject-parameterized-evidence.bin" has the same complete EC_PARAMETERIZED EC 3+4 object, epoch, metadata, and seven-shard authority facts as generation 16
      And a deterministic candidate plan makes shard 0 unavailable, accepts checksum-valid committed shard 1 from B, presents shard 2 from stale generation 16, corrupts shard 3 while preserving its length, presents shard 1 again for shard 4, presents shard 5 from A instead of its named location C, and labels shard 6 as EC 4+3 instead of EC 3+4
      When the S3 client sends GetObject for that bucket and key to node C
      Then unavailable, stale, corrupt, duplicate, wrong-location, and mixed-geometry evidence is rejected independently and never counted as authoritative
      And exactly one distinct canonical survivor is accepted, which is fewer than committed k=3
      And reconstruction is not invoked and the threshold is not lowered or supplemented with uncommitted evidence
      And the request fails with an S3-compatible integrity or availability outcome without a successful object body, response file, padded bytes, or partial success
      And neither validation mode retains any emitted bytes as a successful 3145728-byte download
      And no mixed generation, mixed geometry, whole-object fallback, alternate object API, or locally inferred location enters the result
      And fault evidence contains no payload, key, filesystem path, credential, certificate, or free-form exception
      And no repair, replacement, reference change, retirement, tombstone, deletion, or other authority mutation occurs
      And generation 17 and every committed reference fact remain unchanged

      @webclient
      Examples: Rejected parameterized evidence through WebTestClient
        | validation_mode          |
        | multi-node-webtestclient |

      @awscli
      Examples: Rejected parameterized evidence through AWS CLI
        | validation_mode     |
        | multi-node-aws-cli  |

    @REQ-CLUSTER-036 @functional-requirement @non-functional-requirement @s3-api @erasure-coding @parameterized-geometry @consistency @fencing @integrity @failure-handling @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: A complete current-reference change fences every in-progress parameterized GET
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-036"
      And clean fixed cluster nodes A, B, and C run with the declared UUIDs, ports, roots, and three-voter bootstrap manifest
      And each independent attempt begins with authoritative generation 18 for bucket "ep10-ec-read-archive" and key "evidence/2026/ec/fenced-parameterized-read.bin" using the exact EC 3+4 fixture and complete reference facts
      And for each independent attempt a deterministic reference-change plan legally consensus-commits one complete generation 19 reference whose generation and operation change and whose artifact and checksum identities change only where supported by the prepared reference, while geometry "EC_3_4", named locations A="0,3,6", B="1,4", and C="2,5", topology epoch "topology-34", and policy epoch "policy-34" remain unchanged at the required fence:
        | independent attempt | reference-change point                              |
        | 1                   | before survivor collection                          |
        | 2                   | around a candidate read                             |
        | 3                   | after three survivors and before reconstruction     |
        | 4                   | after logical verification and before S3 body release |
      When the S3 client executes each independent GetObject through node B
      Then complete equality with the generation 18 snapshot is revalidated at every listed fence by comparing every reference field, including generation, operation, artifacts, checksums, the unchanged EC 3+4 geometry, all seven unchanged named locations, unchanged topology epoch "topology-34", and unchanged policy epoch "policy-34", rather than comparing only generation
      And each changed reference fences its attempt without combining generation 18 evidence with generation 19 authority
      And none of the four attempts returns or retains a successful or partial 3145728-byte body
      And no attempt retries with a locally cached reference, whole-object fallback, alternate geometry, or uncommitted location
      And no read attempt repairs, replaces, republishes, retires, tombstones, deletes, or otherwise mutates authority
      And generation 19 remains the sole authoritative current reference after each failed attempt

      @webclient
      Examples: Reference-change fencing through WebTestClient
        | validation_mode          |
        | multi-node-webtestclient |

      @awscli
      Examples: Reference-change fencing through AWS CLI
        | validation_mode     |
        | multi-node-aws-cli  |

    @REQ-CLUSTER-036 @functional-requirement @non-functional-requirement @s3-api @erasure-coding @parameterized-geometry @restart-safety @compatibility @integrity @lifecycle-boundary @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: Restart restores parameterized reads without changing historical fixed EC 4+2 behavior or lifecycle gates
      Given validation mode "<validation_mode>" is selected for requirement "REQ-CLUSTER-036"
      And current generation 20 stores the exact 3145728-byte fixture as one authoritative schema-3 stripe with layout "EC_PARAMETERIZED", geometry "EC_3_4", k=3, m=4, seven 1048576-byte shard facts, logical byte range 0-3145727, topology epoch "topology-34", and policy epoch "policy-34"
      And historical fixed EC 4+2 generation 11 from REQ-CLUSTER-030 coexists without translation, reference rewrite, or changed shard bytes
      When nodes A, B, and C stop, discard process memory, and restart from their original non-empty identity, Ratis, and object roots with seed order "C,A,B"
      Then Ratis restores generation 20 with the exact operation, artifact, logical length, object checksum, metadata, geometry, epochs, seven shard identities, and named locations
      And Ratis separately restores historical generation 11 with its original "EC_4_2" command and reference encoding
      When the S3 client sends GetObject for the EC 3+4 key through node C
      Then exactly three canonical distinct checksum-valid committed survivors reconstruct the byte-exact 3145728-byte fixture
      And the full-object response has Content-Length 3145728, ETag "2b3b5747f773869f340a72bf78648286", Content-Type "application/octet-stream", no Content-Range header, SHA-256 "54b6f4536052513c9a4f6aee7b74bfeb9d86c302b4770bc715b87fa96d9f61c3", and exactly 48 ordered output frames of 65536 bytes
      When the S3 client sends GetObject for the historical fixed EC 4+2 key through node B
      Then REQ-CLUSTER-030 still selects exactly four authoritative survivors and returns its unchanged exact bytes, headers, and ETag
      And neither reference is translated to the other layout or assigned a different reconstruction codec
      And both successful reads leave their reference generations, shard facts, and locations unchanged without repair or another authority mutation
      And only the REQ-CLUSTER-037 request-scoped one-stripe EC 3+4 exact two-shard swap is enabled; broader rebalance and parameterized retirement, tombstone, deletion, and cleanup remain disabled and separately later
      And this representative EC 3+4 read does not enable wider geometries, multi-stripe reads, wider membership, scale, or production-readiness claims

      @webclient
      Examples: Parameterized and fixed EC restart validation through WebTestClient
        | validation_mode                  |
        | multi-node-webtestclient-restart |

      @awscli
      Examples: Parameterized and fixed EC restart validation through AWS CLI
        | validation_mode             |
        | multi-node-aws-cli-restart  |

  Rule: Broader S3 transfer semantics remain explicit backlog

    @REQ-CLUSTER-006 @functional-requirement @multipart @later-slice @not-implemented
    Scenario: Multipart upload is not implied by the first whole-object cluster slice
      Given the fixed three-node profile implements only unconditional single-part whole-object PutObject
      When a client requests multipart initiation, part upload, completion, abort, or multipart-state failover
      Then EP-10 reports clustered multipart behavior as "not implemented"
      And no single-node multipart behavior is cited as multi-node validation

    @REQ-CLUSTER-007 @functional-requirement @broader-s3-compatibility @later-slice @not-implemented
    Scenario: Conditional versioned and chunked cluster writes remain outside the first slice
      Given the first slice covers only unconditional CreateBucket, PutObject, and whole-object GetObject
      When cluster status is reported
      Then conditional writes, S3 versioning, chunked-object transfer, and broader S3 compatibility are listed as later work
      And none is inferred from the first-slice acceptance proof
