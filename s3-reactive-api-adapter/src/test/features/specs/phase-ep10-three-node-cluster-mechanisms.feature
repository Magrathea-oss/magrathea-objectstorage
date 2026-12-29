@spec @phase-ep10 @cluster @multi-node @internal-api
Ability: Execute a bounded and durable fixed three-node control and replica mechanism behind the S3 boundary
  Maintainers need a narrow internal mechanism for the first EP-10 slice so that A, B, and C can order
  bucket and object-reference generations, transfer whole-object replicas directly, and recover persisted
  state without contaminating the pure domain or creating a second object API.

  This feature specifies internal mechanism evidence. It complements, but cannot replace, the shared S3
  Business Need in "requirements/phase-ep10-three-node-s3-cluster.feature". No gRPC or Ratis endpoint is a
  supported client endpoint. The implemented-and-validated mechanism scope includes the fixed first slice
  covered by REQ-CLUSTER-008 through REQ-CLUSTER-013, the repository-rooted architecture contract covered by
  REQ-CLUSTER-014, the bounded repair scopes covered by REQ-CLUSTER-021 through REQ-CLUSTER-026, and bounded
  periodic current-reference anti-entropy covered by REQ-CLUSTER-027, fixed EC publication/healing covered by
  REQ-CLUSTER-015 and REQ-CLUSTER-029, one bounded fixed-EC two-shard rebalance covered by
  REQ-CLUSTER-031, consensus-fenced cleanup of its exact old sources covered by REQ-CLUSTER-032,
  and parameterized geometry, publication, and representative EC 3+4 healing covered by
  REQ-CLUSTER-033 through REQ-CLUSTER-035. Representative clustered S3 EC 3+4 reads are covered by
  shared Business Need REQ-CLUSTER-036, and REQ-CLUSTER-037 below provides implemented-and-validated
  mechanism evidence for one bounded request-scoped one-stripe EC 3+4 exact two-shard swap.
  Implemented-and-validated REQ-CLUSTER-038 below provides non-destructive retirement of exactly that
  swap's old shard-0/A and shard-1/B artifact-location pairs. Implemented-and-validated REQ-CLUSTER-039
  separately provides version-isolated target-local cleanup for only those two identity-V2 records.
  For REQ-CLUSTER-014 only, the focused internal Ability gate parses Maven dependencies, tracked production Java
  through JDK ASTs, and the versioned proto3 contract; executes "scripts/check-module-layering.sh"; and fails
  closed for missing, unreadable, empty, or malformed inputs with exact paths and protected-input hash
  preservation. This internal architecture validation mode is the requirement's only agreed mode;
  REQ-CLUSTER-014 is not S3 behavior and does not require WebTestClient or AWS CLI validation. It proves source
  and build boundaries without claiming runtime side effects or broad healing. For REQ-CLUSTER-024 only, the
  focused internal Ability gate validates
  all seven named real-data-path interruption points with independent B-JVM crash and restart from real
  persisted Ratis voter state, actual grpc-java mTLS reads from source C, FileLocalArtifactStore staging,
  publication, and filesystem inspection, snapshot-write interruption, withheld completion replies,
  exact-target no-recopy reconciliation, stale-token fencing, and live A-to-C leader transfer. That internal
  Ability validation mode is the requirement's only agreed mode; REQ-CLUSTER-024 is not S3 behavior and does
  not require WebTestClient or AWS CLI validation. These bounded mechanism gates do not mark the whole EP-10
  backlog complete and exclude broad or legacy garbage collection, scheduled or capacity-driven broad rebalance,
  anti-entropy beyond fixed A/B/C current-reference obligations, dynamic membership, multi-stripe EC behavior,
  parameterized healing or reads beyond representative EC 3+4, retirement beyond the exact
  REQ-CLUSTER-038 pair boundary, and cleanup beyond the exact REQ-CLUSTER-039 two-pair boundary.
  REQ-CLUSTER-038 is implemented-and-validated only within its non-destructive retirement scope;
  REQ-CLUSTER-039 separately implements and validates exact version-2 claim, authorization, token,
  deletion, and target-local worker cleanup for those two records without implying broad garbage collection.

  Fixed node configuration:
    | node | stable UUID                          | Ratis address   | replica address | identity root                              | Ratis root                           | object root                            | temporary root                          | runtime root                          |
    | A    | 11111111-1111-4111-8111-111111111111 | 127.0.0.1:19801 | 127.0.0.1:19901 | target/ep10/three-node/node-a/identity     | target/ep10/three-node/node-a/ratis | target/ep10/three-node/node-a/objects | target/ep10/three-node/node-a/temporary | target/ep10/three-node/node-a/runtime |
    | B    | 22222222-2222-4222-8222-222222222222 | 127.0.0.1:19802 | 127.0.0.1:19902 | target/ep10/three-node/node-b/identity     | target/ep10/three-node/node-b/ratis | target/ep10/three-node/node-b/objects | target/ep10/three-node/node-b/temporary | target/ep10/three-node/node-b/runtime |
    | C    | 33333333-3333-4333-8333-333333333333 | 127.0.0.1:19803 | 127.0.0.1:19903 | target/ep10/three-node/node-c/identity     | target/ep10/three-node/node-c/ratis | target/ep10/three-node/node-c/objects | target/ep10/three-node/node-c/temporary | target/ep10/three-node/node-c/runtime |

  The internal transport test fixture "target/ep10/fixtures/grpc-three-frames.bin" is deterministically
  generated as 196625 bytes where byte at zero-based offset i is i modulo 251. Its SHA-256 is
  "4bb7439bc39bc2d0e3d6a915d7c81e38250a9c5bb320a94a19a95bba0d5fe40a".

  Rule: Fixed bootstrap creates three stable voters without pretending to support membership changes

    @REQ-CLUSTER-008 @functional-requirement @non-functional-requirement @bootstrap @node-identity @consensus @restart-safety @implemented-and-validated
    Scenario: A B and C recover one fixed three-voter group from stable identities
      Given each clean identity root is initialized once with its declared stable UUID
      And each node receives the identical bootstrap manifest containing A, B, and C with their UUIDs and Ratis addresses
      When all three nodes start the fixed cluster profile
      Then one Ratis group contains exactly A, B, and C as voters
      And seed order, hostname, process ID, and certificate serial number are not node identity
      And each node persists consensus log, snapshot, term, vote, and applied state beneath its own Ratis root
      When all nodes stop and restart from the same non-empty roots with seed order "C,A,B"
      Then their stable UUIDs, voter set, committed bucket generations, and committed object-reference generations are recovered
      And bootstrap configuration does not silently rewrite persisted Ratis or identity state

  Rule: The control log orders references while direct transfer owns data volume

    @REQ-CLUSTER-009 @functional-requirement @non-functional-requirement @consistency @durability @integrity @write-ordering @direct-transfer @implemented-and-validated
    Scenario: A whole-object reference is appended only after W=2 valid durable acknowledgements
      Given operation "put-ep10-first-quorum-object-001" resolves a committed membership, topology epoch "topology-1", policy epoch "policy-1", and current object generation
      And PA-6 selects A, B, and C exactly once for policy N=3/W=2
      And the 134-byte fixture has SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800"
      When coordinator A streams immutable bytes directly to the selected replica services
      Then each receiver stages an unpublished artifact beneath its temporary root
      And each durable acknowledgement is idempotently bound to operation ID, artifact ID, node UUID, length, checksum, topology epoch, and policy epoch
      And cancelled, expired, stale-epoch, checksum-invalid, length-invalid, or non-durable responses do not count toward W=2
      And the payload is absent from Ratis log entries and snapshots
      When 2 checksum-valid durable acknowledgements have been collected and fencing is revalidated
      Then exactly one object-reference generation naming only verified immutable artifacts is proposed and consensus committed
      And the S3 success signal is permitted only after that reference commit
      But before W=2, no object-reference proposal or S3 success signal is permitted

    @REQ-CLUSTER-010 @functional-requirement @non-functional-requirement @consistency @split-brain-safety @no-degraded-writes @failure-handling @implemented-and-validated
    Scenario Outline: Failure before reference commit leaves no authoritative generation
      Given operation "put-ep10-failure-001" uses fixed policy N=3/W=2
      And failure condition "<failure>" occurs
      When the write coordinator evaluates publication
      Then the operation ends as "write-failed-not-published"
      And no successful S3 signal or reduced-durability publication is permitted
      And no authoritative object-reference generation is committed
      And any already durable staged artifact remains unreachable and is not deleted by an unfenced in-memory task

      Examples:
        | failure |
        | only one checksum-valid durable acknowledgement is available |
        | two durable acknowledgements exist but only one Ratis voter is available |
        | a replica stream is cancelled before durable acknowledgement |
        | a replica deadline expires before durable acknowledgement |
        | a receiver computes a different length or SHA-256 |
        | coordinator A uses a stale topology or policy epoch |

  Rule: Consensus multipart metadata is CAS-fenced, replay-safe, terminal, and restart durable

    @REQ-CLUSTER-053 @functional-requirement @non-functional-requirement @multipart @consensus @cas @idempotency @snapshot @restart-safety @component-spec-required @implemented-and-validated
    Scenario: Multipart transition races and exact replays preserve one terminal session generation
      Given a fixed A/B/C Ratis quorum and active multipart upload "upload-cas-053" at revision 1 with no parts
      When two distinct revision-1 proposals concurrently add different part 1 ETags
      Then exactly one revision-2 state is committed and the losing proposal is rejected as stale
      And replaying the exact winning command returns that same revision-2 state without another transition
      When the winner is completed at revision 3 and a different later part or abort transition is proposed
      Then the completed session remains terminal at revision 3 and every later mutation is rejected
      When all voters write snapshot version 8 and restart from their isolated roots
      Then upload "upload-cas-053" restores with the exact winning part, terminal state, and revision 3 on the quorum
      And no multipart payload bytes occur in the Ratis command, log, or snapshot

    @REQ-CLUSTER-057 @spec @functional-requirement @non-functional-requirement @multipart @consensus @bounded @pagination @implemented-and-validated @multipart-upload-page
    Scenario: Maintenance enumerates committed multipart uploads through bounded ordered pages
      Given a fixed A/B/C Ratis quorum commits active multipart uploads "upload-page-057-a", "upload-page-057-b", and "upload-page-057-c"
      When the maintenance reader requests multipart page one with limit 2 and no cursor
      Then page one contains "upload-page-057-a" and "upload-page-057-b" in ascending ID order, continues after "upload-page-057-b", is not terminal, and stays within 65536 encoded response bytes
      When it requests multipart page two with limit 2 exclusively after "upload-page-057-b"
      Then page two contains only "upload-page-057-c", identifies "upload-page-057-c" as its cursor, is terminal, and stays within 65536 encoded response bytes
      When the maintenance reader requests part page one for "upload-page-057-a" with limit 2 and no part cursor
      Then part page one contains parts 1 and 2, continues after part 2, is not terminal, and stays within 65536 encoded response bytes
      When it requests part page two for "upload-page-057-a" with limit 2 exclusively after part 2
      Then part page two contains only part 3, is terminal, and stays within 65536 encoded response bytes
      And requests above the multipart upload or part-page hard limit are rejected before control-plane enumeration

  Rule: Consensus multipart expiry fences, verifies signed time, and durably aborts before reclaim authority
    This historical mechanism validates the supplied activity and signed-time admission exercised below.
    It does not validate the complete Business Need's configured idle age, recomputation of committed
    activity, completed-upload protection, physical replica deletion or bounded namespace enumeration.

    @REQ-CLUSTER-057 @spec @functional-requirement @non-functional-requirement @multipart @expiry @consensus @fencing @deadline @security @mtls @restart-safety @component-spec-required @implemented-and-validated
    Scenario: A later due expiry claim fails closed on a fenced upload and stale or invalid signed proof
      Given a fixed A/B/C Ratis quorum and an active multipart upload "upload-expiry-057" initiated at revision 1 with two parts committed at revision 2 and latest committed activity strictly older than the signed-voter cutoff
      When a leader-ready expiry claim proposes terminal abort with a coherent B-and-C signed proof
      Then consensus commits revision-3 aborted state and records sanitized signer/presented/skew evidence
      And replaying the exact expiry command returns the same aborted state without another transition
      When a different owner proposes the same expiry claim in the same term
      Then it fails closed with no terminal transition
      When an expiry claim arrives with an invalid, insufficient, or out-of-interval signed proof
      Then it returns UNTRUSTED_TIME and leaves the multipart authority unchanged
      When all voters write snapshot version 9 and restart from their isolated roots for the expiry claim
      Then the aborted multipart upload restores with terminal state and sanitized expiry evidence
      And no multipart payload bytes or private key occur in the Ratis command, log, or snapshot

  Rule: Consensus multipart expiry policy governs authoritative idle eligibility and protocol activation
    ADR 0107 binds the idle-age policy to consensus state and to the exact expiry command and proof.
    The new expiry command carries no caller-supplied activity: the state machine recomputes the
    latest committed activity and applies the strict cutoff against signed authoritative time.
    An absent policy disables the new expiry path with no local fallback. Historical version-1
    entries replay under frozen version-1 semantics and are never re-evaluated with today's clock
    or policy; a live version-1 command presented after activation is rejected without mutation.

    @REQ-CLUSTER-057 @spec @functional-requirement @non-functional-requirement @multipart @expiry @consensus @policy @replay-safety @young-upload-safety @restart-safety @component-spec-required @implemented-and-validated
    Scenario: A committed idle-age policy protects young and boundary uploads while stale claims fail closed
      Given a fixed A/B/C Ratis quorum with no multipart expiry policy committed
      And an active multipart upload "upload-idle-safety-young" with two committed parts at revision 2 whose latest committed activity is 1 second before the signed-voter observation
      When a leader-ready expiry claim for "upload-idle-safety-young" carries the intended policy version and digest with a coherent B-and-C signed proof
      Then the claim is rejected as POLICY_ABSENT without any lifecycle mutation and the upload remains active at revision 2
      When a historical version-1 expiry entry for "upload-idle-safety-v1" with two committed parts at revision 2 whose latest committed activity is 60 seconds before the signed-voter observation is committed with a coherent B-and-C signed proof
      And the operator commits idle-age policy version 1 with exactly 10 seconds through the consensus control plane
      And a leader-ready expiry claim for "upload-idle-safety-young" carries the matching policy version and digest with a coherent B-and-C signed proof
      Then consensus rejects the claim without any lifecycle mutation because the recomputed committed activity is not strictly older than signed authoritative time minus 10 seconds
      When a claim for "upload-idle-safety-young" carries a different policy version or digest
      Then consensus rejects it without any lifecycle mutation and the upload remains active at revision 2
      When an upload "upload-idle-safety-boundary" whose latest committed activity is exactly 10 seconds before the signed-voter observation is claimed with the committed policy
      And an upload "upload-idle-safety-old" whose latest committed activity is 11 seconds before the signed-voter observation is claimed with the committed policy
      And a completed upload "upload-idle-safety-done" whose final object is committed is claimed for expiry
      Then consensus rejects "upload-idle-safety-boundary" without mutation because the cutoff is strict
      And consensus durably aborts "upload-idle-safety-old" at revision 3
      And consensus rejects "upload-idle-safety-done" without mutation
      When a historical version-1 expiry entry is replayed after the policy exists
      Then it returns the exact committed version-1 result without re-evaluating activity against the new policy or clock
      And a live version-1 expiry command for "upload-idle-safety-young" presented after activation is rejected without mutation
      And every rejection and transition records a sanitized exact result that survives snapshot version 10 restore on all three nodes

  Rule: The leader-side expiry proposer follows the committed idle-age policy before cleanup admission

    The leader-side expiry task reads the consensus-committed idle-age policy at the start of each
    due cycle. With no committed policy the task performs no expiry proposal of any version and
    never touches the shared cleanup fence, because version-1 has no idle-age guarantee. With a
    committed policy the task recomputes the latest committed activity for every candidate, filters
    out uploads that are not strictly older than the agreed idle age before acquiring the cleanup
    fence, and proposes only version-2 claims carrying the committed policy version and digest.
    A young upload filtered out for idle-age is not reported as blocked by the fence even when a
    foreground lease is held, because the filter runs before the fence.

    @REQ-CLUSTER-057 @spec @functional-requirement @non-functional-requirement @multipart @expiry @policy @young-upload-safety @proposer-safety @implemented-and-validated
    Scenario: The leader-side expiry task follows the committed idle-age policy before touching the cleanup fence
      Given validation mode "real three-voter consensus multipart state, real cluster part-store key derivation, real object service over in-memory repositories, real process-local CAS cleanup fence, and leader-side task status inspection" is selected for the proposer policy slice of requirement "REQ-CLUSTER-057"
      And a fixed A/B/C Ratis quorum with the leader-side expiry task, a young multipart upload "expirypolicyyoung" whose latest committed activity is 1 second before the cycle, and an old multipart upload "expirypolicyold" whose latest committed activity is one hour before the cycle
      When the first due expiry cycle runs without any committed idle-age policy
      Then the task proposes no expiry command and both uploads remain active at revision 2 with all part objects intact
      When the operator commits idle-age policy version 1 with exactly 10 seconds through the consensus control plane
      And a foreground multipart lease holds the shared cleanup fence for "expirypolicyyoung"
      And the next due expiry cycle runs
      Then the task reports no blocked upload and no failure for this cycle because the young upload is filtered as not idle before the cleanup fence
      And "expirypolicyyoung" remains active at revision 2 with all part objects intact
      And "expirypolicyold" is durably aborted at revision 3 and its part objects are reclaimed

  Rule: Cluster multipart expiry reclaims one finite page of internal multipart part objects for consensus-aborted uploads

    This component uses in-memory object repositories. Its charged units are logical part-object
    removals, not physical replica files. The complete Business Need separately requires filesystem
    convergence and per-node physical-deletion accounting through real processes and listeners.
    Each reclaim page emits its final counters only after its logical removals finish.
    The expiry dispatcher releases its active-scan guard before delivering completion or failure.
    The system-health wrapper reads the provider's final status after the subscribed cycle completes,
    rather than capturing that status while assembling the reactive pipeline.
    The dispatcher proposes only version-2 claims carrying the consensus-committed idle-age policy,
    because version-1 claims have no idle-age guarantee.

    @REQ-CLUSTER-057 @spec @phase-ep10 @cluster @multi-node @internal-api @functional-requirement @non-functional-requirement @multipart @expiry @consensus @fencing @deadline @bounded @implemented-and-validated @bootstrap-component-spec-required
    Scenario: A consensus-aborted expired multipart upload reclaims one bounded page of logical part-reference retirements and continues in later cycles
      Given validation mode "real three-voter consensus multipart state, real cluster part-store key derivation, real object service over in-memory repositories, real process-local CAS cleanup fence, bounded page admission, and object inspection" is selected for the S3-side multipart expiry page slice of requirement "REQ-CLUSTER-057"
      And a fixed A/B/C Ratis quorum and active multipart uploads whose latest committed activity is one hour before the signed-voter cutoff:
        | upload id                   | internal part objects |
        | uploadexpiry057pagea       | 1                     |
        | uploadexpiry057pageb       | 2                     |
      And the leader-side expiry task enumerates committed multipart state through the control plane and acquires the shared non-waiting cleanup fence before branching to abort or reclaim
      And the operator commits idle-age policy version 1 with exactly 10 seconds before any due cycle
      When a foreground multipart lease holds the shared cleanup fence for "uploadexpiry057pagea" before the first due instant
      And the first due cycle runs with per-cycle record limit 3
      Then consensus durably aborts "uploadexpiry057pageb" at revision 3 before any logical part-reference retirement
      And the first page for "uploadexpiry057pageb" stops with stop reason "RECORD_LIMIT" and one logical reference retirement
      And the task reports "uploadexpiry057pagea" as blocked, performs no expiry or reclaim for it, and leaves its authority and part object unchanged
      When the foreground lease is released without signalling maintenance
      And the next due cycle runs with per-cycle record limit 5
      Then the next page for "uploadexpiry057pageb" reclaims its remaining part with one charged logical retirement and completes
      And the next cycle durably aborts "uploadexpiry057pagea" at revision 3 and reclaims its part object with one charged logical retirement
      And "uploadexpiry057pagea" and "uploadexpiry057pageb" report only the terminal aborted state with no readable part payloads
      And the component accounts for exactly the removed logical part objects without claiming physical replica deletion
      When a separate expired upload "uploadexpiry057paged" with 2 internal part objects is durably aborted by consensus outside the task cycles
      And its first reclaim page is attempted with per-cycle record limit one
      Then the page logically retires one part reference and stops with stop reason "RECORD_LIMIT"
      And its reclaim page is attempted after the cycle deadline has passed
      Then the page fails closed with stop reason "CYCLE_DEADLINE" and retains its remaining part object for a later cycle
      And the next page with an open deadline reclaims that remaining part object with one charged deletion
      When a fresh active upload "uploadexpiry057pagec" with one internal part object is presented to the reclaim store while still active
      Then it fails closed with "NOT_ABORTED" and deletes nothing

    @REQ-CLUSTER-057 @spec @phase-ep10 @cluster @multi-node @internal-api @functional-requirement @non-functional-requirement @multipart @expiry @failure-handling @filesystem @retry @component-spec-required @implemented-and-validated @bootstrap-component-spec-required
    Scenario: A missing part payload and a failed deletion remain distinct and retryable cleanup outcomes
      Given validation mode "real three-voter consensus multipart state, real cluster part-store key derivation, real object service over in-memory repositories, failure-injected deletion, bounded page admission, and object inspection" is selected for the S3-side multipart expiry page slice of requirement "REQ-CLUSTER-057"
      And a fixed A/B/C Ratis quorum is running for multipart expiry page cleanup
      And the operator commits idle-age policy version 1 with exactly 10 seconds before any due cycle
      When a separate expired upload "uploadexpiry057deleteaudit" with 3 internal part objects is durably aborted by consensus outside the task cycles
      And part 1 payload for "uploadexpiry057deleteaudit" is already absent
      And deleting part 2 payload for "uploadexpiry057deleteaudit" is configured to fail with a storage I/O error
      When its reclaim page runs with a per-cycle record limit of 2
      Then the page reports zero deletions, one failure, and stop reason "RECLAIM_FAILURE"
      And the already-absent part remains absent without increasing the failure count
      And the failed part remains present, later parts are untouched, and the same aborted authority remains retryable
      When the storage I/O failure is removed and the reclaim page is retried with a per-cycle record limit of 3
      Then the page reports two charged deletions, zero failures, and completion
      And both part payloads are absent while consensus retains the terminal aborted state

  Rule: Consensus object tombstones authorize exact local artifact retirement

    A logical object deletion is not a physical deletion. A node may unlink only the exact
    immutable artifact identity and bytes named by an authoritative tombstone, and must fsync
    the containing directory before confirming durable removal. If unlink succeeds but directory
    fsync fails, the actual unlink is charged while durable completion remains unconfirmed; the
    cursor does not advance. A retry of the now-missing path fsyncs its containing directory before
    treating absence as complete. Mismatched or non-regular artifacts fail closed and remain untouched.

    @REQ-CLUSTER-057 @spec @functional-requirement @non-functional-requirement @cluster @multipart @expiry @durability @integrity @filesystem @failure-handling @object-artifact-retirement @implemented-and-validated
    Scenario: A node deletes only the exact artifact named by a committed object tombstone
      Given a node-local immutable artifact "multipart-part-retirement-1" is durably published with the exact 196625-byte replica fixture
      And an object tombstone binds bucket "ep10-cluster-multipart-expiry", key ".magrathea-internal/multipart/upload-retirement-1/part-1", generation 2, artifact "multipart-part-retirement-1", length 196625, and the fixture SHA-256
      When the local artifact store retires the exact tombstoned artifact
      Then it reports one confirmed unlink with exact length and SHA-256 and the published file is absent
      When the same committed tombstone is replayed after the unlink
      Then it reports already absent with zero deleted bytes and leaves the directory unchanged
      Given node-local artifact "multipart-part-retirement-mismatch" differs from its tombstone's committed length or SHA-256
      When the local artifact store attempts to retire that mismatched artifact
      Then it fails closed and leaves the file byte-for-byte unchanged

    @REQ-CLUSTER-057 @spec @functional-requirement @non-functional-requirement @cluster @multipart @expiry @durability @restart-safety @filesystem @fsync @failure-handling @retry @object-artifact-retirement @post-unlink-fsync-failure @implemented-and-validated
    Scenario: A post-unlink directory-sync failure remains explicit until a retry durably confirms absence
      Given a node-local immutable artifact "multipart-part-retirement-1" is durably published with the exact 196625-byte replica fixture
      And an object tombstone binds bucket "ep10-cluster-multipart-expiry", key ".magrathea-internal/multipart/upload-retirement-1/part-1", generation 2, artifact "multipart-part-retirement-1", length 196625, and the fixture SHA-256
      And the next containing-directory fsync is configured to fail after this exact artifact is unlinked
      When the local artifact store retires the exact tombstoned artifact
      Then the result reports one exact unlink with length and SHA-256 but no confirmed parent-directory sync
      And the file is currently absent but durable retirement is not reported complete
      When the same committed tombstone is retried after directory syncing recovers
      Then it reports already absent with zero deleted bytes and confirms the containing-directory sync before completion
      And the exact artifact remains absent

    @REQ-CLUSTER-057 @spec @functional-requirement @non-functional-requirement @cluster @multipart @expiry @durability @restart-safety @failure-handling @filesystem @pagination @implemented-and-validated @bootstrap-component-spec-required
    Scenario: A node-local artifact cleanup cursor resumes after task reconstruction without skipping failed work
      Given validation mode "real three-voter Ratis multipart terminal state, exact object tombstones, node-local durable artifact files, persistent continuation checkpoint, failure-injected retirement, and filesystem inspection" is selected for the node-local artifact-cleanup continuation ability under requirement "REQ-CLUSTER-057"
      And node A's persistent object root contains exact part-1 and part-2 artifacts for consensus-aborted upload "upload-cleanup-cursor-057"
      And committed tombstones bind both internal multipart part keys to their exact artifact identities, lengths, and SHA-256 values
      When node A's artifact cleanup task processes one bounded page with a maximum of one confirmed deletion
      Then part 1 is absent, part 2 remains byte-exact, the page reports one confirmed unlink, and its continuation is durably checkpointed after part 1
      When the task closes and a new task opens with the same node UUID, control-plane state, persistent object root, and runtime root
      Then the task restores the committed continuation without exposing upload identifiers or payload metadata in sanitized status
      When the reconstructed task's next bounded page encounters an injected part-2 storage I/O error before confirmed unlink
      Then the page reports one failure, zero confirmed deletions, and continuation remains after part 1
      When the storage I/O failure is removed, another task is reconstructed from the same roots, and its bounded page resumes after part 1 to retire part 2 using its exact tombstone
      Then part 2 is absent with exact-byte inspection, no already-missing result was charged for part 1, and the terminal continuation checkpoint is durably cleared
      And neither task reconstruction nor page continuation changes consensus abort authority, tombstones, or unrelated artifacts

    @REQ-CLUSTER-057 @spec @functional-requirement @non-functional-requirement @cluster @multipart @expiry @durability @restart-safety @cancellation @filesystem @failure-handling @implemented-and-validated @bootstrap-component-spec-required
    Scenario: Cancellation after unlink exposes only previously confirmed work and retries missing artifacts safely
      Given validation mode "real three-voter Ratis multipart terminal state, exact object tombstones, node-local durable artifact files, persistent continuation checkpoint, cancellation after unlink before receipt, and filesystem inspection" is selected for the node-local artifact-cleanup continuation ability under requirement "REQ-CLUSTER-057"
      And node A's persistent object root contains exact part-1 and part-2 artifacts for consensus-aborted upload "upload-cleanup-cursor-057"
      And committed tombstones bind both internal multipart part keys to their exact artifact identities, lengths, and SHA-256 values
      When node A's cleanup page confirms part 1, unlinks part 2, and blocks its local deletion receipt before the page subscriber cancels
      Then the cancelled page reports only the one confirmed part-1 unlink, no unconfirmed part-2 success, and the continuation remains after part 1
      And filesystem inspection finds both exact tombstoned part artifacts absent while the unrelated artifact remains present
      When node A releases the blocked receipt and a new task resumes from the same node and runtime roots
      Then part 2 is recognized as already missing with zero new deletion charge, the continuation is durably cleared, and consensus authority and tombstones are unchanged

    @REQ-CLUSTER-057 @spec @functional-requirement @non-functional-requirement @cluster @multipart @expiry @durability @restart-safety @filesystem @fsync @failure-handling @retry @implemented-and-validated @bootstrap-component-spec-required
    Scenario: A confirmed unlink with an unconfirmed directory sync is charged but keeps its retry cursor
      Given validation mode "real three-voter Ratis multipart terminal state, exact object tombstones, node-local durable artifact files, persistent continuation checkpoint, failure-injected retirement, and filesystem inspection" is selected for the node-local artifact-cleanup continuation ability under requirement "REQ-CLUSTER-057"
      And node A's persistent object root contains exact part-1 and part-2 artifacts for consensus-aborted upload "upload-cleanup-cursor-057"
      And committed tombstones bind both internal multipart part keys to their exact artifact identities, lengths, and SHA-256 values
      When node A's artifact cleanup task processes one bounded page with a maximum of one confirmed deletion
      Then part 1 is absent, part 2 remains byte-exact, the page reports one confirmed unlink, and its continuation is durably checkpointed after part 1
      And an injected local artifact port will report part 2 unlinked with parent-directory sync unconfirmed once
      When node A's cleanup page processes the pending part-2 tombstone
      Then the page reports one confirmed unlink and one directory-sync failure, stops the page, and retains continuation after part 1
      And filesystem inspection finds part 2 currently absent while the durable checkpoint still points before part 2
      When directory syncing recovers and a new task resumes from the same node and runtime roots
      Then part 2 is confirmed already missing with a successful parent-directory sync and zero additional deletion charge
      And the terminal continuation checkpoint is durably cleared without changing consensus abort authority or tombstones

  Rule: Direct replica streaming has finite demand and prompt terminal cleanup

    @REQ-CLUSTER-011 @functional-requirement @non-functional-requirement @streaming @backpressure @bounded-memory @grpc @resource-cleanup @implemented-and-validated
    Scenario: Manual gRPC flow control transfers a multi-frame fixture without unbounded buffering
      Given direct replica transport uses grpc-java manual inbound and outbound flow control
      And the maximum payload frame is 65536 bytes
      And queue capacity, in-flight frame count, message size, retry count, RPC deadline, and idle timeout each have explicit finite configured limits
      And automatic inbound demand is disabled where manual flow control requires it
      And fixture "target/ep10/fixtures/grpc-three-frames.bin" has length 196625 and SHA-256 "4bb7439bc39bc2d0e3d6a915d7c81e38250a9c5bb320a94a19a95bba0d5fe40a"
      When a slow receiver accepts the fixture from A in 65536-byte-or-smaller payload frames
      Then the sender emits only when gRPC readiness and downstream demand permit
      And the receiver requests additional input only after bounded downstream acceptance
      And no payload frame exceeds 65536 bytes
      And queued plus in-flight frames never exceed the configured finite bounds
      And the durably published artifact has exact length 196625 and the expected SHA-256
      And no blocking gRPC stub or blocking filesystem work executes on a Reactor event-loop thread

    @REQ-CLUSTER-012 @functional-requirement @non-functional-requirement @streaming @cancellation @deadline @resource-cleanup @failure-handling @implemented-and-validated
    Scenario Outline: Cancellation and deadline expiry release every staged streaming resource
      Given a replica receive stream has allocated bounded buffers, one temporary artifact, and an RPC deadline
      And terminal condition "<terminal_condition>" occurs before durable acknowledgement
      When the Reactor-to-gRPC bridge propagates the terminal signal
      Then upstream production and downstream I/O stop promptly
      And the gRPC call terminates with explicit non-success status
      And no durable acknowledgement is emitted or counted toward W=2
      And every owned buffer is released
      And the temporary file handle, channel demand, timer, and in-flight accounting are released
      And the partial artifact is removed or remains explicitly unpublished and unreachable for fenced cleanup

      Examples:
        | terminal_condition |
        | downstream cancellation |
        | RPC deadline expiry |

  Rule: UUID-bound replica health is an internal serving signal without object authority

    @REQ-CLUSTER-054 @functional-requirement @non-functional-requirement @grpc @mtls @health @readiness @observability @internal-api @component-spec-required @implemented-and-validated
    Scenario: A trusted member probes the exact replica-server identity without transferring payload
      Given B's internal replica server is serving with its UUID-bound certificate and trusts fixed member A
      When A probes B through the internal gRPC health service with a finite deadline
      Then the response identifies B and reports SERVING
      And an untrusted certificate, wrong expected UUID, stopped server, or expired deadline cannot report B as serving
      And the health exchange creates no artifact, replica frame, S3 route, object command, or control-plane authority

  Rule: Cluster transports are mutually authenticated internal infrastructure

    @REQ-CLUSTER-013 @functional-requirement @non-functional-requirement @security @mtls @internal-api @boundary @implemented-and-validated
    Scenario: Only an expected mutually authenticated node identity can use either cluster transport
      Given the test-local CA is generated under "target/ep10/pki/ca"
      And node certificates are mounted under "target/ep10/pki/nodes/A", "target/ep10/pki/nodes/B", and "target/ep10/pki/nodes/C"
      And each certificate identity is bound to its declared stable node UUID
      When a peer opens a Ratis control connection or replica-data connection
      Then both peers present and validate certificate chains against the configured cluster trust
      And the authenticated peer identity must match the expected stable UUID
      And plaintext, anonymous, server-authentication-only, wrong-CA, expired, and UUID-mismatched peers are rejected before cluster messages are accepted
      And Ratis control and replica data use separate ports, servers, executors, limits, metrics, and lifecycle ownership
      And neither listener exposes a public S3 object protocol while Ratis may own transport-neutral bucket, reference, deletion, and multipart-expiry control metadata without payloads
      And only the existing S3 adapter can initiate external bucket and object behavior

  Rule: Mechanism boundaries keep infrastructure out of policy and S3 concerns out of cluster protocols

    @REQ-CLUSTER-014 @non-functional-requirement @architecture @boundary @pure-domain @internal-api @implemented-and-validated
    Scenario: Repository-rooted source inspection preserves cluster boundaries without claiming execution
      Given validation mode "repository-rooted production Maven, Java package/import, protobuf, and layering-script inspection with isolated fail-closed probes" is selected for requirement "REQ-CLUSTER-014"
      And root reactor model "pom.xml" and executable layering guard "scripts/check-module-layering.sh" are architecture-contract inputs
      And the inspected production boundary evidence is:
        | responsibility                              | module POM                                                               | production source or protocol path                                                                 |
        | transport-neutral cluster application       | storage-engine-cluster-application/pom.xml                               | storage-engine-cluster-application/src/main/java                                                    |
        | transport-neutral fault application         | storage-engine-fault-injection-application/pom.xml                       | storage-engine-fault-injection-application/src/main/java                                            |
        | versioned internal cluster protocols        | cluster-protocol/pom.xml                                                  | cluster-protocol/src/main/proto/magrathea/cluster                                                    |
        | Ratis control infrastructure                | cluster-control-ratis-infrastructure/pom.xml                              | cluster-control-ratis-infrastructure/src/main/java                                                   |
        | gRPC replica infrastructure                 | cluster-data-grpc-infrastructure/pom.xml                                  | cluster-data-grpc-infrastructure/src/main/java                                                       |
        | pure PA-6 storage-engine domain             | storage-engine-domain/pom.xml                                             | storage-engine-domain/src/main/java                                                                 |
        | Object Store to Storage Engine adapter      | object-store-reactive-repository-storage-engine-infrastructure/pom.xml    | object-store-reactive-repository-storage-engine-infrastructure/src/main/java                         |
        | S3 API adapter                              | s3-reactive-api-adapter/pom.xml                                           | s3-reactive-api-adapter/src/main/java                                                               |
      And isolated missing and malformed input probes use "target/ep10/req-cluster-014/architecture-contract-probes" without modifying tracked inputs
      When the validation mode parses every module declared by "pom.xml", every non-test Maven dependency including profile-specific declarations, and every tracked production Java package, import, and referenced type across those modules
      And it parses every protobuf declaration under "cluster-protocol/src/main/proto" and executes "scripts/check-module-layering.sh" from the repository root
      Then "storage-engine-cluster-application" exposes only transport-neutral cluster use cases and ports, with no non-test dependency or production source reference to Ratis, protobuf, generated replica stubs, grpc-java, or infrastructure modules
      And "storage-engine-fault-injection-application" exposes only transport-neutral bounded plans, decisions, outcomes, evidence, and activation guards, with no non-test dependency or production source reference to filesystem, Reactor, Spring, Ratis, protobuf, grpc-java, or infrastructure modules
      And "cluster-protocol/src/main/proto/magrathea/cluster/v1/replica_service.proto" is a proto3 contract with protobuf package "magrathea.cluster.v1" and Java package "com.example.magrathea.cluster.protocol.v1"
      And the version-1 replica protocol exposes exactly health, artifact-probe, signed-time-attestation, staging, and read RPCs
      And "cluster-protocol/src/main/proto/magrathea/cluster/v2/multipart_expiry.proto" is a proto3 contract with protobuf package "magrathea.cluster.v2" and Java package "com.example.magrathea.cluster.protocol.v2"
      And the version-2 multipart-expiry contract declares only "MultipartExpiryPolicy" and "MultipartExpiryChallengeV2" metadata messages, with no service, RPC, object payload, or part payload
      And all "cluster-protocol" contracts are versioned internal node-to-node transport only, with no public S3 or Spring API and no storage-policy, placement, quorum, anti-entropy, rebalance, or other domain decision logic
      And Apache Ratis library package and type references rooted at "org.apache.ratis" occur only under "cluster-control-ratis-infrastructure/src/main/java"
      And direct grpc-java references rooted at "io.grpc" and generated replica-stub references rooted at "com.example.magrathea.cluster.protocol.v1" occur only under "cluster-data-grpc-infrastructure/src/main/java"
      And protobuf runtime references rooted at "com.google.protobuf" occur only under "cluster-protocol/src/main/java" and "cluster-data-grpc-infrastructure/src/main/java"
      And generated multipart-expiry version-2 metadata references rooted at "com.example.magrathea.cluster.protocol.v2" occur only in the shared protocol utility, control-plane verifier, data-plane signer, and bootstrap Admin policy adapter
      And "storage-engine-domain" has no non-test dependency or production package, import, or type reference to Ratis, grpc-java, protobuf, Testcontainers, Spring, filesystem I/O, certificate, retry-runtime, Clock, or network APIs
      And only production sources beneath "object-store-reactive-repository-storage-engine-infrastructure/src/main/java" bridge Object Store repository ports to "com.example.magrathea.storageengine.cluster.application", while bootstrap system-health composition is not a repository bridge
      And bootstrap source "bootstrap-application/src/main/java/com/example/magrathea/bootstrap/SystemHealthMaintenanceConfig.java" may compose Object Store maintenance ports and cluster-control providers but does not implement a repository adapter
      And "s3-reactive-api-adapter/pom.xml" has no non-test dependency on "storage-engine-cluster-application" or any "cluster-*" module, while "s3-reactive-api-adapter/src/main/java" has no cluster package import
      And PA-6 "DistributedPlacementPlanner", "AntiEntropyPlanner", and "RebalancePlanner" beneath "storage-engine-domain/src/main/java/com/example/magrathea/storageengine/domain/distributed" remain side-effect-free planning models whose plans, findings, moves, and dry runs are never reported as copied, repaired, rebalanced, or reclaimed data
      And a missing, unreadable, empty, or unparseable contract input makes validation fail with its exact repository path instead of treating absent dependencies, declarations, imports, or types as compliant
      But this architecture evidence does not claim broad or periodic anti-entropy, rebalance execution, orphan cleanup, or production readiness

  Rule: Consensus owns one deterministic repair job for one current replica obligation

    @REQ-CLUSTER-021 @functional-requirement @non-functional-requirement @repair @consensus @idempotence @deduplication @implemented-and-validated
    Scenario: Repeated observations and changing source hints ensure one stable repair job
      Given current reference generation 7 for bucket "ep10-repair-archive" and key "evidence/2026/current-generation-repair.bin" names artifact "whole-7f351d76-50d8-4f48-9b86-6f94e777a101" on A, B, and C
      And the canonical repair identity is "REPAIR", that bucket, that object key, generation 7, that artifact, and target UUID "22222222-2222-4222-8222-222222222222"
      And its immutable specification records length 134, SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800", topology epoch "topology-1", and policy epoch "policy-1"
      When missing and corrupt observations from different requests, coordinators, leaders, and workers repeatedly ensure that exact obligation
      And source C is the first attempt hint but source A is a later attempt hint
      Then every ensure returns the same deterministically derived job ID and one consensus-owned logical job
      And observation ID, request ID, coordinator, leader, worker, process session, and candidate source are excluded from repair identity
      And a duplicate ensure command returns its committed result without another job, transition, or attempt record
      When fresh damage is observed after that exact job has reached "SUCCEEDED" and generation 7 remains current
      Then explicit re-evaluation reactivates the same logical job rather than creating another identity
      And attempt number and claim generation remain monotonic across reactivation

  Rule: The repair lifecycle is explicit deterministic consensus state

    @REQ-CLUSTER-022 @functional-requirement @non-functional-requirement @repair @consensus @state-machine @retry @auditability @implemented-and-validated
    Scenario Outline: Only an applicable committed command performs a legal repair transition
      Given one repair job is in state "<from_state>" with current reference and fencing facts matching the command unless the condition says otherwise
      When the leader proposes command data for "<condition>" and the Ratis state machine applies it
      Then the committed job state becomes "<to_state>"
      And the transition, command result, command-supplied timestamp, attempt history, and reason are deterministic and auditable
      And duplicate delivery returns the committed result without a second transition or attempt record
      And no filesystem, network, random, sleep, retry, or wall-clock side effect occurs in the state-machine transaction
      But "OBSOLETE" is terminal and is never rewritten for a newer reference generation

      Examples: Legal lifecycle transitions
        | from_state                                           | condition                                                               | to_state   |
        | absent                                               | ensure exact applicable current-generation work                         | READY      |
        | READY                                                | accept a due claim with the next claim generation                        | CLAIMED    |
        | RETRY_WAIT                                           | committed next-eligible time has arrived and a new claim is accepted     | CLAIMED    |
        | CLAIMED                                              | current-token bounded transport or temporary target failure              | RETRY_WAIT |
        | CLAIMED                                              | current-token source exhaustion, integrity conflict, or retry exhaustion | BLOCKED    |
        | CLAIMED                                              | current-token exact durable target publication                           | SUCCEEDED  |
        | READY, CLAIMED, RETRY_WAIT, BLOCKED, or SUCCEEDED     | bound reference is no longer the current exact target obligation         | OBSOLETE   |
        | BLOCKED                                              | explicit re-evaluation finds the same reference current and progress safe | READY      |
        | SUCCEEDED                                            | fresh damage is proved while the same reference remains current          | READY      |

  Rule: Consensus fences each whole-replica discovery page to one committed leader term

    @REQ-HEALTH-005 @spec @functional-requirement @non-functional-requirement @cluster @consensus @calendarization @fencing @restart-safety @implemented-and-validated
    Scenario: A later committed term replaces one active discovery lease and rejects its old repair ensure
      Given fixed voters A, B, and C have current whole-replica generation 22 with one missing target and no repair job
      And leader A in its recorded committed term acquires task "cluster-whole-replica-discovery" for due identity "2026-08-30T21:00:00Z" with process session "a-health-session", finite deadline "2026-08-30T21:00:30Z", and fencing token 1
      Then another owner in that same committed term cannot acquire overlapping discovery authority
      When ordinary Ratis leadership transfers to C and its first accepted command is committed in a later recorded term
      Then C acquires the next due identity with process session "c-health-session" and fencing token 2 by replacing the still-active earlier-term lease
      When old A submits a repair ensure carrying task, due identity, owner, process session, its earlier term, and token 1
      Then the later-term state-machine transaction rejects that command as "STALE_CYCLE_LEASE" without a repair job or repair command-result side effect beyond the rejection result
      When C submits the same target repair ensure under its exact active later-term token 2
      Then exactly one canonical READY repair job is committed
      And C completes token 2 exactly once while duplicate command delivery returns the same committed result
      When every voter snapshots and restarts from the resulting control state
      Then snapshot schema 9 restores the completed lease, monotonic token 2, acquisition outcome "REPLACED_HIGHER_TERM", exact command replays, and one READY repair job
      And no filesystem, probe, payload, client request, timer, random value, or wall-clock read occurs inside a deterministic lease transaction

  Rule: Expired discovery authority requires an explicit token-bound recovery command

    @REQ-HEALTH-005 @spec @lease-expiry-recovery @functional-requirement @non-functional-requirement @cluster @consensus @calendarization @fencing @deadline @restart-safety @implemented-and-validated
    Scenario: An ordinary acquire cannot silently replace an expired page or revive its stale writer
      Given fixed voters A, B, and C have current whole-replica generation 23 with one missing target and no repair job
      And leader A in its recorded committed term acquires task "cluster-whole-replica-discovery" for due identity "2026-08-30T21:10:00Z" with process session "a-expiry-session", deadline "2026-08-30T21:10:02Z", and fencing token 1
      When that same owner and session ordinarily acquire later due identity "2026-08-30T21:10:03Z" after token 1's deadline in the same committed term
      Then consensus returns "EXPIRED_RECOVERY_REQUIRED" and preserves active token 1 without extending its deadline
      When explicit recovery cites expired token 1, the later due identity, the same owner and session, that committed term, and finite deadline "2026-08-30T21:10:05Z"
      Then consensus commits active token 2 with acquisition outcome "RECLAIMED_EXPIRED"
      When the delayed token-1 page submits repair ensure and completion after recovery
      Then both stale effects are rejected without creating a repair job or changing token 2
      When token 2 submits the exact target repair ensure and completion
      Then exactly one canonical READY repair job and one completed token-2 lease are committed
      And duplicate ordinary acquisition and recovery command delivery return their exact committed results without another token
      When every voter snapshots and restarts from the resulting control state
      Then snapshot schema 9 restores completed token 2, the expiry-recovery outcome, exact acquire/recovery/completion replays, and one READY repair job
      And no renewal command, filesystem, probe, payload, client request, timer, random value, or wall-clock read occurs inside a deterministic lease transaction

  Rule: A signed fixed-voter majority is the only time authority for discovery-lease expiry
    The fixed three-voter fault model tolerates one unavailable signer or one correctly signed but skewed
    voter when the other two voters form a coherent majority. An included untrusted, identity-mismatched,
    or invalid attestation fails the proof closed rather than claiming Byzantine-signature tolerance.

    @REQ-HEALTH-005 @spec @signed-quorum-time @functional-requirement @non-functional-requirement @cluster @consensus @calendarization @fencing @deadline @security @mtls @restart-safety @implemented-and-validated
    Scenario: Deterministic consensus excludes one skewed signer and fails closed after process-session loss
      Given fixed voters A, B, and C trust one control-plane CA and each mounted leaf certificate has exactly one URI SAN for its stable voter UUID
      And an acquire challenge binds command "signed-time-acquire-1", task "cluster-whole-replica-discovery", due identity "2026-09-01T12:00:00Z", owner A, process session "a-signed-time-session", the actual committed Ratis term, and deadline "2026-09-01T12:00:05Z"
      When A attests "2026-09-01T12:10:00Z", B attests "2026-09-01T12:00:00.100Z", and C attests "2026-09-01T12:00:00.200Z" with their distinct control-plane private keys
      Then every signature binds the exact canonical challenge, signer UUID, and observed instant
      And the deterministic state machine validates CA trust, certificate validity at each signed observation, URI identity, fixed membership, distinct signers, signatures, command binding, majority size, and at most one-second selected skew without reading a clock
      And it selects coherent signers B and C, records conservative authoritative time "2026-09-01T12:00:00.100Z", and excludes A's valid but incoherent sample
      And token 1 has persisted signed-quorum evidence without retaining a private key or exposing a certificate or signature through Admin status
      When an ordinary later-due acquire presents a fresh coherent quorum at "2026-09-01T12:00:04.900Z"
      Then consensus preserves unexpired token 1 and returns "HELD_BY_CURRENT_TERM" without recovery authority
      When a fresh coherent quorum reaches "2026-09-01T12:00:05Z"
      Then ordinary acquisition returns "EXPIRED_RECOVERY_REQUIRED" without minting a token
      But explicit recovery by a different owner or process session is rejected as "STALE_FENCE" even with valid expiry proof
      When exact owner A and process session "a-signed-time-session" recover token 1 for a later due identity with a newly signed coherent majority and finite deadline
      Then consensus commits token 2 with acquisition outcome "RECLAIMED_EXPIRED" and no renewal
      And an unknown signer, duplicate signer, wrong CA, certificate outside its validity interval, wrong URI SAN, altered challenge field, altered instant, invalid signature, absent majority, or majority above the finite skew fails closed without lease, token, replay, or repair authority
      When every voter snapshots and restarts from the signed-time control state
      Then the signed-quorum lease summary and exact command replays are restored without revalidating against a process wall clock

  Rule: Claim generation and process session jointly reject stale workers

    @REQ-CLUSTER-023 @functional-requirement @non-functional-requirement @repair @consensus @fencing @process-session @split-brain-safety @implemented-and-validated
    Scenario: A restarted worker cannot complete its predecessor's reclaimed claim
      Given job "repair-current-7-b" is "CLAIMED" by stable node UUID "22222222-2222-4222-8222-222222222222" and process session "b-session-0041"
      And attempt 11 has safety token "repair-current-7-b,11" and a committed claim deadline
      When process B restarts as process session "b-session-0042"
      Then the new session cannot renew, fail, block, obsolete, or complete claim generation 11
      When Ratis commits a reclaim by session "b-session-0042"
      Then attempt number and claim generation both increase to 12
      And the only current safety token is "repair-current-7-b,12"
      When the old process resumes and submits durable-publication completion for token "repair-current-7-b,11"
      Then completion is rejected as stale with no job-state or attempt-history effect
      And expiry of the old deadline, the current Ratis term, and a leader change do not authorize the old token
      When session "b-session-0042" submits exact durable-publication completion for token "repair-current-7-b,12"
      Then the job becomes "SUCCEEDED" exactly once
      And duplicate delivery of that accepted completion returns the committed result without duplicate completion

  Rule: Repair remains idempotent across worker crashes process restarts snapshots and leader changes

    @REQ-CLUSTER-024 @functional-requirement @non-functional-requirement @repair @durability @restart-safety @leader-change @idempotence @fault-injection @grpc @mtls @filesystem @real-process-required @filesystem-inspection-required @implemented-and-validated
    Scenario Outline: A fixed-node repair survives interruption at a real data-path boundary without duplicate publication
      Given validation mode "fixed A/B/C real-process repair with Ratis persistence, gRPC/mTLS transfer, filesystem inspection, and replica-read attempt counting" is selected for requirement "REQ-CLUSTER-024"
      And current consensus-committed "WHOLE_OBJECT" reference generation 7 for bucket "ep10-repair-archive" and key "evidence/2026/current-generation-repair.bin" names artifact "whole-7f351d76-50d8-4f48-9b86-6f94e777a101" on source C and target B
      And fixture "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin" has length 134 and SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800"
      And source replica C path "target/ep10/three-node/node-c/objects/whole-7f351d76-50d8-4f48-9b86-6f94e777a101.artifact" is byte-for-byte equal to that fixture
      But target B path "target/ep10/three-node/node-b/objects/whole-7f351d76-50d8-4f48-9b86-6f94e777a101.artifact" is initially absent
      And the one canonical consensus-owned job "repair-e0e88640c5538c99201e0fa7201b08fdb6024ecef4fc739640e2d3ef3a1dcdd2" targets B and has next admissible claim generation 11
      And claim 11 may stage only at "target/ep10/three-node/node-b/temporary/repair/repair-e0e88640c5538c99201e0fa7201b08fdb6024ecef4fc739640e2d3ef3a1dcdd2/11/payload.part", while a post-restart claim 12 may stage only at "target/ep10/three-node/node-b/temporary/repair/repair-e0e88640c5538c99201e0fa7201b08fdb6024ecef4fc739640e2d3ef3a1dcdd2/12/payload.part"
      When the focused requirement gate reaches "<failure_point>"
      Then immediately before interruption, claim and staging inspection reports "<claim_and_staging_state>"
      And replica-read instrumentation reports "<transfer_state_at_interruption>"
      And target filesystem inspection reports "<target_state_at_interruption>"
      When validation performs "<interruption_action>" at that exact semantic point
      Then a crashed B process recovers from its original non-empty roots, or the named leader action completes while B remains alive
      And the scheduler recovers the one committed job before proposing work, with monotonic attempt and claim generations and no authority for a stale token
      And direct-repair evidence across interruption and recovery is "<expected_transfer_evidence>"
      And every expected transfer is an actual grpc-java replica-read RPC opened by B to source C at "127.0.0.1:19903" with B and C mutually authenticated by their UUID-bound certificates under "target/ep10/pki/nodes/B" and "target/ep10/pki/nodes/C"
      And no in-memory replica-read port, Ratis command, target pre-seeding, or test-file copy counts as replica transfer evidence
      And each received byte is written only to the current token's "payload.part" before incremental length and SHA-256 verification, file fsync, atomic target publication, and parent-directory fsync
      And at every observation the target path is either absent or the exact 134-byte fixture, never a partial or checksum-invalid publication
      And recovery reconciliation is "<expected_reconciliation>"
      And if the exact target was durable before interruption, recovery probes it in place without another replica-read RPC, another staging payload, or replacement of its bytes
      And the final target is byte-for-byte equal to the fixture with length 134 and SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800"
      And the one repair job commits or restores "SUCCEEDED" exactly once while reference generation 7, its artifact, the fixed A/B/C topology, and its named replica obligation remain unchanged
      But the focused semantic gate does not provide a general chaos or partition engine, periodic or broad anti-entropy, rebalance, orphan cleanup, superseded-generation collection, or reference rewriting

      Examples: Required real data-path interruption points
        | failure_point                                                                                     | claim_and_staging_state                                                                 | transfer_state_at_interruption                                             | target_state_at_interruption                                                                                 | interruption_action                                                                                                        | expected_transfer_evidence                                                                    | expected_reconciliation                                                                                          |
        | READY ensure is committed and before claim 11 is proposed                                        | the job is READY and neither the claim-11 directory nor payload.part exists             | zero replica-read RPCs                                                     | absent                                                                                                       | crash B, retain the A/C quorum, and restart B from its original roots                                                       | one post-restart claim-11 mTLS gRPC read from C and no other replica-read RPC                    | claim 11 publishes once and commits SUCCEEDED once                                                              |
        | claim 11 is committed and before B opens a replica read to C                                     | claim 11 is committed and claim-11 payload.part does not exist                           | zero replica-read RPCs                                                     | absent                                                                                                       | crash B, let its process session expire, then restart B and reclaim as claim 12                                             | one post-restart claim-12 mTLS gRPC read from C and no other replica-read RPC                    | stale claim 11 cannot publish; claim 12 publishes once and commits SUCCEEDED once                                  |
        | claim 11 has staged a non-empty strict prefix during the bounded replica read from C             | claim 11 is committed and claim-11 payload.part is a non-empty strict fixture prefix     | one live mTLS gRPC read from C has delivered fewer than 134 bytes          | absent while partial bytes exist only in claim-11 staging                                                     | crash B and terminate the in-flight RPC before another byte is staged, then restart B and reclaim as claim 12              | the interrupted claim-11 RPC plus one complete claim-12 mTLS gRPC read from C and no third RPC   | partial claim-11 staging is never published; claim 12 publishes once and commits SUCCEEDED once                    |
        | claim 11 has durably published the exact target and before completion is proposed                | claim-11 staging has been atomically removed after publication                           | one mTLS gRPC read from C delivered and verified exactly 134 bytes         | present with length 134 and SHA-256 46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800       | crash B after parent-directory fsync and before completion is proposed, then restart B and reclaim as claim 12             | the one completed claim-11 mTLS gRPC read from C and zero replica-read RPCs after restart       | claim 12 probes the already-exact target and commits SUCCEEDED without recopy                                   |
        | claim-11 completion is committed and before its acknowledgement reaches B                       | claim-11 staging is absent and the committed job is SUCCEEDED                            | one mTLS gRPC read from C delivered and verified exactly 134 bytes         | present with length 134 and SHA-256 46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800       | withhold only that committed completion reply, crash B, and restart B from its original roots                                 | the one completed claim-11 mTLS gRPC read from C and zero replica-read RPCs after restart       | restored SUCCEEDED and duplicate completion return the committed result without another claim or recopy          |
        | B writes snapshot version 2 after claim 11 commits and before transfer starts                    | claim 11 is committed and claim-11 payload.part does not exist                           | zero replica-read RPCs                                                     | absent                                                                                                       | crash B during its snapshot write, retain the A/C quorum, then restart B from the last valid snapshot plus its later log    | one post-restart claim-12 mTLS gRPC read from C and no other replica-read RPC                    | restored claim fencing rejects claim 11; claim 12 publishes once and commits SUCCEEDED once                       |
        | claim 11 is active before transfer while A is the Ratis leader                                   | live B owns claim 11 and claim-11 payload.part does not exist                             | zero replica-read RPCs                                                     | absent                                                                                                       | transfer Ratis leadership from A to C while claim 11 remains owned by the live B process                                    | one claim-11 mTLS gRPC read from C after leader transfer and no duplicate replica-read RPC      | the still-current claim publishes once and completion commits under the new leader without a replacement claim    |

  Rule: A repair job cannot outlive the exact current-reference obligation

    @REQ-CLUSTER-025 @functional-requirement @non-functional-requirement @repair @consistency @generation-fencing @obsolete @implemented-and-validated
    Scenario Outline: A generation change makes old repair work obsolete at every execution fence
      Given repair job "repair-current-7-b" is bound to current reference generation 7, artifact "whole-7f351d76-50d8-4f48-9b86-6f94e777a101", and target B
      And the worker has reached "<execution_fence>"
      When consensus commits generation 8 as current with a different artifact or without that exact target obligation
      Then the worker stops old-generation transfer or completion work
      And the job for generation 7 becomes terminal "OBSOLETE"
      And an old token cannot report "SUCCEEDED" or modify generation 8
      And any exact old-generation bytes already published at B remain non-authoritative and unreachable through the current reference
      And generation 8 requires its own deterministic repair identity if it has a repair obligation
      And no orphan cleanup, superseded-generation collection, reference rewrite, rebalance, or placement change is performed by this repair transition

      Examples: Required currentness fences
        | execution_fence                       |
        | before choosing a named source        |
        | immediately before target publication |
        | immediately before proposing success  |

  Rule: Snapshot version 2 recovers repair state and safely migrates version 1

    @REQ-CLUSTER-026 @functional-requirement @non-functional-requirement @repair @snapshot @migration @restart-safety @fencing @implemented-and-validated
    Scenario: A version 1 snapshot migrates to version 2 and restored jobs preserve their fences
      Given snapshot version 1 at last-applied term 4 and index 91 contains fixed membership epochs, bucket "ep10-repair-archive", and current object reference generation 7 but no repair-job section
      When the version 2 control state machine loads that version 1 snapshot
      Then it recovers the exact membership, bucket, reference, and last-applied term and index
      And it deterministically initializes an empty repair-job map without inventing work
      When committed commands create repair records in these states before the next snapshot
        | job                    | state       | claim owner and session | attempt | claim generation | next eligible or reason       |
        | repair-ready-b         | READY       | none                    | 0       | 0                | eligible now                  |
        | repair-claimed-b       | CLAIMED     | B / b-session-0042      | 12      | 12               | deadline 2026-07-13T16:05:00Z |
        | repair-retry-b         | RETRY_WAIT  | none                    | 5       | 5                | 2026-07-13T16:06:40Z          |
        | repair-blocked-b       | BLOCKED     | none                    | 8       | 8                | no verified source remains    |
        | repair-succeeded-b     | SUCCEEDED   | none                    | 4       | 4                | exact durable publication     |
        | repair-obsolete-b      | OBSOLETE    | none                    | 3       | 3                | generation 8 became current   |
      And the node writes snapshot version 2 with immutable specifications, retry policies, attempt histories, command deduplication results, and last-applied term and index
      And the node stops and restores from that snapshot plus later log entries
      Then every repair identity, state, owner, process session, deadline, attempt, claim generation, retry time, reason, and deduplication result is recovered exactly
      And completion carrying an older token for "repair-claimed-b" remains rejected as stale after restore
      And object payload bytes and temporary transfer files are absent from both snapshot versions
      And the next snapshot remains version 2
      But an unknown future snapshot version fails closed without downgrading or discarding repair jobs

  Rule: Capabilities beyond the first fixed three-node slice remain explicit backlog

    @REQ-CLUSTER-015 @functional-requirement @non-functional-requirement @erasure-coding @direct-transfer @placement @integrity @failure-domain @implemented-and-validated
    Scenario: Fixed EC 4+2 placement survives loss of any one arranged node
      Given validation mode "fixed A/B/C EC 4+2 placement with real gRPC/mTLS transfer, Ratis publication, restart, and filesystem inspection" is selected for requirement "REQ-CLUSTER-015"
      And the only supported clustered erasure-coding geometry is four 1 MiB data shards plus two 1 MiB parity shards per 4 MiB logical stripe
      And committed membership arranges A, B, and C as three distinct failure domains under topology epoch "topology-1" and policy epoch "policy-1"
      When the transport-neutral distributed EC coordinator plans schema-3 stripe 0
      Then shard indices 0 and 3 are assigned to A, 1 and 4 to B, and 2 and 5 to C
      And each node owns exactly two unique shard obligations in its own failure domain
      And removing A, B, or C independently leaves exactly four committed shard identities sufficient for local EC 4+2 reconstruction
      And the placement result contains no whole-object replica fallback or second external object API

    @REQ-CLUSTER-015 @functional-requirement @non-functional-requirement @erasure-coding @direct-transfer @grpc @mtls @consensus @durability @integrity @restart-safety @filesystem-inspection-required @implemented-and-validated
    Scenario: Six verified shard acknowledgements precede one authoritative EC reference
      Given validation mode "fixed A/B/C EC 4+2 placement with real gRPC/mTLS transfer, Ratis publication, restart, and filesystem inspection" is selected for requirement "REQ-CLUSTER-015"
      And coordinator A owns six locally prepared schema-3 shard artifacts for deterministic fixture "target/ep10/fixtures/ec-4-2-stripe.bin"
      And the bounded publication contains exactly one stripe and six shard obligations
      And B and C expose internal replica-data services authenticated by UUID-bound certificates under "target/ep10/pki/nodes/B" and "target/ep10/pki/nodes/C"
      When A distributes stripe 0 according to the committed placement and requests publication for bucket "ep10-ec-archive" and key "evidence/2026/distributed-ec-4-2.bin"
      Then A retains checksum-valid shard indices 0 and 3, B durably receives 1 and 4, and C durably receives 2 and 5
      And every remote shard uses a real readiness-gated grpc-java stream with frames no larger than 65536 bytes and mutual TLS identity validation
      And exactly six unique acknowledgements bind operation, artifact, shard location, stored length, SHA-256, topology epoch, and policy epoch
      And Ratis commits generation 1 only after all six acknowledgements and revalidated membership fencing
      And the authoritative reference records layout "EC_4_2", exact object length and SHA-256, and all six schema-3 shard facts with transport-neutral node locations
      And object or shard payload bytes are absent from the Ratis log and snapshot
      When all three voters restart from their original non-empty identity and Ratis roots
      Then the same generation 1 EC reference and all six shard locations are recovered exactly
      But this evidence does not claim S3 read integration, shard repair or replacement, a scanner or daemon, rebalance, cleanup, dynamic membership, or generalized chaos

    @REQ-CLUSTER-015 @functional-requirement @non-functional-requirement @erasure-coding @consistency @failure-handling @no-degraded-writes @implemented-and-validated
    Scenario Outline: Incomplete or stale shard evidence cannot publish an EC generation
      Given validation mode "fixed A/B/C EC 4+2 placement with real gRPC/mTLS transfer, Ratis publication, restart, and filesystem inspection" is selected for requirement "REQ-CLUSTER-015"
      And a clean fixed A/B/C EC 4+2 publication attempt has failure condition "<failure>"
      When the distributed EC coordinator evaluates authoritative publication
      Then no EC object-reference generation is committed
      And no whole-object fallback, reduced-shard publication, or successful external signal is permitted
      And any transferred shard remains unreachable non-authoritative data for later fenced cleanup

      Examples:
        | failure |
        | one of the six durable shard acknowledgements is absent |
        | one shard acknowledgement has a different stored SHA-256 |
        | topology epoch changes after transfer and before publication |

    @REQ-CLUSTER-016 @functional-requirement @non-functional-requirement @membership @certificate-rotation @rolling-upgrade @later-slice @not-implemented
    Scenario: Dynamic lifecycle operations remain outside fixed bootstrap
      Given A, B, and C are declared by one static first-slice bootstrap manifest
      When lifecycle capability status is reported
      Then admission, catch-up, promotion, demotion, replacement, removal, and safe configuration changes are "not implemented"
      And certificate enrollment, rotation, revocation, expiry handling, and recovery are "not implemented"
      And protobuf and Ratis rolling-upgrade compatibility, leader transfer during upgrade, and mixed-version operation are "not implemented"
      And edits to seeds, address changes, health suspicion, or certificate replacement cannot be presented as those capabilities

    @REQ-CLUSTER-027 @functional-requirement @non-functional-requirement @healing @anti-entropy @periodic @durability @backpressure @restart-safety @consensus @grpc @mtls @filesystem @implemented-and-validated
    Scenario: Bounded periodic discovery repairs only damaged current replicas named for each fixed node
      Given validation mode "fixed A/B/C Ratis current-reference paging with real filesystem targets, actual grpc-java UUID-bound mTLS repair, consensus and filesystem inspection, and query, probe, repair, page, overlap, and replica-read counters" is selected for requirement "REQ-CLUSTER-027"
      And fixture "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin" has length 134 and SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800"
      And current consensus contains these "WHOLE_OBJECT" ObjectReferenceGeneration records in canonical bucket, object-key, and generation order:
        | bucket                      | key                                                   | generation | artifact                                      | named replicas | B target beneath target/ep10/three-node/node-b/objects                                                |
        | ep10-anti-entropy-archive   | evidence/2026/anti-entropy/corrupt-on-b.bin           | 7          | whole-ae-corrupt-7f351d76-50d8-4f48-9b86-001 | A,B,C          | corrupt whole-ae-corrupt-7f351d76-50d8-4f48-9b86-001.artifact                                         |
        | ep10-anti-entropy-archive   | evidence/2026/anti-entropy/exact-on-b.bin             | 3          | whole-ae-exact-7f351d76-50d8-4f48-9b86-002   | A,B,C          | exact whole-ae-exact-7f351d76-50d8-4f48-9b86-002.artifact                                             |
        | ep10-anti-entropy-archive   | evidence/2026/anti-entropy/missing-on-b.bin           | 11         | whole-ae-missing-7f351d76-50d8-4f48-9b86-003 | A,B,C          | absent whole-ae-missing-7f351d76-50d8-4f48-9b86-003.artifact                                          |
        | ep10-anti-entropy-archive   | evidence/2026/anti-entropy/not-named-on-b.bin         | 5          | whole-ae-other-7f351d76-50d8-4f48-9b86-004   | A,C            | unprobed whole-ae-other-7f351d76-50d8-4f48-9b86-004.artifact                                          |
      And each named source artifact under "target/ep10/three-node/node-a/objects" or "target/ep10/three-node/node-c/objects" is independently equal to that fixture
      And the consensus page limit is 2, the inter-page operator is concat-style serial continuation, and one node may own at most one active discovery page and one bounded repair execution
      When the focused periodic anti-entropy gate executes bounded cycles
      Then Ratis exposes only current ObjectReferenceGeneration records as bounded pages in that canonical order
      And each non-terminal page has an exclusive cursor equal to its last record and the next page contains only records strictly after that cursor
      And invalid page limits and cursors, malformed query or page encodings, trailing input, and decoded pages above hard limit 256 fail closed
      And no page exceeds limit 2, no cycle materializes all references, and page, probe, ensure, and repair counters show no overlapping page or target processing
      And periodic cycles on fixed nodes A, B, and C inspect only current references whose named replica UUID set contains that local node
      And B never probes or repairs "whole-ae-other-7f351d76-50d8-4f48-9b86-004.artifact" because its current reference does not name B
      And each local named target is probed for existence and, when present, verified against the committed length 134 and committed SHA-256 before repair is considered
      And every local filesystem probe executes on the one coordinator-owned maintenance worker rather than boundedElastic, a caller, or an event-loop thread
      And cancelling the coordinator-owned cycle while a bounded page response is delayed leaves no active page or target probe
      And the missing and corrupt B obligations each durably ensure exactly one existing canonical consensus-owned repair job bound to bucket, key, generation, artifact, and B UUID "22222222-2222-4222-8222-222222222222"
      And duplicate observations do not create another job, transition, claim, or publication
      And existing exact-current claim and publication fences execute each required repair from a different verified named replica over an actual grpc-java RPC with UUID-bound mutual TLS
      And the repaired B targets are byte-for-byte equal to the fixture while the already exact B target causes zero repair ensures, claims, replica-read RPCs, or replacement publications

    @REQ-CLUSTER-027 @functional-requirement @non-functional-requirement @healing @anti-entropy @periodic @durability @backpressure @restart-safety @consensus @observability @failure-handling @implemented-and-validated
    Scenario: Cursor recovery failures and reference races remain bounded safe and retryable across cycles
      Given validation mode "fixed A/B/C Ratis current-reference paging with real filesystem targets, actual grpc-java UUID-bound mTLS repair, consensus and filesystem inspection, and query, probe, repair, page, overlap, and replica-read counters" is selected for requirement "REQ-CLUSTER-027"
      And a process-local exclusive cursor starts before the first canonical current reference with configured page limit 2
      And later cycles inject one bounded current-reference query failure, one local target probe failure, one repair ensure failure, and one fenced repair execution failure
      And two current generation 7 obligations for bucket "ep10-anti-entropy-archive" race independently: key "evidence/2026/anti-entropy/ensure-reference-race.bin" changes to generation 8 before a stale ensure, while key "evidence/2026/anti-entropy/publication-reference-race.bin" changes to generation 8 at typed gate "BEFORE_TARGET_PUBLICATION" after transfer and before the final exact-current recheck and target publication
      When the focused periodic anti-entropy gate executes bounded cycles
      Then the process-local cursor advances only after every record in a page has completed inspection and any required durable ensure
      And a query, probe, or ensure failure leaves that page cursor unadvanced, increments a labeled failure counter without logging object bytes or credentials, and is retried by a later periodic cycle
      And a fenced repair execution failure remains explicit committed retryable repair state and is retried by existing repair execution rather than counted as discovery success
      And after a terminal page the next periodic cycle resets to the first page instead of polling forever after the terminal cursor
      And after B's process-local discovery and repair tasks are closed and reconstructed in the same JVM, B begins discovery at the first page without persisting or trusting its prior process-local cursor
      And repeated first-page discovery after B task reconstruction deduplicates through the canonical consensus-owned repair identity and command results
      And the distinct generation 7 work changed before ensure or at "BEFORE_TARGET_PUBLICATION" is rejected or made "OBSOLETE", and the publication-race target remains absent until current work repairs it
      And a later cycle discovers both generation 8 references and ensures their distinct canonical obligations without rewriting either current reference
      And after B's process-local tasks are closed their inspection reports no active discovery page, target probe, or repair scan
      And inspection exposes cycle, page, record, exact-target, missing-target, corrupt-target, query-failure, probe-failure, ensure-failure, repair-failure, retry, cursor-reset, stale-reference, deduplication, overlap, and grpc replica-read counters
      And PA-6 AntiEntropyPlanner findings or plans remain planner output and are never treated as an ensure, claim, transfer, publication, repair success, or execution counter
      But this bounded gate excludes rebalance, orphan cleanup, dynamic membership, broad partitions, erasure coding, chunks, multipart, versioning, production scale or readiness, and ADR 0030 general chaos

  Rule: Deterministic committed EC shard faults remain bounded test tooling

    @REQ-CLUSTER-028 @functional-requirement @non-functional-requirement @fault-injection @erasure-coding @activation @safety @implemented-and-validated
    Scenario: Disabled fault injection is inert and active plans require both non-production guards
      Given validation mode "fixed EC 4+2 committed-shard fault tooling with real Ratis reference, filesystem inspection, bounded evidence, and lifecycle restoration" is selected for requirement "REQ-CLUSTER-028"
      And current consensus generation 1 for bucket "ep10-ec-fault-archive" and key "evidence/2026/faults/stripe-0.bin" authoritatively names schema-3 stripe 0 shards A="0,3", B="1,4", and C="2,5"
      When no dedicated fault-injection profile and enable property are active
      Then the disabled StorageFaultInjectionPort returns only "NO_FAULT" without a plan, counter, scheduler, evidence record, quarantine directory, or filesystem side effect
      But a supplied plan without profile "fault-injection-test", property "magrathea.storage.fault-injection.enabled=true", or an identical canonical plan hash on every participant fails before any shard event
      And profile "production" combined with active fault injection fails before serving requests

    @REQ-CLUSTER-028 @functional-requirement @non-functional-requirement @fault-injection @erasure-coding @filesystem @durability @integrity @implemented-and-validated
    Scenario: One exact committed EC shard can be quarantined and restored idempotently
      Given the active schema-2 plan "ec-unavailable-001" binds operation "ec-fi-op-001" to generation 1, stripe 0, shard 0, artifact "ec-s0-shard-0", node A, stored length 1048576, and its committed SHA-256
      And action "MAKE_COMMITTED_EC_SHARD_UNAVAILABLE" is selected at "AFTER_EC_MANIFEST_COMMIT_BEFORE_SHARD_HEALTH_PROBE" with blast radius "RECOVERABLE"
      When the node-A adapter applies the exact committed-shard event beneath "target/ep10/fault-injection/node-a" and experiment quarantine root "target/ep10/fault-injection/quarantine"
      Then shard 0 is observably absent while its pristine bytes are durably quarantined and the authoritative Ratis generation, checksum, artifact identity, and location remain unchanged
      And replaying the same event ID returns the same decision without moving another file or consuming another fire count
      And evidence contains only bounded opaque IDs, typed coordinates, "FIRED", and "APPLIED" without payload bytes, object keys, filesystem paths, credentials, certificates, or free-form exceptions
      When lifecycle-owned teardown restores the experiment
      Then shard 0 again has exact committed length and SHA-256, quarantine is empty, and repeated teardown is idempotent

    @REQ-CLUSTER-028 @functional-requirement @non-functional-requirement @fault-injection @erasure-coding @filesystem @integrity @deterministic @implemented-and-validated
    Scenario: One exact committed EC shard byte can be corrupted and restored deterministically
      Given the active schema-2 plan "ec-corrupt-001" binds operation "ec-fi-op-002" to generation 1, stripe 0, shard 3, artifact "ec-s0-shard-3", node A, stored length 1048576, and its committed SHA-256
      And action "CORRUPT_COMMITTED_EC_SHARD_BYTE" selects absolute offset 65535 and non-zero XOR mask 90 at "AFTER_EC_MANIFEST_COMMIT_BEFORE_SHARD_HEALTH_PROBE"
      When the node-A adapter applies that exact event twice with the same event ID
      Then exactly one byte differs by XOR mask 90, the stored SHA-256 no longer equals the committed SHA-256, and no checksum, reference, location, or durable acknowledgement is rewritten
      And the second evaluation returns the original decision and outcome without toggling the byte or consuming another fire count
      And repeating the same plan and logical event sequence from pristine state produces the same decision IDs and redacted evidence trace
      When lifecycle-owned teardown restores the experiment
      Then shard 3 is byte-for-byte equal to its pristine committed bytes and quarantine is empty

    @REQ-CLUSTER-028 @functional-requirement @non-functional-requirement @fault-injection @erasure-coding @failure-handling @path-safety @implemented-and-validated
    Scenario Outline: Changed or unsafe committed-shard targets fail closed without broadening selection
      Given an active schema-2 exact committed-shard plan differs from current authority by "<difference>"
      When the node-A adapter resolves and applies the bound event
      Then the action outcome is "REJECTED_TARGET_MISMATCH" and no committed shard byte, authoritative reference, acknowledgement, or unrelated file changes
      And no raw path, wildcard, alternate shard, or fallback target is selected
      And lifecycle teardown remains safe and idempotent

      Examples:
        | difference |
        | stale reference generation |
        | different artifact identity |
        | different committed SHA-256 |
        | different transport-neutral node location |
        | stored shard bytes differ from committed SHA-256 |
        | symlinked artifact escaping the storage root |

    @REQ-CLUSTER-028 @functional-requirement @non-functional-requirement @fault-injection @erasure-coding @blast-radius @backpressure @observability @implemented-and-validated
    Scenario: Plan validation enforces one-stripe blast radius and finite replay evidence
      Given schema-2 plans use one stable operation, exact committed targets, maximum fire count 1 per rule, evaluation budget 16, and evidence budget 32
      Then a "RECOVERABLE" plan may target at most 2 unique shards in stripe 0
      And an "EXPECT_BLOCKED" plan must target exactly 3 unique shards in stripe 0 and forbids repair publication
      But 3 "RECOVERABLE" targets, fewer or more than 3 "EXPECT_BLOCKED" targets, duplicate targets, mixed stripes, mixed generations, unknown actions, out-of-range offsets, non-canonical hashes, zero budgets, and unbounded selectors fail closed
      When the same finite event set is evaluated in forward and reverse callback order
      Then decisions and evidence ordered by deterministic decision ID are identical and never exceed their configured budgets
      And one blocked filesystem action plus four queued idempotent actions are accepted while the next submission fails as "EXECUTION_SATURATED" without another fire
      But this tooling creates no health scanner, repair job, transfer, replacement publication, rebalance, cleanup, generalized chaos, or production-readiness claim

  Rule: Consensus owns bounded repair of one current committed EC shard

    @REQ-CLUSTER-029 @functional-requirement @non-functional-requirement @erasure-coding @healing @monitoring @integrity @consistency @implemented-and-validated
    Scenario: A bounded scanner turns one exact unhealthy current shard into one canonical consensus job
      Given validation mode "fixed A/B/C EC 4+2 shard monitoring with real Ratis, filesystem inspection, deterministic fault tooling, and bounded counters" is selected for requirement "REQ-CLUSTER-029"
      And current generation 9 for bucket "ep10-ec-healing-archive" and key "evidence/2026/healing/stripe-0.bin" names one schema-3 stripe with A="0,3", B="1,4", and C="2,5"
      And the active schema-2 fault plan makes committed shard 0 on A unavailable after manifest commit and before its health probe
      When A's process-local monitor inspects that exact current shard obligation
      Then it verifies the current Ratis generation before and after the filesystem probe
      And it ensures exactly one canonical job identified by repair kind, bucket, key, generation 9, stripe 0, shard 0, artifact, and target node A
      And Ratis rather than scanner memory owns deduplication, attempts, claims, retries, fencing, terminal outcome, and snapshot recovery
      But exact healthy shards, stale generations, non-authoritative locations, unrelated objects, raw paths, PA-6 plans, and repeated observations create no additional job

    @REQ-CLUSTER-029 @functional-requirement @non-functional-requirement @erasure-coding @healing @reconstruction @streaming @integrity @implemented-and-validated
    Scenario: A claimed worker reconstructs one target from exactly four authoritative survivors
      Given one current shard-repair job for generation 9, stripe 0, shard 0, and target A is "READY"
      When A claims the job with its stable node identity, process session, and monotonic claim generation
      Then the worker resolves survivor identities only from the current committed EC_4_2 reference
      And it reads at most four distinct checksum-valid 1048576-byte survivors through local filesystem or bounded grpc-java/mTLS transfer
      And it rejects duplicate, stale, short, corrupt, wrong-location, or non-committed survivor evidence without trying an inferred or fallback target
      And fixed EC 4+2 reconstruction runs on a bounded worker and verifies the regenerated shard against its committed length and SHA-256
      And payload bytes remain outside Ratis while only typed job, claim, retry, and outcome evidence enters consensus

    @REQ-CLUSTER-029 @functional-requirement @non-functional-requirement @erasure-coding @healing @durability @fencing @restart-safety @implemented-and-validated
    Scenario: Replacement publication is atomic idempotent and fenced across interruption
      Given a claimed worker has reconstructed the exact current generation-9 shard 0 for A
      When execution is interrupted before staging, during transfer, after staging, before atomic replacement, after replacement before result commit, or after committed result with its reply withheld
      Then retry never exposes a partial shard and never treats unverified bytes as a durable replacement
      And current generation, shard identity, location, claim generation, node identity, and process session are revalidated before replacement and before success
      And an already exact target completes idempotently without another reconstruction or replacement
      And stale workers, stale claims, changed references, changed locations, and changed committed checksums cannot publish or report success
      And restart, snapshot recovery, and leader change preserve one canonical terminal outcome without payload in Ratis

    @REQ-CLUSTER-029 @functional-requirement @non-functional-requirement @erasure-coding @healing @observability @blast-radius @implemented-and-validated
    Scenario: Bounded EC healing reports explicit blocked and restored outcomes
      Given one-stripe RECOVERABLE fault plans select at most two committed EC 4+2 shards and EXPECT_BLOCKED plans select exactly three
      When the monitor and consensus-owned worker process one selected target at a time
      Then four valid survivors permit an exact atomic replacement and terminal outcome "SUCCEEDED"
      But fewer than four valid survivors produce visible finite "BLOCKED" state without replacement publication or false success
      And inspection exposes bounded scan, healthy, unavailable, corrupt, ensure, deduplication, claim, survivor-read, reconstruction, replacement, retry, blocked, obsolete, and success counters
      And lifecycle teardown restores deterministic fault state independently of the product repair result
      But this bounded slice excludes clustered S3 EC reads, multi-stripe objects, rebalance, orphan cleanup, dynamic membership, parameterized EC, generalized chaos, scale, and production readiness

  Rule: A bounded fixed-EC rebalance changes placement only after verified copy and consensus publication

    @REQ-CLUSTER-031 @functional-requirement @non-functional-requirement @erasure-coding @rebalance @integrity @consistency @implemented-and-validated
    Scenario: A two-shard swap preserves the fixed three-domain EC safety invariant
      Given current generation 13 contains one schema-3 EC_4_2 stripe with A="0,3", B="1,4", and C="2,5"
      And rebalance operation "rebalance-ec-g13-swap-0-1" targets A="1,3", B="0,4", and C="2,5" while retaining two shards in each failure domain
      When coordinator A verifies all six current shard identities and stages only moved shards 0 and 1 through bounded filesystem or grpc-java/mTLS transfer
      Then four unchanged obligations and two newly durable targets produce six exact operation-bound acknowledgements
      And Ratis atomically commits generation 14 only after the current reference, membership, topology epoch, policy epoch, target layout, lengths, and SHA-256 values are revalidated
      And generation 14 preserves the logical object length, SHA-256, ETag, and four-of-six one-node-loss reconstructability without payload in consensus
      And the generation-13 reference remains authoritative until that single placement transition commits

    @REQ-CLUSTER-031 @functional-requirement @non-functional-requirement @erasure-coding @rebalance @capacity @failure-handling @implemented-and-validated
    Scenario: Destination capacity or transfer failure preserves the original authoritative layout
      Given current generation 13 is readable and destination B rejects moved shard 0 before a durable acknowledgement because capacity is unavailable
      When the bounded rebalance operation evaluates its six target obligations
      Then no generation-14 placement reference is committed and generation 13 remains exactly readable from its original locations
      And no missing, short, corrupt, wrong-node, wrong-operation, stale-epoch, or non-durable evidence counts as a target acknowledgement
      And any moved shard staged before failure remains unpublished by consensus and unreachable pending separately fenced cleanup
      But the failed rebalance never deletes an original shard or reduces the current four-survivor threshold

    @REQ-CLUSTER-031 @functional-requirement @non-functional-requirement @erasure-coding @rebalance @fencing @race @implemented-and-validated
    Scenario: Reference or epoch change after copy fences stale rebalance publication
      Given both moved shards for generation 13 are durably staged at their proposed targets
      When the current object generation, topology epoch, policy epoch, membership, or exact target layout changes before publication
      Then the stale rebalance proposal cannot rewrite the newer current reference or report success
      And copied bytes remain non-authoritative and payload-free failure evidence identifies a typed stale-generation, stale-topology, or stale-policy outcome
      And neither retry nor scanner memory can convert stale copied bytes into an acknowledgement for a different operation

    @REQ-CLUSTER-031 @functional-requirement @non-functional-requirement @erasure-coding @rebalance @restart-safety @idempotency @implemented-and-validated
    Scenario: Committed placement replay returns one generation without a second move
      Given Ratis committed generation 14 for operation "rebalance-ec-g13-swap-0-1" but its success response was withheld
      When coordinator A restarts and replays that operation against observed generation 13
      Then it recognizes the exact committed operation and returns generation 14 without publishing generation 15
      And no shard is transferred, restaged, deleted, or acknowledged a second time
      And bounded payload-free counters expose validation, unchanged obligations, moved copies, publication, replay, failure, and fencing outcomes
      But this slice performs no old-location deletion, automated scheduler scan, dynamic membership, multi-stripe rebalance, parameterized EC, or production-readiness claim

  Rule: Fenced cleanup deletes only exact permanently retired EC shard locations

    @REQ-CLUSTER-032 @functional-requirement @non-functional-requirement @erasure-coding @orphan-cleanup @integrity @durability @implemented-and-validated
    Scenario: Consensus retirement makes two superseded rebalance sources safely deletable
      Given current generation 14 places shard 0 on B and shard 1 on A after operation "rebalance-ec-g13-swap-0-1"
      And exact superseded copies shard 0 on A and shard 1 on B remain durable and the retention interval has elapsed
      When Ratis retires each exact artifact and old location only after proving no current reference reaches either pair
      Then two canonical cleanup jobs and permanent publication tombstones are committed without payload bytes
      And target-local workers claim, authorize, verify, delete, fsync, and complete each exact retired copy
      And generation 14 remains exactly readable with two shards per failure domain

    @REQ-CLUSTER-032 @functional-requirement @non-functional-requirement @erasure-coding @orphan-cleanup @fencing @failure-handling @implemented-and-validated
    Scenario: Reachable stale or conflicting candidates fail closed before deletion
      Given a cleanup proposal arrives before retention or names a current shard location, a stale replacement generation or epoch, or bytes that differ from the retired checksum
      When retirement and target-local cleanup are evaluated
      Then early, current, or stale candidates receive typed rejection without a retirement tombstone or cleanup authorization
      And conflicting local bytes produce terminal "BLOCKED" audit state and remain untouched
      But absence from one reference or a process-local scanner result is never deletion authority

    @REQ-CLUSTER-032 @functional-requirement @non-functional-requirement @erasure-coding @orphan-cleanup @restart-safety @idempotency @implemented-and-validated
    Scenario: Crash after deletion resumes from committed authorization without a second unsafe decision
      Given an exact cleanup job has a consensus-committed deletion authorization token
      When its target worker deletes and fsyncs the retired shard but stops before committing completion
      Then restart observes the same authorized job and already-missing bytes complete idempotently as "SUCCEEDED"
      And stale claim or completion tokens cannot change the terminal outcome
      And the current generation remains unchanged and readable throughout recovery

    @REQ-CLUSTER-032 @functional-requirement @non-functional-requirement @erasure-coding @orphan-cleanup @restart-safety @audit @implemented-and-validated
    Scenario: Snapshot recovery retains cleanup authority history and permanent publication fences
      Given one retired shard cleanup is terminal and one remains deletion-authorized
      When all three Ratis voters restart from persisted state and snapshot evidence
      Then retirement tombstones, job states, claim generations, deletion tokens, and ordered audit events are unchanged
      And the authorized cleanup resumes while the terminal cleanup is not repeated
      And initial publication or later rebalance cannot name either retired artifact and location again
      But this slice excludes temporary-file scavenging, legacy artifacts, superseded-generation collection beyond the exact rebalance, bucket deletion, dynamic membership, and broad garbage collection

    @REQ-CLUSTER-033 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @failure-domain @implemented-and-validated
    Scenario: The bounded local geometry envelope is classified for three-node survivability
      Given validation mode "cluster application geometry contract with fixed A/B/C membership" is selected for requirement "REQ-CLUSTER-033"
      And the local EC envelope contains 46 geometries with k from 2 through 8, m from 1 through 8, and k+m at most 12
      When each geometry is evaluated against three distinct failure domains
      Then exactly 34 geometries are cluster-safe because balanced placement leaves at least k shards after loss of any one node
      And exactly 12 local geometries remain cluster-unsafe without weakening their requested k or m

    @REQ-CLUSTER-033 @functional-requirement @non-functional-requirement @erasure-coding @placement @determinism @failure-domain @implemented-and-validated
    Scenario: Every cluster-safe geometry has deterministic balanced shard placement
      Given committed membership contains stable nodes A, B, and C in three distinct failure domains
      When every one of the 34 cluster-safe geometries plans one schema-3 stripe by canonical shard index
      Then shard index modulo three selects the same sorted stable node on every replay
      And each node receives floor or ceiling of k+m divided by three obligations and never more than m
      And removing A, B, or C independently always leaves at least k authoritative shard identities

    @REQ-CLUSTER-033 @functional-requirement @non-functional-requirement @erasure-coding @placement @failure-handling @implemented-and-validated
    Scenario: Cluster-unsafe local geometries fail before placement side effects
      Given local geometries "3+1,4+1,5+1,5+2,6+1,6+2,7+1,7+2,7+3,8+1,8+2,8+3" cannot survive one balanced node loss
      When each geometry requests fixed A/B/C placement
      Then every request receives a typed invalid-geometry failure before any shard location is returned
      And no transfer, acknowledgement, Ratis command, object reference, fallback geometry, or reduced durability result is produced

    @REQ-CLUSTER-033 @functional-requirement @non-functional-requirement @erasure-coding @schema-3 @integrity @implemented-and-validated
    Scenario: Geometry identity is immutable across prepared and placed shard facts
      Given one prepared schema-3 stripe declares cluster-safe geometry k=3,m=4 and shard indices 0 through 6
      When its seven shard facts are validated and placed across A, B, and C
      Then every prepared and placed shard retains exact geometry identity "EC_3_4"
      And parity role, stripe length, per-data-shard logical length, stored length, checksum, artifact, and location remain self-consistent
      But a mixed geometry, duplicate index, missing index, or contradictory parity role rejects the prepared object

    @REQ-CLUSTER-033 @functional-requirement @non-functional-requirement @erasure-coding @publication-boundary @failure-handling @implemented-and-validated
    Scenario: Geometry planning alone does not bypass the parameterized publication barrier
      Given parameterized placement can produce complete geometry "EC_3_4" with seven exact shard obligations
      When the publication service evaluates those obligations without durable acknowledgements
      Then it rejects them before invoking the consensus publication port
      And fixed EC 4+2 publication remains backward compatible with its six exact acknowledgements
      But parameterized publication authority belongs to REQ-CLUSTER-034, representative EC 3+4 healing belongs to REQ-CLUSTER-035, representative clustered S3 reads belong to REQ-CLUSTER-036, and the representative exact two-shard rebalance belongs to REQ-CLUSTER-037
      And implemented-and-validated REQ-CLUSTER-038 governs non-destructive retirement of that swap's exact old shard-0/A and shard-1/B pairs, while REQ-CLUSTER-039 separately implements and validates version-2 claim, authorization, token, deletion, and target-local worker cleanup for only those pairs and broader garbage collection remains absent

    @REQ-CLUSTER-034 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @consensus @durability @implemented-and-validated
    Scenario: Every cluster-safe geometry requires all exact shard acknowledgements
      Given validation mode "parameterized EC publication with application acknowledgement contract and real three-voter Ratis restart" is selected for requirement "REQ-CLUSTER-034"
      And all 34 fixed-three-node-safe geometries have one complete deterministically placed schema-3 stripe
      When the parameterized publication barrier evaluates exact operation, artifact, location, length, SHA-256, topology epoch, and policy epoch evidence
      Then each geometry accepts exactly k+m unique durable acknowledgements
      And missing, conflicting, stale-geometry, wrong-location, wrong-operation, or non-durable evidence invokes no consensus command

    @REQ-CLUSTER-034 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @ratis @restart-safety @implemented-and-validated
    Scenario: Ratis commits and restores one exact parameterized EC reference
      Given geometry "EC_3_4" has seven exact durable acknowledgements for generation 0 under topology epoch "topology-34" and policy epoch "policy-34"
      When the versioned parameterized publication command is committed for bucket "req-cluster-034" and key "geometry/ec-3-4.bin"
      Then generation 1 records layout "EC_PARAMETERIZED", geometry "EC_3_4", all seven shard identities, and no payload bytes
      And the command encoding is distinct from legacy fixed EC 4+2 publication
      When all voters snapshot and restart from their original non-empty identity and Ratis roots
      Then the same generation, geometry, shard facts, and locations are restored exactly

    @REQ-CLUSTER-034 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @idempotency @restart-safety @implemented-and-validated
    Scenario: Parameterized publication replay is exact and coexists with legacy EC 4+2
      Given generation 1 for operation "publish-ec-3-4-g1" was committed but its success response was lost
      When the exact operation is replayed against prior generation 0
      Then Ratis returns generation 1 without committing generation 2 or changing any geometry fact
      And a separate legacy EC 4+2 reference still uses layout "EC_4_2" and its historical shard encoding
      And restart restores both layouts without translating either reference

    @REQ-CLUSTER-034 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @fencing @failure-handling @implemented-and-validated
    Scenario: Geometry and epoch changes fence parameterized publication
      Given a complete "EC_3_4" proposal was prepared against generation 0 and committed fixed A/B/C membership
      When its k, m, shard geometry, placement, topology epoch, policy epoch, or prior generation differs at the publication or consensus validation boundary
      Then every stale or contradictory proposal receives a typed failure without an authoritative reference
      And no fallback to EC 4+2, reduced shard set, whole-object replication, or payload-in-Ratis path is permitted

    @REQ-CLUSTER-034 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @lifecycle-boundary @failure-handling @implemented-and-validated
    Scenario: Parameterized publication does not silently enable unvalidated lifecycle operations
      Given one current authoritative "EC_3_4" generation is available after restart
      When parameterized retirement, tombstone, deletion, or cleanup evaluates that reference
      Then each destructive lifecycle operation fails closed before retirement, tombstone, deletion authorization, deletion, or cleanup side effects
      But parameterized healing is separately governed by REQ-CLUSTER-035 and representative clustered S3 reads by REQ-CLUSTER-036
      And REQ-CLUSTER-037 implements and validates only one request-scoped one-stripe EC 3+4 exact two-shard swap
      And implemented-and-validated REQ-CLUSTER-038 governs non-destructive retirement of its exact old shard-0/A and shard-1/B pairs, while REQ-CLUSTER-039 separately implements and validates version-2 cleanup for only those pairs and broader rebalance or cleanup remains absent

    @REQ-CLUSTER-035 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @healing @monitoring @consistency @implemented-and-validated
    Scenario: A parameterized shard observation creates one geometry-bound consensus job
      Given validation mode "authoritative EC_3_4 healing with real three-voter Ratis, filesystem shards, grpc-java/mTLS survivor reads, and bounded reconstruction" is selected for requirement "REQ-CLUSTER-035"
      And current generation 1 for bucket "req-cluster-035" and key "healing/data-shard-0.bin" is one authoritative schema-3 "EC_3_4" stripe with A="0,3,6", B="1,4", and C="2,5"
      And committed data shard 0 on A becomes unavailable before its exact local probe
      When A's process-local monitor inspects that current geometry-bound obligation twice
      Then Ratis owns exactly one canonical repair job whose versioned identity retains geometry "EC_3_4", stripe 0, shard 0, artifact, generation, and target A
      And the repeated observation is deduplicated without raw path, payload, inferred geometry, or another job

    @REQ-CLUSTER-035 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @healing @reconstruction @streaming @integrity @implemented-and-validated
    Scenario: A parameterized data shard is reconstructed from exactly k authoritative survivors
      Given one current "EC_3_4" repair job targets unavailable data shard 0 on A
      When A claims and executes that job under its stable identity, process session, and monotonic claim generation
      Then the worker selects exactly 3 distinct checksum-valid committed survivors in canonical shard order
      And local filesystem plus bounded grpc-java/mTLS reads accept only their named locations, lengths, checksums, stripe, and geometry
      And bounded GF(256) reconstruction regenerates exact shard 0 bytes and atomically publishes them under the claim token
      And Ratis commits one terminal "SUCCEEDED" outcome without payload bytes or reference mutation

    @REQ-CLUSTER-035 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @healing @parity @integrity @implemented-and-validated
    Scenario: A parameterized parity shard is regenerated without whole-object fallback
      Given one current "EC_3_4" repair job targets unavailable parity shard 6 on A
      When A claims and executes that parity job from exactly 3 authoritative survivors
      Then the regenerated parity bytes match the committed one-MiB length and SHA-256
      And no fourth survivor, inferred ordering, whole-object replica, alternate object API, reference rewrite, or repair success before atomic publication occurs

    @REQ-CLUSTER-035 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @healing @failure-handling @observability @implemented-and-validated
    Scenario: Fewer than k valid survivors block parameterized healing visibly
      Given one current "EC_3_4" repair job targets unavailable shard 0 and only 2 other committed shards remain checksum-valid and readable
      When A claims and executes the bounded repair attempt
      Then the job reaches finite state "BLOCKED" without replacement, retry storm, fallback geometry, or false success
      And counters report one scan, one ensure, one claim, exactly 2 accepted survivor reads, zero reconstruction, zero replacement, and one blocked outcome

    @REQ-CLUSTER-035 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @healing @fencing @restart-safety @compatibility @implemented-and-validated
    Scenario: Geometry-aware repair authority survives restart and preserves legacy identity
      Given one ready "EC_3_4" shard job and one historical fixed EC 4+2 repair identity coexist in Ratis-compatible state
      When all voters snapshot and restart before the parameterized worker claims its job
      Then exact geometry, job identity, claim generation, and current-reference fences are unchanged
      And the restored worker completes only the exact current parameterized target
      And mixed geometry, changed generation, location, artifact, length, or checksum cannot publish replacement or success
      But the historical fixed EC 4+2 identity retains its version-1 encoding and existing REQ-CLUSTER-029 behavior
      And representative parameterized clustered S3 reads are separately governed by REQ-CLUSTER-036
      And REQ-CLUSTER-037 implements and validates only one request-scoped one-stripe EC 3+4 exact two-shard swap
      And implemented-and-validated REQ-CLUSTER-038 governs non-destructive retirement of its exact old shard-0/A and shard-1/B pairs, while REQ-CLUSTER-039 separately implements and validates version-2 cleanup for only those pairs and broader rebalance or cleanup remains absent

  Rule: One request-scoped parameterized EC 3+4 swap copies before versioned authority without destructive lifecycle rights

    @REQ-CLUSTER-037 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @rebalance @integrity @durability @consistency @grpc @mtls @filesystem @ratis @implemented-and-validated
    Scenario: Seven exact durable obligations precede one atomic EC 3+4 placement transition
      Given validation mode "bounded request-scoped parameterized EC 3+4 rebalance with real three-voter Ratis, filesystem artifacts, grpc-java UUID-bound mTLS, codec bytes, all-voter snapshot/restart, and filesystem inspection" is selected for requirement "REQ-CLUSTER-037"
      And generated fixture "target/test-fixtures/ep10/ec-rebalance-parameterized-one-stripe-3m.bin" contains exactly 3145728 bytes defined by byte formula "(absoluteOffset * 31 + 17) & 0xff", SHA-256 "54b6f4536052513c9a4f6aee7b74bfeb9d86c302b4770bc715b87fa96d9f61c3", and ETag "2b3b5747f773869f340a72bf78648286"
      And current generation g=21 for bucket "ep10-ec-rebalance-archive" and key "evidence/2026/ec/rebalance-parameterized-3-plus-4.bin" is one authoritative schema-3 layout "EC_PARAMETERIZED", reference encoding version 1, geometry "EC_3_4" with k=3 and m=4, stripe 0, topology epoch "topology-34", policy epoch "policy-34", and fixed sorted membership A, B, C
      And its complete current placement is A="0,3,6", B="1,4", and C="2,5", with exactly seven canonical 1048576-byte shard facts that preserve their index, data or parity role, logical lengths, artifact, and lowercase SHA-256
      And request-scoped operation "rebalance-parameterized-ec34-g21-swap-0-1" carries that complete observed reference and the only permitted complete target A="1,3,6", B="0,4", and C="2,5"
      And the exact resulting durable acknowledgement set is:
        | shard | operation                                           | artifact                           | target node and UUID                               | target filesystem path                                                                                  | stored length | lowercase SHA-256                                                 | topology epoch | policy epoch |
        | 0     | rebalance-parameterized-ec34-g21-swap-0-1           | ec34-rebalance-g21-s0-shard-0      | B / 22222222-2222-4222-8222-222222222222           | target/ep10/three-node/node-b/objects/ec34-rebalance-g21-s0-shard-0.artifact                             | 1048576       | 042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc | topology-34    | policy-34   |
        | 1     | rebalance-parameterized-ec34-g21-swap-0-1           | ec34-rebalance-g21-s0-shard-1      | A / 11111111-1111-4111-8111-111111111111           | target/ep10/three-node/node-a/objects/ec34-rebalance-g21-s0-shard-1.artifact                             | 1048576       | 042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc | topology-34    | policy-34   |
        | 2     | rebalance-parameterized-ec34-g21-swap-0-1           | ec34-rebalance-g21-s0-shard-2      | C / 33333333-3333-4333-8333-333333333333           | target/ep10/three-node/node-c/objects/ec34-rebalance-g21-s0-shard-2.artifact                             | 1048576       | 042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc | topology-34    | policy-34   |
        | 3     | rebalance-parameterized-ec34-g21-swap-0-1           | ec34-rebalance-g21-s0-shard-3      | A / 11111111-1111-4111-8111-111111111111           | target/ep10/three-node/node-a/objects/ec34-rebalance-g21-s0-shard-3.artifact                             | 1048576       | 042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc | topology-34    | policy-34   |
        | 4     | rebalance-parameterized-ec34-g21-swap-0-1           | ec34-rebalance-g21-s0-shard-4      | B / 22222222-2222-4222-8222-222222222222           | target/ep10/three-node/node-b/objects/ec34-rebalance-g21-s0-shard-4.artifact                             | 1048576       | 042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc | topology-34    | policy-34   |
        | 5     | rebalance-parameterized-ec34-g21-swap-0-1           | ec34-rebalance-g21-s0-shard-5      | C / 33333333-3333-4333-8333-333333333333           | target/ep10/three-node/node-c/objects/ec34-rebalance-g21-s0-shard-5.artifact                             | 1048576       | 042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc | topology-34    | policy-34   |
        | 6     | rebalance-parameterized-ec34-g21-swap-0-1           | ec34-rebalance-g21-s0-shard-6      | A / 11111111-1111-4111-8111-111111111111           | target/ep10/three-node/node-a/objects/ec34-rebalance-g21-s0-shard-6.artifact                             | 1048576       | 042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc | topology-34    | policy-34   |
      When coordinator A revalidates the complete current and target references and executes the request
      Then B copies only shard 0 from A at "127.0.0.1:19901" and A copies only shard 1 from B at "127.0.0.1:19902" through bounded readiness-gated grpc-java streams with frames no larger than 65536 bytes
      And both copy RPCs mutually authenticate the exact A and B stable UUIDs with certificates under "target/ep10/pki/nodes/A" and "target/ep10/pki/nodes/B" before a shard byte is accepted
      And source reads and target staging use the named real filesystem artifacts, while target publication requires complete length and SHA-256 verification, file fsync, atomic move, and parent-directory fsync
      And the five unchanged obligations are reverified at their authoritative filesystem locations and no shard is added, omitted, substituted, or reordered
      And exactly the seven listed unique durable acknowledgements, with no missing, extra, duplicate, conflicting, non-durable, or differently bound evidence, pass the application barrier
      And after complete reference, generation, geometry, membership, topology, policy, placement, and acknowledgement revalidation, Ratis command type 6 version 1 atomically changes authority from g=21 to exactly g+1=22
      And generation 22 retains layout "EC_PARAMETERIZED", reference encoding version 1, geometry "EC_3_4", the object length, SHA-256, ETag, every shard identity, and exactly A="1,3,6", B="0,4", and C="2,5"
      And generation 21 remains current until the single type-6 transition commits, with every object and shard payload byte absent from the Ratis command, log, result, and snapshot
      And old source shard 0 at "target/ep10/three-node/node-a/objects/ec34-rebalance-g21-s0-shard-0.artifact" and old source shard 1 at "target/ep10/three-node/node-b/objects/ec34-rebalance-g21-s0-shard-1.artifact" remain byte-exact and reachable through their original internal artifact stores after publication
      But REQ-CLUSTER-037 itself creates no retirement, publication fence, deletion authorization, deletion, cleanup job, cleanup worker, or cleanup side effect
      And non-destructive retirement of only those two old artifact-location pairs is separately implemented-and-validated by REQ-CLUSTER-038, while version-2 claim, authorization, token, deletion, and target-local worker cleanup for only those pairs is separately implemented-and-validated by REQ-CLUSTER-039 rather than by this rebalance requirement

    @REQ-CLUSTER-037 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @rebalance @failure-handling @durability @consistency @implemented-and-validated
    Scenario: A destination failure leaves the complete old generation current and readable
      Given validation mode "bounded request-scoped parameterized EC 3+4 rebalance with real three-voter Ratis, filesystem artifacts, grpc-java UUID-bound mTLS, codec bytes, all-voter snapshot/restart, and filesystem inspection" is selected for requirement "REQ-CLUSTER-037"
      And generation 21 has the complete authoritative EC 3+4 placement A="0,3,6", B="1,4", and C="2,5"
      And destination B fails atomic publication of shard 0 at "target/ep10/three-node/node-b/objects/ec34-rebalance-g21-s0-shard-0.artifact" before its durable acknowledgement
      When operation "rebalance-parameterized-ec34-g21-swap-0-1" evaluates all seven resulting obligations
      Then no type-6 command or generation 22 is committed and complete generation 21 remains current and readable from A="0,3,6", B="1,4", and C="2,5"
      And missing, short, corrupt, wrong-node, wrong-operation, wrong-artifact, wrong-length, wrong-checksum, stale-epoch, or non-durable evidence cannot satisfy the seven-acknowledgement barrier
      And every original shard including shard 0 on A and shard 1 on B remains byte-exact, authoritative, and reachable
      And any copied or staged target bytes remain non-authoritative and cannot be reused by another operation without complete reverification
      But failure performs no retirement, tombstone, deletion authorization, deletion, cleanup, fallback placement, reduced durability, or successful response

    @REQ-CLUSTER-037 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @rebalance @fencing @failure-handling @consistency @implemented-and-validated
    Scenario Outline: Stale generation geometry epoch or placement evidence cannot publish a parameterized swap
      Given validation mode "bounded request-scoped parameterized EC 3+4 rebalance with real three-voter Ratis, filesystem artifacts, grpc-java UUID-bound mTLS, codec bytes, all-voter snapshot/restart, and filesystem inspection" is selected for requirement "REQ-CLUSTER-037"
      And an otherwise complete request for operation "rebalance-parameterized-ec34-g21-swap-0-1" differs from current authority by "<difference>"
      When the application barrier or Ratis state machine independently revalidates the complete observed generation 21 and exact target generation 22
      Then the proposal receives a typed stale or contradictory failure without committing type 6 or changing current authority
      And no copied byte, durable acknowledgement, operation ID, planner output, or process-local memory can override the failed generation, geometry, epoch, membership, or placement fence
      And generation 21 and its complete original seven-shard placement remain current and readable
      But no fallback geometry, inferred location, retirement, tombstone, deletion authorization, deletion, or cleanup is permitted

      Examples: Required complete-reference fences
        | difference |
        | observed generation is 20 rather than current generation 21 |
        | geometry is EC 4+3 rather than committed EC 3+4 |
        | topology epoch is topology-33 rather than topology-34 |
        | policy epoch is policy-33 rather than policy-34 |
        | sorted membership omits stable node C |
        | current or target placement changes any location other than shard 0 A to B and shard 1 B to A |

    @REQ-CLUSTER-037 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @rebalance @restart-safety @idempotency @observability @implemented-and-validated
    Scenario: Lost-response replay returns the committed generation without another copy or generation
      Given validation mode "bounded request-scoped parameterized EC 3+4 rebalance with real three-voter Ratis, filesystem artifacts, grpc-java UUID-bound mTLS, codec bytes, all-voter snapshot/restart, and filesystem inspection" is selected for requirement "REQ-CLUSTER-037"
      And Ratis committed generation 22 for operation "rebalance-parameterized-ec34-g21-swap-0-1", observed generation 21, and the exact target A="1,3,6", B="0,4", and C="2,5", but its success response was lost
      When coordinator A restarts and replays that exact operation against observed generation 21 and the same complete target
      Then the committed deduplication result returns generation 22 without a generation 23 or another Ratis transition
      And replay performs zero filesystem shard reads, verifications, staging writes, fsyncs, grpc-java RPCs, shard copies, durable acknowledgements, or target replacements
      And counters retain exactly two moved copies, five unchanged-obligation verifications, seven accepted acknowledgements, one committed publication, and one response-loss replay for the original request
      But reusing that operation ID with any different observed or target fact fails closed without another generation, retirement, tombstone, deletion, or cleanup

    @REQ-CLUSTER-037 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @rebalance @compatibility @restart-safety @lifecycle-boundary @ratis @implemented-and-validated
    Scenario: Versioned rebalance authority survives all-voter restart without changing historical bytes or enabling cleanup
      Given validation mode "bounded request-scoped parameterized EC 3+4 rebalance with real three-voter Ratis, filesystem artifacts, grpc-java UUID-bound mTLS, codec bytes, all-voter snapshot/restart, and filesystem inspection" is selected for requirement "REQ-CLUSTER-037"
      And committed generation 22 records operation "rebalance-parameterized-ec34-g21-swap-0-1", layout "EC_PARAMETERIZED", reference encoding version 1, geometry "EC_3_4", snapshot schema 4, and A="1,3,6", B="0,4", and C="2,5"
      And historical fixed EC 4+2 command type 4 bytes and committed-reference bytes are captured with SHA-256 manifests beneath "target/test-fixtures/ep10/control-codec/fixed-rebalance-type-4" before the parameterized command codec is exercised
      When the codec encodes and decodes the parameterized rebalance as command type 6 and command version 1
      Then its complete observed and target references round-trip without reinterpreting the historical unversioned type-4 command family
      And every type-6 command version other than 1, represented by unknown version 2, is rejected before state-machine application without a generation or deduplication result
      And the historical type-4 command bytes and historical fixed committed-reference bytes remain byte-for-byte equal to their captured fixtures and SHA-256 manifests
      And parameterized committed-reference encoding remains version 1, snapshot writes remain schema 4, and historical snapshot schemas 1 through 3 remain readable without translation
      When all voters A, B, and C snapshot, stop, discard process memory, and restart from their original non-empty identity, Ratis, and object roots with seed order "C,A,B"
      Then every voter restores generation 22, its exact operation result, EC 3+4 geometry, epochs, metadata, seven shard facts, and resulting locations without another copy or generation
      And old source shard 0 on A and shard 1 on B remain byte-for-byte equal to their committed 1048576-byte SHA-256 facts and reachable by exact internal artifact lookup after publication and restart
      And neither restart nor restored non-authoritative source bytes create retirement, tombstone, deletion authorization, deletion, cleanup job, cleanup worker, or cleanup side effect
      But this representative one-stripe EC 3+4 slice grants no scheduler, capacity policy, other geometry, multi-stripe or multi-object rebalance, dynamic membership, scale, broad garbage collection, broad REQ-CLUSTER-017, generalized chaos, or production-readiness claim
      And non-destructive retirement of its exact old shard-0/A and shard-1/B pairs is separately implemented-and-validated by REQ-CLUSTER-038, while version-2 claim, authorization, token, deletion, and target-local worker cleanup for only those pairs is separately implemented-and-validated by REQ-CLUSTER-039 rather than by this rebalance requirement

  Rule: Consensus may retire only the two exact superseded EC 3+4 source pairs without executing cleanup

    @REQ-CLUSTER-038 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @retirement @consensus @fencing @durability @integrity @filesystem-inspection-required @implemented-and-validated
    Scenario: Two independent retained and globally unreachable source pairs become exact fenced READY retirements
      Given validation mode "bounded parameterized EC 3+4 retirement with real three-voter Ratis, codec bytes, all-voter snapshot/restart, global current-reference inspection, and filesystem inspection" is selected for requirement "REQ-CLUSTER-038"
      And current generation 22 for bucket "ep10-ec-rebalance-archive" and key "evidence/2026/ec/rebalance-parameterized-3-plus-4.bin" was committed from generation 21 by operation "rebalance-parameterized-ec34-g21-swap-0-1" at "2026-07-16T12:00:00Z"
      And the complete current reference has layout "EC_PARAMETERIZED", reference encoding version 1, one schema-3 stripe, geometry "EC_3_4" with k=3 and m=4, logical length 3145728, object SHA-256 "54b6f4536052513c9a4f6aee7b74bfeb9d86c302b4770bc715b87fa96d9f61c3", ETag "2b3b5747f773869f340a72bf78648286", topology epoch "topology-34", policy epoch "policy-34", and fixed sorted membership A, B, C
      And its seven current immutable shard facts in canonical index order are:
        | shard | role   | artifact                      | current node and UUID                             | current filesystem path                                                                               | stripe logical length | data logical length | stored length | lowercase SHA-256                                                 |
        | 0     | data   | ec34-rebalance-g21-s0-shard-0 | B / 22222222-2222-4222-8222-222222222222         | target/ep10/three-node/node-b/objects/ec34-rebalance-g21-s0-shard-0.artifact                           | 3145728               | 1048576             | 1048576       | 042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc |
        | 1     | data   | ec34-rebalance-g21-s0-shard-1 | A / 11111111-1111-4111-8111-111111111111         | target/ep10/three-node/node-a/objects/ec34-rebalance-g21-s0-shard-1.artifact                           | 3145728               | 1048576             | 1048576       | 042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc |
        | 2     | data   | ec34-rebalance-g21-s0-shard-2 | C / 33333333-3333-4333-8333-333333333333         | target/ep10/three-node/node-c/objects/ec34-rebalance-g21-s0-shard-2.artifact                           | 3145728               | 1048576             | 1048576       | 042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc |
        | 3     | parity | ec34-rebalance-g21-s0-shard-3 | A / 11111111-1111-4111-8111-111111111111         | target/ep10/three-node/node-a/objects/ec34-rebalance-g21-s0-shard-3.artifact                           | 3145728               | 1048576             | 1048576       | 042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc |
        | 4     | parity | ec34-rebalance-g21-s0-shard-4 | B / 22222222-2222-4222-8222-222222222222         | target/ep10/three-node/node-b/objects/ec34-rebalance-g21-s0-shard-4.artifact                           | 3145728               | 1048576             | 1048576       | 042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc |
        | 5     | parity | ec34-rebalance-g21-s0-shard-5 | C / 33333333-3333-4333-8333-333333333333         | target/ep10/three-node/node-c/objects/ec34-rebalance-g21-s0-shard-5.artifact                           | 3145728               | 1048576             | 1048576       | 042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc |
        | 6     | parity | ec34-rebalance-g21-s0-shard-6 | A / 11111111-1111-4111-8111-111111111111         | target/ep10/three-node/node-a/objects/ec34-rebalance-g21-s0-shard-6.artifact                           | 3145728               | 1048576             | 1048576       | 042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc |
      And exactly these generation-21 superseded artifact-location pairs remain as 1048576-byte files with lowercase SHA-256 "042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc":
        | shard | role | retired node and UUID                             | retired filesystem path                                                                               | exact current replacement node and UUID                    |
        | 0     | data | A / 11111111-1111-4111-8111-111111111111         | target/ep10/three-node/node-a/objects/ec34-rebalance-g21-s0-shard-0.artifact                           | B / 22222222-2222-4222-8222-222222222222                  |
        | 1     | data | B / 22222222-2222-4222-8222-222222222222         | target/ep10/three-node/node-b/objects/ec34-rebalance-g21-s0-shard-1.artifact                           | A / 11111111-1111-4111-8111-111111111111                  |
      And at "2026-07-16T12:05:00Z" each exact old pair is unreachable across every current whole-object, historical fixed-EC, and parameterized-EC reference in every bucket and object-key namespace
      When independent command IDs "6e04b7d0-2ea2-4f1f-8c33-d5576225386b" and "9fa2e461-a5bb-4f07-922e-f99fe3ac24c2" commit one cleanup-family type-41 version-2 "RETIRE" transition for shard 0 on A and shard 1 on B respectively
      Then consensus atomically creates exactly one immutable geometry-aware identity-V2 retirement record per supplied pair in state "READY"
      And each record retains generation 22, k=3, m=4, stripe 0, its exact shard role, artifact, old UUID and location, current replacement UUID and location, stored length, lowercase SHA-256, operation, and current topology and policy epochs
      And exactly two permanent global publication fences reject those old artifact-location pairs from every present and future whole-object, fixed-EC, parameterized-EC, initial-publication, and rebalance authority path without fencing either current replacement pair
      And after every voter’s Ratis log and snapshot inventory stabilizes, object and shard payload bytes are absent from the command, log, result, retirement record, and snapshot
      And the old shard-0/A and shard-1/B files remain present and byte-for-byte equal to their exact 1048576-byte SHA-256 facts
      But neither accepted retirement creates a claim, deletion authorization, deletion token, byte inspection, deletion, fsync, cleanup dispatch, or state beyond "READY"

    @REQ-CLUSTER-038 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @retirement @consistency @fencing @failure-handling @implemented-and-validated
    Scenario Outline: Stale contradictory reachable or early retirement evidence fails closed
      Given validation mode "bounded parameterized EC 3+4 retirement with real three-voter Ratis, codec bytes, all-voter snapshot/restart, global current-reference inspection, and filesystem inspection" is selected for requirement "REQ-CLUSTER-038"
      And current generation 22 is the exact one-stripe EC_PARAMETERIZED EC 3+4 replacement committed by operation "rebalance-parameterized-ec34-g21-swap-0-1" under topology epoch "topology-34" and policy epoch "policy-34"
      And a type-41 version-2 retirement candidate starts with exact shard 0 artifact "ec34-rebalance-g21-s0-shard-0" at old A UUID "11111111-1111-4111-8111-111111111111", replacement B UUID "22222222-2222-4222-8222-222222222222", data role, stripe logical length 3145728, data logical length 1048576, stored length 1048576, and lowercase SHA-256 "042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc"
      But that candidate or replicated current state has difference "<difference>"
      When the application boundary and Ratis state machine independently evaluate command ID "16d7dd62-7682-4139-bb04-28b7acdd301e" at the stated deterministic time
      Then retirement fails with a typed stale, contradictory, reachable, or retention-not-elapsed result
      And no identity-V2 retirement record, "READY" state, permanent publication fence, claim, deletion authority, or cleanup side effect is created
      And both old source files remain present and byte-exact without a Ratis payload

      Examples: Complete reference geometry fact location reachability and retention fences
        | difference |
        | observed replacement generation is 21 rather than current generation 22 |
        | replacement operation is rebalance-parameterized-ec34-g20-swap-0-1 rather than rebalance-parameterized-ec34-g21-swap-0-1 |
        | geometry is k=4,m=3 rather than k=3,m=4 |
        | topology epoch is topology-33 rather than topology-34 |
        | policy epoch is policy-33 rather than policy-34 |
        | shard 0 role is parity rather than data |
        | shard stripe index is 1 rather than 0 |
        | artifact is ec34-rebalance-g21-s0-shard-9 rather than ec34-rebalance-g21-s0-shard-0 |
        | stored length is 1048575 rather than 1048576 |
        | lowercase SHA-256 is 142d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc rather than the committed value |
        | retired location is B rather than A |
        | current replacement location is C rather than B |
        | the current generation-22 reference still reaches shard 0 at A |
        | current whole-object reference ep10-cross-object/evidence/2026/reachable/whole.bin reaches the exact artifact and A location |
        | current historical fixed-EC reference ep10-cross-object/evidence/2026/reachable/fixed-ec.bin reaches the exact artifact and A location |
        | current parameterized-EC reference ep10-cross-object/evidence/2026/reachable/parameterized-ec.bin reaches the exact artifact and A location |
        | command time is 2026-07-16T12:04:59.999999999Z before the 2026-07-16T12:05:00Z retention boundary |

    @REQ-CLUSTER-038 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @retirement @idempotency @deduplication @consensus @failure-handling @implemented-and-validated
    Scenario: Exact replay deduplicates while command and canonical identity conflicts fail closed
      Given validation mode "bounded parameterized EC 3+4 retirement with real three-voter Ratis, codec bytes, all-voter snapshot/restart, global current-reference inspection, and filesystem inspection" is selected for requirement "REQ-CLUSTER-038"
      And command ID "6e04b7d0-2ea2-4f1f-8c33-d5576225386b" committed one "READY" identity-V2 record for generation-22 EC 3+4 shard 0 artifact "ec34-rebalance-g21-s0-shard-0" at old A after retention and global unreachability, but its response was lost
      When that exact command ID, complete replacement reference, operation, geometry, epochs, immutable shard facts, old A location, current B replacement, and deterministic timestamp are replayed
      Then the committed command result returns the same canonical retirement ID and same "READY" record without another record, fence, event sequence, state transition, or timestamp
      When independent retry command ID "d467e1e2-4afe-42b4-8a31-17b50089058f" proposes the same complete immutable retirement facts
      Then canonical identity deduplication returns that same record and fence without another logical retirement
      But reusing command ID "6e04b7d0-2ea2-4f1f-8c33-d5576225386b" with policy epoch "policy-35" fails as a command-ID conflict
      And proposing the same canonical identity with operation "rebalance-parameterized-ec34-g20-swap-0-1", topology epoch "topology-35", or policy epoch "policy-35" fails as conflicting immutable facts rather than an idempotent replay or alternate job
      And every conflict leaves the accepted record, permanent fence, current generation 22, old file bytes, and zero cleanup authority unchanged
      And no replay or conflict places object or shard payload bytes in Ratis

    @REQ-CLUSTER-038 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @retirement @lifecycle-boundary @fencing @scheduler @filesystem @implemented-and-validated
    Scenario: Retirement-only evidence creates READY records without a cleanup lifecycle action
      Given validation mode "bounded parameterized EC 3+4 retirement with real three-voter Ratis, codec bytes, all-voter snapshot/restart, global current-reference inspection, and filesystem inspection" is selected for requirement "REQ-CLUSTER-038"
      And the exact shard-0/A and shard-1/B identity-V2 retirement records coexist in "READY" with historical fixed EC 4+2 identity-V1 cleanup jobs
      When query type 51 version 1 reads either canonical identity-V2 ID and query type 52 version 1 polls either retired target
      Then neither query returns or selects an identity-V2 record for cleanup
      When type 42 "CLAIM", type 43 "AUTHORIZE_DELETE", type 44 "COMPLETE", or type 45 "BLOCK" version 1 targets either identity-V2 READY record
      Then each command rejects the representation mismatch without a claim generation, deletion authorization, deletion token, audit transition, or state change
      When either REQ-CLUSTER-038 type-41 version-2 "RETIRE" command commits or its exact result replays
      Then that retirement transition only creates or returns its READY record and permanent publication fence without a query selection, claim, authorization, token, local probe, deletion, fsync, completion, block, dispatch, or worker action
      And immediately after the retirement transition and before separate REQ-CLUSTER-039 cleanup, both old filesystem paths remain present with exact length 1048576 and lowercase SHA-256 "042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc"
      But only REQ-CLUSTER-039 separately enables and validates version-2 query, claim, authorization, token, deletion, completion, block, and target-local worker cleanup, none of which is evidence for REQ-CLUSTER-038

    @REQ-CLUSTER-038 @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @retirement @compatibility @restart-safety @ratis @snapshot @implemented-and-validated
    Scenario: Geometry-aware retirement versioning survives restart without changing fixed cleanup bytes
      Given validation mode "bounded parameterized EC 3+4 retirement with real three-voter Ratis, codec bytes, all-voter snapshot/restart, global current-reference inspection, and filesystem inspection" is selected for requirement "REQ-CLUSTER-038"
      And identity V2 for shard 0 binds the length-delimited domain "EC_ARTIFACT_RETIREMENT", identity version 2, bucket "ep10-ec-rebalance-archive", key "evidence/2026/ec/rebalance-parameterized-3-plus-4.bin", replacement generation 22, k=3, m=4, stripe 0, shard 0, artifact "ec34-rebalance-g21-s0-shard-0", and retired A UUID "11111111-1111-4111-8111-111111111111" in that canonical order
      And type 41 version 2 carries the complete observed generation-22 replacement reference and exact geometry-bearing retirement facts for only that parameterized "RETIRE" transition
      And historical fixed EC 4+2 identity-V1 bytes, type-41 version-1 "RETIRE" command bytes, and fixed-only snapshot bytes are captured with SHA-256 manifests beneath "target/test-fixtures/ep10/control-codec/fixed-cleanup-version-1"
      And readable historical snapshot schemas 1, 2, 3, and 4 are captured beneath "target/test-fixtures/ep10/control-codec/historical-snapshots"
      And mixed state contains the two parameterized identity-V2 "READY" records plus one historical fixed EC 4+2 identity-V1 cleanup record
      When the codec round-trips identity V2 and type 41 version 2 and every voter writes snapshot schema 5
      Then schema 5 stores an explicit retirement representation version per record, exact k=3 and m=4 for each parameterized record, all immutable retirement facts, command deduplication results, and both permanent fences without payload bytes
      And type 41 version 1 retains its historical fixed meaning, while type 41 unknown version 3, unknown identity version 3, trailing or contradictory geometry data, unknown embedded retirement version 3, unknown snapshot schema 6, and mixed duplicate identities with different facts fail closed
      When all voters A, B, and C stop, discard process memory, and restart from their original non-empty identity and Ratis roots with seed order "C,A,B"
      Then every voter restores exactly two parameterized identity-V2 records in "READY", their command results and permanent fences, and the historical fixed identity-V1 record without enabling parameterized cleanup
      And the fixed EC 4+2 identity-V1 bytes, type-41 version-1 command bytes, and fixed-only snapshot bytes remain byte-for-byte equal to their captured fixtures and SHA-256 manifests
      And snapshot schemas 1 through 4 remain readable with their existing meanings, fixed-only state retains its historical snapshot selection and bytes, and parameterized committed-reference encoding remains version 1
      And the two old source files remain present and byte-exact after every restart
      But version-2 cleanup for only these two records is separately enabled and validated by REQ-CLUSTER-039 rather than this retirement/restart requirement, while broad or all-geometry retirement, multi-stripe or multi-object retirement, cleanup beyond the exact two pairs, broad discovery or garbage collection, dynamic membership, scale, readiness, broad REQ-CLUSTER-017, generalized chaos, and production claims remain absent

  Rule: Only the two retired EC 3+4 source pairs may enter version-isolated target-local cleanup

    @REQ-CLUSTER-039 @spec @phase-ep10 @cluster @multi-node @internal-api @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @orphan-cleanup @consensus @scheduler @fencing @durability @implemented-and-validated
    Scenario Outline: Version-2 queries select only eligible target-local version-2 cleanup authority
      Given validation mode "exact two-pair parameterized EC 3+4 cleanup with real three-voter Ratis, target-local real filesystem, codec compatibility, all-voter snapshot/restart, bounded scheduler counters, and filesystem inspection" is selected for requirement "REQ-CLUSTER-039"
      And REQ-CLUSTER-038 has already committed only these identity-V2 READY records and permanent fences:
        | shard | canonical retirement ID                                                        | retired target and UUID                            | exact retired filesystem path                                                                            |
        | 0     | retired-ec-6eb83078c0d8b3129c2d8729b0653ac5a7f0862cecfe6c73612ce6ed77f5359f | A / 11111111-1111-4111-8111-111111111111          | target/ep10/three-node/node-a/objects/ec34-rebalance-g21-s0-shard-0.artifact                            |
        | 1     | retired-ec-19309ffef43365836696907378453edc0f3efe543fe4e2ea839d39f704bbbcbc | B / 22222222-2222-4222-8222-222222222222          | target/ep10/three-node/node-b/objects/ec34-rebalance-g21-s0-shard-1.artifact                            |
      And the isolated query fixture places "<retirement_id>" in eligible state "<eligible_state>" for target <target> while the other exact identity-V2 record is ineligible
      And mixed consensus state also contains historical fixed EC 4+2 identity-V1 jobs in READY, expired CLAIMED, and DELETION_AUTHORIZED states
      When query type 52 version 2 requests target UUID "<target_uuid>" with limit 16
      Then it returns "<retirement_id>" and no identity-V1 job in canonical retirement-ID order
      And only version-2 READY, expired CLAIMED, and DELETION_AUTHORIZED records are eligible, while live CLAIMED, BLOCKED, and SUCCEEDED records are excluded
      And the query hard limit is 16; zero, negative, above-16, contradictory-target, unknown-version, malformed, or trailing-data requests fail closed without a partial page
      When query type 52 version 1 requests that same target and query type 51 versions 1 and 2 read each representation's canonical ID
      Then version-1 query 52 returns only eligible fixed identity-V1 jobs
      And query type 51 version 1 cannot resolve "<retirement_id>", while version 2 resolves only that exact identity-V2 job and cannot resolve an identity-V1 ID
      And no query result creates a claim, authorization, token, filesystem probe, deletion, fsync, state transition, or payload in Ratis

      Examples: Both exact targets in every version-2 scheduler-eligible state
        | target | target_uuid                          | retirement_id                                                                | eligible_state       |
        | A      | 11111111-1111-4111-8111-111111111111 | retired-ec-6eb83078c0d8b3129c2d8729b0653ac5a7f0862cecfe6c73612ce6ed77f5359f | READY                |
        | A      | 11111111-1111-4111-8111-111111111111 | retired-ec-6eb83078c0d8b3129c2d8729b0653ac5a7f0862cecfe6c73612ce6ed77f5359f | expired CLAIMED      |
        | A      | 11111111-1111-4111-8111-111111111111 | retired-ec-6eb83078c0d8b3129c2d8729b0653ac5a7f0862cecfe6c73612ce6ed77f5359f | DELETION_AUTHORIZED  |
        | B      | 22222222-2222-4222-8222-222222222222 | retired-ec-19309ffef43365836696907378453edc0f3efe543fe4e2ea839d39f704bbbcbc | READY                |
        | B      | 22222222-2222-4222-8222-222222222222 | retired-ec-19309ffef43365836696907378453edc0f3efe543fe4e2ea839d39f704bbbcbc | expired CLAIMED      |
        | B      | 22222222-2222-4222-8222-222222222222 | retired-ec-19309ffef43365836696907378453edc0f3efe543fe4e2ea839d39f704bbbcbc | DELETION_AUTHORIZED  |

    @REQ-CLUSTER-039 @spec @phase-ep10 @cluster @multi-node @internal-api @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @orphan-cleanup @consensus @filesystem @integrity @durability @implemented-and-validated
    Scenario Outline: An exact target-local probe permits one canonical authorization and durable deletion
      Given validation mode "exact two-pair parameterized EC 3+4 cleanup with real three-voter Ratis, target-local real filesystem, codec compatibility, all-voter snapshot/restart, bounded scheduler counters, and filesystem inspection" is selected for requirement "REQ-CLUSTER-039"
      And identity-V2 job "<retirement_id>" is READY for generation 22, EC_PARAMETERIZED geometry EC 3+4, stripe 0, data shard <shard>, artifact "<artifact>", retired <target> UUID "<target_uuid>", current replacement <replacement>, stored length 1048576, and lowercase SHA-256 "042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc"
      And retired path "<retired_path>" is a regular file with those exact bytes, while replacement path "<replacement_path>" is independently byte-exact and authoritative
      When target-local process session "<session>" commits command type 42 version 2 "<claim_command>" at "2026-07-16T12:06:00Z" with owner "<target_uuid>", deadline "2026-07-16T12:06:30Z", and next claim generation 1
      Then consensus records state CLAIMED, attempt 1, claim generation 1, that exact owner, session, and deadline without reading the filesystem
      When that same target-local process probes only "<retired_path>"
      Then the real filesystem probe reports exact regular-file identity, length 1048576, and lowercase SHA-256 "042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc"
      When command type 43 version 2 "<authorize_command>" carries that owner, session, claim generation, exact-probe result, and canonical token "<deletion_token>"
      Then consensus derives and stores exactly that "<retirement_id>-delete-v2-1" token, enters DELETION_AUTHORIZED, and clears the transient claim
      When the target-local artifact adapter presents that committed token, revalidates the exact length and SHA-256, deletes only "<retired_path>", and fsyncs its parent directory
      And command type 44 version 2 "<complete_command>" commits completion with that same token after durable deletion
      Then the job reaches SUCCEEDED exactly once and the retired path is absent
      And "<replacement_path>", all other current shard paths, and the generation-22 object remain byte-exact, authoritative, and readable as the 3145728-byte fixture with SHA-256 "54b6f4536052513c9a4f6aee7b74bfeb9d86c302b4770bc715b87fa96d9f61c3" and ETag "2b3b5747f773869f340a72bf78648286"
      And object bytes, shard bytes, byte excerpts, and probe streams are absent from Ratis commands, logs, results, events, and snapshots

      Examples: The only two authorized cleanup pairs
        | shard | target | target_uuid                          | replacement | retirement_id                                                                | artifact                           | retired_path                                                                                        | replacement_path                                                                                    | session          | claim_command                    | authorize_command                    | complete_command                    | deletion_token                                                                      |
        | 0     | A      | 11111111-1111-4111-8111-111111111111 | B           | retired-ec-6eb83078c0d8b3129c2d8729b0653ac5a7f0862cecfe6c73612ce6ed77f5359f | ec34-rebalance-g21-s0-shard-0     | target/ep10/three-node/node-a/objects/ec34-rebalance-g21-s0-shard-0.artifact                        | target/ep10/three-node/node-b/objects/ec34-rebalance-g21-s0-shard-0.artifact                          | a-cleanup-0061   | req039-claim-shard-0-a           | req039-authorize-shard-0-a           | req039-complete-shard-0-a           | retired-ec-6eb83078c0d8b3129c2d8729b0653ac5a7f0862cecfe6c73612ce6ed77f5359f-delete-v2-1 |
        | 1     | B      | 22222222-2222-4222-8222-222222222222 | A           | retired-ec-19309ffef43365836696907378453edc0f3efe543fe4e2ea839d39f704bbbcbc | ec34-rebalance-g21-s0-shard-1     | target/ep10/three-node/node-b/objects/ec34-rebalance-g21-s0-shard-1.artifact                        | target/ep10/three-node/node-a/objects/ec34-rebalance-g21-s0-shard-1.artifact                          | b-cleanup-0062   | req039-claim-shard-1-b           | req039-authorize-shard-1-b           | req039-complete-shard-1-b           | retired-ec-19309ffef43365836696907378453edc0f3efe543fe4e2ea839d39f704bbbcbc-delete-v2-1 |

    @REQ-CLUSTER-039 @spec @phase-ep10 @cluster @multi-node @internal-api @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @orphan-cleanup @fencing @failure-handling @integrity @durability @implemented-and-validated
    Scenario Outline: Conflicting local bytes block one pair without preventing the other exact cleanup
      Given validation mode "exact two-pair parameterized EC 3+4 cleanup with real three-voter Ratis, target-local real filesystem, codec compatibility, all-voter snapshot/restart, bounded scheduler counters, and filesystem inspection" is selected for requirement "REQ-CLUSTER-039"
      And both REQ-CLUSTER-038 identity-V2 records are READY with exact generation-22 retirement facts and independent permanent publication fences
      But retired path "<conflicting_path>" for "<blocked_id>" contains the 134-byte fixture with lowercase SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800" instead of its committed 1048576-byte SHA-256 fact
      When target <blocked_target> commits a current type-42 version-2 claim and probes that exact local path
      Then the probe classifies conflicting length and SHA-256 without deleting, truncating, replacing, renaming, or fsyncing the conflicting file
      When the same owner, process session, and claim generation commit type 45 version 2 with the exact conflict reason
      Then "<blocked_id>" becomes terminal BLOCKED with a payload-free audit event and the 134 conflicting bytes remain unchanged
      When target <successful_target> independently claims, exactly probes, authorizes, durably deletes, parent-fsyncs, and completes "<successful_id>" through command types 42, 43, and 44 version 2
      Then "<successful_id>" becomes SUCCEEDED and only "<successful_path>" is absent
      And the blocked file, both current replacement shards, the other five current shards, and the generation-22 object remain byte-exact and readable
      And no batch result, scheduler memory, blocked pair, or current-object mutation can determine the other pair's outcome

      Examples: Either exact pair may block independently
        | blocked_target | blocked_id                                                                    | conflicting_path                                                                                     | successful_target | successful_id                                                                 | successful_path                                                                                      |
        | A              | retired-ec-6eb83078c0d8b3129c2d8729b0653ac5a7f0862cecfe6c73612ce6ed77f5359f | target/ep10/three-node/node-a/objects/ec34-rebalance-g21-s0-shard-0.artifact                          | B                 | retired-ec-19309ffef43365836696907378453edc0f3efe543fe4e2ea839d39f704bbbcbc | target/ep10/three-node/node-b/objects/ec34-rebalance-g21-s0-shard-1.artifact                          |
        | B              | retired-ec-19309ffef43365836696907378453edc0f3efe543fe4e2ea839d39f704bbbcbc | target/ep10/three-node/node-b/objects/ec34-rebalance-g21-s0-shard-1.artifact                          | A                 | retired-ec-6eb83078c0d8b3129c2d8729b0653ac5a7f0862cecfe6c73612ce6ed77f5359f | target/ep10/three-node/node-a/objects/ec34-rebalance-g21-s0-shard-0.artifact                          |

    @REQ-CLUSTER-039 @spec @phase-ep10 @cluster @multi-node @internal-api @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @orphan-cleanup @fencing @durability @restart-safety @integrity @implemented-and-validated
    Scenario Outline: Crash after durable deletion resumes the same authorization as already-missing completion
      Given validation mode "exact two-pair parameterized EC 3+4 cleanup with real three-voter Ratis, target-local real filesystem, codec compatibility, all-voter snapshot/restart, bounded scheduler counters, and filesystem inspection" is selected for requirement "REQ-CLUSTER-039"
      And "<retirement_id>" is DELETION_AUTHORIZED for target "<target_uuid>", process session "<session>", claim generation 1, and canonical token "<deletion_token>"
      And every voter has durably written snapshot schema 6 containing that authorization, token, immutable retirement facts, permanent fence, ordered payload-free events, and exact type-42 and type-43 command results
      When the target-local adapter revalidates and deletes only "<retired_path>" and fsyncs its parent directory
      But all voters stop after durable deletion and before command type 44 version 2 is proposed
      When A, B, and C discard scheduler memory and restart from their original non-empty identity and Ratis roots with seed order "C,A,B"
      Then every voter restores the same DELETION_AUTHORIZED job, claim generation 1, and canonical token without a new claim, token, authorization, or filesystem deletion
      And query type 52 version 2 reselects that authorized job only for target "<target_uuid>"
      When its target-local worker presents the restored token and observes the exact retired path already missing
      Then already-missing is idempotent deletion success and type 44 version 2 commits SUCCEEDED exactly once without recreating or deleting any file
      When a version-1 lifecycle envelope, wrong target UUID, prior process session, claim generation 0, token from the other identity-V2 job, non-canonical token, or stale command is submitted after restart
      Then each type-42, type-43, type-44, or type-45 mutation fails closed as applicable without changing the restored result, event sequence, timestamp, attempt, generation, authorization, or filesystem
      And the other retired pair, both current replacement shards, all remaining current shards, and the generation-22 object stay byte-exact and readable throughout recovery

      Examples: Either target may crash at the durable-delete boundary
        | target | target_uuid                          | session          | retirement_id                                                                | retired_path                                                                                        | deletion_token                                                                      |
        | A      | 11111111-1111-4111-8111-111111111111 | a-cleanup-0061   | retired-ec-6eb83078c0d8b3129c2d8729b0653ac5a7f0862cecfe6c73612ce6ed77f5359f | target/ep10/three-node/node-a/objects/ec34-rebalance-g21-s0-shard-0.artifact                        | retired-ec-6eb83078c0d8b3129c2d8729b0653ac5a7f0862cecfe6c73612ce6ed77f5359f-delete-v2-1 |
        | B      | 22222222-2222-4222-8222-222222222222 | b-cleanup-0062   | retired-ec-19309ffef43365836696907378453edc0f3efe543fe4e2ea839d39f704bbbcbc | target/ep10/three-node/node-b/objects/ec34-rebalance-g21-s0-shard-1.artifact                        | retired-ec-19309ffef43365836696907378453edc0f3efe543fe4e2ea839d39f704bbbcbc-delete-v2-1 |

    @REQ-CLUSTER-039 @spec @phase-ep10 @cluster @multi-node @internal-api @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @orphan-cleanup @consensus @idempotency @deduplication @durability @restart-safety @implemented-and-validated
    Scenario Outline: Every version-2 lifecycle transition replays its exact result across restart
      Given validation mode "exact two-pair parameterized EC 3+4 cleanup with real three-voter Ratis, target-local real filesystem, codec compatibility, all-voter snapshot/restart, bounded scheduler counters, and filesystem inspection" is selected for requirement "REQ-CLUSTER-039"
      And identity-V2 job "retired-ec-6eb83078c0d8b3129c2d8729b0653ac5a7f0862cecfe6c73612ce6ed77f5359f" has the exact prerequisites for "<transition>"
      When command ID "<command_id>" commits type <command_type> version 2 with its complete job, representation, owner, session, generation, time, deadline, token, probe classification, and reason facts as applicable, but its response is lost
      Then consensus records exact result "<result>" and binds that command ID to every canonical command fact without payload bytes
      When all voters write snapshot schema 6, stop, discard process memory, and restart before that exact command is retried
      And the identical type, version, job, fence, time, deadline, token, probe classification, and reason facts replay with command ID "<command_id>"
      Then the recorded "<result>" is returned without another event, timestamp, attempt, claim generation, authorization, token, filesystem action, state transition, or completion
      But reusing "<command_id>" with a different type, version, job, owner, session, generation, time, deadline, token, probe classification, or reason fails as a command-ID conflict after restart
      And the accepted job, exact command result, current generation 22, permanent fences, replacement bytes, and filesystem outcome remain unchanged

      Examples: Exact replay for every version-2 transition
        | transition       | command_type | command_id                  | result                                  |
        | CLAIM            | 42           | req039-replay-claim-42      | CLAIMED at attempt 1 and generation 1   |
        | AUTHORIZE_DELETE | 43           | req039-replay-authorize-43  | DELETION_AUTHORIZED with canonical token |
        | COMPLETE         | 44           | req039-replay-complete-44   | SUCCEEDED                               |
        | BLOCK            | 45           | req039-replay-block-45      | BLOCKED                                 |

    @REQ-CLUSTER-039 @spec @phase-ep10 @cluster @multi-node @internal-api @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @orphan-cleanup @compatibility @consensus @fencing @durability @restart-safety @integrity @implemented-and-validated
    Scenario: Version-2 lifecycle codecs and schema 6 preserve every historical cleanup meaning
      Given validation mode "exact two-pair parameterized EC 3+4 cleanup with real three-voter Ratis, target-local real filesystem, codec compatibility, all-voter snapshot/restart, bounded scheduler counters, and filesystem inspection" is selected for requirement "REQ-CLUSTER-039"
      And historical fixed EC 4+2 type-41 through type-45 version-1 command bytes, query-type-51 and query-type-52 version-1 bytes, identity-V1 job bytes, deletion-token bytes, and snapshot bytes are captured with SHA-256 manifests beneath "target/test-fixtures/ep10/control-codec/fixed-cleanup-version-1"
      And snapshot schemas 1 through 4 are captured beneath "target/test-fixtures/ep10/control-codec/historical-snapshots", while exact mixed identity-V1 and identity-V2 READY state has the existing schema-5 bytes
      When cleanup command types 42, 43, 44, and 45 and query types 51 and 52 round-trip their explicit version-2 envelopes and type 41 version 2 round-trips its unchanged REQ-CLUSTER-038 RETIRE envelope
      Then each version-2 command or query retains its complete representation-version, canonical job, target, fence, time, deadline, token, reason, limit, cursor, and result facts as applicable
      And type 41 version 2 retains exactly its prior bytes and meaning without gaining cleanup execution authority
      And version-1 commands and queries cannot select or mutate identity-V2 jobs, while version-2 commands and queries cannot select or mutate identity-V1 jobs
      And unknown command or query versions, unsupported type-version pairs, trailing data, contradictory filters, and envelope-version, job-representation, or token-representation mismatch fail closed before replay lookup or state-machine mutation
      When one identity-V2 job enters CLAIMED, DELETION_AUTHORIZED, SUCCEEDED, or BLOCKED and every voter snapshots
      Then snapshot schema 6 stores every explicit retirement representation version, post-READY state, attempt, monotonic claim generation, current claim and deadline when applicable, canonical token, reason, timestamp, ordered payload-free event, permanent fence, immutable retirement fact, and exact version-2 command-result replay binding
      And schema 6 carries forward the existing type-41 version-2 command result without changing its meaning
      When all voters restore schema 6 plus later log entries
      Then every post-READY lifecycle fact and exact command result is restored, and exact replay or conflicting command-ID rejection has the same outcome as before restart
      And mixed fixed identity-V1 plus parameterized identity-V2 READY-only state still selects schema 5 with its existing byte-exact meaning and no post-READY version-2 fields
      And schemas 1 through 4 remain readable, while all fixed identity-V1 command, query, job, token, and snapshot fixture bytes and SHA-256 manifests remain byte-for-byte unchanged
      But unknown snapshot schema 7, unknown embedded retirement or command-result versions, duplicate IDs with conflicting facts, invalid lifecycle-token combinations, non-monotonic generations, and trailing snapshot data fail closed without partial restored authority

    @REQ-CLUSTER-039 @spec @phase-ep10 @cluster @multi-node @internal-api @functional-requirement @non-functional-requirement @erasure-coding @parameterized-geometry @orphan-cleanup @calendarization @backpressure @durability @restart-safety @implemented-and-validated
    Scenario: The bounded target-local calendar task suppresses overlap and never becomes cleanup authority
      Given validation mode "exact two-pair parameterized EC 3+4 cleanup with real three-voter Ratis, target-local real filesystem, codec compatibility, all-voter snapshot/restart, bounded calendar-task counters, and filesystem inspection" is selected for requirement "REQ-CLUSTER-039"
      And only shard-0/A and shard-1/B identity-V2 jobs from REQ-CLUSTER-038 exist, each with its exact retired target UUID, immutable 1048576-byte SHA-256 fact, and permanent publication fence
      And each process-local task has query limit 16, serial concat-style job execution, and at most one active scan and one active target-local cleanup
      When concurrent admitted calendar cycles reach A, B, and C while one version-2 query or worker action is delayed
      Then overlapping scans are suppressed, A can dispatch only shard-0/A, B can dispatch only shard-1/B, and C dispatches no cleanup
      And every accepted page is in canonical retirement-ID order, contains at most 16 target-local READY, expired CLAIMED, or DELETION_AUTHORIZED jobs, and is processed serially with active scan and worker counts never above one per task
      And the task dispatches only committed query results and performs no retirement inference, claim generation, deletion authorization, token derivation, Ratis mutation, or filesystem I/O itself
      When a task closes or all voters restart while work is pending
      Then process-local cursors, task state, overlap guards, and counters disappear without changing consensus state or granting another worker authority
      And recovery re-queries committed state, resumes only the exact target-local current claim or authorization under its consensus fence, and never trusts remembered work
      But this exact two-job slice performs no broad discovery or garbage collection, other geometry, stripe, object, or pair cleanup, dynamic membership, capacity-driven policy, scale, readiness, broad REQ-CLUSTER-017 completion, generalized chaos, EP-10 completion, or production-readiness claim

  Rule: The final schema-1 replica-frame fault is deterministic and cannot weaken whole-object quorum
    ADR 0030 schema 1 adds only its final replica-frame action at the real receiving transport boundary.
    This internal Ability reuses the application-owned plan vocabulary while the adapter alone owns
    grpc-java frames, mutual TLS, filesystem sinks, durable acknowledgements, and Ratis observations.
    Its declared semantic and resource modes are implemented and validated; no S3 runner is required.

    @REQ-CLUSTER-040 @functional-requirement @non-functional-requirement @fault-injection @integrity @grpc @mtls @durability @compatibility @fault-codec-required @implemented-and-validated
    Scenario: Schema 1 adds only the replica-frame combination without changing prior canonical bytes
      Given validation mode "schema-1 plan, rule, event, decision, outcome, and evidence codec compatibility with REQ-PIPELINE-019 and schema-2 REQ-CLUSTER-028 fixtures" is selected for requirement "REQ-CLUSTER-040"
      And the passing REQ-PIPELINE-019 canonical bytes and lowercase SHA-256 hashes are captured for every local plan, source-bit rule, temporary-byte rule, event, decision, outcome, and evidence fixture
      And the passing REQ-CLUSTER-028 canonical bytes and lowercase SHA-256 hashes are captured for every schema-2 plan, rule, event, decision, outcome, and evidence fixture
      When the additive schema-1 codec accepts its closed action matrix
      Then the matrix contains exactly:
        | representation            | semantic point                                         | action                         | exact coordinates                                                                                              |
        | LOGICAL_SOURCE_BYTES      | AFTER_SOURCE_CHECKSUM_BEFORE_PERSISTENCE               | FLIP_SOURCE_BIT                | operation, target, one-based occurrence, absolute artifact offset, and bit index                               |
        | UNPUBLISHED_TEMP_BYTES    | AFTER_TEMP_WRITE_BEFORE_PERSISTED_BYTE_VERIFICATION    | CORRUPT_UNPUBLISHED_TEMP_BYTE  | operation, target, one-based occurrence, absolute artifact offset, and non-zero XOR mask                       |
        | REPLICA_FRAME_BYTES       | AFTER_REPLICA_FRAME_RECEIVE_BEFORE_SINK_VERIFICATION   | MUTATE_REPLICA_FRAME_BYTE      | operation, target UUID, one-based frame occurrence and index, absolute artifact offset, in-frame offset, bit index, and non-zero XOR mask |
      And the replica combination fixes stable operation and target identities before evaluation and requires frame index and offsets to identify the same byte
      And existing REQ-PIPELINE-019 local plans and rules decode and re-encode to their exact prior bytes and hashes without a new field, default, action, decision, outcome, or evidence record
      And every schema-2 REQ-CLUSTER-028 constructor, serialized form, canonical hash, action matrix, default, decision, outcome, evidence ordering, and behavior remains byte-for-byte exact
      And schema 1 never inherits either committed-shard action, while schema 2 never inherits any source, temporary-byte, or replica-frame action
      And the dual non-production guards, production prohibition, one-plan limit, and allocation-free disabled port retain their REQ-PIPELINE-019 and REQ-CLUSTER-028 meanings

    @REQ-CLUSTER-040 @functional-requirement @non-functional-requirement @fault-injection @integrity @grpc @mtls @durability @consensus @ratis @filesystem @observability @implemented-and-validated
    Scenario Outline: One corrupted remote replica is rejected while two exact durable acknowledgements publish
      Given validation mode "fixed A/B/C whole-object N=3/W=2 with real grpc-java UUID-bound mTLS, real filesystem, deterministic plan and evidence, Ratis publication observation, and finite resource inspection" is selected for requirement "REQ-CLUSTER-040"
      And generated fixture "target/ep10/fixtures/replica-fault-one-mib-plus-tail.bin" is exactly 1048593 bytes formed by repeating unsigned bytes 0..255 for 1048576 bytes and appending final bytes 0..16, with lowercase SHA-256 "198fe22858bf90dd34cba065bf3e3d4680918f930e94ce51807b9b3055f2eb1e"
      And coordinator A selects exactly A, B, and C for operation "put-replica-frame-fi-0001", artifact "whole-fi-040-7f351d76-50d8-4f48-9b86-040000000001", topology epoch "topology-1", policy epoch "policy-1", and whole-object policy N=3/W=2
      And active schema-1 plan "fi-plan-replica-frame-001" has the identical canonical hash on A, B, and C and binds rule "mutate-<corrupt_target>-frame-002" to target UUID "<corrupt_uuid>", one-based frame occurrence 2, one-based frame index 2, absolute artifact offset 65553, in-frame offset 17, bit index 3, XOR mask 8, and maximum fire count 1
      And A retains one ordinary local target while real remote replica addresses "127.0.0.1:19902" and "127.0.0.1:19903" use the UUID-bound certificates beneath "target/ep10/pki/nodes/A", "target/ep10/pki/nodes/B", and "target/ep10/pki/nodes/C"
      When A sends the fixture once in logical order using 16 complete 65536-byte frames and one final 17-byte frame to B and C
      Then receiver <corrupt_target> accepts and maps frame 2 to operation "put-replica-frame-fi-0001" and absolute range 65536 through 131071 before sink length, checksum, or write consumes it
      And only receiver <corrupt_target> copies that bounded frame into exclusive ownership, changes pristine byte 17 to 25 at in-frame offset 17, and passes the mutated copy to its ordinary sink
      And the <corrupt_target> sink observes exact length 1048593 but lowercase SHA-256 "5308e7445471d49f24a3713043522a069a29e72af6f18171e204e2f1a4301701" instead of the original expected SHA-256
      And <corrupt_target> rejects and removes only "target/ep10/three-node/node-<corrupt_node>/temporary/replica/put-replica-frame-fi-0001/payload.part", never publishes "target/ep10/three-node/node-<corrupt_node>/objects/whole-fi-040-7f351d76-50d8-4f48-9b86-040000000001.artifact", and emits no durable acknowledgement
      And A and <valid_remote> each publish an independent byte-exact final artifact on their real filesystem and return distinct durable acknowledgements bound to the exact operation, artifact, node UUID, length, SHA-256, topology epoch, and policy epoch
      When coordinator A revalidates those two exact acknowledgements and current fencing
      Then W=2 is satisfied by "<valid_acknowledgers>" without counting or replacing <corrupt_target>
      And real three-voter Ratis commits exactly generation 1 naming only those verified locations, while proposal, commit, and current-reference inspection each report one publication
      And object payload bytes and byte excerpts are absent from every Ratis command, log entry, result, event, and snapshot

      Examples: Either one remote target may be corrupted
        | corrupt_target | corrupt_node | corrupt_uuid                         | valid_remote | valid_acknowledgers |
        | B              | b            | 22222222-2222-4222-8222-222222222222 | C            | A,C                 |
        | C              | c            | 33333333-3333-4333-8333-333333333333 | B            | A,B                 |

    @REQ-CLUSTER-040 @functional-requirement @non-functional-requirement @fault-injection @integrity @grpc @mtls @durability @consensus @ratis @no-degraded-writes @failure-handling @implemented-and-validated
    Scenario: Corruption of both remote targets leaves one acknowledgement and no authoritative generation
      Given the fixed A/B/C validation mode and exact 1048593-byte fixture from this rule are clean
      And operation "put-replica-frame-fi-0002" selects A, B, and C exactly once under whole-object policy N=3/W=2
      And two finite schema-1 rules independently bind the exact B and C UUIDs to frame occurrence 2, frame index 2, absolute offset 65553, in-frame offset 17, bit index 3, and XOR mask 8
      When real UUID-bound-mTLS grpc-java streams deliver the logical frames to B and C and both exact rules fire before their sinks verify or write frame 2
      Then both remote sinks observe the deterministic checksum mismatch, remove their own temporary artifacts, publish no final artifact, and emit no durable acknowledgement
      And only A has the original exact durable artifact and one operation-bound acknowledgement
      When coordinator A evaluates preparation and publication with only that acknowledgement
      Then preparation fails explicitly below W=2
      And Ratis observation reports zero reference proposals, zero new references, and no generation for operation "put-replica-frame-fi-0002"
      And no reduced-durability reference, alternate target, retry-as-ordinary transfer, degraded fallback, or success signal is permitted
      And B and C temporary roots contain no artifact for that operation while all transport calls, file handles, frames, copies, and evidence resources are closed

    @REQ-CLUSTER-040 @functional-requirement @non-functional-requirement @fault-injection @integrity @grpc @mtls @durability @safety @failure-handling @implemented-and-validated
    Scenario Outline: Invalid cross-action or mismatched authority fails closed without retargeting
      Given the fully guarded fixed A/B/C replica-frame experiment otherwise uses the exact plan, operation, target UUID, fixture, and coordinate from "put-replica-frame-fi-0001"
      But activation, authentication, event mapping, or frame validation supplies "<invalid_fact>"
      When the plan loader or receiving replica boundary validates that fact before applying a mutation
      Then it fails closed with outcome "<closed_outcome>"
      And no wildcard, modulo, lower, last, next, other node, other operation, other frame, or other byte is selected
      And no mutation fire, replica durable acknowledgement, reference proposal, generation, or success claim follows from the rejected fact
      And any independently accepted ordinary target remains unreachable unless the unchanged W=2 rule is separately satisfied

      Examples: Closed schema and exact-authority failures
        | invalid_fact                                                                                              | closed_outcome                    |
        | schema-1 FLIP_SOURCE_BIT at AFTER_REPLICA_FRAME_RECEIVE_BEFORE_SINK_VERIFICATION                          | REJECTED_POINT_ACTION_COMBINATION |
        | schema-1 MUTATE_REPLICA_FRAME_BYTE at AFTER_SOURCE_CHECKSUM_BEFORE_PERSISTENCE                            | REJECTED_POINT_ACTION_COMBINATION |
        | schema-1 MUTATE_REPLICA_FRAME_BYTE at AFTER_TEMP_WRITE_BEFORE_PERSISTED_BYTE_VERIFICATION                 | REJECTED_POINT_ACTION_COMBINATION |
        | schema-1 committed-shard action from schema 2                                                             | REJECTED_POINT_ACTION_COMBINATION |
        | schema-2 MUTATE_REPLICA_FRAME_BYTE or schema-1 local action                                               | REJECTED_POINT_ACTION_COMBINATION |
        | participant plan hash differs from the canonical hash                                                     | REJECTED_PLAN_HASH_MISMATCH        |
        | event operation differs from put-replica-frame-fi-0001                                                    | REJECTED_EVENT_MISMATCH            |
        | rule target UUID differs from the receiving node UUID                                                     | REJECTED_TARGET_MISMATCH           |
        | sender claims A while its authenticated mTLS certificate is bound to C                                   | REJECTED_PEER_IDENTITY             |
        | frame occurrence or one-based frame index differs from the mapped logical frame                          | REJECTED_COORDINATE_MISMATCH       |
        | absolute artifact offset differs from frame start plus in-frame offset                                    | REJECTED_COORDINATE_MISMATCH       |
        | bit index is outside 0..7, XOR mask is zero, or XOR mask differs from exactly 1 shifted by the bit index  | REJECTED_INVALID_BIT_MUTATION      |
        | received frame length is 65537                                                                           | REJECTED_OVERSIZE_FRAME            |
        | coordinate addition overflows or names a negative offset                                                  | REJECTED_INVALID_RANGE             |

    @REQ-CLUSTER-040 @functional-requirement @non-functional-requirement @fault-injection @integrity @grpc @mtls @durability @observability @implemented-and-validated
    Scenario: A valid coordinate absent from the finite stream is skipped and the ordinary transfer remains exact
      Given operation "put-replica-frame-fi-skip-0001" sends the exact 1048593-byte fixture to target B UUID "22222222-2222-4222-8222-222222222222"
      And its valid schema-1 rule selects one-based occurrence 17, one-based frame index 17, absolute artifact offset 1048593, and in-frame offset 17 for the final 17-byte frame
      When B maps the complete finite stream and determines that the selected byte is absent
      Then the decision is "SKIPPED" with closed reason "COORDINATE_OUT_OF_RANGE"
      And no earlier, modulo, final, next, other-frame, or other-target byte is selected and no fire budget is consumed
      And B's ordinary sink persists exactly 1048593 bytes with lowercase SHA-256 "198fe22858bf90dd34cba065bf3e3d4680918f930e94ce51807b9b3055f2eb1e"
      And B may emit only its ordinary exact durable acknowledgement, which remains subject to the unchanged W=2 publication rule
      And bounded redacted evidence records the requested logical coordinate and "SKIPPED" outcome without payload, path, or secret data

    @REQ-CLUSTER-040 @functional-requirement @non-functional-requirement @fault-injection @integrity @grpc @mtls @durability @deterministic @retry @backpressure @observability @implemented-and-validated
    Scenario: Retry replay and parallel callbacks preserve logical frame and budget isolation
      Given one canonical replica plan has at most 8 rules, 16 operations, 64 evaluations, 128 evidence records, and 4 fires per rule
      And operations "put-replica-frame-fi-replay-0401" and "put-replica-frame-fi-replay-0402" each bind attempts 1 and 2, exact B or C target UUIDs, one-based frame occurrences and indices, absolute and in-frame offsets, event IDs, and finite fire budgets before transport hand-off
      When the same logical frames are received from pristine state in forward, reverse, retry, and parallel callback order
      Then decisions, action outcomes, sink outcomes, acknowledgement eligibility, and canonical evidence ordered by deterministic decision ID are byte-for-byte identical for the same logical event set
      And operation, target UUID, retry attempt, event ID, occurrence, frame index, absolute offset, in-frame offset, evaluation budget, evidence budget, and fire budget remain isolated
      And retries retain the stable logical operation while carrying an explicit attempt and do not infer identity from channel, callback, thread, process, or arrival order
      And re-evaluating the same event ID with identical facts returns its original decision and evidence without another evaluation or fire
      But reusing that event ID with a different operation, attempt, target, point, representation, action, frame, offset, bit, or XOR mask fails as "REJECTED_EVENT_ID_CONFLICT" before mutation
      And no process-global random draw, shared seeded generator, timestamp, thread name, or callback order participates in matching or replay
      And every evidence record is bounded and contains no payload or excerpt, bucket, object key, filesystem path, HTTP header, credential, token, certificate, secret, or free-form exception

    @REQ-CLUSTER-040 @functional-requirement @non-functional-requirement @fault-injection @integrity @grpc @mtls @durability @streaming @backpressure @cancellation @resource-cleanup @implemented-and-validated
    Scenario Outline: Every replica-frame terminal path closes original copy sink and demand ownership
      Given a real grpc-java UUID-bound-mTLS receive stream uses manual inbound flow control and frames no larger than 65536 bytes
      And automatic inbound demand is disabled and the receiver owns at most one accepted frame plus one bounded exclusive mutation copy
      And the selected frame reaches terminal path "<terminal_path>" with expected temporary disposition "<temporary_disposition>"
      When the receiver maps, evaluates, optionally copies, and offers that frame to the incremental filesystem sink
      Then it requests exactly one additional message only after the sink accepts the prior frame
      And each original transport frame and exclusive copy is transferred or closed exactly once on success, error, cancellation, discard, fired, and skipped paths
      And no frame is double-closed, retained by the plan or evidence layer, aggregated into the whole payload, or requested through unbounded demand
      And sink, temporary artifact, demand, RPC deadline, timer, counter, and file handle reach "<temporary_disposition>" within the finite call lifecycle
      And cancellation aborts the sink and temporary artifact promptly, emits no durable acknowledgement, and cannot detach cleanup into another subscription
      And terminal inspection reports zero retained frames, copies, file handles, active calls, demand permits, timers, or abandoned tasks

      Examples: Required frame ownership dispositions
        | terminal_path | temporary_disposition        |
        | success       | NO_UNPUBLISHED_TEMP_REMAINS  |
        | sink error    | DELETE_UNPUBLISHED_TEMP      |
        | cancellation  | DELETE_UNPUBLISHED_TEMP      |
        | discard       | DELETE_UNPUBLISHED_TEMP      |
        | skipped       | NO_UNPUBLISHED_TEMP_REMAINS  |

    @REQ-CLUSTER-040 @functional-requirement @non-functional-requirement @fault-injection @integrity @grpc @mtls @durability @backpressure @cancellation @observability @executor-inspection-required @resource-cleanup @implemented-and-validated
    Scenario: Nonblocking mutation and finite evidence work fail visibly on saturation and close with the cluster
      Given schema-1 frame evaluation and an exclusively owned at-most-65536-byte copy perform no blocking filesystem, network, sleep, or evidence I/O
      And mandatory blocking evidence persistence uses one lifecycle-owned worker with queue capacity 4 and an evidence-record budget of 128
      When one blocking evidence task occupies the worker and four more tasks fill the queue
      Then those four queued tasks remain bounded and neither mutation nor evidence work blocks a grpc transport, Reactor event-loop, or Ratis state-machine thread
      When a fifth evidence task would be queued
      Then the experiment fails explicitly as "EXECUTION_SATURATED" and "REQUIRED_EVIDENCE_UNAVAILABLE" without silent evidence loss, another fire, another frame request, durable acknowledgement, or reference proposal
      When an RPC is cancelled and the fixed A/B/C experiment closes
      Then cancellable queued work is removed and every evidence writer, executor, queue, channel, server, timer, sink, temporary artifact, file handle, original frame, and copied frame is closed
      And finite executor, filesystem, grpc call, frame-ownership, evidence, acknowledgement, and Ratis inspection reports no active or leaked resource

    @REQ-CLUSTER-040 @functional-requirement @non-functional-requirement @fault-injection @integrity @grpc @mtls @durability @backpressure @cancellation @observability @boundary @implemented-and-validated
    Scenario: Replica-frame completion closes only the generalized deterministic ADR 0030 boundary
      Given REQ-PIPELINE-019 remains implemented-and-validated in its declared local semantic, codec, filesystem, pooled-buffer, cancellation, replay, evidence, and finite-executor modes
      And REQ-CLUSTER-040 is "implemented-and-validated" in its fixed A/B/C real grpc-java, UUID-bound-mTLS, real-filesystem, deterministic-evidence, Ratis-observation, cancellation, and finite-resource modes
      When support status is reported for ADR 0030
      Then generalized deterministic ADR 0030 fault injection is "implemented-and-validated" across both declared requirements without changing their closed schema compatibility or production prohibition
      And that completion is limited to the declared local Storage Engine and fixed three-node whole-object N=3/W=2 semantic and resource modes
      And legacy random "ChaosStrategy" and "FaultInjectingStorageCluster" remain separately labelled exploratory and cannot provide deterministic replay evidence
      But broad partitions, delayed or reordered transport, process chaos, dynamic membership or topology, wider scale, production readiness, broad REQ-CLUSTER-017, and EP-10 remain absent, unvalidated, or partial as already declared
      And this requirement creates no public gRPC, storage-engine object, S3, Admin API, healing, rebalance, cleanup, or generalized network-chaos capability

    @REQ-CLUSTER-017 @functional-requirement @non-functional-requirement @healing @rebalance @orphan-cleanup @later-slice @partial
    Scenario: Bounded current-generation repair does not imply broad healing rebalance or cleanup
      Given PA-6 can model healing and rebalance plans without executing their data side effects
      And REQ-CLUSTER-019 through REQ-CLUSTER-027, bounded fixed-EC rebalance REQ-CLUSTER-031, exact cleanup REQ-CLUSTER-032, parameterized placement and publication REQ-CLUSTER-033/034, representative EC 3+4 S3 reads REQ-CLUSTER-036, the exact one-stripe EC 3+4 two-shard swap REQ-CLUSTER-037, exact non-destructive retirement of its old shard-0/A and shard-1/B pairs under REQ-CLUSTER-038, and exact version-2 cleanup of only those two identity-V2 records under REQ-CLUSTER-039 are "implemented-and-validated" within their declared scopes
      When cluster execution status is reported against production behavior and semantic validation
      Then bounded repair/discovery, the fixed-EC request-scoped swap and exact cleanup, fixed-three-node parameterized placement and publication, representative EC 3+4 S3 reads, the exact one-stripe EC 3+4 two-shard swap, its exact two-pair non-destructive retirement, and its exact version-isolated target-local cleanup are "implemented-and-validated" only within those narrower requirement scopes
      And REQ-CLUSTER-035 remains "partial" while its intermittent fork termination is investigated
      But REQ-CLUSTER-017 remains "partial" because broad or legacy orphan discovery and garbage collection, scheduled or capacity-driven broad rebalance, wider healing or topology coverage, broader parameterized retirement, and cleanup for any geometry, stripe, object, or pair beyond the exact REQ-CLUSTER-039 two-pair slice remain "absent"
      And no planner result, dry run, job schema, route, or in-memory scheduler is reported as copied, repaired, rebalanced, or reclaimed data

  Rule: Independent control-voter and replica-data lifecycles preserve quorum publication authority
    This bounded slice covers only independently closeable roles in the real fixed A/B/C process topology.
    A live Ratis voter cannot replace a durable data acknowledgement, and complete replica bytes cannot
    replace a consensus-committed reference. The controls are bounded validation mechanisms, not a
    partition engine, membership authority, or alternate object API.

    Background:
      Given validation mode "real fixed A/B/C Ratis, real filesystem, grpc-java UUID-bound mTLS, independent control-voter and replica-data-server lifecycles, a pre-submission publication barrier, payload-free counters, and committed-state inspection" is selected for requirement "REQ-CLUSTER-041"
      And clean nodes A, B, and C use the stable UUIDs, control and replica addresses, identity, Ratis, object, temporary, and runtime roots from "Fixed node configuration"
      And fixture "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin" is exactly 134 bytes with lowercase SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800"
      And topology epoch "topology-1", policy epoch "policy-1", and whole-object policy N=3/W=2 forbid degraded writes and fallback targets
      And every role transition, readiness wait, replica RPC, publication-barrier wait, committed-state query, and teardown has a finite 5-second deadline, each replica payload frame is no larger than 65536 bytes, and no operation retries more than once
      And each stable UUID owns independently closeable control-voter and replica-data-server role handles that preserve its configured address, UUID-bound certificate, and role-specific roots across restart
      And the deterministic publication barrier observes terminal transfer outcomes and accepted durable acknowledgements after exact copies but before a reference command is constructed or submitted to Ratis
      And payload-free lifecycle, active-role, transfer, acknowledgement, preparation, proposal, uncertain-submission, commit, query, non-authoritative-artifact, and leaked-resource counters begin at zero

    @REQ-CLUSTER-041 @functional-requirement @non-functional-requirement @resilience @quorum @grpc @mtls @ratis @failure-handling @durability @filesystem @lifecycle @implemented-and-validated
    Scenario: All available roles publish and read back one generation from one local and two remote acknowledgements
      Given operation "put-split-role-normal-041-0001" writes bucket "ep10-lifecycle-resilience", key "whole-object/normal-041.bin", and artifact "whole-split-role-041-0001"
      When coordinator A writes the fixture locally and streams it once to B and C through their authenticated replica-data servers
      Then exactly three distinct current-epoch durable acknowledgements are accepted: one local acknowledgement from A and one remote RPC acknowledgement from each of B and C
      And the exact final artifacts at "target/ep10/three-node/node-a/objects/whole-split-role-041-0001.artifact", "target/ep10/three-node/node-b/objects/whole-split-role-041-0001.artifact", and "target/ep10/three-node/node-c/objects/whole-split-role-041-0001.artifact" each have length 134 and the fixture SHA-256
      When the publication barrier releases with all three control voters and all three replica-data servers active
      Then Ratis proposal, submission, commit, and current-reference readback each report exactly one publication of generation 1 naming A, B, and C
      And counters report 2 attempted and 2 successful remote transfers, 3 accepted and 0 rejected durable acknowledgements, 1 Ratis submission, 0 uncertain submissions, 1 committed publication, and 1 committed-state query
      And no duplicate generation, duplicate acknowledgement, unpublished temporary artifact, success-before-commit signal, or operation-owned resource remains

    @REQ-CLUSTER-041 @functional-requirement @non-functional-requirement @resilience @quorum @grpc @mtls @ratis @failure-handling @durability @filesystem @lifecycle @implemented-and-validated
    Scenario: An unavailable B data server leaves all voters healthy while A and C publish at exact W2
      Given operation "put-split-role-b-data-down-041-0001" uses artifact "whole-split-role-041-0002" for bucket "ep10-lifecycle-resilience" and key "whole-object/b-data-down-041.bin"
      And only B's replica-data-server handle is closed and becomes unavailable within 5 seconds while B's control voter remains active
      When coordinator A writes locally and makes one bounded remote transfer attempt to B and C
      Then A and C alone return exactly two distinct exact durable acknowledgements and B returns no RPC acknowledgement
      And B has neither "target/ep10/three-node/node-b/temporary/replica/put-split-role-b-data-down-041-0001/payload.part" nor "target/ep10/three-node/node-b/objects/whole-split-role-041-0002.artifact"
      And A and C each retain one exact 134-byte final artifact with the fixture SHA-256
      When the publication barrier releases
      Then exactly one generation 1 reference naming only A and C is proposed, committed, and read back without a degraded target substitution
      And Ratis membership remains exactly the unchanged A/B/C UUID set with 3 active voters, topology epoch "topology-1", and policy epoch "policy-1"
      And counters report 2 remote transfer attempts, 1 success, 1 failure, 2 accepted durable acknowledgements, 1 completed B-data stop, 1 committed publication, 0 uncertain submissions, 3 active control voters, and 2 active replica-data servers

    @REQ-CLUSTER-041 @functional-requirement @non-functional-requirement @resilience @quorum @grpc @mtls @ratis @failure-handling @durability @filesystem @lifecycle @no-degraded-writes @implemented-and-validated
    Scenario: Healthy control quorum refuses below W2 before any Ratis reference proposal
      Given operation "put-split-role-bc-data-down-041-0001" uses artifact "whole-split-role-041-0003" for bucket "ep10-lifecycle-resilience" and key "whole-object/bc-data-down-041.bin"
      And only the B and C replica-data-server handles are closed within 5 seconds while all three A/B/C control voters remain active members
      When coordinator A writes its exact local artifact and one permitted remote attempt to each of B and C terminates without durable acknowledgement
      Then only A contributes one accepted current-epoch durable acknowledgement
      And publication preparation refuses explicitly below W=2 before constructing, proposing, or submitting a Ratis reference command
      And no generation, object reference, success signal, reduced-durability mode, fallback target, or retry is created
      And B and C contain no final or temporary artifact for the operation while every operation-owned stream, timer, sink, temporary file handle, and RPC handle closes within 5 seconds
      And counters report 2 failed remote transfer attempts, 1 accepted durable acknowledgement, 1 below-W2 preparation refusal, 0 reference commands, 0 Ratis proposals, 0 submissions, 0 uncertain submissions, and 0 committed publications
      And finite teardown inspection reports 0 unpublished temporary artifacts, 0 active operation handles, and 0 leaked resources

    @REQ-CLUSTER-041 @functional-requirement @non-functional-requirement @resilience @quorum @grpc @mtls @ratis @failure-handling @durability @filesystem @lifecycle @restart-safety @implemented-and-validated
    Scenario: Exact copied bytes remain non-authoritative when the publication barrier removes control quorum
      Given operation "put-split-role-control-loss-041-0001" uses artifact "whole-split-role-041-0004" for bucket "ep10-lifecycle-resilience" and key "whole-object/control-loss-041.bin"
      When A, B, and C finish exact durable copies and the publication barrier observes exactly three accepted acknowledgements
      Then all three final artifact paths have length 134 and the fixture SHA-256 while no reference command has been constructed or submitted
      When the barrier closes only the B and C control-voter handles and waits at most 5 seconds for A to report loss of leader readiness while their replica-data servers remain alive at "127.0.0.1:19902" and "127.0.0.1:19903"
      Then A is the only active Ratis voter, no voter is leader-ready, and control quorum is lost before reference proposal or commit
      When the barrier releases and coordinator A evaluates publication
      Then it reports failure without a Ratis proposal, uncertain submission, committed reference, generation, or success signal
      And the three copied artifacts are retained as complete but non-authoritative bytes and cannot be resolved through the object-reference query
      When only B and C control voters restart from "target/ep10/three-node/node-b/ratis" and "target/ep10/three-node/node-c/ratis" and restored quorum performs one committed-state query
      Then the query proves that the operation and generation are absent without fabricating a commit or another durable acknowledgement
      And the fixed membership, stable UUIDs, role addresses, topology epoch, policy epoch, and still-running B and C data-server instances are unchanged
      And counters report 3 accepted acknowledgements, 0 reference commands, 0 Ratis proposals, 0 submissions, 0 uncertain submissions, 0 committed publications, 1 committed-state query, 3 retained non-authoritative artifacts, and exactly 4 completed control-role transitions

    @REQ-CLUSTER-041 @functional-requirement @non-functional-requirement @resilience @quorum @grpc @mtls @ratis @failure-handling @durability @filesystem @lifecycle @retry @idempotence @implemented-and-validated
    Scenario: One exact retry after role restoration deduplicates artifacts acknowledgements and generation
      Given operation "put-split-role-retry-041-0001" uses artifact "whole-split-role-041-0005" for bucket "ep10-lifecycle-resilience" and key "whole-object/retry-041.bin"
      And the B and C replica-data-server handles are closed while every A/B/C control voter stays active
      When attempt 1 writes A's exact local artifact and its single remote calls to B and C fail
      Then publication refuses below W=2 with one accepted A acknowledgement and zero Ratis submissions
      When only B's stopped replica-data-server role restarts at "127.0.0.1:19902" from its original object and temporary roots with the same UUID-bound certificate
      Then B's continuously running control voter, all stable UUID files, fixed membership, topology epoch "topology-1", and policy epoch "policy-1" are byte-for-byte unchanged
      When the same operation and artifact execute attempt 2 as the only permitted retry while C's data server remains unavailable
      Then A's existing exact artifact and acknowledgement are replayed without rewrite, B writes exactly one final artifact and contributes exactly one new acknowledgement, and C contributes no artifact or acknowledgement
      And the accepted acknowledgement set is exactly A and B with no duplicate accepted acknowledgement or duplicate final artifact
      And compare-and-publish commits and reads back exactly one generation 1, while proposal, submission, and committed-publication counters never exceed one
      And counters report 4 bounded remote transfer attempts, 1 success, 3 failures, 2 accepted durable acknowledgements, 0 duplicate acknowledgements accepted, 1 below-W2 refusal, 3 completed data-role transitions, 1 Ratis submission, 0 uncertain submissions, and 1 committed publication
      But restarting or closing a process-local role handle alone creates no acknowledgement, generation, membership change, epoch change, retry authority, or publication authority

    @REQ-CLUSTER-041 @functional-requirement @non-functional-requirement @resilience @quorum @grpc @mtls @ratis @failure-handling @durability @compatibility @boundary @implemented-and-validated
    Scenario: The bounded split-role slice preserves established behavior and leaves broad partition resilience absent
      Given the ordinary fixed A/B/C EP-10 N=3/W=2 path and ADR 0030 REQ-CLUSTER-040 validation modes remain selected without a lifecycle action
      When REQ-CLUSTER-041 independent role controls and publication observations are available but unused
      Then normal whole-object writes still require exact durable acknowledgements before one Ratis-committed reference and still read back only the committed generation
      And REQ-CLUSTER-040 retains its closed schema-1 replica-frame action, canonical compatibility, deterministic evidence, 65536-byte maximum frame, UUID-bound mTLS, filesystem, cancellation, and finite-resource behavior
      And the 134 payload bytes and every payload excerpt remain on the direct replica-data path and are absent from lifecycle evidence, counters, Ratis commands, logs, results, events, and snapshots
      And role controls remain internal validation mechanisms and expose no S3, Admin, public gRPC, storage-engine object, membership, or generic network-fault API
      But REQ-CLUSTER-018 remains "not implemented" for asymmetric packet direction, packet delay or reorder, stale leaders, split brain, duplicate live identity, repeated coordinator changes, two-node-loss availability, dynamic membership, broader scale, and production readiness
      And this bounded fixed-role slice does not upgrade broad REQ-CLUSTER-017, complete EP-10, or claim generalized partition tolerance

  Rule: Deterministic receiver-observed delivery anomalies preserve sink sequencing and quorum authority
    This RED internal slice selects one application payload-frame delivery after grpc-java has received it and
    before the ordinary filesystem sink accepts it. Delay, declared-offset substitution, and duplicate sink
    presentation are receiver-observed delivery anomalies at a deterministic validation seam. They are not real
    packet, TCP, HTTP/2, transport-frame, or grpc-java message reordering or duplication.

    Background:
      Given validation mode "real fixed A/B/C Ratis, real filesystem sinks, grpc-java UUID-bound mTLS, ClusterWriteCoordinator publication, deterministic receiver-delivery seam, manual-demand inspection, deadline control, payload-free counters, and committed-state inspection" is selected for requirement "REQ-CLUSTER-042"
      And clean nodes A, B, and C use the stable UUIDs, control and replica addresses, identity, Ratis, object, temporary, and runtime roots from "Fixed node configuration"
      And generated fixture "target/ep10/fixtures/replica-fault-one-mib-plus-tail.bin" is exactly 1048593 bytes formed by repeating unsigned bytes 0..255 for 1048576 bytes and appending final bytes 0..16, with lowercase SHA-256 "198fe22858bf90dd34cba065bf3e3d4680918f930e94ce51807b9b3055f2eb1e"
      And A sends that fixture in logical order as 16 complete 65536-byte payload frames and one final 17-byte payload frame, with no payload frame larger than 65536 bytes
      And the deterministic receiver-delivery coordinate selects one-based frame occurrence 2, one-based frame index 2, and its declared artifact offset 65536 for one exact operation, retry attempt, and target UUID with a maximum fire count of 1
      And grpc-java automatic inbound demand is disabled, outstanding payload demand may never exceed 1, and another message may be requested only after the ordinary sink accepts the prior presentation
      And topology epoch "topology-1", policy epoch "policy-1", and whole-object policy N=3/W=2 require distinct exact durable acknowledgements and forbid degraded writes or fallback targets
      And the receiver-delivery seam defaults to no action unless one exact validation plan is installed, while every delayed action, RPC, sink, timer, task, payload owner, and teardown has a finite configured bound
      And payload-free selected, fired, delayed, sink-accepted, sequencing-rejected, deadline-cancelled, late-callback-suppressed, acknowledged, below-W2-refused, proposed, submitted, committed, demand, and resource counters begin at zero

    @REQ-CLUSTER-042 @functional-requirement @non-functional-requirement @grpc @mtls @failure-handling @backpressure @deadline @integrity @fault-injection @durability @ratis @filesystem @receiver-delivery @compatibility @implemented-and-validated
    Scenario: The default receiver seam preserves the exact ordinary fixed-cluster transfer
      Given no receiver-delivery plan is supplied for operation "put-receiver-default-042-0001" and artifact "whole-receiver-042-0001"
      When coordinator A persists its local target and sends the 17 logical frames once to B and C through their real authenticated replica-data servers
      Then B and C present offsets 0 through 1048576 to their ordinary sinks exactly once in contiguous order
      And each receiver's outstanding payload demand remains at most 1 and advances only after the preceding sink acceptance
      And final artifacts beneath the A, B, and C object roots are byte-for-byte equal to the fixture with exact length 1048593 and the expected SHA-256
      And exactly three distinct operation-bound durable acknowledgements name A, B, and C with the exact artifact, length, SHA-256, topology epoch, and policy epoch
      When coordinator A revalidates those acknowledgements and current fencing
      Then real three-voter Ratis proposes, commits, and reads back exactly one generation naming A, B, and C
      And receiver-anomaly counters remain zero while ordinary demand, acknowledgement, proposal, submission, commit, and cleanup counters report only the default path
      And the default seam adds no payload copy, delayed task, timer, changed offset, duplicate sink presentation, temporary artifact, or retained resource

    @REQ-CLUSTER-042 @functional-requirement @non-functional-requirement @grpc @mtls @failure-handling @backpressure @deadline @integrity @fault-injection @durability @ratis @filesystem @receiver-delivery @delay @implemented-and-validated
    Scenario: A selected 100 millisecond receiver delay succeeds within the five-second RPC deadline with one-at-a-time demand
      Given operation "put-receiver-delay-success-042-0001" and target B install one one-fire delay of 100 milliseconds at the selected frame-2 coordinate
      And B's replica RPC deadline is 5 seconds
      When B receives frame 2 through the real A-to-B UUID-bound-mTLS grpc-java stream
      Then the receiver seam owns at most that one selected 65536-byte frame and one finite delayed action
      And B requests no next payload while the selected callback is pending, so outstanding payload demand never exceeds 1
      When the deterministic delay releases after 100 milliseconds and before the 5-second deadline
      Then B presents the unchanged frame bytes once at exact offset 65536 and the ordinary sink accepts all 17 contiguous frames
      And B atomically publishes an artifact of exact length 1048593 and the expected SHA-256 before emitting exactly one ordinary durable acknowledgement
      And that acknowledgement is bound to the exact operation, artifact, B UUID, length, SHA-256, topology epoch, and policy epoch and is eligible for the unchanged W=2 gate
      And counters report one selected delay, one fired delay, one delayed callback, 17 sink acceptances, maximum outstanding demand 1, one B acknowledgement, zero sequencing rejections, zero deadline cancellations, and zero late callbacks
      And terminal inspection reports no pending delayed frame, timer, task, sink, temporary artifact, payload owner, demand permit, RPC, file handle, or leaked resource

    @REQ-CLUSTER-042 @functional-requirement @non-functional-requirement @grpc @mtls @failure-handling @backpressure @deadline @integrity @fault-injection @durability @ratis @filesystem @receiver-delivery @offset-sequencing @implemented-and-validated
    Scenario: Rewriting the selected first presentation to the next-frame offset aborts before acknowledgement
      Given operation "put-receiver-next-offset-042-0001" and target B install one one-fire declared-offset substitution at the selected frame-2 coordinate
      When B's real authenticated receiver obtains the unchanged 65536 frame-2 bytes declared at offset 65536
      And the deterministic seam first presents those selected bytes to the ordinary sink with next-frame offset 131072 instead
      Then the sink expects offset 65536 and rejects offset 131072 as a non-contiguous receiver delivery without writing those selected bytes
      And B aborts the unpublished sink, removes "target/ep10/three-node/node-b/temporary/replica/put-receiver-next-offset-042-0001/payload.part", and never publishes the operation's final artifact
      And B emits no durable acknowledgement and the coordinator cannot count, replace, or repair that receiver result
      And no later frame is demanded or accepted after the sequencing rejection
      And counters report one selected and fired offset substitution, one sequencing rejection, one sink abort, zero B acknowledgements, zero late sink acceptances, and maximum outstanding demand 1
      And terminal inspection reports no pending frame, timer, task, sink, temporary artifact, payload owner, demand permit, RPC, file handle, or leaked resource
      But changing the declared sink offset after grpc-java receipt is not evidence that a packet, transport frame, or grpc-java message arrived out of order

    @REQ-CLUSTER-042 @functional-requirement @non-functional-requirement @grpc @mtls @failure-handling @backpressure @deadline @integrity @fault-injection @durability @ratis @filesystem @receiver-delivery @duplicate-delivery @implemented-and-validated
    Scenario: A duplicate presentation at the selected offset is rejected and cannot acknowledge durability
      Given operation "put-receiver-duplicate-042-0001" and target B install one one-fire duplicate sink presentation at the selected frame-2 coordinate
      When B's real authenticated receiver presents frame 2 once at declared offset 65536 and its ordinary sink accepts it
      And the deterministic seam presents the same unchanged selected frame again at declared offset 65536 before demanding frame 3
      Then the sink expects next offset 131072 and rejects the duplicate offset 65536 as a non-contiguous receiver delivery
      And B aborts and removes the complete unpublished temporary prefix and never publishes the operation's final artifact
      And the prior sink acceptance cannot be converted into a durable acknowledgement, so B emits no acknowledgement and contributes nothing to W=2
      And counters report one selected and fired duplicate, two selected-frame sink presentations, one sequencing rejection, one sink abort, zero B acknowledgements, and maximum outstanding demand 1
      And each transport frame and duplicate presentation has one bounded owner and is released exactly once on abort
      And terminal inspection reports no pending frame, timer, task, sink, temporary artifact, payload owner, demand permit, RPC, file handle, or leaked resource
      But duplicate invocation of the receiver's sink boundary is not evidence of duplicate packet, transport-frame, or grpc-java delivery

    @REQ-CLUSTER-042 @functional-requirement @non-functional-requirement @grpc @mtls @failure-handling @backpressure @deadline @integrity @fault-injection @durability @ratis @filesystem @receiver-delivery @cancellation @resource-cleanup @implemented-and-validated
    Scenario: A 500 millisecond selected delay under a 100 millisecond deadline fences its late callback
      Given operation "put-receiver-deadline-042-0001" and target B install one one-fire delay of 500 milliseconds at the selected frame-2 coordinate
      And B's replica RPC deadline is 100 milliseconds
      And B's UUID-bound mTLS replica channel has completed a health exchange before the deadline-controlled stream starts
      And a deterministic receiver barrier can make the delayed callback runnable only after the terminal deadline outcome is observed
      When B receives and retains the selected frame while requesting no next payload
      Then deadline expiry cancels the replica RPC before the 500-millisecond delay can deliver that frame
      And cancellation atomically fences sink acceptance, local publication, durable acknowledgement, coordinator success, reference construction, proposal, submission, and commit authority for that transfer
      When the client observes the deadline outcome and the barrier releases the blocked receiver callback
      Then the callback is suppressed as a no-op and cannot touch the sink, recreate temporary state, publish an artifact, emit an acknowledgement, or request another frame
      And after the callback returns, server-side cancellation aborts B's unpublished sink and removes its temporary artifact while every selected-frame owner, scheduled future, timer, task, sink, demand permit, RPC, and file handle is cancelled or closed
      And counters report one selected delay, one deadline cancellation, one late-callback suppression, zero post-terminal sink acceptances, zero B acknowledgements, zero proposals attributable to B, and maximum outstanding demand 1
      And repeated terminal signals or late callback attempts do not change the counters or resurrect transfer authority

    @REQ-CLUSTER-042 @functional-requirement @non-functional-requirement @grpc @mtls @failure-handling @backpressure @deadline @integrity @fault-injection @durability @ratis @filesystem @receiver-delivery @quorum @no-degraded-writes @implemented-and-validated
    Scenario Outline: Receiver rejection preserves exact W2 publication and refuses both-remote anomaly before proposal
      Given operation "<operation>" uses artifact "<artifact>" with one-fire duplicate delivery installed on remote target set "<anomalous_targets>" at the selected frame-2 coordinate
      And A persists one exact local artifact while real UUID-bound-mTLS grpc-java streams attempt the fixture once against both B and C
      When every exact or anomalous remote transfer reaches its terminal receiver outcome
      Then the accepted durable acknowledgement set is exactly "<accepted_acknowledgers>" and the rejected remote set is exactly "<rejected_remotes>"
      And each rejected remote aborts its own unpublished sink, publishes no final artifact, and emits no durable acknowledgement
      When coordinator A evaluates preparation and publication under unchanged N=3/W=2 fencing
      Then the preparation outcome is "<preparation_outcome>" with <proposal_count> reference proposals, <submission_count> Ratis submissions, and <commit_count> committed generations
      And committed reference locations are exactly "<reference_locations>"
      And no rejected remote, reduced-durability mode, replacement target, retry-as-ordinary-transfer, fallback, or success-before-commit is permitted
      And real Ratis commands, logs, results, events, snapshots, and committed references contain no fixture payload, delayed frame, anomaly plan, or receiver evidence
      And counters report 2 bounded remote attempts, <remote_success_count> exact remote successes, <remote_rejection_count> receiver rejections, <accepted_count> accepted acknowledgements, <below_w2_count> below-W2 refusals, <proposal_count> proposals, <submission_count> submissions, and <commit_count> commits
      And terminal filesystem and resource inspection finds no unpublished temporary artifact, active sink, pending frame, delayed task, demand permit, RPC, file handle, or leaked resource

      Examples: One rejected remote still permits ordinary W2 while two rejected remotes refuse before proposal
        | operation                                | artifact                 | anomalous_targets | accepted_acknowledgers | rejected_remotes | preparation_outcome          | proposal_count | submission_count | commit_count | reference_locations | remote_success_count | remote_rejection_count | accepted_count | below_w2_count |
        | put-receiver-one-anomaly-042-0001        | whole-receiver-042-0006  | B                 | A,C                    | B                | PREPARED_AT_EXACT_W2          | 1              | 1                | 1            | A,C                 | 1                    | 1                      | 2              | 0              |
        | put-receiver-both-anomalies-042-0001     | whole-receiver-042-0007  | B,C               | A                      | B,C              | REFUSED_BELOW_W2_BEFORE_PROPOSAL | 0           | 0                | 0            | none                | 0                    | 2                      | 1              | 1              |

    @REQ-CLUSTER-042 @functional-requirement @non-functional-requirement @grpc @mtls @failure-handling @backpressure @deadline @integrity @fault-injection @durability @ratis @filesystem @receiver-delivery @deterministic @retry @observability @compatibility @boundary @implemented-and-validated
    Scenario: Replay and finite counters preserve default compatibility and the bounded receiver-only boundary
      Given finite plans bind stable operation identity, retry attempt, exact target UUID, frame occurrence 2, frame index 2, declared offset 65536, anomaly kind, event ID, and positive one-fire budget before receiver delivery
      And each operation permits at most one selected frame of 65536 bytes, one pending delayed action, and finite payload-free evidence and counters
      When identical logical events are evaluated in forward, reverse, retry, duplicate-callback, and parallel callback order from clean receiver state
      Then matching, decisions, fired actions, sink outcomes, acknowledgement eligibility, and canonical evidence are identical for the same logical event set
      And re-evaluating an identical event ID returns its first decision without another fire, sink presentation, acknowledgement, counter increment, proposal, submission, or commit
      But reusing an event ID with a different operation, attempt, target UUID, frame occurrence, frame index, offset, anomaly kind, or delay fails closed before receiver delivery
      And absent coordinates are skipped without retargeting an earlier, later, modulo, other-operation, other-attempt, or other-node frame or consuming the one-fire budget
      And finite counters distinguish selected, fired, delayed, sink-accepted, sequencing-rejected, deadline-cancelled, late-callback-suppressed, acknowledged, below-W2-refused, proposed, submitted, committed, and closed-resource outcomes without payload bytes or excerpts, bucket, object key, path, header, credential, certificate, secret, or free-form exception text
      When the receiver-delivery plan is absent or its production default is selected
      Then the no-op seam allocates no frame copy, timer, task, evidence writer, changed offset, duplicate presentation, acknowledgement, proposal, or resource and ordinary transfer behavior remains byte-for-byte compatible
      And REQ-CLUSTER-040 retains its closed schema-1 frame-byte mutation, canonical codec, checksum rejection, cancellation, evidence, and finite-resource behavior unchanged
      And REQ-CLUSTER-041 retains its independent control-voter and replica-data-server lifecycle, retry, quorum, publication, and committed-state behavior unchanged
      And receiver-delivery controls remain deterministic internal validation seams with no S3, Admin, public gRPC, storage-engine object, membership, packet-proxy, or generic network-fault API
      But REQ-CLUSTER-042 is "implemented and validated" only for these bounded receiver-observed delivery anomalies; broad REQ-CLUSTER-017 and EP-10 are not upgraded, and no production-readiness claim follows
      And REQ-CLUSTER-018 remains "not implemented" for directional packet loss, packet delay, packet duplication or reorder, asymmetric connectivity, control-plane or Ratis message delay, loss, duplication or reorder, stale leaders, split brain, duplicate live node identity, repeated coordinator changes, two-node-loss availability, dynamic membership, wider topology, scale, or production readiness

  Rule: TLS-transparent replica-data proxies expose bounded directional stream loss without weakening quorum
    This implemented-and-validated internal Ability uses test-only acceptance-harness proxies around fixed replica-data paths.
    The proxies forward encrypted TCP stream bytes without becoming TLS or application endpoints, and
    directional forwarding loss cannot manufacture durability, acknowledgement, quorum, or publication authority.

    Background:
      Given validation mode "fixed A/B/C real Ratis, real filesystem, real grpc-java UUID-bound mTLS through test-only TLS-transparent replica-data TCP proxies, finite payload-free counters, and committed-state inspection as an acceptance harness only" is selected for requirement "REQ-CLUSTER-043"
      And clean nodes A, B, and C use the stable UUIDs, control and replica addresses, identity, Ratis, object, temporary, and runtime roots from "Fixed node configuration"
      And only A's replica-data paths route B through test proxy "127.0.0.1:29902" to "127.0.0.1:19902" and C through test proxy "127.0.0.1:29903" to "127.0.0.1:19903", while every Ratis path remains direct and unchanged
      And each proxy defaults to bidirectional forwarding of opaque TCP bytes, never terminates TLS, presents a certificate, decrypts traffic, or parses TLS records, HTTP/2 frames, gRPC messages, protobuf messages, or application payload frames
      And directions are stably named "A-to-B" and "B-to-A" for the B proxy and "A-to-C" and "C-to-A" for the C proxy regardless of socket-read boundaries, callback order, connection-side thread, or opaque TCP byte-chunk size
      And real grpc-java endpoints A, B, and C authenticate one another end to end with the UUID-bound certificates beneath "target/ep10/pki/nodes/A", "target/ep10/pki/nodes/B", and "target/ep10/pki/nodes/C", and the proxies own no certificate, key, trust, or peer identity
      And every proxy accept, connection preflight, prefix probe, directional activation, replica RPC, wait, direction release, retry, committed-state query, and teardown has a finite 5-second deadline, while application payload frames are no larger than 65536 bytes
      And topology epoch "topology-1", policy epoch "policy-1", and whole-object policy N=3/W=2 require distinct exact durable acknowledgements actually received by A and forbid degraded writes and fallback targets
      And generated fixture "target/ep10/fixtures/replica-fault-one-mib-plus-tail.bin" is exactly 1048593 bytes with lowercase SHA-256 "198fe22858bf90dd34cba065bf3e3d4680918f930e94ce51807b9b3055f2eb1e" for upstream interruption after B or C has staged at least the first 65536 temporary bytes
      And fixture "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin" is exactly 134 bytes with lowercase SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800" for downstream acknowledgement loss after bounded same-channel preflight
      And payload-free accepted-connection, closed-connection, preflight, prefix-observed, direction-selected, direction-activated, direction-released, forwarding-refused, remote-attempt, acknowledgement-received, below-W2-refused, proposed, submitted, committed, retry, deduplicated-artifact, maximum-retained-chunk, and leaked-resource counters begin at zero

    @REQ-CLUSTER-043 @functional-requirement @non-functional-requirement @partition @grpc @mtls @durability @deadline @quorum @compatibility @implemented-and-validated
    Scenario: Default bidirectional proxies preserve the exact ordinary transfer and three-acknowledgement publication
      Given operation "put-proxy-default-043-0001" uses artifact "whole-proxy-043-0001" and no directional loss is selected
      When coordinator A persists the 1048593-byte fixture locally and streams it once to B and C through their default bidirectional proxies
      Then each proxy forwards every opaque TCP byte chunk unchanged in both stream directions without interpreting read boundaries as packets or application frames
      And A authenticates the real B and C UUID-bound certificates, B and C authenticate A's real UUID-bound certificate, and neither proxy participates in either mTLS session
      And final artifacts beneath the A, B, and C object roots are byte-for-byte equal to the fixture with exact length 1048593 and the expected SHA-256
      And exactly three distinct operation-bound durable acknowledgements from A, B, and C are received and accepted with the exact artifact, length, SHA-256, topology epoch, and policy epoch
      When coordinator A revalidates those acknowledgements and current fencing
      Then real three-voter Ratis proposes, commits, and reads back exactly one generation naming A, B, and C
      And directional-loss counters remain zero while ordinary proxy, transfer, acknowledgement, publication, and finite cleanup counters report only the default path

    @REQ-CLUSTER-043 @functional-requirement @non-functional-requirement @partition @grpc @mtls @durability @deadline @quorum @upstream-loss @failure-handling @implemented-and-validated
    Scenario: Upstream A-to-B loss after the first staged prefix leaves B unacknowledged while A and C publish at exact W2
      Given operation "put-proxy-upstream-b-043-0001" uses artifact "whole-proxy-043-0002" and selects only proxy "A-B", direction "A-to-B", and attempt 1
      And B's payload-free filesystem probe is bound only to "target/ep10/three-node/node-b/temporary/replica/put-proxy-upstream-b-043-0001/payload.part"
      When A persists its exact local fixture and real UUID-bound-mTLS grpc-java streams begin through the B and C proxies
      And B's ordinary sink has staged an unpublished contiguous fixture prefix of at least 65536 bytes before its bound probe activates loss
      Then only the selected A-to-B direction discards every subsequently read opaque TCP byte chunk until the replica RPC's 5-second deadline, while B-to-A and both C directions retain their selected states
      And no earlier A-to-B byte is discarded, no missed prefix trigger selects another operation, connection, proxy, direction, or size, and no TCP read is described or counted as an IP packet
      And B's RPC terminates without durable completion, B aborts and removes its unpublished temporary artifact, B publishes no final artifact, and A receives no B acknowledgement
      And A and C each publish the exact 1048593-byte final artifact and A receives exactly their two distinct current-epoch durable acknowledgements
      When coordinator A evaluates publication under unchanged N=3/W=2 fencing
      Then exactly one generation is proposed, committed, and read back naming only A and C
      And B's prefix observation, discarded byte count, socket state, and terminal outcome contribute no acknowledgement, quorum vote, reference location, or Ratis authority

    @REQ-CLUSTER-043 @functional-requirement @non-functional-requirement @partition @grpc @mtls @durability @deadline @quorum @upstream-loss @no-degraded-writes @failure-handling @implemented-and-validated
    Scenario: Independent upstream loss to B and C leaves only A and refuses publication before proposal
      Given operation "put-proxy-upstream-bc-043-0001" uses artifact "whole-proxy-043-0003" and independently selects A-to-B and A-to-C on attempt 1
      When A persists its exact local fixture and each authenticated remote stream stages an unpublished contiguous prefix of at least 65536 bytes at its own temporary path
      And each bound payload-free prefix probe activates loss only on its selected A-to-remote direction
      Then the B and C proxies discard subsequent opaque TCP byte chunks in only those two upstream stream directions until their finite RPC deadlines
      And B and C independently abort and remove their unpublished temporary artifacts, publish no final artifact, and emit no durable acknowledgement
      And only A owns one exact final artifact and contributes one accepted current-epoch durable acknowledgement
      When coordinator A evaluates preparation under unchanged N=3/W=2 fencing
      Then preparation refuses explicitly below W=2 before constructing a reference command or proposing or submitting anything to Ratis
      And counters report 2 prefix observations, 2 selected and activated upstream directions, 2 failed remote attempts, 1 accepted acknowledgement, 1 below-W2 refusal, 0 proposals, 0 submissions, and 0 committed generations
      And no alternate target, degraded reference, retry, success signal, or authoritative generation exists for that operation

    @REQ-CLUSTER-043 @functional-requirement @non-functional-requirement @partition @grpc @mtls @durability @deadline @quorum @downstream-loss @failure-handling @implemented-and-validated
    Scenario: Downstream B-to-A loss hides a durable B response and exact bytes remain non-authoritative below W2
      Given operation "put-proxy-downstream-b-043-0001" uses artifact "whole-proxy-043-0004" and the exact 134-byte fixture while C's replica-data server is unavailable and every A/B/C Ratis voter remains active
      And A performs one bounded read for absent artifact "whole-proxy-preflight-043-missing" through proxy "A-B", receives the ordinary missing-artifact result from B, and retains that pre-established authenticated channel
      And only that same channel, proxy "A-B", direction "B-to-A", operation, and attempt 1 are selected after the completed preflight
      When A persists its exact local artifact, activates B-to-A forwarding loss, and sends the 134-byte fixture upstream on the same pre-established grpc-java mTLS channel
      Then the unchanged A-to-B direction lets B stage, verify, fsync, and atomically publish "target/ep10/three-node/node-b/objects/whole-proxy-043-0004.artifact" with exact length 134 and the expected SHA-256
      And B attempts its ordinary durable response only after final-artifact and parent-directory durability, but the proxy discards subsequently read opaque TCP byte chunks on B-to-A until A's 5-second RPC deadline
      And A terminates the call at its deadline without receiving or accepting a B acknowledgement, while the proxy neither delays nor buffers that lost response for later delivery
      And only A contributes one accepted acknowledgement because C is unavailable, so preparation refuses below W=2 before reference construction, proposal, or submission
      And B's exact bytes remain non-authoritative; only a separately received exact A-plus-C acknowledgement set could authorize publication, and that set is unavailable in this scenario
      When the healthy A/B/C control quorum performs one committed-state query for the operation and artifact
      Then no object reference or generation is present, and the query cannot infer authority from B's filesystem, proxy counters, socket completion, or attempted response

    @REQ-CLUSTER-043 @functional-requirement @non-functional-requirement @partition @grpc @mtls @durability @deadline @quorum @downstream-loss @retry @idempotence @implemented-and-validated
    Scenario: Restoring B directions and one same-operation retry deduplicates its exact artifact into one A-B generation
      Given attempt 1 of operation "put-proxy-downstream-retry-043-0001" and artifact "whole-proxy-043-0005" completed the bounded B-to-A loss path with exact final artifacts at A and B, no B acknowledgement received by A, C unavailable, one below-W2 refusal, and no Ratis proposal or generation
      And the proxy discarded rather than buffered B's attempt-1 response and has closed that attempt-1 connection within its finite deadline
      When the harness releases both directions of only proxy "A-B" and executes attempt 2 as the one permitted retry with the same operation, artifact, fixture, topology epoch, and policy epoch while C remains unavailable
      Then A reuses its exact local artifact and acknowledgement without rewrite
      And B probes its existing exact 134-byte final artifact, performs no second publication or generation of artifact bytes, and returns one ordinary deduplicated durable acknowledgement through the restored bidirectional proxy
      And A receives exactly the current A and B acknowledgements, while the discarded attempt-1 response cannot reappear, be replayed by the proxy, increment acknowledgement counters, or satisfy quorum later
      When coordinator A compare-and-publishes under unchanged N=3/W=2 fencing
      Then exactly one reference proposal, one Ratis submission, one committed generation, and one committed-state readback name only A and B
      And there is exactly one final artifact at each of A and B, zero artifact at C, zero duplicate accepted acknowledgements, and no second generation from retry or late response

    @REQ-CLUSTER-043 @functional-requirement @non-functional-requirement @partition @grpc @mtls @durability @deadline @quorum @deterministic @observability @resource-cleanup @implemented-and-validated
    Scenario: Exact controls counters and teardown remain deterministic bounded and payload-free
      Given every loss binding fixes one operation, retry attempt, proxy A-B or A-C, accepted connection identity, and stable A-to-remote or remote-to-A direction before activation
      And each direction pump owns at most one retained opaque TCP byte chunk of at most 65536 bytes, with finite accepted-connection, chunk, counter, evidence-record, task, timer, socket, channel, and executor-thread bounds
      When identical activation and release commands are repeated, reordered, or concurrently observed for the same binding
      Then activation and release are idempotent, each first state transition increments its counter once, and repeated identical commands return the first outcome without another discard rule, retry, acknowledgement, proposal, or publication
      But a conflicting operation, attempt, proxy, connection, direction, missed trigger, expired deadline, closed connection, or unknown target fails closed without retargeting a wildcard, earlier, later, modulo, replacement, or opposite-direction stream
      And maximum-retained-chunk counters never exceed one per active direction pump and count opaque stream-read buffers rather than IP packets, TLS records, HTTP/2 frames, gRPC messages, protobuf messages, or payload frames
      And bounded evidence contains only stable control identifiers, finite timestamps or durations, direction states, terminal reasons, and numeric counters, with no payload bytes or excerpts, decrypted TLS, bucket, object key, filesystem path, header, credential, certificate, key, secret, or free-form exception text
      When the experiment closes or any deadline, cancellation, activation failure, RPC error, or assertion terminates it
      Then every selected direction is released and every retained chunk buffer, accepted or connecting socket, listener, grpc channel, task, timer, prefix probe, executor, executor thread, temporary resource, and operation-owned handle closes within 5 seconds
      And terminal counters report zero active directions, retained chunks, open listeners, open sockets, active channels, queued tasks, timers, probes, executor threads, or leaked resources without creating acknowledgement, retry, membership, quorum, reference, or Ratis authority

    @REQ-CLUSTER-043 @functional-requirement @non-functional-requirement @partition @grpc @mtls @durability @deadline @quorum @compatibility @boundary @implemented-and-validated
    Scenario: Directional TCP stream-loss evidence preserves prior slices and leaves the broad partition matrix absent
      Given REQ-CLUSTER-040, REQ-CLUSTER-041, and REQ-CLUSTER-042 retain their established fixed A/B/C validation modes and status
      When the REQ-CLUSTER-043 acceptance-harness proxy and directional controls are available but unused
      Then REQ-CLUSTER-040 retains its closed schema-1 replica-frame mutation, exact checksum rejection, deterministic evidence, cancellation, and finite-resource behavior unchanged
      And REQ-CLUSTER-041 retains independent control-voter and replica-data-server lifecycles, exact retry, quorum publication, and committed-state behavior unchanged
      And REQ-CLUSTER-042 retains receiver-observed delay, declared-offset substitution, duplicate sink presentation, manual demand, deadline fencing, and default compatibility unchanged
      And REQ-CLUSTER-043 describes only loss of forwarding on one selected direction of an opaque encrypted TCP byte stream; arbitrary TCP read chunks are not IP packets and provide no packet boundary, ordering, duplication, or sequencing evidence
      And the proxies remain test-only acceptance-harness resources with no production startup, S3, Admin, public gRPC, storage-engine object, membership, TLS, durability, acknowledgement, quorum, publication, or Ratis authority
      But broad REQ-CLUSTER-018 remains "not implemented" for Ratis or control-path partition, loss, delay, reordering or duplication; IP packet loss, delay, reordering, duplication or sequencing; other TCP stream delay, reordering or duplication; stale leaders, split brain, duplicate live identity, repeated coordinator changes, two-node-loss availability, dynamic membership, wider topology, scale, readiness, or production availability
      And broad REQ-CLUSTER-017 and EP-10 remain "partial", and no directional replica-data result claims generalized partition tolerance or production readiness

  Rule: Coordinator-only Ratis client ingress loss preserves direct peer quorum authority
    This GREEN internal Ability routes only the coordinator's Ratis client view through bounded test-only
    TLS-transparent proxies. All fixed A/B/C voter-to-voter paths and replica-data paths remain direct and
    healthy, so an unavailable client ingress is not a Ratis peer partition or loss of consensus quorum.

    Background:
      Given validation mode "fixed A/B/C real Ratis with direct peer quorum, real filesystem and direct grpc-java replica copies, test-only TLS-transparent coordinator Ratis-client ingress proxies, finite payload-free counters, and direct committed-state inspection" is selected for requirement "REQ-CLUSTER-044"
      And clean nodes A, B, and C use the stable UUIDs, control and replica addresses, identity, Ratis, object, temporary, and runtime roots from "Fixed node configuration"
      And the coordinator-only Ratis client-ingress routes are:
        | peer | unchanged peer ID                   | proxy ingress   | unchanged direct peer endpoint | direct client target |
        | A    | 11111111-1111-4111-8111-111111111111 | 127.0.0.1:29801 | 127.0.0.1:19801                | 127.0.0.1:19701      |
        | B    | 22222222-2222-4222-8222-222222222222 | 127.0.0.1:29802 | 127.0.0.1:19802                | 127.0.0.1:19702      |
        | C    | 33333333-3333-4333-8333-333333333333 | 127.0.0.1:29803 | 127.0.0.1:19803                | 127.0.0.1:19703      |
      And the coordinator's alternate Ratis client group preserves the fixed group identity, peer IDs, UUID-bound mTLS parameters, retry policy, codec, and direct peer, server, and admin addresses while replacing only its three client-ingress addresses with the proxy ingresses
      And every A/B/C voter stays active and every election, heartbeat, log replication, snapshot, and other voter-to-voter path remains direct on the unchanged Ratis endpoints without traversing a proxy
      And coordinator A writes its local filesystem artifact directly and streams replica bytes directly to B at "127.0.0.1:19902" and C at "127.0.0.1:19903" through real grpc-java UUID-bound mTLS without traversing a Ratis ingress proxy
      And each ingress proxy forwards both directions by default, owns no certificate or peer identity, and never terminates TLS or parses TLS records, Ratis requests, redirects, replies, commands, or payloads
      And a selected ingress control may only discard arbitrary coordinator-to-voter opaque TCP stream chunks from the first byte of its bound connection before those bytes reach the direct client target; it never delays, buffers, loses, duplicates, reorders, or mutates voter-to-coordinator bytes
      And fixture "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin" is exactly 134 bytes with lowercase SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800"
      And topology epoch "topology-1", policy epoch "policy-1", and whole-object policy N=3/W=2 require distinct exact durable acknowledgements and forbid degraded writes and fallback targets
      And every leadership observation, proxy transition, replica RPC, coordinator client attempt, redirect outcome, wait, direct committed-state query, retry, cancellation, and teardown has a finite 5-second deadline
      And payload-free route-selected, route-activated, route-restored, accepted-connection, closed-connection, forwarded-chunk, discarded-chunk, forwarded-byte, discarded-byte, replica-copy, acknowledgement, acknowledgement-reuse, client-attempt, redirect-observed, leader-unreachable, submitted, committed, direct-query, and leaked-resource counters begin at zero

    @REQ-CLUSTER-044 @functional-requirement @non-functional-requirement @partition @fault-injection @ratis @mtls @grpc @filesystem @durability @quorum @deadline @compatibility @implemented-and-validated
    Scenario: All forwarding ingress routes preserve exact data acknowledgements and one routed commit
      Given experiment "ratis-ingress-baseline-044-0001" leaves coordinator ingress routes "127.0.0.1:29801", "127.0.0.1:29802", and "127.0.0.1:29803" forwarding bidirectionally
      And operation "put-ratis-ingress-baseline-044-0001" uses artifact "whole-ratis-ingress-044-0001" for bucket "ep10-ratis-ingress" and key "whole-object/baseline-044.bin"
      When coordinator A writes the fixture locally and streams it once directly to B and C through their real replica-data endpoints
      Then the exact final artifacts at "target/ep10/three-node/node-a/objects/whole-ratis-ingress-044-0001.artifact", "target/ep10/three-node/node-b/objects/whole-ratis-ingress-044-0001.artifact", and "target/ep10/three-node/node-c/objects/whole-ratis-ingress-044-0001.artifact" each have length 134 and the fixture SHA-256
      And exactly three distinct current-epoch durable acknowledgements from A, B, and C are accepted for that operation and artifact
      When the coordinator routes one compare-and-publish operation through its proxy-addressed Ratis client group
      Then the current leader uses the unchanged direct A/B/C peer quorum to commit exactly one generation 1 reference naming A, B, and C
      And one routed committed-state readback returns that exact operation, artifact, generation, acknowledgement set, topology epoch, and policy epoch
      And counters report 2 direct remote replica-copy attempts, 2 remote copy successes, 3 accepted acknowledgements, 1 Ratis submission, 1 committed generation, 1 committed-state readback, 0 discarded bytes, and 0 leaked resources

    @REQ-CLUSTER-044 @functional-requirement @non-functional-requirement @partition @fault-injection @ratis @mtls @grpc @filesystem @durability @deadline @failure-handling @no-degraded-writes @implemented-and-validated
    Scenario: Discarding all coordinator ingress before voter receipt leaves exact copies non-authoritative
      Given experiment "ratis-ingress-all-blocked-044-0001" binds coordinator-to-voter discard from the first byte on proxy routes "127.0.0.1:29801", "127.0.0.1:29802", and "127.0.0.1:29803"
      And operation "put-ratis-ingress-all-blocked-044-0001" uses artifact "whole-ratis-ingress-044-0002" for bucket "ep10-ratis-ingress" and key "whole-object/all-blocked-044.bin"
      When coordinator A directly creates the exact A, B, and C filesystem artifacts and receives their three exact durable acknowledgements
      Then each final artifact has length 134 and the fixture SHA-256 and no Ratis ingress control changes, rejects, or upgrades any acknowledgement
      When the coordinator makes one bounded compare-and-publish attempt through its proxy-addressed Ratis client group
      Then every accepted coordinator connection discards its opaque coordinator-to-voter chunks before any TLS handshake or Ratis request bytes reach the bound client target
      And the client attempt fails within 5 seconds with no voter-accepted reference command, Ratis submission, committed generation, reference, or success signal
      And proxy connection state and discarded byte counts provide no claim about TLS records, requests, commands, voters, submissions, or commits
      When the failed client attempt and all its connections are terminal and a separate direct committed-state inspector queries the healthy quorum
      Then the authoritative query proves that operation "put-ratis-ingress-all-blocked-044-0001", artifact "whole-ratis-ingress-044-0002", and any generation for them are absent
      And counters report 3 selected and activated discard routes, 3 accepted data acknowledgements, 1 failed coordinator client attempt, 0 Ratis submissions, 0 committed generations, and 1 direct committed-state query

    @REQ-CLUSTER-044 @functional-requirement @non-functional-requirement @partition @fault-injection @ratis @mtls @redirect @deadline @failure-handling @consistency @implemented-and-validated
    Scenario: A reachable exact current nonleader redirects while every route to the leader remains blocked
      Given bounded direct leadership inspection identifies A at "127.0.0.1:19801" as the current leader and B at "127.0.0.1:19802" as the selected current nonleader in the same stable term
      And experiment "ratis-ingress-nonleader-only-044-0001" forwards only B ingress "127.0.0.1:29802" bidirectionally while coordinator-to-voter ingress on A at "127.0.0.1:29801" and C at "127.0.0.1:29803" discards from the first byte
      And operation "put-ratis-ingress-nonleader-only-044-0001" has exact 134-byte A, B, and C artifacts and three accepted durable acknowledgements for artifact "whole-ratis-ingress-044-0003"
      When the bounded coordinator client attempt reaches B through the only forwarding ingress
      Then the ordinary Ratis client protocol boundary observes B's nonleader outcome and redirect identifying current leader A
      When the client adapter follows that leader identity through A's configured proxy ingress
      Then A's selected coordinator-to-voter direction discards opaque stream chunks before TLS or request bytes reach A and the adapter reports the indicated leader unreachable within 5 seconds
      And no object-reference state mutation, Ratis submission, committed generation, reference, success signal, or retry outside that bounded client attempt occurs
      And a direct committed-state query proves the operation and artifact absent while the direct A/B/C peer quorum remains healthy and unchanged
      And only the client adapter records the nonleader and leader-unreachable protocol outcomes; proxy evidence records only endpoint, direction, connection state, and opaque forwarded or discarded byte counts and never claims to observe a redirect payload

    @REQ-CLUSTER-044 @functional-requirement @non-functional-requirement @partition @fault-injection @ratis @mtls @quorum @deadline @consistency @durability @implemented-and-validated
    Scenario: A reachable exact current leader commits through healthy direct peers despite other blocked client ingresses
      Given bounded direct leadership inspection identifies A at "127.0.0.1:19801" as the current leader in a stable three-voter term
      And experiment "ratis-ingress-leader-only-044-0001" forwards only A ingress "127.0.0.1:29801" bidirectionally while coordinator-to-voter ingress on B at "127.0.0.1:29802" and C at "127.0.0.1:29803" discards from the first byte
      And operation "put-ratis-ingress-leader-only-044-0001" uses artifact "whole-ratis-ingress-044-0004" with exact A, B, and C filesystem copies and their three distinct durable acknowledgements
      When the coordinator compare-and-publishes through A's forwarding proxy ingress
      Then A accepts exactly one reference command and replicates it to B and C only over the unchanged direct voter-to-voter paths
      And the healthy direct peer majority commits and applies exactly one generation 1 reference naming A, B, and C despite B and C being unreachable only through coordinator client ingress
      And direct committed-state inspection of the fixed group reads back the same generation from quorum state
      And peer-group inspection reports the unchanged three UUID peer IDs, 3 active voters, direct peer endpoints "127.0.0.1:19801", "127.0.0.1:19802", and "127.0.0.1:19803", and no peer connection through a proxy
      And counters report 3 accepted data acknowledgements, 1 coordinator client attempt, 1 Ratis submission, 1 committed generation, 1 direct readback, 2 selected blocked client ingresses, and 0 peer-quorum failures

    @REQ-CLUSTER-044 @functional-requirement @non-functional-requirement @partition @fault-injection @ratis @mtls @durability @deadline @retry @idempotence @failure-handling @implemented-and-validated
    Scenario: Restoring all ingress permits one same-operation retry without recopy or a late failed-attempt submission
      Given attempt 1 of operation "put-ratis-ingress-retry-044-0001" and artifact "whole-ratis-ingress-044-0005" completed the all-ingress-discard path with exact 134-byte artifacts at A, B, and C, their three accepted acknowledgements, no voter-accepted request, no Ratis submission, and no generation
      And every attempt-1 client connection, retry task, timer, and opaque chunk is cancelled or closed before restoration, and no proxy buffers bytes for later delivery
      When experiment "ratis-ingress-retry-044-0001" idempotently restores all three coordinator ingress routes to bidirectional forwarding
      Then restoration alone creates no replica copy, acknowledgement, client attempt, request, submission, retry, commit, reference, or success authority
      When attempt 2 executes as the one permitted retry with the exact same operation, artifact, acknowledgement identities, topology epoch, and policy epoch
      Then A, B, and C reuse their exact final artifacts and durable acknowledgements without another filesystem publication or grpc-java replica transfer
      And compare-and-publish makes at most one Ratis submission and commits and reads back exactly one generation 1 naming A, B, and C
      And the terminal attempt-1 client and discarded bytes cannot later reach a voter, submit a command, produce a response, increment an acknowledgement, or create another generation after restoration
      And counters report 2 coordinator client attempts, 1 failed pre-request attempt, 1 same-operation retry, 0 retry replica-copy attempts, 3 reused acknowledgements, 1 Ratis submission, 1 committed generation, 0 late attempt-1 submissions, and 0 duplicate generations

    @REQ-CLUSTER-044 @functional-requirement @non-functional-requirement @partition @fault-injection @ratis @mtls @deterministic @observability @resource-cleanup @deadline @implemented-and-validated
    Scenario: Exact ingress controls counters and teardown remain deterministic bounded opaque and redacted
      Given each control key fixes one experiment ID, operation ID, client attempt, peer ID, proxy ingress, direct peer endpoint, and coordinator-to-voter or voter-to-coordinator direction before activation
      And the three listeners accept only a finite configured connection count, each connection owns two direction pumps, each pump retains at most one opaque TCP stream chunk of at most 65536 bytes, and sockets, channels, tasks, timers, queued work, and executor threads have explicit finite limits
      When identical activation, discard, forwarding, restoration, cancellation, and close commands are repeated, reordered, or concurrently observed for the same control key
      Then each first state transition occurs and increments its counter exactly once and every repeated identical command returns the first outcome without another route transition, client attempt, request, acknowledgement, submission, or commit
      But a conflicting experiment, operation, attempt, peer ID, endpoint, direction, expired deadline, closed connection, or unknown control fails closed without selecting a wildcard, other peer, opposite direction, earlier connection, later connection, or modulo replacement
      And proxy counters distinguish accepted and closed connections, active forwarding and discard routes, opaque chunks and bytes forwarded or discarded, route restorations, maximum retained chunks, and owned resources without inferring packet, TLS, Ratis, redirect, request, response, command, submission, or commit semantics
      And bounded evidence contains only stable control identifiers, endpoint and direction identifiers, finite timestamps or durations, terminal reason codes, and numeric counters, with no opaque byte excerpt, plaintext, Ratis content, bucket, object key, filesystem path, header, credential, certificate, key, secret, or free-form exception text
      When any experiment succeeds, fails, expires, is cancelled, or closes
      Then every route restores to forwarding and every retained chunk, accepted or connecting socket, channel, listener, client, task, timer, queued item, executor, executor thread, and operation-owned handle closes within 5 seconds
      And terminal counters report 0 active controls, retained chunks, open listeners, open sockets, active channels, queued tasks, timers, clients, executor threads, or leaked resources and cannot manufacture data, acknowledgement, quorum, publication, or retry authority

    @REQ-CLUSTER-044 @functional-requirement @non-functional-requirement @partition @fault-injection @ratis @mtls @compatibility @boundary @implemented-and-validated
    Scenario: Coordinator ingress isolation preserves prior slices and validates the coordinator client group
      Given REQ-CLUSTER-041, REQ-CLUSTER-042, and REQ-CLUSTER-043 retain their established fixed A/B/C validation modes and status
      When the REQ-CLUSTER-044 alternate coordinator client group, ingress proxies, controls, and observations are available and validated through GREEN test runs
      Then REQ-CLUSTER-041 retains independent control-voter and replica-data-server lifecycles, exact retry, quorum publication, and committed-state behavior unchanged
      And REQ-CLUSTER-042 retains receiver-observed delay, declared-offset substitution, duplicate sink presentation, manual demand, deadline fencing, and default compatibility unchanged
      And REQ-CLUSTER-043 retains only its TLS-transparent directional replica-data stream-loss behavior on A-to-B and A-to-C data routes unchanged
      And REQ-CLUSTER-044 preserves the coordinator-only Ratis client-ingress boundary with peer198/client197/proxy298 semantics; all voter processes, direct peer routes (19801/19802/19803), client targets (19701/19702/19703), proxy ingresses (29801/29802/29803), peer IDs, group identity, UUID-bound mTLS, replica-data routes, topology epoch, policy epoch, and N=3/W=2 authority remain unchanged
      And its proxies remain test-only opaque TCP acceptance-harness resources with no production startup, configuration, S3, Admin, public gRPC, storage-engine object, membership, durability, quorum, or publication authority
      But this GREEN coordinator-ingress slice is not a Ratis peer partition, quorum loss, voter stop, response-loss or uncertain-commit case, stale-leader case, forced election, split brain, duplicate live identity, repeated coordinator change, dynamic membership, TCP or IP delay, reordering or duplication, wider topology, scale, readiness, or production availability
      And broad REQ-CLUSTER-018 remains "not implemented", broad REQ-CLUSTER-017 and EP-10 remain "partial", and no coordinator-ingress result claims generalized partition tolerance or production readiness

  Rule: Target-wide opaque peer-stream ingress isolation preserves committed quorum without validating broad partition semantics
    This GREEN internal slice routes only the fixed A/B/C peer-group Ratis traffic through bounded test-only
    TLS-transparent proxies at 30801..30803. The proxies forward opaque TCP peer streams without becoming
    Ratis endpoints, and target-wide ingress loss cannot manufacture durability, acknowledgement, quorum,
    or publication authority. Peer transport includes election and heartbeat messages, but the stable
    observation window does not validate elections, stale leaders, or long partitions. This GREEN peer-ingress
    slice excludes leader isolation, long partition, message delay or reorder or duplication, split brain,
    duplicate live node identity, dynamic membership, scale, readiness, or production availability.

    Background:
      Given validation mode "fixed A/B/C custom test-source Ratis acceptance harness with production state machine, codec, group ID, UUID-bound mTLS, and snapshot; test-only TLS-transparent peer-group TCP proxies; finite payload-free counters; and committed-state inspection" is selected for requirement "REQ-CLUSTER-045"
      And clean nodes A, B, and C use the stable UUIDs, control and replica addresses, identity, Ratis, object, temporary, and runtime roots from "Fixed node configuration"
      And the peer-group Ratis proxy routes are:
        | peer | stable UUID                          | proxy ingress   | unchanged direct peer endpoint | direct client endpoint | admin endpoint |
        | A    | 11111111-1111-4111-8111-111111111111 | 127.0.0.1:30801 | 127.0.0.1:19801                | 127.0.0.1:19701        | 127.0.0.1:19601 |
        | B    | 22222222-2222-4222-8222-222222222222 | 127.0.0.1:30802 | 127.0.0.1:19802                | 127.0.0.1:19702        | 127.0.0.1:19602 |
        | C    | 33333333-3333-4333-8333-333333333333 | 127.0.0.1:30803 | 127.0.0.1:19803                | 127.0.0.1:19703        | 127.0.0.1:19603 |
      And the proxy-addressed peer-group Ratis client preserves the fixed group identity, peer IDs, UUID-bound mTLS parameters, retry policy, codec, and direct peer, server, and admin addresses while replacing only the three peer-group addresses with the proxy ingresses
      And replica-data streaming remains direct at "127.0.0.1:19901", "127.0.0.1:19902", and "127.0.0.1:19903" without traversing a peer proxy
      And the coordinator uses the direct client endpoint at "127.0.0.1:19701" for direct Ratis client operations, separate from the proxy-addressed peer-group client
      And stable leader A is elected with all proxy routes forwarding bidirectionally before the first scenario action
      And each test election timeout exceeds the 1-second bounded publication observation window, and no term or leader change occurs within any claimed stable observation window
      And each proxy defaults to bidirectional forwarding of opaque TCP bytes, never terminates TLS, presents a certificate, decrypts traffic, or parses TLS records, Ratis messages, Raft requests, Raft replies, commands, or payloads
      And a selected target-wide ingress control may discard all opaque source-to-peer TCP stream chunks from the first byte of any accepted connection bound to the selected peer proxy ingress; it never delays, buffers, loses, duplicates, reorders, or mutates peer-to-source bytes
      And fixture "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin" is exactly 134 bytes with lowercase SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800"
      And topology epoch "topology-1", policy epoch "policy-1", and whole-object policy N=3/W=2 require distinct exact durable acknowledgements and forbid degraded writes and fallback targets
      And every peer proxy accept, connection preflight, direction activation, replica RPC, wait, direction release, retry, committed-state query, and teardown has a finite 5-second deadline
      And payload-free accepted-connection, closed-connection, direction-selected, direction-activated, direction-released, forwarding-refused, remote-attempt, acknowledgement-received, acknowledgement-reuse, below-W2-refused, proposed, submitted, committed, direct-query, and leaked-resource counters begin at zero

    @REQ-CLUSTER-045 @functional-requirement @non-functional-requirement @partition @ratis @mtls @quorum @durability @deadline @implemented-and-validated
    Scenario: All peer-group routes forward through proxies with direct coordinator client and three exact acknowledgements produce one committed generation with converging applied indexes
      Given all proxy routes "127.0.0.1:30801", "127.0.0.1:30802", and "127.0.0.1:30803" forward bidirectionally
      And operation "put-peer-proxy-baseline-045-0001" uses artifact "whole-peer-proxy-045-0001" for bucket "ep10-peer-proxy" and key "whole-object/baseline-045.bin"
      When coordinator A writes the 134-byte fixture locally and streams it once directly to B and C through their real replica-data endpoints at "127.0.0.1:19902" and "127.0.0.1:19903"
      Then the exact final artifacts at "target/ep10/three-node/node-a/objects/whole-peer-proxy-045-0001.artifact", "target/ep10/three-node/node-b/objects/whole-peer-proxy-045-0001.artifact", and "target/ep10/three-node/node-c/objects/whole-peer-proxy-045-0001.artifact" each have length 134 and the fixture SHA-256
      And exactly three distinct current-epoch durable acknowledgements from A, B, and C are accepted for that operation and artifact
      When the coordinator uses the direct client endpoint at "127.0.0.1:19701" to compare-and-publish
      Then the current leader replicates the committed reference to all three peer proxies and the direct peer quorum commits exactly one generation 1 naming A, B, and C
      And every active voter's applied index converges to the same committed index without lag
      And counters report 2 direct remote replica-copy attempts, 2 remote copy successes, 3 accepted acknowledgements, 1 Ratis submission, 1 committed generation, and 0 discarded peer bytes

    @REQ-CLUSTER-045 @functional-requirement @non-functional-requirement @partition @ratis @mtls @quorum @durability @deadline @failure-handling @implemented-and-validated
    Scenario: Isolating follower B peer ingress while A and C remain reachable commits through majority and B recovers applied index without data recopy
      Given operation "put-peer-proxy-isolate-b-045-0001" uses artifact "whole-peer-proxy-045-0002" for bucket "ep10-peer-proxy" and key "whole-object/isolate-b-045.bin"
      And proxy ingress "127.0.0.1:30802" is selected to discard all source-to-B opaque TCP peer-stream chunks from the first byte of every accepted connection, while A ingress "127.0.0.1:30801" and C ingress "127.0.0.1:30803" remain bidirectionally forwarding
      When coordinator A directly writes the 134-byte fixture locally and streams it once to B and C through their real replica-data endpoints
      Then the exact final artifacts at A, B, and C each have length 134 and the fixture SHA-256
      And exactly three distinct durable acknowledgements are accepted
      When the coordinator uses the direct client endpoint at "127.0.0.1:19701" to compare-and-publish
      Then Ratis majority A+C commits exactly one generation 1 naming the A, B, and C data locations through the direct peer quorum
      And B's applied index lags behind A and C because no peer-group request reached B through the blocked ingress
      When the coordinator restores proxy ingress "127.0.0.1:30802" to bidirectional forwarding
      Then restoration alone creates no replica copy, acknowledgement, client attempt, submission, commit, reference, or generation
      When ordinary peer catch-up replicates the committed index to B over the restored ingress
      Then B's applied index converges to the exact committed index and reference without recopying any artifact bytes
      And counters report 3 accepted data acknowledgements, 1 Ratis submission, 1 committed generation, 1 selected blocked peer ingress, 1 peer catch-up convergence, and 0 duplicate artifact publications

    @REQ-CLUSTER-045 @functional-requirement @non-functional-requirement @partition @ratis @mtls @quorum @durability @deadline @failure-handling @no-degraded-writes @implemented-and-validated
    Scenario: Isolating B and C peer ingress during stable A term leaves committed reference absent and data non-authoritative
      Given operation "put-peer-proxy-isolate-bc-045-0001" uses artifact "whole-peer-proxy-045-0003" for bucket "ep10-peer-proxy" and key "whole-object/isolate-bc-045.bin"
      And stable leader A is the confirmed current leader in a fixed three-voter term
      And proxy ingresses "127.0.0.1:30802" and "127.0.0.1:30803" are selected to discard all source-to-B and source-to-C opaque peer-stream chunks from the first byte of every accepted connection, while A ingress "127.0.0.1:30801" remains bidirectionally forwarding
      When coordinator A directly writes the 134-byte fixture locally and streams it once to B and C through their real replica-data endpoints
      Then the exact final artifacts at A, B, and C each have length 134 and the fixture SHA-256
      And exactly three distinct durable acknowledgements are accepted
      When the coordinator uses the direct client endpoint at "127.0.0.1:19701" to compare-and-publish
      Then A may append the reference proposal locally but cannot commit or apply it within the 1-second bounded observation window because the peer majority (B+C) is unreachable through the peer-group proxies
      And the coordinator receives no success signal from Ratis within the bounded deadline
      And evidence captured by the committed-state query during the stable 1-second observation records no committed generation or reference for that operation and artifact, even if a later step reports that captured observation
      And the three exact artifacts remain present but non-authoritative and cannot be resolved through the object-reference query during the partition
      But the scenario does NOT assert that no proposal or submission reached A's voter, because the outcome of a local append with unreachable majority is inherently uncertain until majority is restored

    @REQ-CLUSTER-045 @functional-requirement @non-functional-requirement @partition @ratis @mtls @quorum @durability @deadline @retry @idempotence @implemented-and-validated
    Scenario: Restoring B and C peer ingress resolves uncertain committed state and one exact same-operation retry returns the same generation without recopy
      Given the uncertain attempt of operation "put-peer-proxy-restore-bc-045-0001" and artifact "whole-peer-proxy-045-0004" completed the B+C ingress isolation path with exact 134-byte artifacts at A, B, and C, their three accepted acknowledgements, no committed generation within the observation window, and no Ratis submission confirmed
      And every attempt-1 peer proxy connection, retry task, timer, and opaque chunk is cancelled or closed before restoration, and no proxy buffers bytes for later delivery
      When proxy ingresses "127.0.0.1:30802" and "127.0.0.1:30803" are restored to bidirectional forwarding
      Then restoration itself grants no new data copy, acknowledgement, client retry, or independent publication authority
      But if A already accepted the uncertain log entry, ordinary Ratis replication may carry that pending entry through the restored B and C peer paths and commit generation 1
      When the coordinator resolves the committed state by querying the restored quorum
      Then if generation 1 is already committed, the committed result exists and the operation is already authoritative
      When the coordinator executes one exact same-operation retry with the same operation, artifact, acknowledgement identities, topology epoch, and policy epoch
      Then whether the original command completed on restoration or the retry completes it, the retry returns exactly one generation 1 with the same reference naming A, B, and C
      And zero recopy of artifact bytes occurs, no generation 2 is created, and at most one authoritative generation exists for that operation
      And counters report exactly 1 committed generation from original pending replication or retry completion, 0 second or duplicate submissions caused by restoration or proxy buffering, 0 proxy-buffer-derived authority, 0 duplicate artifact publications, and 0 duplicate accepted acknowledgements

    @REQ-CLUSTER-045 @functional-requirement @non-functional-requirement @partition @ratis @mtls @durability @deadline @deterministic @observability @resource-cleanup @implemented-and-validated
    Scenario: Deterministic target-ingress controls are keyed by experiment target attempt and direction, idempotent, bounded, and redacted
      Given every target-ingress control key fixes one experiment ID, peer ID, proxy ingress, direct peer endpoint, source-to-peer direction, and client attempt before activation
      And the three proxy listeners accept only a finite configured connection count, each connection owns two direction pumps, each pump retains at most one opaque TCP stream chunk of at most 65536 bytes, and sockets, channels, tasks, timers, queued work, and executor threads have explicit finite limits
      When identical activation, discard, forwarding, restoration, cancellation, and close commands are repeated, reordered, or concurrently observed for the same control key
      Then each first state transition occurs and increments its counter exactly once and every repeated identical command returns the first outcome without another route transition, client attempt, request, acknowledgement, submission, or commit
      But a conflicting experiment, peer ID, endpoint, direction, expired deadline, closed connection, or unknown control fails closed without selecting a wildcard, other peer, opposite direction, earlier connection, later connection, or modulo replacement
      And proxy counters distinguish accepted and closed connections, active forwarding and discard routes, opaque chunks and bytes forwarded or discarded, route restorations, maximum retained chunks, and owned resources without inferring packet, TLS, Ratis, Raft, request, response, command, submission, or commit semantics
      And bounded evidence contains only stable control identifiers, endpoint and direction identifiers, finite timestamps or durations, terminal reason codes, and numeric counters, with no opaque byte excerpt, plaintext, Ratis content, bucket, object key, filesystem path, header, credential, certificate, key, secret, or free-form exception text
      When any experiment succeeds, fails, expires, is cancelled, or closes
      Then every route restores to forwarding and every retained chunk, accepted or connecting socket, channel, listener, client, task, timer, queued item, executor, executor thread, and operation-owned handle closes within 5 seconds
      And terminal counters report 0 active controls, retained chunks, open listeners, open sockets, active channels, queued tasks, timers, clients, executor threads, or leaked resources and cannot manufacture data, acknowledgement, quorum, publication, or retry authority

    @REQ-CLUSTER-045 @functional-requirement @non-functional-requirement @partition @ratis @mtls @durability @deadline @quorum @compatibility @boundary @implemented-and-validated
    Scenario: Target-wide peer-group ingress preserves prior slices and excludes broad partition semantics
      Given REQ-CLUSTER-041, REQ-CLUSTER-042, REQ-CLUSTER-043, and REQ-CLUSTER-044 retain their established fixed A/B/C validation modes and status
      When the REQ-CLUSTER-045 peer-group proxy ingress controls and observations are available and validated
      Then REQ-CLUSTER-041 retains independent control-voter and replica-data-server lifecycles, exact retry, quorum publication, and committed-state behavior unchanged
      And REQ-CLUSTER-042 retains receiver-observed delay, declared-offset substitution, duplicate sink presentation, manual demand, deadline fencing, and default compatibility unchanged
      And REQ-CLUSTER-043 retains only its TLS-transparent directional replica-data stream-loss behavior on A-to-B and A-to-C data routes unchanged
      And REQ-CLUSTER-044 preserves the coordinator-only Ratis client-ingress boundary with peer198/client197/proxy298 semantics unchanged
      And REQ-CLUSTER-045 preserves the peer-group proxy boundary with proxy308/peer198/client197/admin196 semantics; peer transport carries election and heartbeat messages but the stable 1-second window does not validate elections, stale leaders, or long partition outcomes
      And its proxies remain test-only opaque TCP acceptance-harness resources with no production startup, configuration, S3, Admin, public gRPC, storage-engine object, membership, durability, quorum, or publication authority
      But target-wide ingress is peer-scoped rather than source-specific pair isolation; REQ-CLUSTER-045 is not a source-specific pair-loss scenario
      And REQ-CLUSTER-018 remains "not implemented" for broad partition semantics, REQ-CLUSTER-017 and EP-10 remain "partial", and no peer-ingress result claims generalized partition tolerance or production readiness

  Rule: A bounded target-ingress fault elects one higher-term leader, fences old A, and preserves one durable publication
    This GREEN internal slice reuses REQ-CLUSTER-045's actual three-RaftServer test topology but permits one
    bounded election. B and C target-wide ingress loss leaves A reachable for an outbound B-or-C campaign;
    after convergence, old A must reject one pinned request through the real Ratis client boundary. The
    post-election leader and A may then commit one already-durable reference. No availability or authority
    is claimed during the election window, and the exact two-change sequence is not broad partition evidence.

    Background:
      Given validation mode "fixed A/B/C custom test-source Ratis acceptance harness with production state machine, codec, group ID, UUID-bound mTLS, identity persistence, and snapshots; test-only TLS-transparent peer-group TCP proxies; actual Ratis client outcomes; finite payload-free counters; and committed-state inspection" is selected for requirement "REQ-CLUSTER-046"
      And clean nodes A, B, and C use the stable UUIDs, control and replica addresses, identity, Ratis, object, temporary, and runtime roots from "Fixed node configuration"
      And exactly three real RaftServer voters remain running with these unchanged routes:
        | peer | stable UUID                          | peer proxy target | direct server backend | direct client endpoint | direct admin endpoint | direct replica-data endpoint |
        | A    | 11111111-1111-4111-8111-111111111111 | 127.0.0.1:30801   | 127.0.0.1:19801       | 127.0.0.1:19701        | 127.0.0.1:19601       | 127.0.0.1:19901              |
        | B    | 22222222-2222-4222-8222-222222222222 | 127.0.0.1:30802   | 127.0.0.1:19802       | 127.0.0.1:19702        | 127.0.0.1:19602       | 127.0.0.1:19902              |
        | C    | 33333333-3333-4333-8333-333333333333 | 127.0.0.1:30803   | 127.0.0.1:19803       | 127.0.0.1:19703        | 127.0.0.1:19603       | 127.0.0.1:19903              |
      And only peer proxy targets "127.0.0.1:30801", "127.0.0.1:30802", and "127.0.0.1:30803" are fault-controlled; direct server backends, client endpoints, admin endpoints, replica-data endpoints, and filesystem roots remain direct
      And the proxy-addressed peer group preserves the fixed group identity, peer IDs, UUID-bound mTLS parameters, codec, retry policy, and server and admin bindings while replacing only advertised peer targets with the matching proxy targets
      And each proxy forwards or discards arbitrary opaque TCP stream chunks without terminating TLS, presenting a certificate, decrypting traffic, or parsing TLS records, Ratis messages, heartbeats, votes, append entries, requests, replies, commands, terms, indexes, or payloads
      And fixture "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin" is exactly 134 bytes with lowercase SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800"
      And topology epoch "topology-1", policy epoch "policy-1", and whole-object policy N=3/W=2 require distinct exact durable acknowledgements and forbid degraded writes and fallback targets
      And all peer routes initially forward bidirectionally and bounded direct leadership inspection establishes A as the sole stable leader at recorded initial term "initial-a-term" before the first scenario action
      And the test election timeout is finite and bounded so that election convergence is required within 10 seconds rather than disabled or extended beyond the experiment deadline
      And each election or leadership-transfer wait has a finite 10-second deadline, and each real request, replica operation, committed-state query, applied-index convergence check, route transition, cancellation, and teardown has a finite 5-second deadline
      And payload-free leader-sample, term, route-state, accepted-connection, closed-connection, forwarded-chunk, discarded-chunk, forwarded-byte, discarded-byte, replica-copy, acknowledgement, client-attempt, actual-not-leader, submitted, committed, applied-index, replay, and leaked-resource counters begin at zero

    @REQ-CLUSTER-046 @functional-requirement @non-functional-requirement @ratis @partition @leader-election @fencing @durability @deadline @implemented-and-validated
    Scenario: Forwarding baseline records stable leader A and the initial term through the actual three-voter topology
      Given proxy targets "127.0.0.1:30801", "127.0.0.1:30802", and "127.0.0.1:30803" are each bound to direct server backends "127.0.0.1:19801", "127.0.0.1:19802", and "127.0.0.1:19803" respectively
      When bounded direct leadership inspection samples all three running voters while every peer route remains bidirectionally forwarding
      Then exactly one leader-ready voter is observed and it is A at recorded term "initial-a-term"
      And B and C identify A as leader in that same term without any membership or process-lifecycle change
      When one preflight peer connection per target forwards opaque bytes in both directions within 5 seconds
      Then each proxy reports a positive forwarded-byte count, zero discarded bytes, and its exact configured target and backend
      And proxy evidence makes no claim about TLS plaintext, heartbeat, vote, append, term, leader, commit, or payload semantics

    @REQ-CLUSTER-046 @functional-requirement @non-functional-requirement @ratis @partition @leader-election @fencing @durability @deadline @implemented-and-validated
    Scenario: Discarding B and C target ingress produces one bounded higher-term B-or-C leader through reachable A
      Given experiment "leader-transition-046-0001" binds target-wide source-to-peer discard to B ingress "127.0.0.1:30802" and C ingress "127.0.0.1:30803" while A ingress "127.0.0.1:30801" remains bidirectionally forwarding
      When B and C ingress switches to discard and every existing peer connection accepted by either selected proxy is closed before the election observation begins
      Then new and reconnected source-to-B and source-to-C opaque stream chunks are discarded from their first byte without stopping A, B, or C
      And no availability, request-success, publication, or authoritative-absence guarantee is made during the transient election or no-leader window
      When the bounded election oracle samples actual Ratis leadership and terms for at most 10 seconds
      Then A steps down and exactly one converged leader in B or C is leader-ready at a term strictly higher than "initial-a-term"
      And all three configured voters remain running without a lifecycle or membership operation
      And the converged new leader and A report that same higher term and leader, forming the exact reachable two-voter majority
      And the new leader's outbound peer route forwards opaque bytes through A target "127.0.0.1:30801" while B and C target ingresses remain discard
      When all three voters are sampled repeatedly for a finite post-convergence observation window
      Then no sample contains simultaneous leader-ready observations, while the unavailable third follower may remain behind the converged term or index

    @REQ-CLUSTER-046 @functional-requirement @non-functional-requirement @ratis @partition @leader-election @fencing @durability @deadline @implemented-and-validated
    Scenario: An exact request pinned to old A returns the real Ratis NotLeader result and suggests the converged leader
      Given experiment "stale-old-a-fencing-046-0001" has converged exactly one higher-term leader in B or C through the reachable new-leader-plus-A majority while B and C target ingresses remain discard
      And exact client request "pinned-old-a-request-046-0001" is bound only to old A at direct client endpoint "127.0.0.1:19701" with no alternate peer selected for that attempt
      When the exact-peer direct Ratis client sends that one request to old A within 5 seconds
      Then the actual Ratis client boundary returns NotLeader rather than success, timeout, connection refusal, or a synthetic harness exception
      And the actual NotLeader result suggests the same B-or-C peer identified by the sole converged-leader oracle
      And no state-machine shortcut, leadership boolean, inferred term, or proxy state substitutes for the returned Ratis result
      But for that request the proxies supply only opaque forwarded-byte and discarded-byte counters and never claim to observe or classify a request, response, redirect, NotLeader result, term, or leader

    @REQ-CLUSTER-046 @functional-requirement @non-functional-requirement @ratis @partition @leader-election @fencing @durability @deadline @implemented-and-validated
    Scenario: An ordinary direct client follows the higher-term leader and commits generation one through that leader and A
      Given experiment "post-election-publish-046-0001" has converged one higher-term leader in B or C and fenced old A while B and C target ingresses remain discard
      And operation "put-after-election-046-0001" uses artifact "whole-after-election-046-0001" for bucket "ep10-leader-transition" and key "whole-object/after-election-046.bin"
      When the 134-byte fixture is written exactly once at A and streamed exactly once to B and C through direct replica-data endpoints "127.0.0.1:19902" and "127.0.0.1:19903"
      Then exact final artifacts at "target/ep10/three-node/node-a/objects/whole-after-election-046-0001.artifact", "target/ep10/three-node/node-b/objects/whole-after-election-046-0001.artifact", and "target/ep10/three-node/node-c/objects/whole-after-election-046-0001.artifact" each have length 134 and the fixture SHA-256
      And exactly three distinct current-epoch durable acknowledgements from A, B, and C are received on the direct replica-data path and accepted for that operation and artifact without traversing a peer proxy
      Given fixed ordinary Apache Ratis client peer ordering preserves A at "127.0.0.1:19701" as the first configured peer, followed by B at "127.0.0.1:19702" and C at "127.0.0.1:19703"
      When that ordinary Apache Ratis client independently discovers and follows the actual current leader and compare-and-publishes the exact acknowledged reference within 5 seconds
      Then the converged B-or-C leader and A majority commit exactly one generation 1 reference naming data locations A, B, and C
      And committed-state inspection at the converged leader and A returns the same operation, artifact, acknowledgement identities, generation, and reference
      And no payload recopy, generation 2, duplicate acknowledgement, second command authority, or second publication authority occurs
      But the third follower whose target ingress remains unavailable may lag and is not required for the W=2 commit

    @REQ-CLUSTER-046 @functional-requirement @non-functional-requirement @ratis @partition @leader-election @fencing @durability @deadline @implemented-and-validated
    Scenario: Restoration converges all voters, transfer returns leadership to A, and exact replay remains generation one
      Given operation "put-after-election-046-0001" and artifact "whole-after-election-046-0001" are committed exactly once as generation 1 through the converged B-or-C leader and A while B and C target ingresses remain discard
      And the exact three 134-byte artifacts and their three durable acknowledgement identities are recorded before restoration
      When B ingress "127.0.0.1:30802" and C ingress "127.0.0.1:30803" are restored idempotently to bidirectional forwarding within 5 seconds
      Then route restoration itself grants no replica data-copy, acknowledgement, client-retry, command, replay, or generation authority
      And ordinary opaque peer traffic, including heartbeat, vote, and append traffic, may resume over the restored routes without proxy interpretation
      When ordinary Ratis reconciliation is separately observed through the restored routes for at most 5 seconds
      Then A, B, and C converge to the same relevant commit and applied indexes and the exact same generation 1 reference
      When ordinary Ratis leadership transfer moves leadership from the current B-or-C leader to A within 10 seconds
      Then exactly one leader-ready voter is A, no post-transfer sample contains simultaneous leader-ready observations, and the term is not lower than the post-election term
      When an ordinary direct client replays the exact same operation through A with unchanged operation, artifact, acknowledgement, topology-epoch, policy-epoch, and expected-generation identities within 5 seconds
      Then replay returns the same generation 1 and reference naming A, B, and C
      And no artifact bytes are recopied, no generation 2 is created, and no duplicate acknowledgement, command authority, or publication authority exists
      And the bounded sequence records exactly two coordinator changes, network-induced A to B-or-C and transferred B-or-C to A, without claiming arbitrary repeated changes

    @REQ-CLUSTER-046 @functional-requirement @non-functional-requirement @ratis @partition @leader-election @fencing @durability @deadline @deterministic @observability @resource-cleanup @compatibility @boundary @implemented-and-validated
    Scenario: Election controls and resources are deterministic and preserve the prior compatibility boundary
      Given every control key fixes one experiment ID, peer ID, proxy target, direct backend, direction, connection, client group, request or operation ID, attempt, recorded initial term, observed higher term, selected current leader, and deadline before activation
      And the three proxy listeners accept only a finite configured connection count, each connection owns two bounded direction pumps, and retained chunks, sockets, channels, clients, tasks, timers, samples, queued work, executors, and executor threads have explicit finite limits and one owner
      When identical activation, discard, connection-close, forwarding, restoration, election observation, cancellation, transfer, replay, and close commands are repeated, reordered, or concurrently observed for the same control key
      Then each first state transition occurs once and each repeated identical command returns its first outcome without another route transition, connection selection, request, election assertion, replica copy, acknowledgement, submission, commit, transfer, replay, or generation
      But a duplicate, stale, conflicting, expired, closed, or unknown experiment, peer, endpoint, direction, connection, client, request, operation, attempt, term, leader, or deadline fails closed without selecting a wildcard, other peer, opposite direction, replacement connection, modulo target, or inferred authority
      And evidence remains payload-free and proxies expose only bounded route, connection, opaque chunk, byte, restoration, and resource counters without protocol interpretation
      When the experiment succeeds, fails, expires, is cancelled, or closes
      Then all routes restore to forwarding and every accepted or connecting socket, channel, listener, pump, client, task, timer, sample, queued item, executor, executor thread, and operation-owned handle closes in deterministic order within 5 seconds
      And terminal counters report zero active controls, retained chunks, open listeners, open sockets, active channels, queued tasks, timers, clients, executor threads, or leaked resources
      And REQ-CLUSTER-041 through REQ-CLUSTER-045 retain their established validation modes, statuses, direct boundaries, and semantics unchanged, including REQ-CLUSTER-045's stable-term one-second scope
      And proxy308, peer198, client197, admin196, direct data199, stable UUID, UUID-bound mTLS, fixed membership, N=3/W=2, production state-machine, codec, group, snapshot, filesystem, and publication-authority compatibility remain unchanged
      But this slice excludes split brain, simultaneous-leader acceptance, source-specific pair filtering, long partitions, successful operations during transition, message or packet delay, reordering, duplication or mutation, response loss, leader churn beyond the exact two changes, voter lifecycle changes, duplicate live identity, dynamic membership, wider topology, scale, readiness, and production availability
      And broad REQ-CLUSTER-018 remains "not implemented", broad REQ-CLUSTER-017 and EP-10 remain "partial", and no result upgrades REQ-CLUSTER-045 or claims generalized partition tolerance

  Rule: Total target-ingress isolation denies quorum authority and recovers one publication without split brain
    This GREEN internal slice reuses the actual proxy-addressed topology of three running Apache Ratis
    RaftServer voters from REQ-CLUSTER-045 and REQ-CLUSTER-046. It discards every advertised peer target
    ingress and closes existing connections, leaving no connected voter pair. Finite complete samples must
    observe old A step down and zero leader-ready voters before ordinary route restoration. Actual Ratis
    outcomes and consensus-committed state remain authoritative; opaque proxies, local appends, durable
    copies, acknowledgements, and isolated endpoint observations cannot manufacture quorum or availability.

    Background:
      Given validation mode "fixed A/B/C custom test-source Ratis acceptance harness with production state machine, codec, group ID, UUID-bound mTLS, identity persistence, and snapshots; test-only TLS-transparent peer-group TCP proxies; actual Ratis client outcomes; finite payload-free observations; and committed-state inspection" is selected for requirement "REQ-CLUSTER-047"
      And clean nodes A, B, and C use the stable UUIDs, control and replica addresses, identity, Ratis, object, temporary, and runtime roots from "Fixed node configuration"
      And exactly three real RaftServer voters remain running with these unchanged routes:
        | peer | stable UUID                          | peer proxy target | direct server backend | direct client endpoint | direct admin endpoint | direct replica-data endpoint |
        | A    | 11111111-1111-4111-8111-111111111111 | 127.0.0.1:30801   | 127.0.0.1:19801       | 127.0.0.1:19701        | 127.0.0.1:19601       | 127.0.0.1:19901              |
        | B    | 22222222-2222-4222-8222-222222222222 | 127.0.0.1:30802   | 127.0.0.1:19802       | 127.0.0.1:19702        | 127.0.0.1:19602       | 127.0.0.1:19902              |
        | C    | 33333333-3333-4333-8333-333333333333 | 127.0.0.1:30803   | 127.0.0.1:19803       | 127.0.0.1:19703        | 127.0.0.1:19603       | 127.0.0.1:19903              |
      And only peer proxy targets "127.0.0.1:30801", "127.0.0.1:30802", and "127.0.0.1:30803" are fault-controlled; direct server backends, client endpoints, admin endpoints, replica-data endpoints, and filesystem roots remain direct
      And the proxy-addressed peer group preserves the fixed group identity, peer IDs, UUID-bound mTLS parameters, codec, retry policy, and server and admin bindings while replacing only advertised peer targets with the matching proxy targets
      And each proxy forwards or discards arbitrary opaque TCP stream chunks without terminating TLS, presenting a certificate, decrypting traffic, or parsing TLS records, HTTP/2, gRPC, protobuf, Ratis messages, heartbeats, votes, append entries, snapshots, requests, replies, commands, terms, indexes, or payloads
      And fixture "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin" is exactly 134 bytes with lowercase SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800"
      And topology epoch "topology-1", policy epoch "policy-1", and whole-object policy N=3/W=2 require distinct exact durable acknowledgements and forbid degraded writes and fallback targets
      And all peer routes initially forward bidirectionally and bounded direct leadership inspection establishes A as the sole stable leader at recorded term "initial-a-term" before the first scenario action
      And the election-timeout wait and ordinary recovery each have a finite 10-second deadline, the complete post-stepdown observation lasts at least 3 seconds at a fixed finite cadence, and each request, replica operation, route transition, connection close, committed-state query, replay, cancellation, and teardown has a finite 5-second deadline
      And payload-free route-state, accepted-connection, closed-connection, forwarded-chunk, discarded-chunk, leader-sample, term, candidate, client-attempt, actual-outcome, replica-copy, acknowledgement, proposed, submitted, applied, committed, reference, replay, and leaked-resource counters begin at zero

    @REQ-CLUSTER-047 @functional-requirement @non-functional-requirement @ratis @partition @split-brain @quorum @durability @deadline @implemented-and-validated
    Scenario: Forwarding baseline binds every peer target to its backend and observes one stable leader A
      Given proxy targets "127.0.0.1:30801", "127.0.0.1:30802", and "127.0.0.1:30803" are each bound to direct server backends "127.0.0.1:19801", "127.0.0.1:19802", and "127.0.0.1:19803" respectively
      And operation "put-total-isolation-047-0001" uses artifact "whole-total-isolation-047-0001" for bucket "ep10-total-isolation" and key "whole-object/total-isolation-047.bin"
      When bounded direct inspection samples all three running voters and committed state while every peer route remains bidirectionally forwarding
      Then exactly one leader-ready voter is observed and it is A at recorded term "initial-a-term"
      And B and C identify A as leader in that term without a voter lifecycle, membership, identity, or routing change
      And no committed generation or object reference exists for the selected operation and artifact
      When one bounded opaque untrusted TCP/TLS connectivity probe per target crosses its proxy target and backend bidirectionally within 5 seconds
      Then each proxy reports the probe's positive forwarded-byte count, zero discarded bytes, and exact configured target and backend
      And the probes are not Apache Ratis peer connections; actual Ratis peer use of the proxy-addressed routes is evidenced separately by A's observed stable leadership with B and C identifying A
      But neither probe nor proxy evidence makes any protocol-semantics claim about TLS plaintext, heartbeat, vote, append, term, leader, apply, commit, reference, or payload content

    @REQ-CLUSTER-047 @functional-requirement @non-functional-requirement @ratis @partition @split-brain @quorum @durability @deadline @failure-handling @implemented-and-validated
    Scenario: Discarding every target ingress closes existing connections and produces a bounded zero-leader observation
      Given experiment "total-target-isolation-047-0001" binds target-wide source-to-peer discard to A ingress "127.0.0.1:30801", B ingress "127.0.0.1:30802", and C ingress "127.0.0.1:30803"
      When all three target ingresses transition from forwarding to discard and every peer connection accepted before or during activation is closed on both sides before isolation observation begins
      Then the exact route-state set is A "DISCARD", B "DISCARD", and C "DISCARD" with no mixed forwarding route accepted
      And each new or reconnected source-to-peer opaque stream is discarded from its first byte without reaching direct backend "127.0.0.1:19801", "127.0.0.1:19802", or "127.0.0.1:19803"
      And A, B, and C all remain running without a lifecycle, membership, identity, or direct-route change
      When actual Ratis leadership is sampled until old A steps down within 10 seconds
      Then A is observed as nonleader rather than being replaced by an elapsed-time inference, proxy counter, or harness role
      When complete correlated samples of A, B, and C are repeated at the configured finite cadence for at least 3 seconds after A steps down
      Then every complete sample observes zero leader-ready voters, all three voters running, and no support sufficient for the N=3/W=2 majority
      And no complete sample observes more than one leader-ready voter
      But terms may increase, candidates may change, votes may be retried, and voters may report different current terms without invalidating the no-majority observation
      And the finite sampled observation makes no request-success, latency, availability, stable-term, eventual-election, unsampled-instant, failover, or production-readiness claim

    @REQ-CLUSTER-047 @functional-requirement @non-functional-requirement @ratis @partition @split-brain @quorum @durability @deadline @failure-handling @implemented-and-validated
    Scenario: Requests pinned independently to A B and C return only actual bounded Ratis non-success outcomes
      Given total target-ingress isolation is active, all discard-era connection closures are complete, and the bounded oracle has observed zero leader-ready voters
      And these exact leader-required requests are independently bound without alternate-peer fallback:
        | request                         | peer | direct client endpoint |
        | pinned-isolated-a-047-0001     | A    | 127.0.0.1:19701        |
        | pinned-isolated-b-047-0001     | B    | 127.0.0.1:19702        |
        | pinned-isolated-c-047-0001     | C    | 127.0.0.1:19703        |
      When each exact-peer direct Apache Ratis client sends its one request within its own 5-second deadline
      Then each actual client or server outcome is non-success and belongs to exactly one closed category:
        | allowed actual outcome category                              |
        | NotLeader with no currently authoritative suggested leader  |
        | timeout                                                      |
        | quorum-unavailable                                           |
      And a present peer suggestion in an actual NotLeader result remains non-authoritative because no voter is leader-ready and is neither followed nor upgraded to availability
      And no request succeeds, applies, commits, creates an object reference, or establishes a leader or outcome for another endpoint
      And no direct state-machine shortcut, synthesized harness exception, proxy-derived result, inferred authority, fallback routing, unclassified exception, or unbounded wait substitutes for an actual Ratis outcome
      But the proxies expose only opaque route, connection, chunk, and byte counters and never interpret a request, response, redirect, NotLeader result, timeout, quorum result, term, or leader

    @REQ-CLUSTER-047 @functional-requirement @non-functional-requirement @ratis @partition @split-brain @quorum @durability @deadline @no-degraded-writes @implemented-and-validated
    Scenario: Exact direct copies and acknowledgements remain non-authoritative when one isolated publication cannot commit
      Given operation "put-total-isolation-047-0002" uses artifact "whole-total-isolation-047-0002" for bucket "ep10-total-isolation" and key "whole-object/pending-total-isolation-047.bin"
      When the 134-byte fixture is written exactly once at A and streamed exactly once to B and C through direct replica-data endpoints "127.0.0.1:19902" and "127.0.0.1:19903"
      Then exact final artifacts at "target/ep10/three-node/node-a/objects/whole-total-isolation-047-0002.artifact", "target/ep10/three-node/node-b/objects/whole-total-isolation-047-0002.artifact", and "target/ep10/three-node/node-c/objects/whole-total-isolation-047-0002.artifact" each have length 134 and the fixture SHA-256
      And exactly three distinct current-epoch durable acknowledgements from A, B, and C are accepted for that operation and artifact on direct routes
      Given A, B, and C target ingresses have all changed to discard, every existing peer connection is closed, and the bounded no-leader observation has begun
      When one exact compare-and-publish attempt with the prepared operation, artifact, acknowledgement identities, topology epoch, policy epoch, and expected generation is pinned to A at "127.0.0.1:19701"
      Then the attempt may be proposed, submitted, or appended locally before or during term and candidate evolution, so no absence of proposal, submission, or local append is asserted
      But the coordinator receives no success within 5 seconds and the actual result is NotLeader with no currently authoritative suggested leader, timeout, or quorum-unavailable
      And a complete committed-state snapshot stable for 1 second records no applied or committed command and no object-reference generation for that operation and artifact at A, B, or C
      And the exact local state-machine references remain absent while any local log position, copy, acknowledgement, proxy count, or endpoint outcome remains non-authoritative
      And the exact A/B/C artifacts and acknowledgements cannot be resolved as an authoritative object reference during total isolation

    @REQ-CLUSTER-047 @functional-requirement @non-functional-requirement @ratis @partition @split-brain @quorum @durability @deadline @retry @idempotence @implemented-and-validated
    Scenario: Restoring every target permits ordinary sole-leader recovery and one exact retry resolves generation one without recopy
      Given the uncertain attempt for operation "put-total-isolation-047-0002" and artifact "whole-total-isolation-047-0002" left exact 134-byte artifacts and three accepted acknowledgement identities at A, B, and C but no applied or committed reference in the stable isolation snapshot
      And the original client outcome did not establish whether a local pending log entry can commit after quorum connectivity returns
      When A ingress "127.0.0.1:30801", B ingress "127.0.0.1:30802", and C ingress "127.0.0.1:30803" restore idempotently to bidirectional forwarding and every discard-era connection closes before fresh forwarding connections are accepted
      Then each peer target retains its exact direct backend, and route restoration itself grants no command-application, data-copy, acknowledgement, client-retry, or independent-publication authority
      And opaque peer messages, including votes, heartbeats, and appends, may resume; any resulting election, leadership, reconciliation, application, or commit outcome is observed only in the subsequent recovery steps
      When ordinary Apache Ratis election and reconciliation proceed without forced leadership, leadership transfer, voter restart, synthetic election, or membership change for at most 10 seconds
      Then exactly one sole leader in A, B, or C converges while all three voters remain running and no complete recovery sample observes simultaneous leader-ready voters
      And ordinary peer reconciliation may either commit the original pending command as generation 1 or leave the selected committed state absent
      When the coordinator first resolves the uncertain attempt from consensus-committed state and then performs one exact same-operation retry with unchanged operation, artifact, acknowledgement, topology-epoch, policy-epoch, and expected-generation identities
      Then whether restored reconciliation completed the original command or the retry completes it, exactly one authoritative generation 1 reference naming A, B, and C is returned
      And all three voters converge to that same committed reference and relevant commit and applied indexes
      And no artifact byte is recopied, no acknowledgement is recreated or duplicated, no generation 2 is created, and no duplicate command or publication authority exists

    @REQ-CLUSTER-047 @functional-requirement @non-functional-requirement @ratis @partition @split-brain @quorum @durability @deadline @deterministic @observability @resource-cleanup @compatibility @boundary @implemented-and-validated
    Scenario: Exact controls resources and compatibility preserve prior slices and bound total-isolation claims
      Given every control and observation key fixes one experiment, scenario, voter, peer target, proxy listener, direct backend, connection, direction, route state, baseline term, sample, request, client attempt, operation, artifact, acknowledgement, expected generation, and deadline before activation
      And listeners, accepted sockets, both direction pumps, retained chunks, buffers, queues, tasks, timers, clients, executors, observations, and records have explicit finite capacities and one deterministic owner
      When identical activation, discard, connection-close, observation, request, restoration, reconciliation, replay, cancellation, and teardown commands are repeated, reordered, or concurrently observed for the same key
      Then each first state transition occurs exactly once and every identical repetition returns its first outcome without another route transition, target selection, connection selection, request, copy, acknowledgement, submission, commit, retry, generation, or authority
      But a missing, duplicate, stale, incomplete, conflicting, expired, closed, late, or unknown coordinate fails closed without wildcard selection, retargeting, modulo replacement, alternate-peer fallback, synthesized success, zero-leader inference, or authority inference
      And evidence remains payload-free and contains only bounded structured coordinates, route and resource counts, voter term and sample facts, actual outcome categories, indexes, generations, and committed authority without opaque bytes, plaintext, Ratis command content, payloads, bucket or object keys, filesystem paths, headers, credentials, certificates, keys, secrets, or free-form exception text
      When the experiment succeeds, fails, expires, is cancelled, or closes
      Then all three routes restore idempotently to forwarding and every accepted or connecting socket, channel, listener, pump, retained chunk, buffer, client, task, timer, sample, queued item, executor, executor thread, observation, record, and operation-owned handle closes in deterministic order within 5 seconds
      And terminal counters report zero active controls, retained chunks, open listeners, open sockets, active channels, queued tasks, timers, clients, executor threads, observations, records, or leaked resources
      And REQ-CLUSTER-045 and REQ-CLUSTER-046 retain their established validation modes, implemented-and-validated statuses, direct-route boundaries, semantics, and evidence without upgrade or reinterpretation
      And proxy308, backend198, client197, admin196, data199, stable UUID, UUID-bound mTLS, fixed membership, N=3/W=2, production state-machine, codec, group, identity persistence, snapshots, filesystem, and publication-authority compatibility remain unchanged
      But total A/B/C target-ingress isolation is not a source-specific pair filter, pair matrix, two-component partition, IP-packet or firewall model, voter stop, or production availability claim
      And this slice excludes long or arbitrary partitions, delayed, reordered, duplicated, or mutated bytes or messages, selective response loss, protocol-aware faults, Byzantine behavior, equivocation, state corruption, duplicate live identity, TLS or trust changes, voter lifecycle changes, forced leadership, membership change, wider topology, repeated recovery cycles, scale, capacity, readiness, two-node availability, production activation, and production chaos
      And broad REQ-CLUSTER-018 remains "not implemented", broad REQ-CLUSTER-017 and EP-10 remain "partial", and no sampled result claims broad split-brain proof, generalized partition tolerance, or production readiness

  Rule: Established Ratis peer response-path loss preserves uncertain commit authority and reconciles generation one
    This GREEN internal slice validates one bounded response-path experiment on the existing test-only proxy-addressed
    cluster of three real running Apache Ratis voters. It discards target-wide B/C PEER_TO_SOURCE opaque TCP
    stream chunks in place on exact already-established connections while all upstream directions and both A
    directions keep forwarding. Direct Ratis inspection, actual client outcomes, and consensus-committed state
    remain authoritative; proxy chunks and bytes never establish protocol meaning, commit, or safe retry.

    Background:
      Given validation mode "fixed A/B/C custom test-source Ratis acceptance harness with production state machine, codec, group ID, UUID-bound mTLS, identity persistence, and snapshots; test-only TLS-transparent peer-group TCP proxies with in-place directional control; actual Ratis client outcomes; bounded log and leader inspection; and consensus-committed current-reference inspection" is selected for requirement "REQ-CLUSTER-048"
      And clean nodes A, B, and C use the stable UUIDs, control and replica addresses, identity, Ratis, object, temporary, and runtime roots from "Fixed node configuration"
      And exactly three real RaftServer voters remain running with these unchanged routes:
        | peer | stable UUID                          | peer proxy target | direct server backend | direct client endpoint | direct admin endpoint | direct replica-data endpoint |
        | A    | 11111111-1111-4111-8111-111111111111 | 127.0.0.1:30801   | 127.0.0.1:19801       | 127.0.0.1:19701        | 127.0.0.1:19601       | 127.0.0.1:19901              |
        | B    | 22222222-2222-4222-8222-222222222222 | 127.0.0.1:30802   | 127.0.0.1:19802       | 127.0.0.1:19702        | 127.0.0.1:19602       | 127.0.0.1:19902              |
        | C    | 33333333-3333-4333-8333-333333333333 | 127.0.0.1:30803   | 127.0.0.1:19803       | 127.0.0.1:19703        | 127.0.0.1:19603       | 127.0.0.1:19903              |
      And only peer proxy targets "127.0.0.1:30801", "127.0.0.1:30802", and "127.0.0.1:30803" are fault-controlled; direct server backends, client endpoints, admin endpoints, replica-data endpoints, and filesystem roots remain direct
      And the proxy-addressed peer group preserves the fixed group identity, peer IDs, UUID-bound mTLS parameters, codec, retry policy, server and admin bindings, and exact target-to-backend mapping
      And each proxy handles only arbitrary opaque TCP stream chunks and byte counts without terminating TLS, presenting a certificate, decrypting traffic, or parsing or classifying TLS records, HTTP/2, gRPC, protobuf, Ratis, Raft, requests, responses, commands, terms, indexes, or payloads
      And fixture "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin" is exactly 134 bytes with lowercase SHA-256 "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800"
      And topology epoch "topology-1", policy epoch "policy-1", and whole-object policy N=3/W=2 require distinct exact durable acknowledgements and forbid degraded writes and fallback targets
      And operation "put-peer-response-loss-048-0001" is the only application command admitted during the fault attempt, with no unrelated command in flight
      And baseline stability and pre-stepdown capture each have a finite 5-second deadline, stepdown and sole-leader convergence each have a finite 10-second deadline, complete samples cover at least 1 second at a fixed cadence no greater than 100 milliseconds, and every client attempt, query, route transition, connection close, convergence check, cancellation, and teardown has a finite 5-second deadline
      And payload-free direction-state, direction-epoch, fence, connection, forwarded-chunk, discarded-chunk, voter, term, log-index, commit-index, applied-index, leader-sample, client-outcome, command, reference, generation, submission, and resource counters begin at zero

    @REQ-CLUSTER-048 @functional-requirement @non-functional-requirement @ratis @partition @response-path @mtls @quorum @durability @deadline @implemented-and-validated
    Scenario: A sole-leader forwarding baseline binds exact established B and C connections and prepared non-authoritative data
      Given operation "put-peer-response-loss-048-0001" uses artifact "whole-peer-response-loss-048-0001" for bucket "ep10-peer-response-loss" and key "whole-object/uncertain-response-loss-048.bin"
      When the 134-byte fixture is written exactly once at A and streamed exactly once to B and C through direct replica-data endpoints "127.0.0.1:19902" and "127.0.0.1:19903"
      Then exact final artifacts at "target/ep10/three-node/node-a/objects/whole-peer-response-loss-048-0001.artifact", "target/ep10/three-node/node-b/objects/whole-peer-response-loss-048-0001.artifact", and "target/ep10/three-node/node-c/objects/whole-peer-response-loss-048-0001.artifact" each have length 134 and the fixture SHA-256
      And exactly these three distinct current-epoch durable acknowledgement identities are accepted without traversing a peer proxy:
        | voter | acknowledgement identity        |
        | A     | ack-peer-response-a-048-0001    |
        | B     | ack-peer-response-b-048-0001    |
        | C     | ack-peer-response-c-048-0001    |
      And no compare-and-publish command has been submitted and no committed or current object reference exists for that operation and artifact
      Given SOURCE_TO_PEER and PEER_TO_SOURCE are both "FORWARD" at A target "127.0.0.1:30801", B target "127.0.0.1:30802", and C target "127.0.0.1:30803"
      When ordinary end-to-end Ratis activity establishes the finite non-empty B connection set "established-b-048" and C connection set "established-c-048" through their exact proxy targets and direct backends
      Then bounded direct leadership inspection observes A as the sole leader at recorded term "initial-a-term" continuously for 1 second while B and C identify A
      And every exact open connection in "established-b-048" and "established-c-048" has positive forwarded opaque TCP stream bytes in SOURCE_TO_PEER and PEER_TO_SOURCE on that same connection before activation
      And direct diagnostic inspection records this exact correlated baseline at A, B, and C:
        | voter | last log term       | last log index       | commit index           | applied index           |
        | A     | baseline-log-term   | baseline-log-index   | baseline-commit-index   | baseline-applied-index  |
        | B     | baseline-log-term   | baseline-log-index   | baseline-commit-index   | baseline-applied-index  |
        | C     | baseline-log-term   | baseline-log-index   | baseline-commit-index   | baseline-applied-index  |
      And the selected operation remains absent from each state machine and from the consensus-committed current-reference query
      But connection acceptance and positive forwarded-byte observations do not classify TLS establishment, peer identity, leadership, a Ratis exchange, or application authority

    @REQ-CLUSTER-048 @functional-requirement @non-functional-requirement @ratis @partition @response-path @fencing @quorum @durability @deadline @failure-handling @implemented-and-validated
    Scenario: In-place B and C response discard admits one pinned-A entry at all logs before stepdown without authority
      Given the forwarding baseline, prepared artifacts, three acknowledgement identities, correlated log baseline, and exact established connection sets for operation "put-peer-response-loss-048-0001" are bound to experiment "peer-response-loss-048-0001"
      And control direction epoch "peer-response-direction-048-1" and activation fence "peer-response-fence-048-1" bind only PEER_TO_SOURCE at B target "127.0.0.1:30802" and C target "127.0.0.1:30803" for those exact established connections
      When one fenced activation changes every bound B and C PEER_TO_SOURCE pump in place from "FORWARD" to "DISCARD"
      Then the exact target-wide direction state is B PEER_TO_SOURCE "DISCARD" and C PEER_TO_SOURCE "DISCARD" for every source using either target, with no mixed target, connection, epoch, or fence accepted
      And SOURCE_TO_PEER remains "FORWARD" on every B and C connection, and A remains "FORWARD" in SOURCE_TO_PEER and PEER_TO_SOURCE
      And activation does not close either side, replace, reconnect, or await a fresh connection in "established-b-048" or "established-c-048"
      When one exact compare-and-publish command using the prepared operation, artifact, three acknowledgement identities, topology epoch, policy epoch, and expected generation 1 is submitted only to A at direct client endpoint "127.0.0.1:19701"
      Then client attempt "pinned-a-publication-048-0001" remains pinned to A with no B-or-C fallback, leader following, parallel submission, retry, payload copy, or acknowledgement creation
      When bounded direct diagnostics capture A, B, and C before A ceases to report leader at "initial-a-term"
      Then exactly one new entry at term "initial-a-term" and index "baseline-log-index + 1" beyond the correlated baseline is present at A, B, and C
      And no other application log entry exists beyond "baseline-log-index" during the capture
      And the selected entry has not applied at A, B, or C, no committed or current object reference or authoritative generation exists, and the client has not reported success
      But proxy evidence reports only arbitrary discarded opaque TCP stream chunks and byte totals for the exact B/C PEER_TO_SOURCE epoch and connections and never classifies any chunk as a request, response, acknowledgement, term, index, command outcome, or commit
      And if the complete three-voter capture misses its finite window, observes A step down first, loses a bound connection, needs a replacement connection, or sees an epoch or fence conflict, the scenario fails closed without an inferred log, apply, client, or authority result

    @REQ-CLUSTER-048 @functional-requirement @non-functional-requirement @ratis @partition @response-path @leader-election @fencing @quorum @deadline @failure-handling @implemented-and-validated
    Scenario: Response-confirmed majority loss steps A down and permits one higher-term B-or-C leader through A
      Given the exact initial-term entry is present at A, B, and C without apply or reference, B/C PEER_TO_SOURCE discard remains active, all upstream directions remain forwarding, and client attempt "pinned-a-publication-048-0001" is still bound only to A
      When actual Apache Ratis leader-state inspection observes A lose its response-confirmed majority and step down within 10 seconds
      Then A is observed as nonleader rather than being replaced by elapsed time, discarded-byte counts, follower log presence, or a harness role
      When ordinary election proceeds while A target "127.0.0.1:30801" remains bidirectionally forwarding
      Then exactly one sole leader converges in the closed set B or C at term "higher-than-initial-a-term"
      And the converged term is strictly greater than "initial-a-term"
      And direct Ratis state shows A at the higher term reporting the sole new leader and retaining at least the pending index "baseline-log-index + 1"; the fixed topology makes A the only response-capable second-voter path, but vote content is not inspected and proxy traffic is not authority
      And A, B, and C remain running with fixed membership, UUIDs, routes, and trust
      When complete correlated A/B/C leadership samples are collected for at least 1 second at the configured finite cadence
      Then no complete sample reports more than one leader-ready voter and every leader-ready sample names only the same converged B-or-C leader
      When the exact pinned-A client attempt completes at the actual Apache Ratis client boundary within its finite deadline
      Then its result is non-success and belongs to exactly one closed category:
        | allowed actual outcome category                |
        | NotLeader                                      |
        | leader-stepping-down                           |
        | leader-not-ready                               |
        | quorum-unavailable                             |
        | finite client-deadline timeout                 |
      And success, an unclassified exception, a synthetic harness failure, alternate-peer completion, or an unbounded wait is rejected
      But the actual non-success does not prove rollback, authoritative absence, non-commit, or safe retry
      And proxy direction state, chunks, bytes, or connection observations neither determine nor classify the client outcome

    @REQ-CLUSTER-048 @functional-requirement @non-functional-requirement @ratis @partition @response-path @quorum @durability @consistency @deterministic @deadline @implemented-and-validated
    Scenario: The new-leader and A majority commit exact generation one while C may lag
      Given the sole higher-term B-or-C leader, reachable A, exact pending entry at "initial-a-term" and "baseline-log-index + 1" present at A, B, and C, and actual pinned-A non-success have been observed
      But before an authoritative query, the prior client non-success and local term and index evidence establish neither committed state nor authoritative absence and prove neither rollback, non-commit, nor safe retry
      And no second application command, client retry, payload copy, or acknowledgement creation is permitted during the fault epoch
      When ordinary Apache Ratis higher-term progress occurs through the new-leader+A majority while B/C PEER_TO_SOURCE remains "DISCARD"
      And bounded consensus-committed and current-reference inspection queries the selected operation and artifact through the converged leader
      Then the authoritative query returns "PRESENT" with the exact generation 1 reference naming A, B, and C
      And that query establishes that the pending command committed through the new-leader+A majority without another application command
      And the new leader and A expose the same exact generation 1 current reference, with one committed command and no generation 2
      And C may temporarily lag that commit or apply index during response discard without invalidating the new-leader+A committed result or granting C independent authority

    @REQ-CLUSTER-048 @functional-requirement @non-functional-requirement @ratis @partition @response-path @mtls @quorum @durability @consistency @retry @idempotence @deadline @implemented-and-validated
    Scenario: Lossy restoration replaces fault-era connections and confirms generation one without a command or retry
      Given the fault-epoch authoritative query recorded "PRESENT" with exact generation 1 for operation "put-peer-response-loss-048-0001" while B/C PEER_TO_SOURCE discard epoch "peer-response-direction-048-1" remained active
      When restoration epoch "peer-response-direction-048-2" advances the fence and idempotently changes B and C PEER_TO_SOURCE to "FORWARD"
      Then B and C SOURCE_TO_PEER and PEER_TO_SOURCE are both "FORWARD" and A remains bidirectionally forwarding on the unchanged target-to-backend mappings
      And every discarded opaque TCP stream chunk remains irretrievably discarded with zero retained, buffered, delayed, or blindly replayed bytes
      When only after forwarding is restored both sides of every connection in "established-b-048" and "established-c-048" are closed
      Then replacement connections have new identities, both directions forward, and ordinary Ratis is permitted to establish fresh end-to-end UUID-mTLS within the finite convergence deadline
      And direct Ratis inspection observes one sole leader and all three voters connected and converged without a lifecycle, identity, trust, membership, or forced-leadership change
      But proxy connection acceptance and forwarded opaque TCP stream chunks are not fresh-handshake, certificate, peer-identity, Ratis, command, apply, or commit evidence
      When the coordinator first resolves operation "put-peer-response-loss-048-0001" through a consensus-committed current-reference query after restoration and before any application command or client retry
      Then the authoritative query returns "PRESENT" with the exact generation 1 current reference naming A, B, and C
      And zero compare-and-publish commands, application submissions, client retries, or blind wire replays occur after restoration
      When ordinary Ratis replication and state-machine application converge within 10 seconds
      Then A, B, and C expose the same exact generation 1 current reference naming A, B, and C at the same relevant committed and applied index
      And the original fault-era command remains the only authoritative command and generation 1 remains the only generation
      And no artifact byte is recopied, no acknowledgement is recreated or duplicated, no generation 2 is created, and no duplicate publication authority exists

    @REQ-CLUSTER-048 @functional-requirement @non-functional-requirement @ratis @partition @response-path @deterministic @observability @resource-cleanup @compatibility @boundary @deadline @implemented-and-validated
    Scenario: Exact controls resources compatibility and exclusions bound the GREEN response-path slice
      Given every control and observation key fixes one experiment, scenario, voter, target proxy, direct backend, direction, direction epoch, fence, established connection, baseline term and indexes, new term and index, leader sample, client endpoint and attempt, operation, artifact, acknowledgement, expected generation, query, and deadline before activation
      And listeners, accepted sockets, both directional pumps, buffers, queues, counters, tasks, timers, clients, executors, samples, observations, and retained records have explicit finite capacities and one deterministic owner
      And evidence is payload-free and contains only bounded structured coordinates and route, connection, opaque TCP stream chunk, byte, voter, term, index, sample, outcome, generation, authority, and resource counts without opaque-byte excerpts, plaintext, command content, payloads, bucket or object keys, filesystem paths, headers, credentials, certificates, private keys, secrets, or free-form exception text
      When identical activation, restoration, close, observation, query, cancellation, or teardown commands are repeated or concurrently observed for the same key
      Then each first transition occurs exactly once and every identical repetition returns its first result without another target selection, direction change, connection selection, command, copy, acknowledgement, submission, generation, or authority
      But a missing, duplicate, stale, late, incomplete, conflicting, closed, expired, or unknown coordinate fails closed without wildcard selection, retargeting, modulo replacement, source-pair fallback, opposite-direction fallback, inferred client outcome, or inferred authority
      When the experiment succeeds, fails, expires, is cancelled, or closes
      Then teardown restores B/C PEER_TO_SOURCE forwarding before closing fault-era connections, closes every listener, socket side, pump, buffer, queue, client, task, timer, sample, executor, observation, record, and operation-owned handle, and preserves direct routes
      And terminal counters report zero active controls, retained chunks, open listeners, open sockets, active pumps, buffered bytes, queued tasks, timers, clients, executor threads, observations, records, or leaked resources
      And production source, configuration, APIs, fixed membership, UUID-bound mTLS, N=3/W=2, publication authority, proxy308/backend198/client197/admin196/data199 routes, state machine, codec, group, identity persistence, snapshots, and filesystem semantics remain unchanged
      And REQ-CLUSTER-041 through REQ-CLUSTER-047 retain their established validation modes, statuses, boundaries, semantics, and evidence without upgrade or reinterpretation
      But B/C PEER_TO_SOURCE control is target-wide for every source reaching the target and is not a source-specific source-to-target pair filter, pair matrix, two-component partition, IP filter, or firewall
      And the proxy acts only on opaque TCP stream chunks; this slice excludes IP-packet, TCP-segment, TLS-record, HTTP/2-frame, gRPC, protobuf, Ratis, Raft-request, Raft-response, heartbeat, vote, append, acknowledgement, command, and payload parsing or selective filtering
      And this slice excludes fresh-handshake or connection-establishment loss as evidence, delay, reordering, duplication, mutation, corruption, bandwidth control, buffered replay, client-response loss, voter lifecycle or identity changes, forced leadership, membership change, and wider topology
      And this slice excludes long or arbitrary partitions, repeated leader churn or recovery cycles, proof over unsampled instants, broad split-brain tolerance, readiness, availability, scale, production activation, and production chaos
      And broad REQ-CLUSTER-018 remains "@not-implemented", REQ-CLUSTER-017 and EP-10 remain "@partial", and this GREEN slice has implementation and semantic-validation evidence from two actual 6-scenario/147-step passes

  Rule: Broad packet and partition behavior remains explicit backlog

    @REQ-CLUSTER-018 @functional-requirement @non-functional-requirement @partition @fault-injection @later-slice @not-implemented
    Scenario: Partition behavior beyond the exercised one-node stop remains unproven
      Given the first acceptance fault stops coordinator A while B and C remain mutually reachable
      When cluster resilience status is reported
      Then directional packet loss, packet delay, packet duplication or reorder, asymmetric connectivity, network-level control/data path partitioning, control-plane or Ratis message delay, loss, duplication or reorder, stale leaders, split brain, duplicate live node identities, and repeated coordinator changes are "not implemented" or "not validated"
      And the one-node-stop proof is not described as general partition tolerance, two-node-loss tolerance, or distributed production readiness
