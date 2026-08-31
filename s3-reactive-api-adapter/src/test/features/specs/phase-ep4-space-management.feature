@spec @ep-4 @space-management @storage-engine
Ability: Type-aware storage reclamation and integrity hygiene
  As a storage-engine operator and maintainer,
  I want reclamation and scrubbing to understand each physical storage-artifact type,
  So that deleted data is reclaimed without corrupting shared content or inventing chunks
  for plain objects.

  Chunks are valid only for multipart parts, deduplication windows, and erasure-coding
  stripes or shards. A plain object with all three mechanisms disabled is one streamed
  whole-object storage unit. GC, reference accounting, recovery, metrics, and reports must
  distinguish these artifact types.

  Background:
    Given the storage engine uses filesystem root "target/storage-engine-it/<scenario-id>"
    And the scenario starts with no pending reclamation or scrub findings

  Rule: Plain objects are reclaimed as whole-object units
    @REQ-GC-001 @functional-requirement @durability @restart-safety @storage-layout @garbage-collection @implemented-and-validated
    Scenario: Deleting or overwriting a plain object durably reclaims its whole-object unit without chunk accounting
      Given a committed plain object uses storage class "PLAIN" with multipart, deduplication, and erasure coding disabled
      And its manifest references one whole-object storage unit and zero chunk artifacts
      When the owning S3 object reference is deleted or replaced and durable reclamation runs
      Then the whole-object storage unit and obsolete manifest are removed
      And no chunk reference count, dedup index entry, multipart part, or EC shard is created or decremented
      And an idempotent second reclamation run reports no additional deletion

  Rule: Obsolete-generation collection never scans the complete namespace per request

    @implemented-and-validated @REQ-GC-005 @non-functional-requirement @performance @garbage-collection @whole-object @restart-safety @component-spec-required
    Scenario: Calendar discovery keeps exact whole-object cleanup bounded and request independent
      Given the production S3 reference store, repository maintenance task, and artifact collector sources
      When an overwrite or delete commits before the next system-health calendar tick
      Then the request updates only authoritative latest-reference liveness and submits no retirement work
      And the later calendar cycle reads a bounded page from the live-manifest index without walking every S3 reference per candidate
      And a uniquely owned whole-object artifact is reclaimed without scanning unrelated manifests
      And legacy pending markers and unmarked orphans remain discoverable after restart
      But shared dedup or legacy artifacts retain cross-manifest reachability checks

  Rule: Durable reference authority fences calendar-owned physical collection
    The latest-reference namespace is authoritative for visibility. An overwrite or delete may
    acknowledge after that reference and logical capacity are committed, but physical collection
    occurs only on an admitted system-health calendar cycle and cannot invalidate a prepared or active read.

    @implemented-and-validated @REQ-GC-006 @functional-requirement @non-functional-requirement @performance @garbage-collection @durability @restart-safety @concurrency @bounded-memory @component-spec-required
    Scenario: One bounded calendar task collects obsolete generations without request notification
      Given the production S3 repository, manifest-access fence, timer-free maintenance task, and artifact collector sources
      When the maintainer inspects overwrite, delete, read, cycle-budget, shutdown, and restart recovery boundaries
      Then the acknowledgement path neither writes a reclamation marker, deletes obsolete payload bytes, nor submits maintenance
      And one calendar owner invokes at most one finite page on its dedicated maintenance worker
      And physical collection rechecks latest-reference liveness under an exclusive manifest fence
      And a prepared or active read lease defers deletion until every reader releases it
      And exhausting the page or publication-pressure bound checkpoints incomplete work without an unbounded process queue
      And restart leaves legacy pending markers and unmarked orphan manifests for a later admitted cycle
      And focused tests prove dormant requests, explicit-cycle convergence, read overlap, bounded restart recovery, and graceful shutdown

  Rule: Reference-discoverable retirement does not publish redundant pending markers
    Every latest-reference replacement leaves the obsolete manifest durable until its payload and
    checksum deletion has been forced. Startup already discovers every unreferenced manifest.
    Routine background retirement therefore MUST NOT add and remove a second durable pending-marker
    transaction for the same generation; legacy markers remain recoverable.

    @implemented-and-validated @REQ-GC-007 @functional-requirement @non-functional-requirement @performance @garbage-collection @durability @restart-safety @filesystem @component-spec-required
    Scenario: Unmarked calendar collection preserves crash recovery while avoiding two marker directory transactions
      Given the production background artifact collector and restart recovery sources
      When the maintainer inspects one unreferenced whole-object retirement
      Then routine retirement creates no new file under "metadata/gc/pending"
      And it deletes and forces the payload and checksum directory before deleting and forcing the obsolete manifest
      And a crash before manifest deletion leaves an unreferenced manifest that a later calendar cycle can retry idempotently
      And a later calendar cycle still resumes and removes a legacy pending marker
      And focused tests prove unmarked exact deletion, interrupted-order recovery, and bounded legacy-marker recovery

  Rule: Dedup chunks remain until their final owner is deleted
    @REQ-GC-002 @functional-requirement @dedup @reference-counting @garbage-collection @implemented-and-validated
    Scenario: Shared dedup chunks are reclaimed only after the final manifest reference disappears
      Given two committed objects reference the same dedup chunk fingerprint in one bucket scope
      When the first object is deleted and reclamation runs
      Then the shared dedup chunk, checksum sidecar, and content-address entry remain readable by the second object
      When the second object is deleted and reclamation runs
      Then the final reference count reaches zero
      And the dedup chunk, checksum sidecar, and content-address entry are removed as one durable reclamation unit

  Rule: Multipart and EC artifacts have independent reclamation rules
    Directory modification time is observation only. An aborted upload must carry durable terminal
    state; a state-free expired upload must carry an exact production provenance record from a stopped
    process and pass a fail-closed committed-state absence probe under the shared multipart fence.

    @REQ-GC-003 @functional-requirement @durability @multipart @garbage-collection @implemented-and-validated
    Scenario Outline: Terminal authority or verified prior-process absence reclaims uncommitted parts
      Given a multipart upload has persisted parts without a committed object manifest and authority "<reclamation_authority>"
      When calendar-owned multipart reclamation runs for reason "<reclamation_reason>"
      Then every authorized uncommitted part, temporary checksum artifact, and provenance record is removed within the physical-deletion budget
      And an unmarked state-free directory is unchanged because filesystem age alone is not deletion authority
      And chunks belonging to committed dedup or EC objects are unchanged
      And a repeated multipart reclamation run is idempotent

      Examples:
        | reclamation_reason | reclamation_authority                                      |
        | aborted            | durable terminal upload state                             |
        | expired            | prior-process provenance plus exact committed-state absence |

    @REQ-GC-004 @functional-requirement @durability @erasure-coding @garbage-collection @implemented-and-validated
    Scenario: EC object deletion reclaims all policy-derived shards after the final object reference
      Given a committed EC object manifest references four data shards and two parity shards
      When the final owning object is deleted and EC reclamation runs
      Then all six shard artifacts and checksum metadata are removed
      And no whole-object unit or unrelated dedup chunk is removed

  Rule: Periodic scrubbing verifies typed and transformed artifacts without changing valid data
    Scrubbing MUST hash the final persisted representation before any read-time decompression or
    decryption. The manifest transformation chain identifies compressed and encrypted artifacts,
    while the final checksum protects compressed bytes, authenticated ciphertext, and EC shards
    without requiring plaintext or encryption keys in the background job.

    @REQ-SCRUB-001 @non-functional-requirement @integrity @scrubbing @observability @compression @encryption @implemented-and-validated
    Scenario Outline: Scrubbing reports and quarantines corrupt typed artifacts after compression and encryption
      Given a committed "<artifact_type>" artifact with applied transformations "<transformations>" has a mismatching final persisted checksum
      And another committed healthy artifact exists in the same manifest
      When the periodic scrub job inspects the configured storage root with repair policy "QUARANTINE"
      Then one integrity finding identifies artifact type, identifier, owning manifest, checksum failure, and transformations "<transformations>"
      And the corrupt artifact and checksum sidecar are quarantined according to the configured repair policy
      And the healthy artifact remains byte-for-byte unchanged
      And a second scrub run is deterministic and does not duplicate the quarantined finding

      Examples:
        | artifact_type  | transformations |
        | whole-object   | NONE            |
        | dedup-chunk    | COMPRESS        |
        | multipart-part | CRYPT           |
        | ec-data-shard  | COMPRESS,CRYPT  |

    @REQ-SCRUB-002 @functional-requirement @non-functional-requirement @integrity @scrubbing @scheduling @restart-safety @resource-bounds @implemented-and-validated
    Scenario: The one system-health calendar resumes bounded scrub pages and retains sanitized findings
      Given integrity scrub is registered as a system-health task without its own timer
      And storage root "target/storage-engine-it/REQ-SCRUB-002-<scenario-id>" contains these lexically ordered committed whole-object artifacts:
        | manifest UUID                        | persisted bytes | integrity |
        | 00000000-0000-0000-0000-000000000001 | 16              | valid     |
        | 00000000-0000-0000-0000-000000000002 | 16              | corrupt   |
        | 00000000-0000-0000-0000-000000000003 | 16              | valid     |
      And no scrub cursor exists before the first admitted page
      When the configured UTC maintenance calendar admits a report-only scrub page bounded to 2 records, 64 inspected bytes, 1 repair, 30 seconds, and no foreground pressure
      Then the page inspects exactly 2 records and 32 bytes, reports one checksum finding without changing any artifact, and persists an incomplete cursor
      When the task is recreated as after process restart and the next page is admitted with the same bounds
      Then it resumes without re-inspecting the first two records, inspects the third record, completes the pass, and removes the cursor
      And each completed page atomically replaces the latest operator-readable scrub report with counts and failure categories rather than client or filesystem identities
      When foreground pressure is present before another page
      Then scrub inspects zero records, leaves the pass incomplete, and does not change any artifact or cursor
      When a new pass has an 8-byte budget smaller than its first 16-byte artifact
      Then scrub inspects zero bytes, reports one byte-limit block, and checkpoints the uninspected first candidate
      When the task is recreated with that cursor and an already elapsed deadline
      Then scrub inspects zero records and leaves the same cursor and every artifact unchanged
      And no Scheduled annotation, Reactor interval, task-owned executor, listener, request signal, or Admin request activates scrub
