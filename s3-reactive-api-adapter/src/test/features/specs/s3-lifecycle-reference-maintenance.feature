@spec @storage-engine @s3-lifecycle
Ability: Calendar-owned lifecycle maintenance makes bounded progress over committed references
  As a storage-engine maintainer,
  I want lifecycle expiration to page durable current-object references and fence destructive effects by generation,
  So that calendar work can resume safely without deleting a replacement or corrupting logical capacity.

  Rule: Each calendar cycle advances only within its shared record and deletion budgets

    @implemented-and-validated @REQ-SPEC-LIFECYCLE-001 @non-functional-requirement @durability @restart-safety @integrity
    Scenario: A restarted lifecycle task resumes after its last fully accounted reference
      Given bucket "lifecycle-expiration-archive" has three ordered committed references under persistent root "target/storage-engine-it/lifecycle-reference-maintenance"
      And the lifecycle rule makes those references eligible for expiration
      When one maintenance page is offered a limit of 2 records and 1 deletion
      Then the page examines at most 2 references, deletes at most 1, and persists its last fully accounted coordinate
      When the maintenance task and reference index are reconstructed from the same root
      And later bounded maintenance pages resume from the durable coordinate
      Then all three original coordinates are visited without an unbounded page or a lost reference

  Rule: Lifecycle deletion must preserve newer generations, protected objects, and exact capacity accounting

    @implemented-and-validated @REQ-SPEC-LIFECYCLE-002 @functional-requirement @integrity @storage-policy
    Scenario: A stale or protected lifecycle candidate cannot remove current object authority
      Given the lifecycle reference fixture uses persistent root "target/storage-engine-it/lifecycle-reference-maintenance"
      And object "tmp/expired-report.json" has an expired committed generation of 17 bytes in bucket "lifecycle-expiration-archive"
      And bucket capacity reports exactly 17 used bytes
      When a 23-byte replacement commits before the old lifecycle candidate is deleted
      Then the old candidate is rejected as stale, the replacement remains byte-exact, and used capacity remains 23 bytes
      When the current 23-byte generation receives an active legal hold
      Then lifecycle deletion returns RETAINED, its reference and hold remain, and used capacity stays 23 bytes
      When the legal hold is removed and an unexpired retention period is applied
      Then lifecycle deletion returns RETAINED, its reference and retention remain, and used capacity stays 23 bytes
      When retention is removed and the current unprotected generation is deleted exactly once
      Then its reference is absent and used capacity decreases by exactly 23 bytes
