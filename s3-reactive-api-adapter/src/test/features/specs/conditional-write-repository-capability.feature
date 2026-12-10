@spec @object-store @conditional-write
Ability: Repositories without atomic conditional-write support fail closed
  As a storage-engine and S3 adapter maintainer,
  I want conditional writes to require an atomic repository capability,
  So that an adapter which cannot compare and publish against committed state never falls back to an unsafe unconditional write.

  Validation uses the real ReactiveObjectService with the in-memory test repository that intentionally does not implement ConditionalS3ObjectWriteRepository. The service must reject before subscribing to the replacement body, and the committed object must remain byte-for-byte unchanged.

  Rule: Conditional writes never degrade to unconditional repository writes

    @implemented-and-validated @REQ-REPO-COND-001 @functional-requirement @non-functional-requirement @atomicity @streaming
    Scenario: A repository without the atomic conditional-write port preserves the current object and does not consume replacement bytes
      Given ReactiveObjectService uses the in-memory repository without conditional-write support
      And bucket "conditional-write-archive" contains committed object "reports/compare-and-swap.json" with body "original-v1"
      When a replacement for "reports/compare-and-swap.json" is submitted with If-Match set to an unmatched entity tag
      Then the service fails with ConditionalWriteNotSupportedException before subscribing to the replacement body
      And the committed object ETag and exact body remain unchanged
