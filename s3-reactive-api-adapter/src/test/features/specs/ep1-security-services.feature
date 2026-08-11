@spec @phase-ep1 @security @identity @audit @encryption
Ability: EP-1 production security backing services
  Maintainers need durable local security services behind the Spring Security
  Reactive S3 boundary so that the validated S3 authentication, authorization,
  audit, and SSE behavior is not backed only by test properties or in-memory
  spike components.

  Rule: Access keys are stored durably and can be revoked

    @REQ-SEC-010 @functional-requirement @security @identity @credential-store @component-spec-required @implemented-and-validated
    Scenario: Durable encrypted access-key store survives reload and rejects a revoked key
      Given a local security master key file "target/security-services-spec/master.key"
      And a durable credential store file "target/security-services-spec/credentials.tsv" contains access key "AKIAPRODUCTION1" for principal "tenant-prod-writer" with secret "prod-secret-key"
      When the durable credential store is reloaded
      Then access key "AKIAPRODUCTION1" resolves to principal "tenant-prod-writer" and secret "prod-secret-key"
      And the credential store file does not contain plaintext secret "prod-secret-key"
      When access key "AKIAPRODUCTION1" is revoked and the durable credential store is reloaded
      Then access key "AKIAPRODUCTION1" is rejected as revoked

  Rule: Authorization policy is durable and explicit deny remains authoritative

    @REQ-SEC-011 @functional-requirement @security @authorization @bucket-policy @component-spec-required @implemented-and-validated
    Scenario: Durable policy store reload preserves allow and explicit deny decisions
      Given a durable policy store file "target/security-services-spec/policies.tsv"
      And the policy store allows principal "tenant-prod-writer" action "s3:PutObject" on bucket "secure-prod" prefix "incoming/"
      And the policy store denies principal "tenant-prod-writer" action "s3:PutObject" on bucket "secure-prod" prefix "incoming/blocked.csv"
      When the durable policy store is reloaded
      Then authorization allows principal "tenant-prod-writer" action "s3:PutObject" on object "incoming/report.csv" in bucket "secure-prod"
      And authorization denies principal "tenant-prod-writer" action "s3:PutObject" on object "incoming/blocked.csv" in bucket "secure-prod" with reason "explicit-deny"

  Rule: Audit files are durable, redacted, and tamper evident

    @REQ-SEC-012 @functional-requirement @non-functional-requirement @security @audit @observability @component-spec-required @implemented-and-validated
    Scenario: Durable audit log survives reload and detects tampering
      Given a durable audit file "target/security-services-spec/audit.tsv"
      When an audit event is recorded for principal "tenant-prod-writer" action "s3:PutObject" bucket "secure-prod" key "incoming/report.csv"
      Then the audit event is readable after audit sink reload
      And the durable audit file integrity check passes
      When the durable audit file is tampered with
      Then the durable audit file integrity check fails

  Rule: Audit persistence avoids per-event disk barriers and history rescans

    @implemented-and-validated @REQ-SEC-021 @non-functional-requirement @security @audit @performance @reactive @component-spec-required
    Scenario: File-backed audit append reuses the recovered chain tail without forcing each event to disk
      Given the production file-backed audit sink implementation
      When the maintainer inspects the audit append hot path
      Then the current chain tail is recovered once when the sink opens
      And each later append derives from the cached chain tail without rereading audit history
      And no per-event file or directory synchronization is invoked

  Rule: File-backed security state stays off the reactive request thread

    @implemented-and-validated @REQ-SEC-022 @REQ-PERF-038 @non-functional-requirement @security @identity @authorization @audit @reactive @performance @backpressure @component-spec-required
    Scenario: Immutable security snapshots and a finite asynchronous audit queue share the bounded filesystem worker budget
      Given file-backed credential and policy snapshots plus the production file audit sink
      When their backing lookup files become unavailable after startup and one audit event is recorded reactively
      Then credential and policy decisions still use the immutable startup snapshots
      And the audit append completes through an AsynchronousFileChannel, finite reactive queue, and lifecycle-owned shared filesystem executor
      And focused finite-queue evidence rejects excess append visibly without blocking the caller or breaking hash-chain order
      And production reactive security composes the asynchronous audit boundary without calling synchronous record

  Rule: Exact signed PutObject verifies payload integrity in the storage-consumed stream

    @implemented-and-validated @REQ-SEC-023 @functional-requirement @non-functional-requirement @security @sigv4 @payload-integrity @streaming @bounded-memory @performance @component-spec-required
    Scenario: Exact payload hash PutObject avoids authentication-time body aggregation
      Given the production SigV4 converter, authenticated request decorator, and exact payload verifier
      When the maintainer inspects an exact signed object PutObject with a known non-zero content length
      Then header signature authentication publishes only a deferred exact-hash verification specification
      And the decorated request hashes scoped readable ByteBuffer views without copying payload bytes or changing the DataBuffer readable bytes
      And the same DataBuffers flow once into storage before publication can succeed
      And a terminal hash mismatch returns S3 error "XAmzContentSHA256Mismatch" with status 403 and no committed object
      But exact-hash requests not guaranteed to consume an object body retain pre-authentication body verification

  Rule: SSE uses durable key-management material instead of embedded constants

    @REQ-SEC-013 @functional-requirement @non-functional-requirement @security @encryption @sse @key-management @component-spec-required @implemented-and-validated
    Scenario: Durable key-management service encrypts and decrypts object bytes after restart
      Given a local security master key file "target/security-services-spec/sse-master.key"
      When object bytes "sensitive production payload" are encrypted for bucket "secure-prod" key "incoming/report.csv"
      Then the encrypted bytes differ from plaintext "sensitive production payload"
      And a restarted key-management service decrypts the bytes to "sensitive production payload"

    @REQ-SEC-018 @functional-requirement @non-functional-requirement @security @encryption @sse @confidentiality @integrity @key-management @component-spec-required @implemented-and-validated
    Scenario Outline: Authenticated local encryption rejects a modified envelope or resource binding
      Given a local security master key file "target/security-services-spec/authenticated-master.key"
      And object bytes "regulated production payload" are encrypted for bucket "secure-prod" key "records/2026/report.csv"
      When authenticated ciphertext input "<mutation>" is presented for decryption
      Then decryption fails closed without returning any plaintext
      And the unmodified envelope remains decryptable after key-management restart

      Examples:
        | mutation        |
        | envelope-magic  |
        | random-nonce    |
        | ciphertext-byte |
        | authentication-tag |
        | bucket-binding  |
        | object-key-binding |

    @REQ-SEC-018 @functional-requirement @non-functional-requirement @security @encryption @credential-store @integrity @key-management @component-spec-required @implemented-and-validated
    Scenario: Durable credential ciphertext is authenticated and rejects tampering
      Given a local security master key file "target/security-services-spec/authenticated-credential-master.key"
      When credential secret "credential-secret-that-must-not-leak" is encrypted
      Then the credential ciphertext uses versioned envelope "MAGSEC1"
      And changing one credential ciphertext byte makes decryption fail closed
      And the original credential ciphertext decrypts after key-management restart

    @REQ-SEC-019 @functional-requirement @non-functional-requirement @security @encryption @sse @key-management @key-rotation @durability @restart-safety @component-spec-required @implemented-and-validated
    Scenario: Durable key rotation preserves old object and credential decryption across restart
      Given a local security master key file "target/security-services-spec/rotation-master.key"
      And version-1 object and credential ciphertext are committed before rotation
      When the local key-management service rotates its current encryption key
      Then key status changes from generation 0 with one decrypt-capable key to generation 1 with two decrypt-capable keys
      And the durable key ring is atomically published with owner-only permissions and no plaintext fixture
      And new object ciphertext uses envelope "MAGSSE2" with the rotated non-secret key id
      And new credential ciphertext uses envelope "MAGSEC2" with the rotated non-secret key id
      And a restarted key-management service decrypts both pre-rotation and post-rotation object and credential ciphertext
      When an object envelope names an unknown key id
      Then decryption fails closed without returning any plaintext

    @REQ-SEC-019 @non-functional-requirement @security @encryption @key-management @immutable-secret @component-spec-required @implemented-and-validated
    Scenario: An existing owner-only key file loads without a metadata write
      Given an existing local security master key file "target/security-services-spec/immutable-master.key" has owner-only permissions
      When the key-management service loads the existing owner-only key file
      Then the key file metadata change time is unchanged
      And the key-management service reports one decrypt-capable key without rotating it

    @REQ-SEC-020 @functional-requirement @non-functional-requirement @security @encryption @key-management @key-rotation @cluster @fail-closed @bootstrap-contract-required @implemented-and-validated
    Scenario Outline: Bootstrap exposes local rotation only outside cluster profile
      Given bootstrap key-management composition uses active profile "<profile>"
      When local S3 security key management is configured
      Then the Admin local-key rotation provider is "<availability>"

      Examples:
        | profile        | availability |
        | storage-engine | available    |
        | cluster        | absent       |

  Rule: IAM authorization consumes metadata from the authoritative selected route

    @REQ-SEC-016 @functional-requirement @security @authorization @iam @architecture @component-spec-required @implemented-and-validated
    Scenario: Selected-route IAM metadata does not create a second HTTP method-path classifier
      Given the production S3 route declaration and reactive authorization manager
      When the maintainer inspects authorization for GetObject and GetObjectTagging on the same object path
      Then each route wraps its actual handler with its exact IAM action and object resource scope
      And the authorization manager asks the injected S3 RouterFunction for the selected handler
      And the authorization manager contains no HTTP method-path action classifier or duplicate route table
      And a selected handler without IAM metadata uses fail-closed action "s3:UnclassifiedRoute"

  Rule: Route-owned IAM metadata reuses one request-scoped route selection
    Security MUST still authorize metadata on the exact handler selected by `S3PathRouter`, but the
    same exchange MUST NOT evaluate the complete RouterFunction tree again during handler mapping.
    Memoization is request-scoped and MUST NOT become a second method/path classifier.

    @implemented-and-validated @REQ-PERF-028 @non-functional-requirement @performance @security @authorization @router @bounded-memory @component-spec-required
    Scenario: Authorization and dispatch share one authoritative handler selection
      Given the authoritative S3 RouterFunction is wrapped by request-scoped selection memoization
      When authorization resolves route-owned IAM metadata before handler dispatch
      Then authorization routes the actual exchange and caches only its selected-handler publisher
      And authorization reuses one immutable message-reader strategy list rather than rebuilding default codecs per request
      And later handler mapping receives the same selected handler without evaluating the route tree again
      And selection state cannot cross exchanges or introduce an HTTP method-path classifier
      And no-match and unclassified-handler outcomes remain fail closed
      And focused tests prove one delegate evaluation per exchange, empty-result reuse, and cross-exchange isolation

  Rule: AWS trailer-framed request bodies remain bounded and checksum authenticated

    @REQ-SEC-014 @functional-requirement @non-functional-requirement @security @streaming @integrity @backpressure @aws-cli @component-spec-required @implemented-and-validated
    Scenario: Arbitrarily fragmented AWS unsigned streaming framing verifies CRC64NVME before publication
      Given a deterministic 6291579-byte AWS streaming payload announced by headers "x-amz-decoded-content-length" and "x-amz-trailer: x-amz-checksum-crc64nvme"
      And every aws-chunked framing boundary and checksum-trailer byte is fragmented while payload transport buffers never exceed 4096 bytes
      When the reactive AWS body decoder processes the framing with bounded downstream demand
      Then it emits exactly the original 6291579 bytes in order without retaining the whole request
      And the Base64 CRC64NVME trailer is verified against the emitted logical payload
      When one bit of the announced CRC64NVME trailer is changed
      Then decoding fails closed with S3 error "BadDigest" before an object publication can succeed
