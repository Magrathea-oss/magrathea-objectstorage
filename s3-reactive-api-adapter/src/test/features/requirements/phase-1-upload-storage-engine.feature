@requirement @phase-1 @upload @storage-engine
Business Need: Phase 1 upload reliability requirements for the storage-engine backend
  As an S3-compatible client, storage-engine operator, and system owner,
  I want PutObject and GetObject through the storage-engine backend to be
  restart-persistent, bounded-memory, and integrity-checked,
  So that uploaded objects survive normal process restarts with exact committed bytes.

  These scenarios define the Phase 1 requirement set for upload persistence across a
  normal process restart, manifest reload, failed-upload recovery, immediate read-after-write
  visibility, and corruption detection when the S3 HTTP API uses the filesystem storage engine.
  They do not claim stable-media or power-loss survival.

  This feature is the single source of truth for Phase 1 upload requirements.
  Future WebTestClient and AWS CLI runners should select this same shared feature
  resource. Each runner should bind the same step text to its own glue package and
  executable step definitions. Validation modes should be selected with tags and
  Examples filtering, such as @webclient and @awscli, rather than by creating
  separate object-store or awscli feature files.

  Both runners now select this shared feature: Phase1UploadStorageEngineCucumberTest
  selects the @webclient examples and Phase1UploadStorageEngineAwsCliCucumberTest
  selects the @awscli examples. Keep every REQ-UPLOAD-* requirement ID unchanged.

  Validation-mode decision (2026-07-02) for REQ-UPLOAD-001 and REQ-UPLOAD-002:
  bootstrap JUnit integration validation is formally accepted as the sole required
  runtime validation mode for these two requirements, as authorized by the Phase 1
  correction plan. Rationale: both requirements assert behavior across a full
  application-process stop/start against the same storage-engine filesystem root.
  The bootstrap-application integration tests StorageEngineRestartSafetyTest
  (REQ-UPLOAD-001) and StorageEngineHttpReadAfterWriteTest manifest-reload coverage
  (REQ-UPLOAD-002) create, dispose, and recreate the real Spring application context
  against the same storage root, which the in-process WebTestClient Cucumber glue
  cannot do without duplicating that bootstrap harness, and which the AWS CLI mode
  additionally cannot drive because it requires an externally restartable server
  process plus the aws binary on PATH. The @webclient and @awscli examples for
  REQ-UPLOAD-001 and REQ-UPLOAD-002 remain in this shared feature as supplementary
  regression examples, but the Phase 1 Cucumber runners exclude scenarios tagged
  with `@bootstrap-integration-required` so that the agreed bootstrap-validation
  boundary stays explicit. The stale REQ-UPLOAD-003 executable scenario has
  been removed from Phase 1 because it described multiple persisted chunks for
  large non-dedup uploads; that behavior was intentionally removed and must not
  be reintroduced through Phase 1 tests. REQ-UPLOAD-004 required separate
  validation evidence in both agreed validation modes before it could be
  promoted out of `@implemented-not-e2e-validated`; that independent evidence
  now exists. On 2026-07-02, Phase1UploadStorageEngineCucumberTest (@webclient)
  and Phase1UploadStorageEngineAwsCliCucumberTest (@awscli) both executed the
  full "Recovery process does not publish a failed partial upload" scenario
  (28 discovered scenarios each, 0 failures, 0 errors) against
  magrathea-build:fedora42, with every Given/When/Then/And step for the
  REQ-UPLOAD-004 example completing without failure in each runner. All five
  REQ-UPLOAD-001/002/004/005/006 scenarios in this feature now carry
  `@implemented-and-validated`, so the feature-level `@partial` tag has been
  removed.

  Validation roles:
    - S3 client validates behavior in WebTestClient and AWS CLI modes.
    - WebTestClient glue exercises object-store RouterFunction endpoints directly.
    - AWS CLI glue exercises the same S3-compatible API through aws s3api/aws s3
      commands where supported.
    - Storage engine operator configures the filesystem-backed storage root,
      chunking, manifest persistence, object references, and integrity metadata
      expected in production.
    - Recovery process/application restart stops the application, discards process
      memory, reloads repositories from the storage-engine filesystem, and verifies
      only committed filesystem state is used after a normal restart.

  Reusable fixtures for all Phase 1 upload requirements:
    | fixture id         | resource path                                  | project path                                                                      | intended content                                   |
    | small-object       | fixtures/upload/small-object.txt              | s3-reactive-api-adapter/src/test/resources/fixtures/upload/small-object.txt       | UTF-8 text: Hello durable Magrathea!               |
    | large-object       | fixtures/upload/large-object.bin              | s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin       | deterministic 256 MiB binary payload              |
    | corruptible-object | fixtures/upload/corruptible-object.bin        | s3-reactive-api-adapter/src/test/resources/fixtures/upload/corruptible-object.bin | deterministic binary payload for corruption checks |

  Reusable PutObject header profiles for storage-engine upload requirements:
    | header profile                | request headers                                                                                | Phase 1 restart-persistent/observable contract                                                      |
    | default-put                   | none beyond required bucket, key, and body                                                      | object is readable; default storage class STANDARD is recorded or derived consistently               |
    | content-type-text             | Content-Type: text/plain                                                                       | content type is persisted in the object reference or manifest and returned by HEAD/GET metadata      |
    | user-metadata                 | x-amz-meta-project: magrathea; x-amz-meta-owner: storage-team                                  | user metadata is persisted and returned after immediate reads and normal restarts                    |
    | standard-storage-class        | x-amz-storage-class: STANDARD                                                                  | explicit storage class is validated, persisted, and reflected in visible object attributes           |
    | checksum-sha256               | x-amz-sdk-checksum-algorithm: SHA256; x-amz-checksum-sha256: computed-sha256-base64-for-fixture | checksum is validated before commit and persisted with object/chunk integrity metadata where supported |
    | content-md5                   | Content-MD5: computed-md5-base64-for-fixture                                                   | MD5 is validated before commit and retained as integrity evidence where supported                    |
    | sse-s3-metadata               | x-amz-server-side-encryption: AES256                                                           | SSE-S3 choice is retained as object metadata; encryption-at-rest enforcement may be split separately |
    | object-lock-governance-future | x-amz-object-lock-mode: GOVERNANCE; x-amz-object-lock-retain-until-on: 2030-01-01T00:00:00Z    | API vocabulary exists, but retention enforcement is a future metadata/enforcement requirement        |

  Reusable storage-engine filesystem root pattern:
    | purpose              | path                                                        |
    | scenario filesystem  | target/storage-engine-it/<requirement-id>-<validation-mode> |

  Requirement buckets, nested object keys, and fixture choices:
    | requirement    | bucket                              | key                                        | fixture resource path                    |
    | REQ-UPLOAD-001 | req-upload-restart-bucket           | documents/2026/restart-safe-object.txt    | fixtures/upload/small-object.txt         |
    | REQ-UPLOAD-002 | req-upload-manifest-bucket          | manifests/2026/payload.bin                | fixtures/upload/small-object.txt         |
    | REQ-UPLOAD-004 | req-upload-atomicity-bucket         | uploads/2026/failed/partial-object.bin    | fixtures/upload/large-object.bin         |
    | REQ-UPLOAD-005 | req-upload-read-after-write-bucket  | documents/2026/read-after-write/object.txt | fixtures/upload/small-object.txt         |
    | REQ-UPLOAD-006 | req-upload-integrity-bucket         | integrity/2026/corruptible-object.bin     | fixtures/upload/corruptible-object.bin   |

  Background:
    Given the S3 API is configured with profile "storage-engine-it" and backend "storage-engine"
    And the storage engine stores bytes, manifests, and object references on a real filesystem
    And each scenario uses a clean storage-engine filesystem root "target/storage-engine-it/<scenario-id>"

  Rule: Committed uploads survive a normal application restart
    A committed PutObject publishes complete verified bytes, manifest metadata, and an object
    reference before a controlled process restart. Reads after restart use filesystem state, not
    discarded memory. This rule does not model abrupt power loss or storage-cache survival.

    @REQ-UPLOAD-001 @functional-requirement @non-functional-requirement @restart-persistence @restart-safety @bootstrap-integration-required @implemented-and-validated
    Scenario Outline: S3 client reads an uploaded object after application restart
      Given validation mode "<validation_mode>" is selected for requirement "<requirement_id>"
      And the storage engine operator uses filesystem root "<storage_root>"
      And bucket "<bucket>" exists
      And the fixture file "<fixture_file>" contains "Hello durable Magrathea!"
      And an S3 client has object content from fixture file "<fixture_file>" for bucket "<bucket>" and key "<object_key>"
      And the S3 client applies PutObject header profile "<header_profile>" with headers "<headers>"
      And the S3 client requests storage class "<expected_storage_class>"
      When the S3 client uploads fixture file "<fixture_file>" to bucket "<bucket>" and key "<object_key>" through the S3 HTTP PutObject API
      Then the upload result records a committed manifest identifier for the stored bytes
      And the object reference for bucket "<bucket>" and key "<object_key>" points to that manifest identifier
      And the visible object attributes include storage class "<expected_storage_class>"
      And the visible object attributes and metadata include "<expected_observable_headers>"
      When the recovery process stops the application process
      And all in-memory repositories and caches are discarded
      And the recovery process starts the application again using storage-engine filesystem root "<storage_root>"
      And the S3 client reads bucket "<bucket>" and key "<object_key>" through the S3 HTTP GetObject API
      Then the response body matches fixture file "<fixture_file>"
      And the response attributes and metadata include "<expected_observable_headers>"
      And the response storage class is "<expected_storage_class>"
      And the read succeeds without reconstructing any object state from memory

      @webclient
      Examples: WebTestClient validation
        | requirement_id | validation_mode | header_profile         | headers                                              | expected_observable_headers                                  | bucket                    | object_key                              | fixture_file                     | storage_root                                                       | expected_storage_class |
        | REQ-UPLOAD-001 | webclient       | default-put            | none                                                 | default storage class STANDARD                               | req-upload-restart-bucket | documents/2026/restart-safe-object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-001-webclient-default          | STANDARD               |
        | REQ-UPLOAD-001 | webclient       | user-metadata          | x-amz-meta-project=magrathea; x-amz-meta-owner=storage-team | x-amz-meta-project=magrathea; x-amz-meta-owner=storage-team  | req-upload-restart-bucket | documents/2026/restart-safe-object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-001-webclient-user-metadata    | STANDARD               |
        | REQ-UPLOAD-001 | webclient       | standard-storage-class | x-amz-storage-class=STANDARD                        | x-amz-storage-class=STANDARD                                 | req-upload-restart-bucket | documents/2026/restart-safe-object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-001-webclient-standard-storage | STANDARD               |
        | REQ-UPLOAD-001 | webclient       | sse-s3-metadata        | x-amz-server-side-encryption=AES256                 | x-amz-server-side-encryption=AES256                          | req-upload-restart-bucket | documents/2026/restart-safe-object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-001-webclient-sse-s3           | STANDARD               |

      @awscli
      Examples: AWS CLI validation
        | requirement_id | validation_mode | header_profile         | headers                                              | expected_observable_headers                                  | bucket                    | object_key                              | fixture_file                     | storage_root                                                    | expected_storage_class |
        | REQ-UPLOAD-001 | awscli          | default-put            | none                                                 | default storage class STANDARD                               | req-upload-restart-bucket | documents/2026/restart-safe-object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-001-awscli-default             | STANDARD               |
        | REQ-UPLOAD-001 | awscli          | user-metadata          | x-amz-meta-project=magrathea; x-amz-meta-owner=storage-team | x-amz-meta-project=magrathea; x-amz-meta-owner=storage-team  | req-upload-restart-bucket | documents/2026/restart-safe-object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-001-awscli-user-metadata       | STANDARD               |
        | REQ-UPLOAD-001 | awscli          | standard-storage-class | x-amz-storage-class=STANDARD                        | x-amz-storage-class=STANDARD                                 | req-upload-restart-bucket | documents/2026/restart-safe-object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-001-awscli-standard-storage    | STANDARD               |
        | REQ-UPLOAD-001 | awscli          | sse-s3-metadata        | x-amz-server-side-encryption=AES256                 | x-amz-server-side-encryption=AES256                          | req-upload-restart-bucket | documents/2026/restart-safe-object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-001-awscli-sse-s3              | STANDARD               |

  Rule: Object-to-manifest references reload after a normal restart
    Object references and upload manifests are reloaded independently from the filesystem
    and still identify the original byte stream and persisted metadata. This is normal-restart
    persistence, not a power-loss guarantee.

    @REQ-UPLOAD-002 @functional-requirement @non-functional-requirement @restart-persistence @restart-safety @bootstrap-integration-required @implemented-and-validated
    Scenario Outline: Storage engine operator can reload committed upload manifests and object references
      Given validation mode "<validation_mode>" is selected for requirement "<requirement_id>"
      And the storage engine operator uses filesystem root "<storage_root>"
      And bucket "<bucket>" exists
      And an S3 client has object content from fixture file "<fixture_file>" for bucket "<bucket>" and key "<object_key>"
      And the S3 client applies PutObject header profile "<header_profile>" with headers "<headers>"
      When the S3 client uploads fixture file "<fixture_file>" to bucket "<bucket>" and key "<object_key>" through the S3 HTTP PutObject API
      Then the storage engine has a committed filesystem manifest for the uploaded bytes
      And the manifest records the object byte length, chunk list, checksum metadata, and creation time
      And the manifest records storage class "<expected_storage_class>" for the uploaded object
      And the manifest records persisted object headers and metadata "<expected_manifest_metadata>"
      And the S3 object repository has a committed reference from bucket "<bucket>" and key "<object_key>" to the manifest identifier
      When the object repository is reloaded from storage-engine filesystem root "<storage_root>"
      And the manifest repository is reloaded from storage-engine filesystem root "<storage_root>"
      Then bucket "<bucket>" and key "<object_key>" still resolve to the same manifest identifier
      And the resolved manifest can be used to stream the original bytes from fixture file "<fixture_file>"
      And the resolved manifest still exposes persisted object headers and metadata "<expected_manifest_metadata>"

      @webclient
      Examples: WebTestClient validation
        | requirement_id | validation_mode | header_profile | headers | expected_manifest_metadata     | bucket                     | object_key                 | fixture_file                     | storage_root                                              | expected_storage_class |
        | REQ-UPLOAD-002 | webclient       | default-put    | none    | default storage class STANDARD | req-upload-manifest-bucket | manifests/2026/payload.bin | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-002-webclient-default | STANDARD               |

      @awscli
      Examples: AWS CLI validation
        | requirement_id | validation_mode | header_profile         | headers                       | expected_manifest_metadata   | bucket                     | object_key                 | fixture_file                     | storage_root                                                 | expected_storage_class |
        | REQ-UPLOAD-002 | awscli          | standard-storage-class | x-amz-storage-class=STANDARD | x-amz-storage-class=STANDARD | req-upload-manifest-bucket | manifests/2026/payload.bin | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-002-awscli-storage-class | STANDARD               |

  Rule: Failed uploads are not published
    A failed PutObject may leave recovery artifacts, but it must not expose a readable
    object, committed manifest, or committed object metadata.

    @REQ-UPLOAD-004 @functional-requirement @non-functional-requirement @atomicity @recovery @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: Recovery process does not publish a failed partial upload
      Given validation mode "<validation_mode>" is selected for requirement "<requirement_id>"
      And the storage engine operator uses filesystem root "<storage_root>"
      And bucket "<bucket>" exists
      And no object exists in bucket "<bucket>" for key "<object_key>"
      And an S3 client starts uploading fixture file "<fixture_file>" to bucket "<bucket>" and key "<object_key>" with PutObject header profile "<header_profile>" and headers "<headers>"
      When the upload fails before all bytes complete writing and commit
      Then bucket "<bucket>" and key "<object_key>" are not visible through the S3 HTTP GetObject API
      And bucket "<bucket>" and key "<object_key>" do not resolve to a committed manifest identifier
      And no committed manifest references missing or partial chunks for that failed upload
      And no committed object headers or metadata "<expected_absent_metadata>" are published for that failed upload
      When the recovery process stops the application process
      And the recovery process starts the application again using storage-engine filesystem root "<storage_root>"
      Then bucket "<bucket>" and key "<object_key>" remain unreadable
      And recovery either removes uncommitted upload artifacts or keeps them isolated from committed object references

      @webclient
      Examples: WebTestClient validation
        | requirement_id | validation_mode | header_profile  | headers                                                                                       | expected_absent_metadata                                  | bucket                      | object_key                              | fixture_file                     | storage_root                                               | expected_storage_class |
        | REQ-UPLOAD-004 | webclient       | checksum-sha256 | x-amz-sdk-checksum-algorithm=SHA256; x-amz-checksum-sha256=computed-sha256-base64-for-fixture | x-amz-checksum-sha256=computed-sha256-base64-for-fixture | req-upload-atomicity-bucket | uploads/2026/failed/partial-object.bin | fixtures/upload/large-object.bin | target/storage-engine-it/REQ-UPLOAD-004-webclient-checksum | STANDARD               |

      @awscli
      Examples: AWS CLI validation
        | requirement_id | validation_mode | header_profile | headers                                              | expected_absent_metadata                                 | bucket                      | object_key                              | fixture_file                     | storage_root                                            | expected_storage_class |
        | REQ-UPLOAD-004 | awscli          | user-metadata  | x-amz-meta-project=magrathea; x-amz-meta-owner=storage-team | x-amz-meta-project=magrathea; x-amz-meta-owner=storage-team | req-upload-atomicity-bucket | uploads/2026/failed/partial-object.bin | fixtures/upload/large-object.bin | target/storage-engine-it/REQ-UPLOAD-004-awscli-metadata | STANDARD               |

  Rule: Read-after-write uses completed filesystem publication
    A successful PutObject response means the artifacts, manifest, object reference, storage
    class, and headers have completed publication and are visible through the read path. This
    immediate visibility rule makes no stable-media or power-loss claim.

    @REQ-UPLOAD-005 @functional-requirement @filesystem-persistence @read-after-write @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: S3 client immediately reads a successful PutObject from filesystem persistence
      Given validation mode "<validation_mode>" is selected for requirement "<requirement_id>"
      And the storage-engine repositories are backed by storage-engine filesystem root "<storage_root>"
      And bucket "<bucket>" exists
      And an S3 client has object content from fixture file "<fixture_file>" for bucket "<bucket>" and key "<object_key>"
      And the S3 client applies PutObject header profile "<header_profile>" with headers "<headers>"
      When the S3 client uploads fixture file "<fixture_file>" to bucket "<bucket>" and key "<object_key>" through the S3 HTTP PutObject API
      Then the upload is committed before the PutObject response is returned to the client
      And the filesystem contains the committed artifacts, manifest, and S3 object reference for bucket "<bucket>" and key "<object_key>"
      And the committed object records storage class "<expected_storage_class>"
      And the committed object records persisted headers and metadata "<expected_observable_headers>"
      When the same S3 client immediately reads bucket "<bucket>" and key "<object_key>" through the S3 HTTP GetObject API
      Then the response body matches fixture file "<fixture_file>"
      And the response attributes and metadata include "<expected_observable_headers>"
      And the response is produced from the storage-engine filesystem state rather than an in-memory-only object cache

      @webclient
      Examples: WebTestClient validation
        | requirement_id | validation_mode | header_profile         | headers                                                                                       | expected_observable_headers                                | bucket                             | object_key                                  | fixture_file                     | storage_root                                                       | expected_storage_class |
        | REQ-UPLOAD-005 | webclient       | content-type-text      | Content-Type=text/plain                                                                       | Content-Type=text/plain                                    | req-upload-read-after-write-bucket | documents/2026/read-after-write/object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-005-webclient-content-type     | STANDARD               |
        | REQ-UPLOAD-005 | webclient       | user-metadata          | x-amz-meta-project=magrathea; x-amz-meta-owner=storage-team                                  | x-amz-meta-project=magrathea; x-amz-meta-owner=storage-team | req-upload-read-after-write-bucket | documents/2026/read-after-write/object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-005-webclient-user-metadata    | STANDARD               |
        | REQ-UPLOAD-005 | webclient       | standard-storage-class | x-amz-storage-class=STANDARD                                                                  | x-amz-storage-class=STANDARD                              | req-upload-read-after-write-bucket | documents/2026/read-after-write/object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-005-webclient-standard-storage | STANDARD               |
        | REQ-UPLOAD-005 | webclient       | checksum-sha256        | x-amz-sdk-checksum-algorithm=SHA256; x-amz-checksum-sha256=computed-sha256-base64-for-fixture | x-amz-checksum-sha256=computed-sha256-base64-for-fixture  | req-upload-read-after-write-bucket | documents/2026/read-after-write/object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-005-webclient-sha256           | STANDARD               |
        | REQ-UPLOAD-005 | webclient       | sse-s3-metadata        | x-amz-server-side-encryption=AES256                                                           | x-amz-server-side-encryption=AES256                       | req-upload-read-after-write-bucket | documents/2026/read-after-write/object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-005-webclient-sse-s3           | STANDARD               |

      @awscli
      Examples: AWS CLI validation
        | requirement_id | validation_mode | header_profile         | headers                                                                                       | expected_observable_headers                                | bucket                             | object_key                                  | fixture_file                     | storage_root                                                    | expected_storage_class |
        | REQ-UPLOAD-005 | awscli          | content-type-text      | Content-Type=text/plain                                                                       | Content-Type=text/plain                                    | req-upload-read-after-write-bucket | documents/2026/read-after-write/object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-005-awscli-content-type        | STANDARD               |
        | REQ-UPLOAD-005 | awscli          | user-metadata          | x-amz-meta-project=magrathea; x-amz-meta-owner=storage-team                                  | x-amz-meta-project=magrathea; x-amz-meta-owner=storage-team | req-upload-read-after-write-bucket | documents/2026/read-after-write/object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-005-awscli-user-metadata       | STANDARD               |
        | REQ-UPLOAD-005 | awscli          | standard-storage-class | x-amz-storage-class=STANDARD                                                                  | x-amz-storage-class=STANDARD                              | req-upload-read-after-write-bucket | documents/2026/read-after-write/object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-005-awscli-standard-storage    | STANDARD               |
        | REQ-UPLOAD-005 | awscli          | checksum-sha256        | x-amz-sdk-checksum-algorithm=SHA256; x-amz-checksum-sha256=computed-sha256-base64-for-fixture | x-amz-checksum-sha256=computed-sha256-base64-for-fixture  | req-upload-read-after-write-bucket | documents/2026/read-after-write/object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-005-awscli-sha256              | STANDARD               |
        | REQ-UPLOAD-005 | awscli          | sse-s3-metadata        | x-amz-server-side-encryption=AES256                                                           | x-amz-server-side-encryption=AES256                       | req-upload-read-after-write-bucket | documents/2026/read-after-write/object.txt | fixtures/upload/small-object.txt | target/storage-engine-it/REQ-UPLOAD-005-awscli-sse-s3              | STANDARD               |

  Rule: Upload commit and client-visible checksums protect PLAIN object integrity
    The storage engine validates client-supplied integrity data where present, verifies
    temporary-file bytes before commit, and returns committed object integrity metadata. This
    requirement explicitly selects the non-transformed, non-EC `PLAIN` storage class so GetObject
    remains one payload pass and clients compare received bytes with the committed checksum or
    ETag. Periodic at-rest detection and repair belongs to EP-4 scrubbing; EC survivor validation
    and transformed authenticated decoding are separate requirements.

    @REQ-UPLOAD-006 @functional-requirement @non-functional-requirement @checksum @integrity @streaming @webclient-required @awscli-required @implemented-and-validated
    Scenario Outline: Client detects post-commit PLAIN disk corruption from committed integrity metadata
      Given validation mode "<validation_mode>" is selected for requirement "<requirement_id>"
      And the storage engine operator uses filesystem root "<storage_root>"
      And bucket "<bucket>" exists
      And an S3 client has object content from fixture file "<fixture_file>" for bucket "<bucket>" and key "<object_key>"
      And the S3 client applies PutObject header profile "<header_profile>" with headers "<headers>"
      When the S3 client uploads fixture file "<fixture_file>" to bucket "<bucket>" and key "<object_key>" through the S3 HTTP PutObject API
      Then the upload validates client-supplied integrity headers from profile "<header_profile>" when such headers are present
      And each stored artifact is re-read and checksum-verified before atomic publication
      And the committed manifest records integrity metadata "<expected_integrity_metadata>" for the complete object and each artifact reference
      And the upload's committed manifest records storage class "<expected_storage_class>" and exactly one whole-object artifact
      When one committed artifact for bucket "<bucket>" and key "<object_key>" is corrupted outside the application
      And the integrity-checking S3 client reads bucket "<bucket>" and key "<object_key>" through the single-pass S3 HTTP GetObject API
      Then the read response exposes the committed object checksum or ETag without a server-side complete payload preflight
      And the client either receives bytes different from fixture file "<fixture_file>" with an MD5 different from the ETag or rejects them with an expected-versus-calculated checksum mismatch

      @webclient
      Examples: WebTestClient validation
        | requirement_id | validation_mode | header_profile  | headers                                                                                       | expected_integrity_metadata                                                           | bucket                      | object_key                             | fixture_file                           | storage_root                                             | expected_storage_class |
        | REQ-UPLOAD-006 | webclient       | plain-default-put     | x-amz-storage-class=PLAIN                                                                                                                  | storage-engine-computed-object-and-chunk-checksums                                   | req-upload-integrity-bucket | integrity/2026/corruptible-object.bin | fixtures/upload/corruptible-object.bin | target/storage-engine-it/REQ-UPLOAD-006-webclient-default | PLAIN                  |
        | REQ-UPLOAD-006 | webclient       | plain-checksum-sha256 | x-amz-storage-class=PLAIN; x-amz-sdk-checksum-algorithm=SHA256; x-amz-checksum-sha256=computed-sha256-base64-for-fixture                   | x-amz-checksum-sha256=computed-sha256-base64-for-fixture; chunk checksums            | req-upload-integrity-bucket | integrity/2026/corruptible-object.bin | fixtures/upload/corruptible-object.bin | target/storage-engine-it/REQ-UPLOAD-006-webclient-sha256  | PLAIN                  |
        | REQ-UPLOAD-006 | webclient       | plain-content-md5     | x-amz-storage-class=PLAIN; Content-MD5=computed-md5-base64-for-fixture                                                                     | Content-MD5=computed-md5-base64-for-fixture; storage-engine-computed-chunk-checksums | req-upload-integrity-bucket | integrity/2026/corruptible-object.bin | fixtures/upload/corruptible-object.bin | target/storage-engine-it/REQ-UPLOAD-006-webclient-md5     | PLAIN                  |

      @awscli
      Examples: AWS CLI validation
        | requirement_id | validation_mode | header_profile  | headers                                                                                       | expected_integrity_metadata                                                           | bucket                      | object_key                             | fixture_file                           | storage_root                                          | expected_storage_class |
        | REQ-UPLOAD-006 | awscli          | plain-default-put     | x-amz-storage-class=PLAIN                                                                                                                  | storage-engine-computed-object-and-chunk-checksums                                   | req-upload-integrity-bucket | integrity/2026/corruptible-object.bin | fixtures/upload/corruptible-object.bin | target/storage-engine-it/REQ-UPLOAD-006-awscli-default    | PLAIN                  |
        | REQ-UPLOAD-006 | awscli          | plain-checksum-sha256 | x-amz-storage-class=PLAIN; x-amz-sdk-checksum-algorithm=SHA256; x-amz-checksum-sha256=computed-sha256-base64-for-fixture                   | x-amz-checksum-sha256=computed-sha256-base64-for-fixture; chunk checksums            | req-upload-integrity-bucket | integrity/2026/corruptible-object.bin | fixtures/upload/corruptible-object.bin | target/storage-engine-it/REQ-UPLOAD-006-awscli-sha256     | PLAIN                  |
        | REQ-UPLOAD-006 | awscli          | plain-content-md5     | x-amz-storage-class=PLAIN; Content-MD5=computed-md5-base64-for-fixture                                                                     | Content-MD5=computed-md5-base64-for-fixture; storage-engine-computed-chunk-checksums | req-upload-integrity-bucket | integrity/2026/corruptible-object.bin | fixtures/upload/corruptible-object.bin | target/storage-engine-it/REQ-UPLOAD-006-awscli-md5        | PLAIN                  |
