@requirement @s3-compatibility @bucket-lifecycle
Business Need: Enabled lifecycle expiration changes only eligible matching S3 objects
  As an S3-compatible client using the storage-engine backend,
  I want enabled lifecycle expiration rules to honor their configured age threshold or absolute UTC date and only match eligible keys,
  So that lifecycle cleanup does not remove data before its configured boundary or outside the rule.

  This shared Business Need is validated through the production S3 listener using WebTestClient and AWS CLI,
  with an independently scheduled storage-engine maintenance cycle and the repository's YAML catalog at
  `storage-engine-reactive-infrastructure/src/main/resources/storage-policies/`. The rule uses the current S3
  `Filter/Prefix` representation, and a controlled object clock makes date and age boundaries observable without waiting days. REQ-S3-007-F covers enabled prefix-filtered Expiration Days for current objects; G covers a timestamp-form absolute UTC expiration date; H covers the S3 date-only `YYYY-MM-DD` representation and proves its UTC-midnight boundary. These remain limited to current objects in unversioned buckets without object-lock configuration. Filters beyond Prefix, transitions, versioned current/noncurrent objects and delete markers, incomplete-multipart expiration, and object-lock retention remain outside these slices; lifecycle configuration and enforcement must not be reported as complete on their basis alone.

  Rule: An enabled prefix rule expires only matching current objects that have crossed the configured age

    @implemented-and-validated @REQ-S3-007-F @functional-requirement @non-functional-requirement @restart-safety @s3-api @bucket-lifecycle
    Scenario Outline: Scheduled lifecycle expiration removes a due matching object and preserves the others
      Given the "<client>" runner uses the storage-engine profile, real S3 listener, and isolated persistent root "<storage-root>" for requirement "REQ-S3-007-F"
      And the controlled object clock is set to "2026-10-20T12:00:00Z"
      And bucket "lifecycle-expiration-archive" exists with versioning and object-lock configuration disabled
      When the "<client>" stores object "tmp/expired-report.json" in bucket "lifecycle-expiration-archive" with bytes "expired-report-v1"
      And the "<client>" stores object "retained/expired-report.json" in bucket "lifecycle-expiration-archive" with bytes "outside-prefix-v1"
      And the storage-engine process restarts on the same persistent root after the controlled object clock advances by "PT48H"
      And the "<client>" stores object "tmp/current-report.json" in bucket "lifecycle-expiration-archive" with bytes "current-report-v1"
      And the "<client>" calls PutBucketLifecycleConfiguration to apply enabled lifecycle rule "expire-staging" to bucket "lifecycle-expiration-archive" for prefix "tmp/" with expiration after 1 day
      Then the "<client>" calls GetBucketLifecycleConfiguration and reads back exactly one enabled "expire-staging" rule for prefix "tmp/" with expiration after 1 day
      When the next independent calendar-owned lifecycle-maintenance page completes
      Then GetObject for "tmp/expired-report.json" in bucket "lifecycle-expiration-archive" returns 404 with S3 error "NoSuchKey"
      And ListObjectsV2 for bucket "lifecycle-expiration-archive" omits "tmp/expired-report.json"
      And GetObject for "tmp/current-report.json" in bucket "lifecycle-expiration-archive" returns exact bytes "current-report-v1"
      And GetObject for "retained/expired-report.json" in bucket "lifecycle-expiration-archive" returns exact bytes "outside-prefix-v1"

      @webclient-required
      Examples: WebTestClient validation
        | client        | storage-root                                             |
        | WebTestClient | target/storage-engine-it/s3-lifecycle-expiration/web    |

      @awscli-required
      Examples: AWS CLI validation
        | client  | storage-root                                             |
        | AWS CLI | target/storage-engine-it/s3-lifecycle-expiration/awscli |

  Rule: An absolute expiration date takes effect at midnight UTC and only for matching current objects

    @implemented-and-validated @REQ-S3-007-G @functional-requirement @non-functional-requirement @restart-safety @s3-api @bucket-lifecycle
    Scenario Outline: Scheduled lifecycle expiration waits for its UTC date and preserves objects outside the prefix
      Given the "<client>" runner uses the storage-engine profile, real S3 listener, and isolated persistent root "<storage-root>" for requirement "REQ-S3-007-G"
      And the controlled object clock is set to "2026-10-20T12:00:00Z"
      And bucket "lifecycle-expiration-archive" exists with versioning and object-lock configuration disabled
      When the "<client>" stores object "tmp/date-expiring-report.json" in bucket "lifecycle-expiration-archive" with bytes "date-expiration-v1"
      And the "<client>" stores object "retained/date-expiring-report.json" in bucket "lifecycle-expiration-archive" with bytes "outside-date-prefix-v1"
      And the "<client>" calls PutBucketLifecycleConfiguration to apply enabled lifecycle rule "expire-on-date" to bucket "lifecycle-expiration-archive" for prefix "tmp/" with expiration date "2026-10-21T00:00:00Z"
      Then the "<client>" calls GetBucketLifecycleConfiguration and reads back exactly one enabled "expire-on-date" rule for prefix "tmp/" with expiration date "2026-10-21T00:00:00Z"
      When the storage-engine process restarts on the same persistent root after the controlled object clock advances by "PT11H59M59S"
      And the "<client>" calls GetBucketLifecycleConfiguration and reads back exactly one enabled "expire-on-date" rule for prefix "tmp/" with expiration date "2026-10-21T00:00:00Z"
      And the next independent calendar-owned lifecycle-maintenance page completes
      Then GetObject for "tmp/date-expiring-report.json" in bucket "lifecycle-expiration-archive" returns exact bytes "date-expiration-v1"
      And GetObject for "retained/date-expiring-report.json" in bucket "lifecycle-expiration-archive" returns exact bytes "outside-date-prefix-v1"
      When the storage-engine process restarts on the same persistent root after the controlled object clock advances by "PT1S"
      And the "<client>" calls GetBucketLifecycleConfiguration and reads back exactly one enabled "expire-on-date" rule for prefix "tmp/" with expiration date "2026-10-21T00:00:00Z"
      And the next independent calendar-owned lifecycle-maintenance page completes
      Then GetObject for "tmp/date-expiring-report.json" in bucket "lifecycle-expiration-archive" returns 404 with S3 error "NoSuchKey"
      And ListObjectsV2 for bucket "lifecycle-expiration-archive" contains only "retained/date-expiring-report.json"
      And GetObject for "retained/date-expiring-report.json" in bucket "lifecycle-expiration-archive" returns exact bytes "outside-date-prefix-v1"

      @webclient-required
      Examples: WebTestClient validation
        | client        | storage-root                                                    |
        | WebTestClient | target/storage-engine-it/s3-lifecycle-expiration/date/web    |

      @awscli-required
      Examples: AWS CLI validation
        | client  | storage-root                                                      |
        | AWS CLI | target/storage-engine-it/s3-lifecycle-expiration/date/awscli |

  Rule: A date-only S3 Expiration.Date is interpreted at midnight UTC for eligible matching current objects

    @implemented-and-validated @REQ-S3-007-H @functional-requirement @non-functional-requirement @restart-safety @s3-api @bucket-lifecycle
    Scenario Outline: Date-only lifecycle expiration is due at midnight UTC and preserves objects outside the prefix
      Given the "<client>" runner uses the storage-engine profile, real S3 listener, and isolated persistent root "<storage-root>" for requirement "REQ-S3-007-H"
      And the controlled object clock is set to "2026-10-20T12:00:00Z"
      And bucket "lifecycle-expiration-archive" exists with versioning and object-lock configuration disabled
      When the "<client>" stores object "tmp/date-only-expiring-report.json" in bucket "lifecycle-expiration-archive" with bytes "date-only-expiration-v1"
      And the "<client>" stores object "retained/date-only-expiring-report.json" in bucket "lifecycle-expiration-archive" with bytes "outside-date-only-prefix-v1"
      And the "<client>" calls PutBucketLifecycleConfiguration to apply enabled lifecycle rule "expire-date-only" to bucket "lifecycle-expiration-archive" for prefix "tmp/" with expiration date "2026-10-21"
      Then the "<client>" calls GetBucketLifecycleConfiguration and reads back exactly one enabled "expire-date-only" rule for prefix "tmp/" with expiration date "2026-10-21"
      When the storage-engine process restarts on the same persistent root after the controlled object clock advances by "PT11H59M59S"
      And the "<client>" calls GetBucketLifecycleConfiguration and reads back exactly one enabled "expire-date-only" rule for prefix "tmp/" with expiration date "2026-10-21"
      And the next independent calendar-owned lifecycle-maintenance page completes
      Then GetObject for "tmp/date-only-expiring-report.json" in bucket "lifecycle-expiration-archive" returns exact bytes "date-only-expiration-v1"
      And GetObject for "retained/date-only-expiring-report.json" in bucket "lifecycle-expiration-archive" returns exact bytes "outside-date-only-prefix-v1"
      When the storage-engine process restarts on the same persistent root after the controlled object clock advances by "PT1S"
      And the "<client>" calls GetBucketLifecycleConfiguration and reads back exactly one enabled "expire-date-only" rule for prefix "tmp/" with expiration date "2026-10-21"
      And the next independent calendar-owned lifecycle-maintenance page completes
      Then GetObject for "tmp/date-only-expiring-report.json" in bucket "lifecycle-expiration-archive" returns 404 with S3 error "NoSuchKey"
      And ListObjectsV2 for bucket "lifecycle-expiration-archive" contains only "retained/date-only-expiring-report.json"
      And GetObject for "retained/date-only-expiring-report.json" in bucket "lifecycle-expiration-archive" returns exact bytes "outside-date-only-prefix-v1"

      @webclient-required
      Examples: WebTestClient validation
        | client        | storage-root                                                             |
        | WebTestClient | target/storage-engine-it/s3-lifecycle-expiration/date-only/web          |

      @awscli-required
      Examples: AWS CLI validation
        | client  | storage-root                                                           |
        | AWS CLI | target/storage-engine-it/s3-lifecycle-expiration/date-only/awscli |
