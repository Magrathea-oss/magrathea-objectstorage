@business-need @requirement @s3-api @single-node @storage-engine @g07
Business Need: S3 runtime enforcement, botocore wire contracts, and honest config-only classification on storage-engine
  As an S3 client and storage operator,
  I want local S3 bucket and object capabilities (Object Lock default retention, PublicAccessBlock,
  default bucket encryption at rest, BucketOwnerEnforced ACL disabling, Requester Pays, local bucket
  replication, Server Access Logging, Glacier restore state enforcement, S3 Express sessions and
  directory buckets, BitTorrent metainfo, binary EventStream SelectObjectContent, and Object Lambda
  WriteGetObjectResponse) to enforce real runtime semantics across full restarts, while configurations
  targeting external AWS Cloud managed services remain honestly classified as config-only.

  @REQ-S3-G07-001 @functional-requirement @non-functional-requirement @security @object-lock @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: PutObjectLegalHold, GetObjectLegalHold, PutObjectRetention, GetObjectRetention, PutObjectLockConfiguration, and GetObjectLockConfiguration enforce real delete protection and automatic bucket default retention across full restart
    Given a live storage-engine Object Storage server for G07 semantic compatibility
    When the client applies PutObjectLegalHold ON, PutObjectRetention in COMPLIANCE and GOVERNANCE modes, and PutObjectLockConfiguration default retention on a newly uploaded object and restarts the server
    Then GetObjectLegalHold, GetObjectRetention, and GetObjectLockConfiguration return the persisted protections after restart
    And deletion of legal-held, COMPLIANCE-retained, and default-locked objects is rejected with AccessDenied while GOVERNANCE deletion succeeds only with the bypass header

  @REQ-S3-G07-002 @functional-requirement @non-functional-requirement @security @policy @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: PutBucketPolicy, DeleteBucketPolicy, GetBucketPolicyStatus, PutPublicAccessBlock, GetPublicAccessBlock, and DeletePublicAccessBlock enforce BlockPublicAcls, IgnorePublicAcls, BlockPublicPolicy, and RestrictPublicBuckets at runtime across restart
    Given a live storage-engine Object Storage server for G07 semantic compatibility
    When the client stores public ACLs and a public PutBucketPolicy, inspects GetBucketPolicyStatus, applies PutPublicAccessBlock, and restarts the server
    Then GetPublicAccessBlock and GetBucketPolicyStatus reflect the enforced restriction, IgnorePublicAcls masks stored public ACLs, BlockPublicAcls and BlockPublicPolicy reject public mutations with AccessDenied, and RestrictPublicBuckets blocks anonymous reads
    And DeleteBucketPolicy and DeletePublicAccessBlock cleanly remove the configurations and return 404 thereafter

  @REQ-S3-G07-003 @functional-requirement @non-functional-requirement @security @encryption @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: PutBucketEncryption, GetBucketEncryption, DeleteBucketEncryption, PutBucketAcl, GetBucketAcl, PutObjectAcl, PutBucketOwnershipControls, GetBucketOwnershipControls, and DeleteBucketOwnershipControls encrypt object bytes at rest and enforce BucketOwnerEnforced ACL rejection across restart
    Given a live storage-engine Object Storage server for G07 semantic compatibility
    When the client configures PutBucketEncryption, uploads a sensitive object, configures PutBucketAcl, PutObjectAcl, and PutBucketOwnershipControls BucketOwnerEnforced, and restarts the server
    Then GetBucketEncryption, GetBucketAcl, and GetBucketOwnershipControls survive restart, raw disk artifacts contain no plaintext while GetObject decrypts transparently, and BucketOwnerEnforced rejects PutBucketAcl, PutObjectAcl, and ownership reversion
    And DeleteBucketEncryption stops encrypting subsequent uploads while keeping existing encrypted objects readable, and DeleteBucketOwnershipControls removes ownership controls

  @REQ-S3-G07-004 @functional-requirement @non-functional-requirement @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: PutBucketLogging, GetBucketLogging, PutBucketRequestPayment, GetBucketRequestPayment, PutBucketReplication, GetBucketReplication, and DeleteBucketReplication enforce Requester Pays, deliver real Server Access Logs, and replicate objects locally across restart
    Given a live storage-engine Object Storage server for G07 semantic compatibility
    When the client configures PutBucketLogging, PutBucketRequestPayment Requester, and PutBucketReplication to a local destination bucket and restarts the server
    Then GetBucketLogging, GetBucketRequestPayment, and GetBucketReplication survive restart, data-plane requests without x-amz-request-payer are rejected with AccessDenied, PutObject replicates bytes to the destination bucket with COMPLETED and REPLICA statuses, and real access log objects are written to the logging target bucket
    And DeleteBucketReplication stops replicating subsequent uploads and returns 404 on GetBucketReplication

  @REQ-S3-G07-005 @functional-requirement @non-functional-requirement @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: RenameObject, RestoreObject on GLACIER objects, UpdateObjectEncryption, CreateSession, and ListDirectoryBuckets enforce real archival state transitions and S3 Express directory-bucket semantics across restart
    Given a live storage-engine Object Storage server for G07 semantic compatibility
    When the client executes RenameObject, uploads a GLACIER object that rejects GetObject with InvalidObjectState until RestoreObject is applied, runs UpdateObjectEncryption, creates an S3 Express directory bucket, and invokes canonical GET CreateSession and ListDirectoryBuckets across a server restart
    Then RenameObject bytes and ETag, restored GLACIER GetObject and HeadObject x-amz-restore headers, UpdateObjectEncryption metadata, CreateSession credentials, and filtered ListDirectoryBuckets results all behave canonically after restart

  @REQ-S3-G07-006 @functional-requirement @non-functional-requirement @integrity @webclient-required @implemented-and-validated
  Scenario: GetObjectTorrent, binary EventStream SelectObjectContent, and canonical POST WriteGetObjectResponse compute authentic wire-format responses on storage-engine
    Given a live storage-engine Object Storage server for G07 semantic compatibility
    When the client uploads a CSV object and invokes GetObjectTorrent, SelectObjectContent, and canonical POST WriteGetObjectResponse
    Then GetObjectTorrent returns a real bencoded BitTorrent v1 metainfo carrying the object length and SHA-1 piece digest
    And SelectObjectContent returns CRC32-verified binary AWS EventStream frames for Records, Stats, and End with exact projected rows and byte counts
    And WriteGetObjectResponse streams the response payload and returns its computed MD5 ETag, request route, and request token

  @REQ-S3-G07-007 @functional-requirement @non-functional-requirement @durability @restart-safety @webclient-required @ep2-full-process-restart @config-only
  Scenario: Multi-ID Analytics, Metrics, and IntelligentTiering configuration families persist via canonical botocore id query parameters across restart as config-only metadata
    Given a live storage-engine Object Storage server for G07 semantic compatibility
    When the client executes PutBucketAnalyticsConfiguration, PutBucketMetricsConfiguration, and PutBucketIntelligentTieringConfiguration for multiple configuration IDs via canonical botocore query parameters and restarts the server
    Then GetBucketAnalyticsConfiguration, ListBucketAnalyticsConfigurations, GetBucketMetricsConfiguration, ListBucketMetricsConfigurations, GetBucketIntelligentTieringConfiguration, and ListBucketIntelligentTieringConfigurations return every persisted ID independently
    And DeleteBucketAnalyticsConfiguration, DeleteBucketMetricsConfiguration, and DeleteBucketIntelligentTieringConfiguration remove only the targeted ID

  @REQ-S3-G07-008 @functional-requirement @non-functional-requirement @durability @restart-safety @webclient-required @ep2-full-process-restart @config-only
  Scenario: External AWS Cloud Transfer Acceleration configurations PutBucketAccelerateConfiguration and GetBucketAccelerateConfiguration persist via canonical botocore URIs across restart as config-only metadata
    Given a live storage-engine Object Storage server for G07 semantic compatibility
    When the client persists PutBucketAccelerateConfiguration across a full server restart
    Then GetBucketAccelerateConfiguration returns the stored XML document after restart

  @REQ-S3-G07-009 @functional-requirement @non-functional-requirement @security @abac @notification @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: PutBucketNotification, GetBucketNotification, PutBucketNotificationConfiguration, GetBucketNotificationConfiguration, PutBucketAbac, and GetBucketAbac deliver local S3 event notifications and enforce tag-based ABAC across restart
    Given a live storage-engine Object Storage server for G07 semantic compatibility
    When the client configures PutBucketNotification and PutBucketNotificationConfiguration targeting a local webhook and event bucket with prefix filter "invoices/", configures PutBucketAbac tag-gated rules, and restarts the server
    Then GetBucketNotification, GetBucketNotificationConfiguration, and GetBucketAbac return the persisted configurations after restart
    And uploading and deleting matching objects delivers authentic S3 Event v2.1 JSON notifications to both the webhook and local event bucket while filtering non-matching keys
    And tag-based ABAC rules allow matching tagged object reads and reject non-matching tags with AccessDenied

  @REQ-S3-G07-010 @functional-requirement @non-functional-requirement @inventory @metadata-tables @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: PutBucketInventoryConfiguration, GetBucketInventoryConfiguration, ListBucketInventoryConfigurations, DeleteBucketInventoryConfiguration, CreateBucketMetadataConfiguration, GetBucketMetadataConfiguration, DeleteBucketMetadataConfiguration, CreateBucketMetadataTableConfiguration, GetBucketMetadataTableConfiguration, DeleteBucketMetadataTableConfiguration, UpdateBucketMetadataInventoryTableConfiguration, and UpdateBucketMetadataJournalTableConfiguration materialize local inventory reports and metadata tables across restart
    Given a live storage-engine Object Storage server for G07 semantic compatibility
    When the client configures PutBucketInventoryConfiguration, CreateBucketMetadataConfiguration, CreateBucketMetadataTableConfiguration, UpdateBucketMetadataInventoryTableConfiguration, and UpdateBucketMetadataJournalTableConfiguration across a full server restart
    Then GetBucketInventoryConfiguration, ListBucketInventoryConfigurations, GetBucketMetadataConfiguration, GetBucketMetadataTableConfiguration, inventory table configuration, and journal table configuration survive restart
    And object mutations materialize MD5-verified S3 Inventory CSV and manifest artifacts plus queryable journal and inventory metadata table records in their target local buckets
    And DeleteBucketInventoryConfiguration, DeleteBucketMetadataConfiguration, and DeleteBucketMetadataTableConfiguration remove the targeted definitions cleanly
