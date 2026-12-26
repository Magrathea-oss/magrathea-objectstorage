@business-need @requirement @s3-api @single-node @storage-engine @g07
Business Need: S3 bucket, policy, Object Lock, and extended configuration operations enforce real semantics and survive restart
  As an S3 client and storage operator,
  I want Object Lock enforcement, policy status, public access blocks, bucket configuration families,
  and extended object operations to behave truthfully, enforce real protections, and survive full server restarts
  on the durable storage-engine backend.

  @REQ-S3-G07-001 @functional-requirement @non-functional-requirement @security @object-lock @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: PutObjectLegalHold, GetObjectLegalHold, PutObjectRetention, and GetObjectRetention enforce real delete protection across full restart
    Given a live storage-engine Object Storage server for G07 semantic compatibility
    When the client applies PutObjectLegalHold ON and PutObjectRetention in COMPLIANCE and GOVERNANCE modes and restarts the server
    Then GetObjectLegalHold and GetObjectRetention return the persisted protections after restart
    And deletion of a legal-held or COMPLIANCE-retained object is rejected with AccessDenied while GOVERNANCE deletion succeeds only with the bypass header

  @REQ-S3-G07-002 @functional-requirement @non-functional-requirement @security @policy @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: PutBucketPolicy, DeleteBucketPolicy, GetBucketPolicyStatus, PutPublicAccessBlock, GetPublicAccessBlock, and DeletePublicAccessBlock enforce public-access rules across restart
    Given a live storage-engine Object Storage server for G07 semantic compatibility
    When the client configures PutBucketPolicy, inspects GetBucketPolicyStatus, applies PutPublicAccessBlock, and restarts the server
    Then GetPublicAccessBlock and GetBucketPolicyStatus reflect the enforced restriction and block subsequent public policies with AccessDenied
    And DeleteBucketPolicy and DeletePublicAccessBlock cleanly remove the configurations and return 404 thereafter

  @REQ-S3-G07-003 @functional-requirement @non-functional-requirement @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: PutBucketEncryption, GetBucketEncryption, DeleteBucketEncryption, PutBucketAcl, GetBucketAcl, PutObjectAcl, PutBucketOwnershipControls, GetBucketOwnershipControls, and DeleteBucketOwnershipControls persist and enforce rules across restart
    Given a live storage-engine Object Storage server for G07 semantic compatibility
    When the client configures PutBucketEncryption, PutBucketAcl, PutObjectAcl, and PutBucketOwnershipControls and restarts the server
    Then GetBucketEncryption, GetBucketAcl, and GetBucketOwnershipControls return the persisted values and reject BucketOwnerEnforced reversion with OwnershipControlsNotReversible
    And DeleteBucketEncryption and DeleteBucketOwnershipControls remove those configurations

  @REQ-S3-G07-004 @functional-requirement @non-functional-requirement @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: PutBucketLogging, GetBucketLogging, PutBucketAccelerateConfiguration, GetBucketAccelerateConfiguration, PutBucketRequestPayment, GetBucketRequestPayment, PutBucketReplication, GetBucketReplication, DeleteBucketReplication, PutBucketNotification, GetBucketNotification, and PutBucketNotificationConfiguration persist across restart
    Given a live storage-engine Object Storage server for G07 semantic compatibility
    When the client persists logging, accelerate, request payment, replication, and notification configurations and restarts the server
    Then GetBucketLogging, GetBucketAccelerateConfiguration, GetBucketRequestPayment, GetBucketReplication, and GetBucketNotification return the exact stored documents after restart
    And DeleteBucketReplication removes replication configuration

  @REQ-S3-G07-005 @functional-requirement @non-functional-requirement @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: Analytics, Inventory, Metrics, and IntelligentTiering configuration families support Put, Get, List, and Delete across restart
    Given a live storage-engine Object Storage server for G07 semantic compatibility
    When the client executes PutBucketAnalyticsConfiguration, PutBucketInventoryConfiguration, PutBucketMetricsConfiguration, and PutBucketIntelligentTieringConfiguration and restarts the server
    Then GetBucketAnalyticsConfiguration, ListBucketAnalyticsConfigurations, GetBucketInventoryConfiguration, ListBucketInventoryConfigurations, GetBucketMetricsConfiguration, ListBucketMetricsConfigurations, GetBucketIntelligentTieringConfiguration, and ListBucketIntelligentTieringConfigurations return the persisted entries
    And DeleteBucketAnalyticsConfiguration, DeleteBucketInventoryConfiguration, DeleteBucketMetricsConfiguration, and DeleteBucketIntelligentTieringConfiguration remove them cleanly

  @REQ-S3-G07-006 @functional-requirement @non-functional-requirement @durability @restart-safety @webclient-required @ep2-full-process-restart @implemented-and-validated
  Scenario: PutBucketAbac, GetBucketAbac, CreateBucketMetadataConfiguration, GetBucketMetadataConfiguration, DeleteBucketMetadataConfiguration, CreateBucketMetadataTableConfiguration, GetBucketMetadataTableConfiguration, DeleteBucketMetadataTableConfiguration, UpdateBucketMetadataInventoryTableConfiguration, UpdateBucketMetadataJournalTableConfiguration, RenameObject, RestoreObject, UpdateObjectEncryption, CreateSession, and ListDirectoryBuckets execute with durable outcomes
    Given a live storage-engine Object Storage server for G07 semantic compatibility
    When the client exercises ABAC, bucket metadata and table configurations, RenameObject, RestoreObject, UpdateObjectEncryption, CreateSession, and ListDirectoryBuckets across a server restart
    Then GetBucketAbac, GetBucketMetadataConfiguration, GetBucketMetadataTableConfiguration, RenameObject bytes and ETag, RestoreObject state, and UpdateObjectEncryption state all survive restart
    And DeleteBucketMetadataConfiguration and DeleteBucketMetadataTableConfiguration remove the bucket metadata definitions cleanly

  @REQ-S3-G07-007 @functional-requirement @non-functional-requirement @integrity @webclient-required @implemented-and-validated
  Scenario: GetObjectTorrent, SelectObjectContent, and WriteGetObjectResponse compute real content-derived responses on storage-engine
    Given a live storage-engine Object Storage server for G07 semantic compatibility
    When the client uploads a CSV object and invokes GetObjectTorrent, SelectObjectContent, and WriteGetObjectResponse
    Then GetObjectTorrent returns a real bencoded BitTorrent v1 metainfo carrying the object length and SHA-1 piece digest
    And SelectObjectContent returns real projected CSV rows with exact BytesScanned and BytesReturned
    And WriteGetObjectResponse streams the response payload and returns its computed MD5 ETag and request route
