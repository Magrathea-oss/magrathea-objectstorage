workspace "Magrathea ObjectStore" "C4 model for the Magrathea S3-compatible object storage service" {

  !identifiers hierarchical

  model {
    user = person "User" "End user or automated client using AWS CLI, SDK, curl, or another S3-compatible HTTP client."
    administrator = person "Administrator" "Operator using the bundled Magrathea admin UI, generated documentation, and JSON management API."

    magrathea = softwareSystem "Magrathea ObjectStore" "AWS S3-compatible object storage and bundled admin/documentation UI built with Spring Boot 4 WebFlux and Java 21." {
      bootstrapApplication = container "bootstrap-application" "Executable Spring Boot application/fat JAR that composes the S3 API, admin API, object-store capabilities, and selectable persistence backends. It owns the static asset handoff: during generate-resources it builds/copies magrathea-ui dist assets plus generated docs/reports/C4 and arc42 images into bootstrap-application classpath static resources, while admin-api-adapter supplies only admin API routes." "Spring Boot 4 WebFlux, Reactor Netty, Maven resources/exec/antrun, Node.js/Vite" {
        magratheaApplication = component "MagratheaApplication" "Spring Boot entry point and component-scan boundary for bootstrap, object-store, storage-engine, S3 API, and admin API packages. Activates the validated single-node storage-engine backend by default; in-memory repositories remain explicitly isolated legacy/test infrastructure." "Spring Boot @SpringBootApplication"
        adminServerConfig = component "AdminServerConfig" "Starts the second reactive HTTP server on admin.server.port (default 8081), combines AdminRouter routes with classpath static resource routes for /, /assets/**, /docs/**, favicon.svg, icons.svg, and SPA fallback." "Spring @Configuration, Reactor Netty, RouterFunction"
        staticResources = component "Bootstrap static resources" "Bundled UI and documentation resources under bootstrap-application classpath static locations: magrathea-ui dist assets, generated documentation JSON, C4 images, arc42 images, and report assets. This is the target of the staged static asset handoff; admin-api-adapter does not own or serve these files directly." "Static HTML/CSS/JS/JSON/images"
        backendSelection = component "ObjectStoreBackendStatusConfig" "Validates and logs the selected object-store backend. The default storage-engine profile/property selects Storage Engine-backed repositories; legacy in-memory use is explicit and test-isolated." "Spring @Configuration"
        clusterNodeRuntimeLifecycle = component "ClusterNodeRuntime lifecycle" "SmartLifecycle composition authority for one fixed-node JVM. It creates one process-session UUID and assembles the voter, replica server/clients, timer-free maintenance tasks, fenced workers, and process-local metrics. It starts control/data services before the independent health calendar and closes after that calendar stops. Committed Ratis state, never lifecycle memory, owns repair/cleanup authority." "Spring SmartLifecycle, Java 21"
        systemHealthCoordinator = component "SystemHealthMaintenanceCoordinator" "Sole process maintenance calendar: one UTC cron executor plus deterministic jitter, one worker and one pending slot, serial bounded tasks, same-executor cycle deadline, overlap/misfire suppression without catch-up, foreground-pressure deferral, CAS-protected completion/failure/shutdown terminalization, cleared next-due state and finite teardown, scheduled-due/success identity, overdue tolerance, and sanitized atomic status. S3/Admin/gRPC requests cannot submit or wake its work." "Spring SmartLifecycle, Reactor, Java 21"
        systemHealthPressure = component "SystemHealthPressure" "Constant-time process-local observation polled only at calendar due or sanitized status reads. It combines the existing active-S3 counter with lock-free active/queued counters from the shared finite filesystem-AIO provider and emits fixed threshold reasons. It owns no request callback, timer, worker, queue, lock, I/O, or maintenance signal." "Java 21 BooleanSupplier, atomic counters"
        systemHealthReadinessContributor = component "SystemHealthAdminReadinessContributor" "Maps only atomic calendar freshness into a bounded AdminReadinessContributor. Required disabled/stopped calendars and overdue unsuccessful due identities are not-ready; a later independently scheduled successful due restores readiness. Probe evaluation performs no filesystem I/O and cannot activate or advance maintenance." "Spring component, Reactor Mono, Java 21"
        systemHealthBackendStatusProvider = component "SystemHealthAdminBackendStatusProvider" "Decorates configured backend evidence with sanitized atomic calendar and registered-task status. Every registered task exists before first run and after each observed page with provider/cursor/backlog/result/budget state; reading status performs no filesystem I/O and cannot activate work." "Spring component, Reactor Mono, Java 21"
        clusterAdminStatusProvider = component "ClusterAdminBackendStatusProvider" "Cluster-profile backend-status adapter. It reads the current consensus maintenance lease and publishes only sanitized time mode, authoritative/earliest/latest instants, selected signer UUIDs, presented count, skew, challenge hash, term/token/deadline/outcome, and aggregate recovery counters. It receives no private key and exposes no leaf, signature, command, process session, workload identity, or filesystem root." "Spring component, Reactor Mono, Java 21"
        systemHealthScrubReportProvider = component "SystemHealthScrubReportProvider" "Single-node read-only Admin provider for the latest atomic bounded scrub summary. It exposes timestamps, policy, counts, cursor presence, stop reason, and sanitized failure categories; reading it performs no filesystem I/O and cannot invoke, queue, signal, or advance scrub." "Spring component, Reactor Mono, Java 21"
      }

      browserFrontend = container "Object Storage Admin Browser Application" "Browser runtime for the independently built Object Storage product composition. The deployed static distribution composes the product-neutral Product Shell with the Object Storage Product Extension and application-owned browser adapters. It calls the Admin Control Plane and, only when a separate endpoint and in-memory signer are configured, the S3 Data Plane for HeadObject diagnostics." "Vue 3, TypeScript, JavaScript, Vue Router, Vite" {
        productApplication = component "Object Storage Admin Application" "Deployable product composition in apps/object-storage-admin. Registers the Object Storage Product Extension, composes its navigation and routes into Product Shell, owns documentation routes, and wires browser/platform adapters through dependency injection." "Vue 3 application"
        productShell = component "Product Shell" "Product-neutral @magrathea/product-shell package. Provides extension contracts and deterministic composition, application/resource-state contracts, localization boundaries, accessible shell components, and semantic theme tokens. It contains no product routes, product data, network access, browser storage, or document mutation." "Vue 3, TypeScript library"
        objectStorageExtension = component "Object Storage Product Extension" "Product-owned @magrathea/object-storage-extension package. Contributes admin screens, routes, navigation, localization, catalog and capacity presentation, unavailable-provider states, and the optional S3 HeadObject diagnostic. It consumes typed clients rather than accessing private storage-engine routes." "Vue 3, TypeScript library"
        browserPlatformAdapters = component "Browser Platform Adapters" "Application-owned adapters for public endpoint metadata, connectivity, locale preference in localStorage, document language/title, navigation focus, and the optional in-memory S3 request signer. Credentials are not read from runtime metadata or browser storage." "Browser APIs, Vue Router"
        adminApiClient = component "Admin API Client" "Typed Object Storage extension adapter for health/readiness, backend status, read-only catalogs, non-persistent policy validation, bucket capacity/quota, and operational report routes. Preserves explicit unavailable and error responses from the Admin Control Plane." "TypeScript Fetch API adapter"
        s3HeadObjectClient = component "S3 HeadObject Client" "Typed, separately configured S3 Data Plane adapter limited to signed HeadObject diagnostics. Rejects Admin and private storage-engine target paths and is absent unless both an endpoint and signer are configured." "TypeScript Fetch API adapter"
        documentationUi = component "Documentation Viewer" "Application-owned routes and components for bundled generated product, architecture, test, API, and ADR documentation." "Vue 3 components"
      }

      adminApiAdapter = container "admin-api-adapter" "Management HTTP adapter that exposes the JSON Admin Control Plane for health/readiness, backend status, read-only catalogs, non-persistent policy validation, capacity/quota, and operational-report availability. Frontend/static documentation assets are handed off to bootstrap-application and served from its classpath static resources." "Spring Boot 4 WebFlux, RouterFunction" {
        adminRouter = component "AdminRouter" "Defines the /admin JSON route families. Catalog and capacity routes use configured storage-engine ports; backend status includes atomic registered health-task evidence from its configured provider; readiness composes finite runtime contributors after required catalogs; the scrub route reads the real bounded summary when configured, while every unmatched operational-report type returns explicit provider-not-configured evidence." "Spring @Configuration, RouterFunction"
      }

      s3ReactiveApiAdapter = container "s3-reactive-api-adapter" "HTTP adapter that exposes the S3-compatible REST API and translates HTTP/XML/binary requests into reactive application use cases." "Spring Boot 4 WebFlux, RouterFunction, Java 21, Jackson XML" {
        bucketOperationsHandler = component "S3BucketOperationsHandler" "Handles bucket lifecycle endpoints: create, delete, head, list, location, versioning and directory-bucket listing." "Java WebFlux handler"
        bucketMetadataHandler = component "S3BucketMetadataHandler" "Handles bucket metadata endpoints such as ACL and tagging." "Java WebFlux handler"
        bucketConfigHandler = component "S3BucketConfigHandler" "Handles bucket configuration endpoints using registry/strategy dispatch pattern: CORS, lifecycle, policy, encryption, logging, website, notification, replication, request payment, ownership controls, public access block, accelerate, analytics, inventory, metrics, intelligent-tiering, ABAC, object lock, bucket metadata configuration, metadata table configuration, inventory table configuration, journal table configuration." "Java WebFlux handler, ConfigHandlerRegistry"
        objectOperationsHandler = component "S3ObjectOperationsHandler" "Handles object operations: put, get, head, delete, copy, multi-delete, rename, torrent, restore, select, and Object Lambda response." "Java WebFlux handler"
        objectMetadataHandler = component "S3ObjectMetadataHandler" "Handles object metadata endpoints such as ACL, tagging, attributes, legal hold, retention, and encryption metadata." "Java WebFlux handler"
        multipartHandler = component "S3MultipartHandler" "Handles multipart upload lifecycle: initiate, upload part/copy, list parts, complete, abort and list uploads. Every mutating route owns one shared foreground try-lease from authority read through terminal response construction." "Java WebFlux handler"
        multipartAccessFence = component "MultipartUploadAccessFence" "Per-upload lock-free CAS states provide shared foreground try-leases and one exclusive cleanup try-lease. Either side fails fast rather than waiting; idle state detaches through a tombstone." "Java 21 atomic CAS"
        multipartPartStore = component "S3MultipartPartStore" "Local non-cluster part bodies plus ordinary schema-1 pre-artifact provenance and timer-free cleanup pages. Provenance binds upload/activity/process/token without creating health work; each regular artifact or provenance removal is charged and empty-directory removal is uncharged." "Java 21, Reactor Mono, filesystem"
        multipartCleanupProvider = component "LocalMultipartUploadCleanupTask" "Calendar-only provider registered through MultipartUploadCleanupSystemTask at order 55. It retains offered durable upload states plus one continuation, applies strict latest-activity expiry, claims aborted authority before deletion, and resumes partial work through an opaque cursor." "Java 21, Reactor Mono, durable cursor"
        multipartOrphanCleanupProvider = component "LocalMultipartOrphanCleanupTask" "Calendar-only provider registered through MultipartOrphanCleanupSystemTask at order 57. It seeks offered provenance plus one continuation, requires a stopped process, unchanged token, strict cutoff, shared fence, and exact state absence, then charges bounded artifact/provenance deletion." "Java 21, Reactor Mono, durable cursor"
        sessionHandler = component "S3SessionHandler" "Handles CreateSession for session management." "Java WebFlux handler"
        s3ProxyRouter = component "S3ProxyRouter" "Entry point RouterFunction: defines all S3 routes and dispatches requests to handlers based on HTTP method, path, query parameters, and headers." "RouterFunction"
        s3CapacityBoundary = component "S3CapacityWebFilter and S3CapacityMetrics" "Fail-fast finite request admission/deadline/body bounds plus an atomic active-request counter. Requests increment/decrement ordinary capacity evidence only; they never call, enqueue, signal, or wake system-health maintenance." "Spring WebFilter, Micrometer, atomic counter"
        securityAuditSink = component "FileS3SecurityAuditSink / S3SecurityAuditCommitSource" "Foreground-owned finite asynchronous hash-chain append. Only after exact byte completion it publishes an immutable source-session/content-generation/file/byte-boundary/tail-hash snapshot through AtomicReference. It never notifies health and grants no rotation or retention authority." "Java 21, Reactor Mono, AsynchronousFileChannel, AtomicReference"
        auditIntegrityProvider = component "FileS3SecurityAuditIntegrityTask / AuditIntegritySystemTask" "Conditional timer-free provider registered at order 67 for configured file audit. It pins one committed prefix, retains one 65536-byte record plus one 256-byte window, binds an opaque cursor to path/source/generation/offset/hash evidence, and maps aggregate failures without append, retention, truncation, audit-record deletion, or repair authority." "Java 21, Reactor Mono, SHA-256, durable filesystem cursor"
        s3WebSupport = component "S3WebSupport" "Shared request predicates, XML parsing, error response helpers, and S3 error serialization." "Java utility"
      }

      reactiveObjectStore = container "reactive-object-store" "Reactive object storage capability for object upload, download, metadata lookup, deletion, multipart workflows, legal hold, retention, torrent, restore, select, Object Lambda, rename, and encryption update using reactive services and domain aggregates." "Java 21 reactive application/domain services" {
        reactiveObjectService = component "ReactiveObjectService" "Reactive application service for object CRUD, metadata lookup, object listing, binary content retrieval, legal hold, retention, torrent, restore, select, Object Lambda, rename, and encryption update." "Spring @Service"
        reactiveMultipartUploadService = component "ReactiveMultipartUploadService" "Reactive application service for multipart upload sessions and part lifecycle." "Spring @Service"
        s3Object = component "S3Object" "Domain aggregate for object identity, bucket id, key, ETag, storage class, content metadata, legal hold, retention, and encryption. Enforces state transitions with withLegalHold/withoutLegalHold, withRetention/withoutRetention, withEncryption/withoutEncryption. Emits ObjectStoreEvent domain events on transitions." "Domain aggregate"
        multipartUpload = component "MultipartUpload" "Domain aggregate for multipart upload state, uploaded parts and completion/abort status. Emits ObjectStoreEvent domain events on transitions." "Domain aggregate"
        s3ObjectRepositoryPort = component "S3ObjectRepository port" "Domain repository port for object metadata and binary content persistence (including legal hold, retention, restore, select data)." "Domain repository interface"
        multipartUploadRepositoryPort = component "MultipartUploadRepository port" "Domain repository port for multipart upload persistence." "Domain repository interface"
        contentBoundary = component "DefaultS3ObjectWrite / DefaultS3ObjectContent" "Application-layer content boundary for carrying Flux<DataBuffer> without leaking reactive types into the domain model." "Java adapter"
      }

      reactiveBucketManagement = container "reactive-bucket-management" "Reactive bucket management capability for bucket lifecycle, metadata, configuration, CORS/versioning, bucket-level operations, ABAC, object lock, metadata configuration, and table configuration." "Java 21 reactive application/domain services" {
        reactiveBucketService = component "ReactiveBucketService" "Reactive application service for bucket lifecycle, versioning, CORS, lifecycle, policy, encryption, logging, website, notification, replication, request payment, ownership controls, public access block, accelerate, analytics, inventory, metrics, intelligent-tiering, ABAC, object lock, bucket metadata configuration, metadata table configuration, inventory table configuration, journal table configuration, and session management." "Spring @Service"
        bucket = component "Bucket" "Domain aggregate root for bucket identity, name, region, storage class, versioning/encryption state and dedicated configuration fields per config type (CorsConfiguration, BucketLifecycleConfiguration, BucketEncryptionConfiguration, BucketLoggingConfiguration, BucketWebsiteConfiguration, BucketNotificationConfiguration, BucketReplicationConfiguration, BucketPolicy, PublicAccessBlockConfiguration, BucketOwnershipControls, BucketRequestPaymentConfiguration, BucketAccelerateConfiguration, plus multi-instance maps for Analytics, Inventory, Metrics, Intelligent-Tiering). Each config feature has a dedicated with*() / without*() method. Emits specific ObjectStoreEvent subtypes per config change (BucketConfigurationChanged with full BucketConfig payload)." "Domain aggregate root"
        bucketRepositoryPort = component "BucketRepository port" "Domain repository port for bucket aggregate persistence (including ABAC, object lock, metadata/table configuration storage)." "Domain repository interface"
      }

      reactiveRepositoryApplication = container "reactive-repository-application" "Command/Query repository interfaces: BucketCommandRepository, BucketQueryRepository, S3ObjectCommandRepository, S3ObjectQueryRepository, MultipartUploadCommandRepository, MultipartUploadQueryRepository." "Java 21 CQS interfaces" {
        bucketCommandRepository = component "BucketCommandRepository" "Write-side repository interface for bucket aggregate persistence." "CQS command interface"
        bucketQueryRepository = component "BucketQueryRepository" "Read-side repository interface for bucket aggregate queries." "CQS query interface"
        s3ObjectCommandRepository = component "S3ObjectCommandRepository" "Write-side repository interface for S3Object aggregate persistence (including legal hold, retention, restore, select data)." "CQS command interface"
        s3ObjectQueryRepository = component "S3ObjectQueryRepository" "Read-side repository interface for S3Object aggregate queries." "CQS query interface"
        multipartUploadCommandRepository = component "MultipartUploadCommandRepository" "Write-side repository interface for MultipartUpload aggregate persistence." "CQS command interface"
        multipartUploadQueryRepository = component "MultipartUploadQueryRepository" "Read-side repository interface for MultipartUpload aggregate queries." "CQS query interface"
        multipartUploadMaintenanceRepository = component "MultipartUploadMaintenanceRepository" "Bounded internal port for canonical seek-after state pages, an atomic strict-cutoff expiry claim, and fail-closed PRESENT/ABSENT/UNREADABLE exact state evidence for provenance-marked cleanup." "Maintenance repository port"
        bucketCapacityAuditRepository = component "BucketCapacityAuditRepository" "Read-only internal port for canonical committed logical-length pages, process epoch/generation identity revalidation, and lock-free per-bucket capacity observations. It exposes no quota or accounting mutation." "Maintenance observation port"
      }

      reactiveInfrastructure = container "reactive-infrastructure" "Reactive in-memory persistence: InMemoryReactiveBucketRepository, InMemoryReactiveS3ObjectRepository, InMemoryReactiveMultipartUploadRepository." "Java 21, Reactor, ConcurrentHashMap" "Database" {
        inMemoryReactiveBucketRepository = component "InMemoryReactiveBucketRepository" "In-memory reactive implementation of BucketCommandRepository and BucketQueryRepository. Stores bucket aggregates in ConcurrentHashMap structures, including session, ABAC, object lock, and metadata/table configuration state." "Spring @Repository"
        inMemoryReactiveS3ObjectRepository = component "InMemoryReactiveS3ObjectRepository" "In-memory reactive implementation of S3ObjectCommandRepository and S3ObjectQueryRepository. Stores object metadata and raw object bytes in ConcurrentHashMap structures, including legal hold, retention, restore, and select request/response state." "Spring @Repository"
        inMemoryReactiveMultipartUploadRepository = component "InMemoryReactiveMultipartUploadRepository" "In-memory reactive implementation of MultipartUploadCommandRepository and MultipartUploadQueryRepository. Internally stores multipart upload sessions in a ConcurrentHashMap structure." "Spring @Repository"
      }

      storageEngine = container "storage-engine" "Storage Engine bounded context: persistence pipeline, virtual devices, storage policies, optional deduplication, erasure coding, content-addressed storage, and manifest management. MINIO_STANDARD is modeled as STANDARD with dedup disabled, EC enabled (4 data / 2 parity), replication factor 1, compression disabled, and encryption disabled by default." "Java 21, domain-driven" {
        storageEngineDomain = component "storage-engine-domain" "Pure domain model: StoragePolicy, EffectiveStoragePolicy, VirtualDevice, DedupNamespace, WorkflowCompatibilityKey, DeviceConfigurationHash, StepPlan, StepExecutionTrace, ChunkPersistenceTrace, ObjectManifest, StorageDevice, DiskSet, and StoredObject aggregate. Zero framework dependencies. MINIO_STANDARD semantics are STANDARD with dedup disabled, EC enabled (4 data / 2 parity), replication factor 1, compression disabled, and encryption disabled by default." "Java 21 domain"
        storageEngineReactiveRepositoryApplication = component "storage-engine-reactive-repository-application" "Reactive ports, catalogs, and repository interfaces used by the Storage Engine application: StoragePolicyCatalog, StorageDeviceCatalog, DiskSetCatalog, StoredObjectRepository, ObjectManifestRepository, ContentAddressIndex, DataTransformPort, AlterationPort, ChunkStorePort, and ECOutcome. SHA-256 checksums are computed directly inside pipeline/filesystem components without a dedicated checksum abstraction." "Java 21 CQS/port interfaces"
        storageEngineReactiveApplication = component "storage-engine-reactive-application" "Reactive orchestration and use cases: ReactiveStorageOrchestrator, Chunker, and ApplicationChunkPayload coordinate domain planning with repository/catalog/adapter ports." "Spring @Service, Reactor"
        storageEngineReactiveInfrastructure = component "storage-engine-reactive-infrastructure" "Filesystem and YAML adapters/configuration: storage cluster/nodes, manifests, stored objects, catalogs, transform/EC/replication adapters, timer-free integrity scrub pages, and the shared finite BoundedFilesystemAsyncIoExecutor. The executor remains only the asynchronous-channel provider and publishes lock-free active/queued counters. Direct SHA-256 covers final persisted representations under record/byte/deadline/pressure bounds. MINIO_STANDARD YAML enables EC (4 data / 2 parity) and disables dedup; the filesystem mapping does not assign erasure-coded shards to distinct physical failure domains." "Java 21, Reactor, YAML"
        storageDeviceCatalog = component "YamlStorageDeviceCatalog" "Immutable startup snapshot sorted by stable device ID. Its findPageAfter port seeks canonically and emits only a caller-declared finite page; configured path, health, capacity, and eligibility remain authority." "Java 21, Reactor Flux, YAML"
        storageDeviceHealthProvider = component "FileSystemStorageDeviceHealthTask / StorageDeviceHealthSystemTask" "Timer-free read-only provider registered at order 65. It retains offered records plus one continuation, observes declared health and current filesystem facts, durably publishes an opaque cursor, and maps only aggregate counters/cursor/sanitized outcome to task status. It cannot create a configured device path or mutate authority." "Java 21, Reactor Mono, durable filesystem cursor"
        certificateHealthProvider = component "ClusterCertificateHealthCatalog / FileSystemCertificateHealthTask / CertificateHealthSystemTask" "Cluster-only timer-free provider registered at order 65. It maps four configured public control/data leaf/trust roles, pages with record/byte/one-mebibyte bounds, binds the opaque cursor to role/path configuration, parses X.509 temporal validity, receives no key path, and maps aggregate evidence without PKI or listener mutation." "Java 21, Reactor Mono, X.509, durable filesystem cursor"
        bucketCapacityStore = component "FileSystemBucketCapacityStore" "Foreground quota/admission ledger plus immutable lock-free maintenance snapshots. References reconstruct used bytes on startup; atomic observations track reservation, quota, rejection, and commit state. A separate canonical configured-capacity projection publishes process epoch/generation without making maintenance acquire the foreground monitor or receive mutation authority." "Java 21, filesystem ledger, AtomicReference"
        capacityAuditProvider = component "LocalBucketCapacityAuditTask / BucketCapacityAuditSystemTask" "Timer-free read-only provider registered at order 60. It retains offered canonical references plus one lookahead and one-bucket accumulator, fences cursors/findings by process epoch and logical generation, and maps only aggregate drift evidence." "Java 21, Reactor Mono, durable filesystem cursor"
        configuredEmptyCapacityAuditProvider = component "LocalConfiguredEmptyBucketCapacityAuditTask / ConfiguredEmptyBucketCapacityAuditSystemTask" "Timer-free read-only provider registered at order 61. It pages durable capacity-ledger entries canonically, performs one O(1) restart-rebuilt reference-membership lookup per bucket, fences its cursor/findings by both source identities, and maps only aggregate non-mutating drift evidence." "Java 21, Reactor Mono, ConcurrentHashMap, durable filesystem cursor"
        metricsRegistryHealthProvider = component "MicrometerStorageEventListener / StorageObservabilityRegistrySource / MetricsRegistryHealthSystemTask" "Foreground metrics admit at most 256 timer and 256 counter identities, then reuse two fixed overflow instruments while publishing count-only atomic evidence. The conditional timer-free order-68 task reads one source only on calendar due and has no registry enumeration, eviction, deletion, export, cursor, or request callback authority." "Java 21, Micrometer, Reactor Mono, AtomicReference"
        traceRetentionHealthProvider = component "OpenTelemetryStorageEventListener / StorageTraceRetentionSource / TraceRetentionHealthSystemTask" "Foreground tracing retains at most 256 request parents across events. Starts at capacity retain no correlation/parent and later stages finish standalone; terminal events release admitted slots. The conditional timer-free order-69 task reads one count-only source only on calendar due and has no tracer, span, SDK processor/sampler, exporter, expiry, cursor, or request callback authority." "Java 21, OpenTelemetry API, Reactor Mono, AtomicReference"
        spanRecorderHealthProvider = component "InMemoryStorageSpanRecorder / StorageSpanRecorderRetentionSource / SpanRecorderHealthSystemTask" "Disabled-by-default property activation creates an optional recorder retaining the first 256 immutable completed spans; later offers are counted and dropped without eviction. The timer-free order-66 task receives a separate payload-blind count source only on calendar due and has no recorder, span, mutation, cursor, or request callback authority." "Java 21, Reactor Mono, AtomicReference, Spring conditional configuration"
        storageEngineRepositoryAdapter = component "object-store-reactive-repository-storage-engine-infrastructure" "Anti-Corruption Layer + adapter: implements Object Store repository interfaces using the Storage Engine backend. Local garbage collection reads atomic publication state, durable latest-reference liveness, and a finite per-generation CAS ManifestAccessFence; capacity audit reads an ordered current-reference snapshot plus a restart-rebuilt bucket-count hash index with active-mutation/generation fencing; foreground readers and retirement use no namespace/process lock." "Spring @Repository, Reactor, atomic fences"
      }

      clusterNode = container "Cluster Node Runtime" "Fixed A/B/C voter/storage runtime for authoritative whole-object and bounded EC behavior. Each JVM co-locates one Ratis voter, one replica data server, timer-free discovery/repair/healing/cleanup tasks, and fenced workers. One bootstrap-owned health calendar supplies cadence and one maintenance bulkhead; S3 requests never signal maintenance. Ratis owns durable repair/cleanup identity, lifecycle, claims, results, and snapshot recovery; payload remains on direct replica/filesystem paths. It exposes no separate object API and still excludes dynamic membership and broad production-scale healing/cleanup." "Java 21, Apache Ratis 3.2.2, grpc-java 1.82.2, protobuf 3.25.8, mTLS" {
        tags "FixedClusterRuntime"
        storageEngineClusterApplication = component "storage-engine-cluster-application" "Transport-neutral CreateBucket and whole-object write/read coordination, pure storage placement, authoritative metadata and local-artifact ports, acknowledgement fencing, replica-transfer/read ports, and bounded repair use cases. Reactor-facing where needed; contains no Ratis, protobuf, generated-stub, or gRPC types." "Java 21 application module"
        clusterProtocol = component "cluster-protocol" "Versioned internal protobuf contracts and generated messages/stubs for health, status-only immutable-artifact probing, signed maintenance-time attestation, stage, and repair-read transfer. It contains no S3 facade, Spring application behavior, storage-policy decisions, or domain logic." "protobuf/protoc 3.25.8 module"
        clusterControlRatisInfrastructure = component "cluster-control-ratis-infrastructure" "Deterministic Ratis state machine and adapter for bucket/object references, finite non-renewable maintenance page leases, command-bound fixed-voter signed-time verification, explicit expired-token recovery, canonical repair jobs, lifecycle transitions, command replay, process-session/term/token/claim-generation fences, and generation obsolescence. It uses a fixed A/B/C bootstrap manifest, stable UUID identity recovery, persisted log/snapshots, and identity-bound control mTLS. Snapshot version 2 persists repair state and migrates version 1; schema 9 additionally persists current maintenance authority and exact command replays. The state machine performs no clock, filesystem, RPC, or replica-network side effect; dynamic membership is outside its fixed-node control scope." "Apache Ratis 3.2.2, ratis-grpc"
        clusterDataGrpcInfrastructure = component "cluster-data-grpc-infrastructure" "Independent replica gRPC server/clients and filesystem artifact adapter: peer identity checks, bounded 64 KiB manual-flow-control reads, finite one-worker/16-queue status-only probes, deadline-bounded UUID-bound-mTLS time attestation, deadlines/cancellation, token-specific repair staging, incremental length/SHA-256 verification, file fsync, atomic replacement, and strict parent-directory fsync. AttestTime signs one challenge and executes no maintenance or object operation." "grpc-java 1.82.2, grpc-netty-shaded"
        maintenanceTimeAuthority = component "Signed Maintenance-time Authority" "ADR 0103 adapters for fixed A/B/C Acquire/RecoverExpired time. MaintenanceTimeProofSource obtains one local and up to two remote mounted-control-certificate attestations; X509MaintenanceTimeProofVerifier deterministically checks common trust, signed-observation validity, URI UUID, fixed membership, challenge, uniqueness, signature, coherent two-of-three majority, and one-second skew, then selects the earliest time without a state-machine clock. Raw proof stays internal; Admin receives sanitized summary only." "Java 21, X.509, Reactor, grpc-java" {
          tags "FixedClusterRuntime"
        }
        discoveryLeaseCoordinator = component "ClusterDiscoveryLeaseCoordinator" "Timer-free application service that acquires and completes finite whole-replica page authority. It binds due identity, stable owner UUID, process session, hard non-renewable deadline, actual committed Ratis term, monotonic token, and signed fixed-voter time proof for Acquire/RecoverExpired. A higher term replaces old authority; after expiry, ordinary acquisition is refused and only explicit exact-token recovery by the same owner/session for a later due identity can continue. Stale ensure/completion and untrusted time fail closed." "Java 21, Reactor" {
          tags "FixedClusterRuntime"
        }
        wholeReplicaDiscoveryTask = component "ClusterAntiEntropyTask" "Timer-free bounded whole-replica discovery. The process calendar invokes it only after leader-ready admission and finite consensus lease acquisition; it pages current references, serially probes every named local/remote target, and delegates missing/corrupt targets under the active term/token. Followers skip without scanning; the cursor is process-local and safely repeats after restart or leader change." "Java 21, Reactor" {
          tags "FixedClusterRuntime"
        }
        repairCoordinator = component "ClusterRepairCoordinator" "Timer-free maintenance use case. A calendar discovery task uses it to ensure or re-evaluate canonical current-generation repair authority. S3 GET never invokes it: missing bytes return ServiceUnavailable and corruption remains a failed response until a later cycle." "Java 21, Reactor" {
          tags "FixedClusterRuntime"
        }
        repairDispatchTask = component "ClusterRepairDispatchTask" "Timer-free bounded target-local dispatcher. When invoked by the one health calendar, it queries committed READY, due RETRY_WAIT, and expired CLAIMED jobs, processes at most 16 sequentially on the calendar-owned maintenance scheduler, and owns no durable queue, timer, subscription, or repair truth." "Java 21, Reactor" {
          tags "FixedClusterRuntime"
        }
        repairWorker = component "ClusterRepairWorker" "Fenced executor. It claims with the stable node UUID and one process-session UUID, rechecks the exact committed generation, probes the target, tries different named replicas, receives bounded direct gRPC frames into claim-token staging, verifies and durably publishes exact bytes, then proposes idempotent success, retry, blocked, or obsolete state. A later claim treats an already-valid target as success; stale tokens cannot change consensus state." "Java 21, Reactor" {
          tags "FixedClusterRuntime"
        }

        futureClusteredObjectSemantics = component "Excluded clustered object semantics" "The fixed A/B/C cluster scope excludes clustered multipart and conditional/versioned writes. It also excludes clustered multipart state and part transfer, S3 versioning, and chunked-object transfer; single-node behavior does not provide these clustered semantics." "Excluded cluster application scope" {
          tags "ExcludedScope"
        }
        futureErasureCodedTransfer = component "Excluded erasure-coded transfer" "Outside the fixed whole-object replication scope: data/parity shard encoding and transfer, policy-specific acknowledgement thresholds, and shard reconstruction. The N=3/W=2 data path replicates whole objects and does not perform erasure coding." "Excluded cluster data-plane scope" {
          tags "ExcludedScope"
        }
        futureMembershipLifecycle = component "Excluded dynamic membership lifecycle" "Outside static A/B/C bootstrap: consensus-controlled admission, catch-up, promotion, demotion, replacement, removal, fencing, certificate lifecycle, and rolling compatibility. The fixed manifest has no membership-mutation operation." "Excluded control-plane scope" {
          tags "ExcludedScope"
        }
        deferredRepairAdjacentOperations = component "Excluded repair-adjacent operations" "Outside bounded current-generation repair: prepared-artifact intents, broad orphan cleanup, general rebalance execution, and production-scale anti-entropy. The calendar tasks reconcile only their declared committed local-target obligations." "Excluded cluster operations scope" {
          tags "ExcludedScope"
        }
        futurePartitionResilience = component "Excluded broader partition handling" "Outside the one-node-stop flow: asymmetric partitions, delayed or reordered messages, split control/data paths, stale leaders, duplicate identities, and repeated coordinator changes. The runtime flow assumes the surviving peers remain mutually reachable." "Excluded cluster resilience scope" {
          tags "ExcludedScope"
        }
      }
    }

    deploymentEnvironment "Fixed Three-Node Runtime" {
      deploymentNode "Independent failure domains" "Nodes A, B, and C occupy independent failure domains. Each JVM co-locates its SmartLifecycle runtime and timer-free health tasks with its Ratis voter and replica data server; one process calendar invokes them through one maintenance worker. Consensus owns durable job state; direct mTLS gRPC and token-specific filesystem staging own payload side effects. The topology excludes dynamic membership and production certificate lifecycle." "Deployment infrastructure" {
        tags "FixedClusterRuntime"
        deploymentNode "Node A JVM" "One fixed JVM hosts the S3 composition, ClusterNodeRuntime lifecycle, one Ratis voter, one replica server/client set, timer-free discovery/target tasks, and fenced workers. The process calendar starts after control/data services and stops before them; only a leader-ready node performs global discovery, and no process-local queue overrides committed repair state." "Java 21 JVM" {
          tags "FixedClusterRuntime"
          containerInstance magrathea.bootstrapApplication
          containerInstance magrathea.s3ReactiveApiAdapter
          containerInstance magrathea.storageEngine
          containerInstance magrathea.clusterNode
        }
        deploymentNode "Node B JVM" "One fixed JVM and a missing/corrupt repair target. Its one process calendar invokes timer-free target-local tasks; fenced workers use committed claims and a process-session UUID, while a different named replica transfers directly into token-specific staging." "Java 21 JVM" {
          tags "FixedClusterRuntime"
          containerInstance magrathea.bootstrapApplication
          containerInstance magrathea.s3ReactiveApiAdapter
          containerInstance magrathea.storageEngine
          containerInstance magrathea.clusterNode
        }
        deploymentNode "Node C JVM" "One fixed JVM and a repair source for B. Its replica server streams current-reference bytes over the direct mTLS data path; its co-located timer-free tasks execute only authority targeted at C." "Java 21 JVM" {
          tags "FixedClusterRuntime"
          containerInstance magrathea.bootstrapApplication
          containerInstance magrathea.s3ReactiveApiAdapter
          containerInstance magrathea.storageEngine
          containerInstance magrathea.clusterNode
        }
      }
    }

    deploymentEnvironment "Fixed Three-Node Acceptance" {
      deploymentNode "Isolated acceptance environment" "Fixed A/B/C run as real child JVM processes with separate roots, ephemeral test-local CA material, per-node certificates, and test-only trust stores. The fixtures exercise mTLS locally and exclude production certificate enrollment, custody, rotation, revocation, and fleet-wide lifecycle authority; focused process-local mounted-file temporal observation is modeled separately." "Isolated real-process test environment" {
        tags "FixedClusterRuntime"
        deploymentNode "Acceptance node A" "Initial S3 coordinator and co-located voter/storage node; stopped after successful CreateBucket and whole-object PUT." "Java 21 child JVM" {
          tags "FixedClusterRuntime"
          containerInstance magrathea.bootstrapApplication
          containerInstance magrathea.s3ReactiveApiAdapter
          containerInstance magrathea.storageEngine
          containerInstance magrathea.clusterNode
        }
        deploymentNode "Acceptance node B" "Surviving S3 endpoint and co-located voter/storage node used for exact-byte GET and post-restart recovery." "Java 21 child JVM" {
          tags "FixedClusterRuntime"
          containerInstance magrathea.bootstrapApplication
          containerInstance magrathea.s3ReactiveApiAdapter
          containerInstance magrathea.storageEngine
          containerInstance magrathea.clusterNode
        }
        deploymentNode "Acceptance node C" "Surviving co-located voter/storage node that retains control quorum with B and recovers persisted state after complete restart." "Java 21 child JVM" {
          tags "FixedClusterRuntime"
          containerInstance magrathea.bootstrapApplication
          containerInstance magrathea.s3ReactiveApiAdapter
          containerInstance magrathea.storageEngine
          containerInstance magrathea.clusterNode
        }
      }
    }

    administrator -> magrathea "Uses admin UI, generated documentation, and management API" "HTTP/JSON"
    administrator -> magrathea.bootstrapApplication.adminServerConfig "Loads bundled admin UI and generated documentation on the admin port" "HTTP"
    administrator -> magrathea.browserFrontend.productApplication "Uses the Object Storage administration experience" "Browser interaction"
    administrator -> magrathea.adminApiAdapter.adminRouter "Calls admin management endpoints" "HTTP/JSON"

    magrathea.bootstrapApplication.magratheaApplication -> magrathea.s3ReactiveApiAdapter.s3ProxyRouter "Bootstraps S3 API routes on the main WebFlux server" "Spring Boot auto-configuration"
    magrathea.bootstrapApplication.magratheaApplication -> magrathea.bootstrapApplication.clusterNodeRuntimeLifecycle "Creates the fixed-node SmartLifecycle composition only for the storage-engine plus cluster profiles" "Spring bean lifecycle"
    magrathea.bootstrapApplication.clusterNodeRuntimeLifecycle -> magrathea.clusterNode.clusterControlRatisInfrastructure "Starts and stops one embedded voter and its persisted control state" "SmartLifecycle"
    magrathea.bootstrapApplication.clusterNodeRuntimeLifecycle -> magrathea.clusterNode.clusterDataGrpcInfrastructure "Starts the replica server, owns peer clients, and closes data transport after the health calendar stops" "SmartLifecycle"
    magrathea.bootstrapApplication.clusterNodeRuntimeLifecycle -> magrathea.clusterNode.discoveryLeaseCoordinator "Assembles finite consensus page authority with stable node/process identity" "In-process composition"
    magrathea.bootstrapApplication.clusterNodeRuntimeLifecycle -> magrathea.clusterNode.maintenanceTimeAuthority "Assembles mounted control-key signers, bounded proof collection, and deterministic trust verification" "In-process composition"
    magrathea.clusterNode.discoveryLeaseCoordinator -> magrathea.clusterNode.maintenanceTimeAuthority "Requests one canonical proof only for calendar-owned Acquire/RecoverExpired" "MaintenanceTimeProofSource"
    magrathea.clusterNode.maintenanceTimeAuthority -> magrathea.clusterNode.clusterDataGrpcInfrastructure "Signs locally and collects remote fixed-voter observations over deadline-bounded UUID-bound mTLS AttestTime" "Internal protobuf/gRPC"
    magrathea.clusterNode.maintenanceTimeAuthority -> magrathea.clusterNode.clusterControlRatisInfrastructure "Supplies deterministic X.509 proof verification with no state-machine clock" "In-process control adapter"
    magrathea.bootstrapApplication.clusterNodeRuntimeLifecycle -> magrathea.clusterNode.wholeReplicaDiscoveryTask "Assembles leader-scoped timer-free discovery with local and remote probe ports" "In-process composition"
    magrathea.bootstrapApplication.clusterNodeRuntimeLifecycle -> magrathea.clusterNode.repairCoordinator "Assembles the maintenance-only repair authority use case with process-local metrics" "In-process composition"
    magrathea.bootstrapApplication.clusterNodeRuntimeLifecycle -> magrathea.clusterNode.repairDispatchTask "Assembles a timer-free bounded dispatch task" "In-process composition"
    magrathea.bootstrapApplication.magratheaApplication -> magrathea.bootstrapApplication.systemHealthCoordinator "Creates the sole process calendar after storage and cluster runtime composition" "Spring SmartLifecycle"
    magrathea.bootstrapApplication.magratheaApplication -> magrathea.bootstrapApplication.systemHealthPressure "Composes atomic request and shared-filesystem pressure observation without a listener" "Spring configuration"
    magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.bootstrapApplication.systemHealthCoordinator "Owns real cron and hard deadline on one timer, skips overlap without catch-up, and terminalizes lifecycle stop once" "Scheduled executor, Reactor, atomic CAS"
    magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.bootstrapApplication.systemHealthPressure "Polls fixed threshold reasons only at due/status observation; pressure skips before task activation" "Constant-time Java call"
    magrathea.bootstrapApplication.systemHealthPressure -> magrathea.s3ReactiveApiAdapter.s3CapacityBoundary "Reads the existing atomic active-request count without request signaling" "Atomic counter read"
    magrathea.bootstrapApplication.systemHealthPressure -> magrathea.storageEngine.storageEngineReactiveInfrastructure "Reads lock-free active/queued counters from the shared finite asynchronous-channel provider" "Atomic counter read"
    magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.discoveryLeaseCoordinator "Acquires, explicitly recovers after hard timeout, and completes finite page authority after leader-ready admission" "In-process Reactor calls"
    magrathea.clusterNode.discoveryLeaseCoordinator -> magrathea.clusterNode.clusterControlRatisInfrastructure "Commits signed due/session/actual-term/token authority, higher-term replacement, explicit expired-token recovery, completion, and exact replay" "Transport-neutral maintenance control port"
    magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.wholeReplicaDiscoveryTask "Invokes one page only under the acquired consensus fence; followers skip" "In-process Reactor calls"
    magrathea.clusterNode.wholeReplicaDiscoveryTask -> magrathea.clusterNode.clusterControlRatisInfrastructure "Reads one bounded canonical page under the active lease" "Transport-neutral control ports"
    magrathea.clusterNode.wholeReplicaDiscoveryTask -> magrathea.clusterNode.clusterDataGrpcInfrastructure "Probes named remote immutable artifacts over finite UUID-bound mTLS without payload return" "Transport-neutral artifact-probe port"
    magrathea.clusterNode.wholeReplicaDiscoveryTask -> magrathea.clusterNode.repairCoordinator "Delegates only observed missing/corrupt named targets" "In-process Reactor calls"
    magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.repairCoordinator "Calendar discovery reaches canonical repair ensure through the timer-free task; requests have no relationship" "In-process Reactor calls"
    magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.repairDispatchTask "Invokes one bounded target-local repair page on the maintenance worker" "In-process Reactor calls"
    magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.storageEngineRepositoryAdapter "Invokes one timer-free bounded local-GC page under atomic publication/liveness/CAS reader fences" "In-process Reactor calls"
    magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.storageEngineReactiveInfrastructure "Invokes restart-resumable integrity-scrub pages on the maintenance worker" "In-process calls"
    magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.storageDeviceHealthProvider "Invokes one canonical bounded read-only device-health page with remaining quota" "In-process Reactor calls"
    magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.certificateHealthProvider "Invokes one canonical bounded public-certificate page with remaining record/byte quota" "In-process Reactor calls"
    magrathea.storageEngine.certificateHealthProvider -> magrathea.clusterNode.clusterControlRatisInfrastructure "Reads configured public control leaf/trust files without changing control authority" "Bounded filesystem observation"
    magrathea.storageEngine.certificateHealthProvider -> magrathea.clusterNode.clusterDataGrpcInfrastructure "Reads configured public replica-data leaf/trust files without changing transport authority" "Bounded filesystem observation"
    magrathea.s3ReactiveApiAdapter.securityAuditSink -> magrathea.s3ReactiveApiAdapter.securityAuditSink "Serializes mandatory foreground records and atomically publishes a commit snapshot only after exact completion" "Finite asynchronous append"
    magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.s3ReactiveApiAdapter.auditIntegrityProvider "Invokes one timer-free pinned audit-prefix page with remaining record/byte quota" "In-process Reactor calls"
    magrathea.s3ReactiveApiAdapter.auditIntegrityProvider -> magrathea.s3ReactiveApiAdapter.securityAuditSink "Reads a lock-free commit snapshot and its bounded local file prefix without taking the append monitor" "Atomic snapshot and bounded filesystem read"
    magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.s3ReactiveApiAdapter.multipartCleanupProvider "Invokes one timer-free local multipart-expiry page with remaining records/deletions" "In-process Reactor calls"
    magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.s3ReactiveApiAdapter.multipartOrphanCleanupProvider "Invokes one timer-free provenance-marked orphan page with remaining records/deletions" "In-process Reactor calls"
    magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.capacityAuditProvider "Invokes one timer-free referenced-bucket audit page with remaining records" "In-process Reactor calls"
    magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.configuredEmptyCapacityAuditProvider "Invokes one timer-free configured-empty audit page with remaining records" "In-process Reactor calls"
    magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.metricsRegistryHealthProvider "Reads one immutable aggregate metrics-registry source only at calendar due" "In-process Reactor calls"
    magrathea.storageEngine.storageEngineReactiveApplication -> magrathea.storageEngine.metricsRegistryHealthProvider "Publishes safe storage stage measurements without a maintenance signal" "StorageEvent listener call"
    magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.traceRetentionHealthProvider "Reads one immutable aggregate request-parent retention source only at calendar due" "In-process Reactor calls"
    magrathea.storageEngine.storageEngineReactiveApplication -> magrathea.storageEngine.traceRetentionHealthProvider "Publishes safe stage lifecycle events and releases exact terminal parents without a maintenance signal" "StorageEvent listener call"
    magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.spanRecorderHealthProvider "Reads one separate payload-blind recorder-retention source only at calendar due when explicitly enabled" "In-process Reactor calls"
    magrathea.storageEngine.storageEngineReactiveApplication -> magrathea.storageEngine.spanRecorderHealthProvider "Offers completed safe spans to the optional finite recorder without a maintenance signal" "StorageEvent listener call"
    magrathea.storageEngine.capacityAuditProvider -> magrathea.reactiveRepositoryApplication.bucketCapacityAuditRepository "Seeks canonical logical lengths and revalidates epoch/generation around lock-free observation" "Capacity audit observation port"
    magrathea.storageEngine.capacityAuditProvider -> magrathea.storageEngine.bucketCapacityStore "Reads immutable capacity evidence through the observation port without mutation" "Atomic snapshot read"
    magrathea.storageEngine.configuredEmptyCapacityAuditProvider -> magrathea.storageEngine.bucketCapacityStore "Seeks canonical durable ledger entries and revalidates configured epoch/generation without mutation" "Configured capacity observation port"
    magrathea.storageEngine.bucketCapacityStore -> magrathea.storageEngine.bucketCapacityStore "Foreground capacity operations atomically replace immutable observations; durable configured-capacity mutations also advance configured generation without a maintenance signal" "Foreground capacity mutation"
    magrathea.storageEngine.configuredEmptyCapacityAuditProvider -> magrathea.reactiveRepositoryApplication.bucketCapacityAuditRepository "Performs one O(1) committed-reference membership lookup and revalidates reference identity per bucket" "Capacity audit observation port"
    magrathea.reactiveRepositoryApplication.bucketCapacityAuditRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "Implemented by the current-reference snapshot and bucket-count index adapter" "Implements"
    magrathea.storageEngine.storageEngineRepositoryAdapter -> magrathea.storageEngine.bucketCapacityStore "Reads immutable per-bucket capacity observation without mutation" "Atomic snapshot read"
    magrathea.storageEngine.storageEngineRepositoryAdapter -> magrathea.storageEngine.storageEngineRepositoryAdapter "Publishes logical reference changes, updates the bucket-count hash index, and advances process-local audit generation" "Atomic reference publication and generation counters"
    magrathea.s3ReactiveApiAdapter.multipartHandler -> magrathea.s3ReactiveApiAdapter.multipartAccessFence "Try-acquires shared foreground admission for every mutating multipart route" "Atomic CAS try-lease"
    magrathea.s3ReactiveApiAdapter.multipartHandler -> magrathea.s3ReactiveApiAdapter.multipartPartStore "Persists pre-artifact provenance, reads bodies, and foreground-deletes local parts" "Reactive filesystem calls"
    magrathea.s3ReactiveApiAdapter.multipartCleanupProvider -> magrathea.s3ReactiveApiAdapter.multipartAccessFence "Try-acquires exclusive cleanup admission without waiting" "Atomic CAS try-lease"
    magrathea.s3ReactiveApiAdapter.multipartCleanupProvider -> magrathea.reactiveRepositoryApplication.multipartUploadMaintenanceRepository "Seeks bounded state and atomically claims strict-cutoff expiry" "Multipart maintenance port"
    magrathea.s3ReactiveApiAdapter.multipartCleanupProvider -> magrathea.s3ReactiveApiAdapter.multipartPartStore "Deletes at most the remaining regular-file budget after terminal claim" "Reactive filesystem calls"
    magrathea.s3ReactiveApiAdapter.multipartOrphanCleanupProvider -> magrathea.s3ReactiveApiAdapter.multipartAccessFence "Try-acquires exclusive cleanup admission without waiting" "Atomic CAS try-lease"
    magrathea.s3ReactiveApiAdapter.multipartOrphanCleanupProvider -> magrathea.reactiveRepositoryApplication.multipartUploadMaintenanceRepository "Requires exact ABSENT state; PRESENT or UNREADABLE preserves bytes" "Multipart maintenance port"
    magrathea.s3ReactiveApiAdapter.multipartOrphanCleanupProvider -> magrathea.s3ReactiveApiAdapter.multipartPartStore "Seeks canonical provenance and charges bounded artifact/provenance deletion" "Reactive filesystem calls"
    magrathea.reactiveRepositoryApplication.multipartUploadMaintenanceRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "Implemented by ordered durable multipart state" "Implements"
    magrathea.storageEngine.storageDeviceHealthProvider -> magrathea.storageEngine.storageDeviceCatalog "Seeks after the opaque cursor for offered records plus one continuation entry" "StorageDeviceCatalog reactive port"
    magrathea.storageEngine.storageEngineReactiveInfrastructure -> magrathea.storageEngine.storageDeviceCatalog "Implements the immutable sorted YAML adapter" "Java implementation"
    magrathea.bootstrapApplication.magratheaApplication -> magrathea.reactiveObjectStore.reactiveObjectService "Component-scans object-store services" "Spring component scan"
    magrathea.bootstrapApplication.magratheaApplication -> magrathea.reactiveBucketManagement.reactiveBucketService "Component-scans bucket-management services" "Spring component scan"
    magrathea.bootstrapApplication.adminServerConfig -> magrathea.adminApiAdapter.adminRouter "Mounts admin API routes on the admin server" "RouterFunction"
    magrathea.bootstrapApplication.adminServerConfig -> magrathea.bootstrapApplication.staticResources "Serves copied UI, documentation, and report assets from the bootstrap classpath" "ClassPathResource"
    magrathea.bootstrapApplication.staticResources -> magrathea.browserFrontend.productApplication "Delivers the built Object Storage Admin distribution and bundled documentation" "HTTP static assets"
    magrathea.bootstrapApplication.backendSelection -> magrathea.reactiveInfrastructure "Selects legacy in-memory repositories only under explicit test isolation" "Spring profiles/properties"
    magrathea.bootstrapApplication.backendSelection -> magrathea.storageEngine.storageEngineRepositoryAdapter "Selects Storage Engine-backed repositories for the default storage-engine profile" "Spring profiles/properties"
    magrathea.adminApiAdapter.adminRouter -> magrathea.storageEngine.storageEngineDomain "Uses storage policy value objects for admin request mapping" "Java calls"
    magrathea.adminApiAdapter.adminRouter -> magrathea.storageEngine.storageEngineReactiveRepositoryApplication "Reads configured policy, device, disk-set, and bucket-capacity ports; reports unavailable when required ports are absent" "Reactive port interfaces"
    magrathea.adminApiAdapter.adminRouter -> magrathea.bootstrapApplication.systemHealthReadinessContributor "Composes atomic calendar freshness into public readiness; the request cannot activate work" "AdminReadinessContributor"
    magrathea.bootstrapApplication.systemHealthReadinessContributor -> magrathea.bootstrapApplication.systemHealthCoordinator "Reads sanitized process-local due/success/policy state only" "Java calls"
    magrathea.adminApiAdapter.adminRouter -> magrathea.bootstrapApplication.systemHealthBackendStatusProvider "Reads sanitized calendar and registered-task evidence" "AdminBackendStatusProvider"
    magrathea.bootstrapApplication.systemHealthBackendStatusProvider -> magrathea.bootstrapApplication.clusterAdminStatusProvider "Decorates configured cluster backend evidence without activating work" "AdminBackendStatusProvider"
    magrathea.bootstrapApplication.clusterAdminStatusProvider -> magrathea.clusterNode.clusterControlRatisInfrastructure "Reads sanitized consensus lease/time evidence only" "In-process control/status port"
    magrathea.bootstrapApplication.systemHealthBackendStatusProvider -> magrathea.bootstrapApplication.systemHealthCoordinator "Reads constant/atomic provider, cursor, result, and budget state only" "Java calls"
    magrathea.adminApiAdapter.adminRouter -> magrathea.bootstrapApplication.systemHealthScrubReportProvider "Reads the latest sanitized scrub summary; the request cannot activate work" "AdminOperationalReportProvider"
    magrathea.bootstrapApplication.systemHealthScrubReportProvider -> magrathea.storageEngine.storageEngineReactiveInfrastructure "Reads process-local atomic summary and cursor-presence state only" "Java calls"

    magrathea.browserFrontend.productApplication -> magrathea.browserFrontend.productShell "Composes the accessible product frame and extension contracts" "TypeScript/Vue imports"
    magrathea.browserFrontend.productApplication -> magrathea.browserFrontend.objectStorageExtension "Registers Object Storage routes, navigation, localization, and screens" "ProductExtension contract"
    magrathea.browserFrontend.productApplication -> magrathea.browserFrontend.browserPlatformAdapters "Uses application-owned browser effects and runtime configuration" "TypeScript calls"
    magrathea.browserFrontend.productApplication -> magrathea.browserFrontend.documentationUi "Registers bundled documentation routes" "Vue Router"
    magrathea.browserFrontend.objectStorageExtension -> magrathea.browserFrontend.productShell "Uses ProductExtension contracts and shell presentation primitives" "TypeScript/Vue imports"
    magrathea.browserFrontend.objectStorageExtension -> magrathea.browserFrontend.adminApiClient "Uses the injected Admin Control Plane port" "Typed client interface"
    magrathea.browserFrontend.objectStorageExtension -> magrathea.browserFrontend.s3HeadObjectClient "Uses the optional injected S3 diagnostic port" "Typed client interface"
    magrathea.browserFrontend.browserPlatformAdapters -> magrathea.browserFrontend.adminApiClient "Configures endpoint, connectivity, and timeout behavior" "Dependency injection"
    magrathea.browserFrontend.browserPlatformAdapters -> magrathea.browserFrontend.s3HeadObjectClient "Configures the separate endpoint and in-memory signer only when supplied" "Dependency injection"
    magrathea.browserFrontend.adminApiClient -> magrathea.adminApiAdapter.adminRouter "Calls Admin Control Plane routes" "HTTP/JSON"
    magrathea.browserFrontend.s3HeadObjectClient -> magrathea.s3ReactiveApiAdapter.objectOperationsHandler "Optionally sends a signed HeadObject diagnostic to the separately configured S3 Data Plane" "HTTP HEAD"

    user -> magrathea.s3ReactiveApiAdapter.s3CapacityBoundary "Every S3 request crosses finite admission, body, and deadline controls" "HTTP/WebFlux filter"
    magrathea.s3ReactiveApiAdapter.s3CapacityBoundary -> magrathea.s3ReactiveApiAdapter.s3ProxyRouter "Admits the request and exposes only ordinary atomic capacity evidence" "WebFilterChain"
    user -> magrathea.s3ReactiveApiAdapter.bucketOperationsHandler "Sends S3 bucket operations requests" "HTTP"
    user -> magrathea.s3ReactiveApiAdapter.bucketMetadataHandler "Sends S3 bucket metadata requests" "HTTP"
    user -> magrathea.s3ReactiveApiAdapter.bucketConfigHandler "Sends S3 bucket configuration requests" "HTTP"
    user -> magrathea.s3ReactiveApiAdapter.objectOperationsHandler "Sends S3 object operations requests" "HTTP"
    user -> magrathea.s3ReactiveApiAdapter.objectMetadataHandler "Sends S3 object metadata requests" "HTTP"
    user -> magrathea.s3ReactiveApiAdapter.multipartHandler "Sends S3 multipart upload requests" "HTTP"
    user -> magrathea.s3ReactiveApiAdapter.sessionHandler "Sends S3 session management requests" "HTTP"

    magrathea.s3ReactiveApiAdapter.bucketOperationsHandler -> magrathea.reactiveBucketManagement.reactiveBucketService "Calls bucket lifecycle, listing, directory-bucket use cases" "Java service calls"
    magrathea.s3ReactiveApiAdapter.bucketOperationsHandler -> magrathea.reactiveObjectStore.reactiveObjectService "Calls object listing use cases" "Java service calls"
    magrathea.s3ReactiveApiAdapter.bucketMetadataHandler -> magrathea.reactiveBucketManagement.reactiveBucketService "Calls bucket metadata use cases" "Java service calls"
    magrathea.s3ReactiveApiAdapter.bucketConfigHandler -> magrathea.reactiveBucketManagement.reactiveBucketService "Calls bucket CORS/lifecycle/policy/encryption/logging/website/notification/replication/request-payment/ownership-controls/public-access-block/accelerate/analytics/inventory/metrics/intelligent-tiering/ABAC/object-lock/metadata-config/table-config use cases (registry dispatch)" "Java service calls"
    magrathea.s3ReactiveApiAdapter.objectOperationsHandler -> magrathea.reactiveBucketManagement.reactiveBucketService "Checks bucket existence" "Java service calls"
    magrathea.s3ReactiveApiAdapter.objectOperationsHandler -> magrathea.reactiveObjectStore.reactiveObjectService "Calls object CRUD/content/rename/torrent/restore/select/Object-Lambda use cases" "Java service calls"
    magrathea.s3ReactiveApiAdapter.objectMetadataHandler -> magrathea.reactiveBucketManagement.reactiveBucketService "Checks bucket existence" "Java service calls"
    magrathea.s3ReactiveApiAdapter.objectMetadataHandler -> magrathea.reactiveObjectStore.reactiveObjectService "Calls object metadata/legal-hold/retention/encryption-update use cases" "Java service calls"
    magrathea.s3ReactiveApiAdapter.multipartHandler -> magrathea.reactiveObjectStore.reactiveMultipartUploadService "Calls multipart upload use cases" "Java service calls"
    magrathea.s3ReactiveApiAdapter.sessionHandler -> magrathea.reactiveBucketManagement.reactiveBucketService "Calls session management use cases" "Java service calls"
    magrathea.s3ReactiveApiAdapter.s3ProxyRouter -> magrathea.s3ReactiveApiAdapter.bucketOperationsHandler "Dispatches bucket lifecycle routes" "Java calls"
    magrathea.s3ReactiveApiAdapter.s3ProxyRouter -> magrathea.s3ReactiveApiAdapter.bucketMetadataHandler "Dispatches bucket metadata routes" "Java calls"
    magrathea.s3ReactiveApiAdapter.s3ProxyRouter -> magrathea.s3ReactiveApiAdapter.bucketConfigHandler "Dispatches bucket config routes" "Java calls"
    magrathea.s3ReactiveApiAdapter.s3ProxyRouter -> magrathea.s3ReactiveApiAdapter.objectOperationsHandler "Dispatches object operation routes" "Java calls"
    magrathea.s3ReactiveApiAdapter.s3ProxyRouter -> magrathea.s3ReactiveApiAdapter.objectMetadataHandler "Dispatches object metadata routes" "Java calls"
    magrathea.s3ReactiveApiAdapter.s3ProxyRouter -> magrathea.s3ReactiveApiAdapter.multipartHandler "Dispatches multipart routes" "Java calls"
    magrathea.s3ReactiveApiAdapter.s3ProxyRouter -> magrathea.s3ReactiveApiAdapter.sessionHandler "Dispatches session routes" "Java calls"

    magrathea.reactiveObjectStore.reactiveObjectService -> magrathea.reactiveObjectStore.s3ObjectRepositoryPort "Persists and loads objects/content via domain repository port" "Repository interfaces"
    magrathea.reactiveObjectStore.reactiveObjectService -> magrathea.reactiveObjectStore.s3Object "Creates/restores object metadata with legal hold, retention, encryption transitions" "Java calls"
    magrathea.reactiveObjectStore.reactiveObjectService -> magrathea.reactiveObjectStore.contentBoundary "Wraps upload/download content" "Java calls"
    magrathea.reactiveObjectStore.reactiveMultipartUploadService -> magrathea.reactiveObjectStore.multipartUploadRepositoryPort "Persists and loads multipart uploads via domain repository port" "Repository interfaces"
    magrathea.reactiveObjectStore.reactiveMultipartUploadService -> magrathea.reactiveObjectStore.multipartUpload "Creates/updates multipart upload state with domain events" "Java calls"

    magrathea.reactiveBucketManagement.reactiveBucketService -> magrathea.reactiveBucketManagement.bucketRepositoryPort "Persists and loads bucket aggregates via domain repository port" "Repository interfaces"
    magrathea.reactiveBucketManagement.reactiveBucketService -> magrathea.reactiveBucketManagement.bucket "Creates/updates bucket aggregate root with dedicated with* config methods (emits specific ObjectStoreEvent subtypes)" "Java calls"

    magrathea.reactiveObjectStore.s3ObjectRepositoryPort -> magrathea.reactiveRepositoryApplication.s3ObjectCommandRepository "CQS command interface for S3Object persistence" "Implemented by"
    magrathea.reactiveObjectStore.s3ObjectRepositoryPort -> magrathea.reactiveRepositoryApplication.s3ObjectQueryRepository "CQS query interface for S3Object reads" "Implemented by"
    magrathea.reactiveObjectStore.multipartUploadRepositoryPort -> magrathea.reactiveRepositoryApplication.multipartUploadCommandRepository "CQS command interface for MultipartUpload persistence" "Implemented by"
    magrathea.reactiveObjectStore.multipartUploadRepositoryPort -> magrathea.reactiveRepositoryApplication.multipartUploadQueryRepository "CQS query interface for MultipartUpload reads" "Implemented by"

    magrathea.reactiveBucketManagement.bucketRepositoryPort -> magrathea.reactiveRepositoryApplication.bucketCommandRepository "CQS command interface for Bucket persistence" "Implemented by"
    magrathea.reactiveBucketManagement.bucketRepositoryPort -> magrathea.reactiveRepositoryApplication.bucketQueryRepository "CQS query interface for Bucket reads" "Implemented by"

    magrathea.reactiveRepositoryApplication.bucketCommandRepository -> magrathea.reactiveInfrastructure.inMemoryReactiveBucketRepository "Implemented by" "Implements"
    magrathea.reactiveRepositoryApplication.bucketQueryRepository -> magrathea.reactiveInfrastructure.inMemoryReactiveBucketRepository "Implemented by" "Implements"
    magrathea.reactiveRepositoryApplication.s3ObjectCommandRepository -> magrathea.reactiveInfrastructure.inMemoryReactiveS3ObjectRepository "Implemented by" "Implements"
    magrathea.reactiveRepositoryApplication.s3ObjectQueryRepository -> magrathea.reactiveInfrastructure.inMemoryReactiveS3ObjectRepository "Implemented by" "Implements"
    magrathea.reactiveRepositoryApplication.multipartUploadCommandRepository -> magrathea.reactiveInfrastructure.inMemoryReactiveMultipartUploadRepository "Implemented by" "Implements"
    magrathea.reactiveRepositoryApplication.multipartUploadQueryRepository -> magrathea.reactiveInfrastructure.inMemoryReactiveMultipartUploadRepository "Implemented by" "Implements"

    magrathea.reactiveRepositoryApplication.bucketCommandRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "Implemented by (storage-engine profile)" "Implements"
    magrathea.reactiveRepositoryApplication.bucketQueryRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "Implemented by (storage-engine profile)" "Implements"
    magrathea.reactiveRepositoryApplication.s3ObjectCommandRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "Implemented by (storage-engine profile)" "Implements"
    magrathea.reactiveRepositoryApplication.s3ObjectQueryRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "Implemented by (storage-engine profile)" "Implements"
    magrathea.reactiveRepositoryApplication.multipartUploadCommandRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "Implemented by (storage-engine profile)" "Implements"
    magrathea.reactiveRepositoryApplication.multipartUploadQueryRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "Implemented by (storage-engine profile)" "Implements"

    magrathea.storageEngine.storageEngineRepositoryAdapter -> magrathea.storageEngine.storageEngineReactiveApplication "Delegates persistence to Storage Engine orchestrator" "Java calls"
    magrathea.storageEngine.storageEngineReactiveApplication -> magrathea.storageEngine.storageEngineDomain "Uses domain services (PersistencePlanner, EffectivePolicyResolver, VirtualDeviceResolver, CompleteUploadService)" "Java calls"
    magrathea.storageEngine.storageEngineReactiveApplication -> magrathea.storageEngine.storageEngineReactiveRepositoryApplication "Uses ports and catalogs (ChunkStorePort, ContentAddressIndex, ObjectManifestRepository, StoredObjectRepository, StoragePolicyCatalog, StorageDeviceCatalog, DiskSetCatalog)" "Repository interfaces"
    magrathea.storageEngine.storageEngineReactiveRepositoryApplication -> magrathea.storageEngine.storageEngineReactiveInfrastructure "Implemented by filesystem and YAML adapters" "Implements"

    magrathea.storageEngine.storageEngineRepositoryAdapter -> magrathea.clusterNode.storageEngineClusterApplication "For the cluster profile, delegates unconditional CreateBucket and whole-object PUT/GET through transport-neutral cluster ports; remains the sole S3-to-Storage-Engine ACL" "In-process Java calls"
    magrathea.clusterNode.storageEngineClusterApplication -> magrathea.storageEngine.storageEngineDomain "Invokes pure storage placement for fixed N=3/W=2 without adding transport or lifecycle types to storage-engine-domain" "In-process Java calls"
    magrathea.clusterNode.storageEngineClusterApplication -> magrathea.clusterNode.clusterControlRatisInfrastructure "Resolves and commits bucket/object-reference generations through the fixed three-voter control group" "Transport-neutral control ports"
    magrathea.clusterNode.storageEngineClusterApplication -> magrathea.clusterNode.clusterDataGrpcInfrastructure "Stages, sends, or reads immutable whole-object artifacts and requires checksum-valid durable acknowledgements" "Transport-neutral replica ports"
    magrathea.clusterNode.clusterDataGrpcInfrastructure -> magrathea.clusterNode.clusterProtocol "Uses versioned replica transfer contracts with bounded manual flow control" "Generated protobuf/gRPC contracts"
    magrathea.clusterNode.clusterControlRatisInfrastructure -> magrathea.clusterNode.clusterControlRatisInfrastructure "A/B/C voters commit bucket and object-reference generations; peers require stable-UUID-bound mTLS" "Ratis gRPC/HTTP2 with mTLS"
    magrathea.clusterNode.clusterDataGrpcInfrastructure -> magrathea.clusterNode.clusterDataGrpcInfrastructure "Selected A/B/C storage roles transfer whole-object replicas directly and return durable checksum-valid acknowledgements; peers require stable-UUID-bound mTLS" "Application gRPC/HTTP2 streaming with mTLS"

    magrathea.storageEngine.storageEngineRepositoryAdapter -> magrathea.bootstrapApplication.systemHealthCoordinator "Exposes timer-free local GC work to bootstrap composition; S3 repository methods never call the coordinator" "Spring composition only"
    magrathea.clusterNode.repairCoordinator -> magrathea.clusterNode.clusterControlRatisInfrastructure "Ensures or re-evaluates one canonical consensus-owned job only during calendar discovery" "Transport-neutral repair control port"
    magrathea.clusterNode.repairDispatchTask -> magrathea.clusterNode.clusterControlRatisInfrastructure "Queries committed locally targeted READY, due RETRY_WAIT, and expired CLAIMED work; carries no durable queue" "Transport-neutral repair query port"
    magrathea.clusterNode.repairDispatchTask -> magrathea.clusterNode.repairWorker "Dispatches one exact committed job at a time, bounded to 16 jobs per scan" "In-process Reactor calls"
    magrathea.clusterNode.repairWorker -> magrathea.clusterNode.clusterControlRatisInfrastructure "Claims with process-session and claim-generation fencing, rechecks current references, and proposes idempotent success, retry, blocked, or obsolete results" "Transport-neutral control ports"
    magrathea.clusterNode.repairWorker -> magrathea.clusterNode.clusterDataGrpcInfrastructure "Probes, directly fetches, incrementally verifies, fsyncs, atomically replaces, and strictly fsyncs the target directory under claim-token staging" "Transport-neutral replica and local-artifact ports"

    magrathea.clusterNode.storageEngineClusterApplication -> magrathea.clusterNode.futureClusteredObjectSemantics "Outside the fixed-cluster scope: clustered multipart, conditional/versioned writes, and chunked-object transfer" "Excluded application scope" {
      tags "ExcludedScope"
    }
    magrathea.clusterNode.storageEngineClusterApplication -> magrathea.clusterNode.futureErasureCodedTransfer "Outside whole-object replication scope: policy-specific shard placement, transfer, acknowledgement, and reconstruction" "Excluded data-plane scope" {
      tags "ExcludedScope"
    }
    magrathea.clusterNode.clusterControlRatisInfrastructure -> magrathea.clusterNode.futureMembershipLifecycle "Outside static bootstrap scope: membership and certificate lifecycle transitions" "Excluded control-plane scope" {
      tags "ExcludedScope"
    }
    magrathea.clusterNode.storageEngineClusterApplication -> magrathea.clusterNode.deferredRepairAdjacentOperations "Outside bounded repair scope: prepared-artifact intents, automated orphan cleanup, rebalance, and anti-entropy beyond the focused current-reference leader page" "Excluded operations scope" {
      tags "ExcludedScope"
    }
    magrathea.clusterNode.clusterControlRatisInfrastructure -> magrathea.clusterNode.futurePartitionResilience "Outside fixed-node control scope: asymmetric partitions, message faults, stale leaders, duplicate identities, and repeated coordinator changes" "Excluded resilience scope" {
      tags "ExcludedScope"
    }
    magrathea.clusterNode.clusterDataGrpcInfrastructure -> magrathea.clusterNode.futurePartitionResilience "Outside fixed-node data-path scope: asymmetric partitions and delayed, reordered, or split-path messages" "Excluded resilience scope" {
      tags "ExcludedScope"
    }
  }

  views {
    systemContext magrathea "SystemContext" {
      title "C1 System Context: Magrathea ObjectStore"
      description "External S3-compatible clients interact with Magrathea ObjectStore as a single software system."
      include user
      include administrator
      include magrathea
      autolayout lr
    }

    container magrathea "Container" {
      title "C2 Container: Magrathea ObjectStore"
      description "bootstrap-application assembles the S3 and Admin runtimes, the browser uses only those interfaces, and storage-engine remains behind the Object Store ACL. The Cluster Node Runtime uses fixed co-located A/B/C JVMs for unconditional CreateBucket, single-part whole-object PUT/GET, and bounded repair of a missing or corrupt replica named by the current committed generation. Ratis owns repair identity, lifecycle, claims, fencing, results, and snapshot recovery; direct mTLS gRPC and token-specific filesystem staging own verified bytes. Missing/corrupt GETs create no work. A later calendar admits global discovery only after leader-ready admission plus finite consensus term/token authority, while target-local dispatch resumes persisted jobs after restart. The cluster scope excludes dynamic membership, renewable pages, cross-owner same-term takeover, clustered versioning, broad production-scale anti-entropy, and automated orphan cleanup; explicit same-owner/session expiry recovery is included."
      include user
      include administrator
      include magrathea.bootstrapApplication
      include magrathea.browserFrontend
      include magrathea.adminApiAdapter
      include magrathea.s3ReactiveApiAdapter
      include magrathea.reactiveObjectStore
      include magrathea.reactiveBucketManagement
      include magrathea.reactiveRepositoryApplication
      include magrathea.reactiveInfrastructure
      include magrathea.storageEngine
      include magrathea.clusterNode
      autolayout lr
    }

    component magrathea.bootstrapApplication "BootstrapApplicationComponents" {
      title "C3 Component: bootstrap-application"
      description "Executable application assembly and runtime composition boundary. It starts the S3 WebFlux application and admin/static Netty server, selects the object-store backend, owns the sole system-health calendar, supplies atomic readiness/backend task status plus the read-only scrub-report provider, and serves static UI/docs/report assets copied during generate-resources. bootstrap-application, rather than admin-api-adapter, owns the runtime composition and static assets."
      include administrator
      include user
      include *
      include magrathea.adminApiAdapter
      include magrathea.s3ReactiveApiAdapter
      include magrathea.reactiveObjectStore
      include magrathea.reactiveBucketManagement
      include magrathea.reactiveInfrastructure
      include magrathea.storageEngine
      autolayout lr
    }

    component magrathea.browserFrontend "ObjectStorageAdminBrowserComponents" {
      title "C3 Component: Object Storage Admin Browser Application"
      description "The deployable application composes the product-neutral Product Shell and independently maintained Object Storage Product Extension, owns browser/platform and documentation integration, and injects separate typed Admin API and optional S3 HeadObject clients. Operational report screens preserve real available or provider-not-configured responses; all providers, including the bounded scrub provider, remain outside this browser component boundary."
      include administrator
      include magrathea.bootstrapApplication
      include *
      include magrathea.adminApiAdapter
      include magrathea.s3ReactiveApiAdapter
      autolayout lr
    }

    component magrathea.adminApiAdapter "AdminApiAdapterComponents" {
      title "C3 Component: admin-api-adapter"
      description "JSON Admin Control Plane routes consumed by the browser application and mounted by the bootstrap admin server. Catalog and capacity behavior is backed by configured ports; readiness composes bounded runtime contributors without activating them; operational reports return provider-not-configured when no matching provider is configured. Frontend and generated documentation assets are handed off to bootstrap-application static resources."
      include administrator
      include magrathea.bootstrapApplication
      include *
      include magrathea.storageEngine
      autolayout lr
    }

    component magrathea.s3ReactiveApiAdapter "S3ReactiveApiAdapterComponents" {
      title "C3 Component: s3-reactive-api-adapter"
      description "RouterFunction and handler components that expose the S3-compatible HTTP protocol, plus the existing foreground file-audit sink and its separately calendar-owned read-only integrity observer. Includes S3ProxyRouter, S3SessionHandler, S3WebSupport, and all six handler components with registry dispatch in S3BucketConfigHandler."
      include user
      include *
      include magrathea.reactiveObjectStore
      include magrathea.reactiveBucketManagement
      autolayout lr
    }

    component magrathea.reactiveObjectStore "ReactiveObjectStoreComponents" {
      title "C3 Component: reactive-object-store"
      description "Reactive object and multipart upload application services, domain aggregates with state transitions and domain events, repository ports, and content boundary. The functional scope includes legal hold, retention, torrent, restore, select, Object Lambda, and encryption update."
      include magrathea.s3ReactiveApiAdapter
      include *
      include magrathea.reactiveBucketManagement
      include magrathea.reactiveRepositoryApplication
      include magrathea.reactiveInfrastructure
      autolayout lr
    }

    component magrathea.reactiveBucketManagement "ReactiveBucketManagementComponents" {
      title "C3 Component: reactive-bucket-management"
      description "Reactive bucket management service, bucket aggregate root with dedicated with* methods per configuration type and specific ObjectStoreEvent subtypes, and repository port. The functional scope includes ABAC, object lock, metadata configuration, and table configuration."
      include magrathea.s3ReactiveApiAdapter
      include magrathea.reactiveObjectStore
      include *
      include magrathea.reactiveRepositoryApplication
      include magrathea.reactiveInfrastructure
      autolayout lr
    }

    component magrathea.reactiveRepositoryApplication "ReactiveRepositoryApplicationComponents" {
      title "C3 Component: reactive-repository-application"
      description "Command/Query repository interfaces for bucket, S3Object and multipart upload aggregates."
      include magrathea.reactiveObjectStore
      include magrathea.reactiveBucketManagement
      include *
      include magrathea.reactiveInfrastructure
      include magrathea.storageEngine
      autolayout lr
    }

    component magrathea.reactiveInfrastructure "ReactiveInfrastructureComponents" {
      title "C3 Component: reactive-infrastructure"
      description "Reactive repository adapters used by the application capabilities. They store session, ABAC, object lock, metadata/table configuration, legal hold, retention, restore, and select data. Internal ConcurrentHashMap structures are intentionally not shown as C4 components."
      include magrathea.reactiveObjectStore
      include magrathea.reactiveBucketManagement
      include magrathea.reactiveRepositoryApplication
      include *
      autolayout lr
    }

    component magrathea.storageEngine "StorageEngineComponents" {
      title "C3 Component: storage-engine"
      description "Storage Engine bounded context: domain model, reactive repository/application ports, reactive orchestration, filesystem/YAML adapters, and the Anti-Corruption Layer that remains the only S3 integration boundary. Request adapters never invoke maintenance. Bootstrap composes timer-free bounded local GC, restart-resumable scrub, mounted public-certificate observation, finite storage-metric registry, OpenTelemetry request-parent health, optional in-memory span-recorder health, and cluster repair/healing/cleanup tasks behind the one process calendar; pure planning remains distinct from executed work."
      include *
      include magrathea.bootstrapApplication.systemHealthCoordinator
      include magrathea.bootstrapApplication.systemHealthScrubReportProvider
      include magrathea.adminApiAdapter.adminRouter
      include magrathea.clusterNode
      autolayout lr
    }

    component magrathea.clusterNode "ClusterNodeComponents" {
      title "C3 Component: Bounded Fixed-Cluster Node Runtime"
      description "The fixed A/B/C runtime coordinates authoritative object and bounded EC behavior. ClusterNodeRuntime owns control/data lifecycle and mounted fixed-voter signed-time adapters; the bootstrap health coordinator owns the sole timer and maintenance worker; Ratis owns durable work/fencing and deterministic proof validation; timer-free tasks discover/dispatch target-local obligations; workers own verified direct side effects. Dynamic membership, dynamic trust, and broad production-scale lifecycle remain outside scope."
      include magrathea.bootstrapApplication.clusterNodeRuntimeLifecycle
      include magrathea.bootstrapApplication.systemHealthCoordinator
      include magrathea.storageEngine.storageEngineRepositoryAdapter
      include magrathea.storageEngine.storageEngineDomain
      include magrathea.storageEngine.certificateHealthProvider
      include magrathea.bootstrapApplication.clusterAdminStatusProvider
      include magrathea.clusterNode.storageEngineClusterApplication
      include magrathea.clusterNode.clusterProtocol
      include magrathea.clusterNode.clusterControlRatisInfrastructure
      include magrathea.clusterNode.clusterDataGrpcInfrastructure
      include magrathea.clusterNode.maintenanceTimeAuthority
      include magrathea.clusterNode.discoveryLeaseCoordinator
      include magrathea.clusterNode.wholeReplicaDiscoveryTask
      include magrathea.clusterNode.repairCoordinator
      include magrathea.clusterNode.repairDispatchTask
      include magrathea.clusterNode.repairWorker
      autolayout lr
    }

    component magrathea.clusterNode "RepairComponents" {
      title "C3 Component: Bounded Consensus-Owned Current-Generation Repair"
      description "The Storage Engine ACL fails missing local bytes as ServiceUnavailable and streamed corruption as integrity failure without maintenance side effects. A later calendar invokes leader-scoped ClusterAntiEntropyTask discovery; ClusterRepairDispatchTask remains target-local, timer-free, and has no durable queue; ClusterRepairWorker executes fenced claims through Ratis control and direct replica/filesystem ports. The focused flows include post-commit leader loss, live higher-term in-flight fencing, explicit same-owner/session recovery after real non-renewable expiry, and fixed-voter signed acquisition/recovery time; they exclude other lease families, dynamic trust, broad anti-entropy, and general rebalance."
      include magrathea.bootstrapApplication.clusterNodeRuntimeLifecycle
      include magrathea.bootstrapApplication.systemHealthCoordinator
      include magrathea.storageEngine.storageEngineRepositoryAdapter
      include magrathea.clusterNode.discoveryLeaseCoordinator
      include magrathea.clusterNode.wholeReplicaDiscoveryTask
      include magrathea.clusterNode.repairCoordinator
      include magrathea.clusterNode.repairDispatchTask
      include magrathea.clusterNode.repairWorker
      include magrathea.bootstrapApplication.clusterAdminStatusProvider
      include magrathea.clusterNode.clusterControlRatisInfrastructure
      include magrathea.clusterNode.clusterDataGrpcInfrastructure
      include magrathea.clusterNode.maintenanceTimeAuthority
      include magrathea.clusterNode.clusterProtocol
      autolayout lr
    }

    component magrathea.clusterNode "FutureClusterCapabilities" {
      title "C3 Component: Excluded Cluster Capabilities"
      description "The fixed A/B/C cluster scope excludes conditional/versioned writes, dynamic membership and certificate lifecycle, prepared-artifact intents, broad automated orphan cleanup/rebalance, anti-entropy beyond the focused leader-scoped current-reference page, renewable pages, cross-owner same-term takeover, signed time outside focused whole-replica Acquire/RecoverExpired, and broader partition behavior. Single-node features and pure placement planning do not supply these cluster behaviors."
      include magrathea.clusterNode.storageEngineClusterApplication
      include magrathea.clusterNode.clusterControlRatisInfrastructure
      include magrathea.clusterNode.clusterDataGrpcInfrastructure
      include magrathea.clusterNode.futureClusteredObjectSemantics
      include magrathea.clusterNode.futureErasureCodedTransfer
      include magrathea.clusterNode.futureMembershipLifecycle
      include magrathea.clusterNode.deferredRepairAdjacentOperations
      include magrathea.clusterNode.futurePartitionResilience
      autolayout lr
    }

    dynamic magrathea.bootstrapApplication "LifecycleOwnedCalendarRuntime" {
      title "Runtime: Lifecycle-owned Non-overlapping Health Calendar"
      description "Exact 95875074 REQ-HEALTH-002 flow. Consecutive real cron firings prove no startup activation, one calendar-owned deadline, one overlap skip without catch-up, an independent later invocation, and one CAS-protected shutdown terminal outcome. The compressed one-second acceptance cadence is not a manual product tick."
      magrathea.bootstrapApplication.magratheaApplication -> magrathea.bootstrapApplication.systemHealthCoordinator "1. SmartLifecycle start creates one calendar executor, one worker, and one pending slot; schedule d1 only" "Spring SmartLifecycle"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.bootstrapApplication.systemHealthCoordinator "2. At d1, invoke one timer-free page and schedule its hard deadline on the same calendar executor" "Scheduled executor, Reactor, atomic CAS"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.bootstrapApplication.systemHealthCoordinator "3. At d2 while d1 is held, increment overlap and return without submission or catch-up state" "Scheduled executor, Reactor, atomic CAS"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.bootstrapApplication.systemHealthCoordinator "4. Complete d1 exactly once; only independent d3 starts invocation two" "Scheduled executor, Reactor, atomic CAS"
      magrathea.bootstrapApplication.magratheaApplication -> magrathea.bootstrapApplication.systemHealthCoordinator "5. SmartLifecycle stop cancels active invocation two" "Spring SmartLifecycle"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.bootstrapApplication.systemHealthCoordinator "6. Commit ShutdownCancellation once; clear nextDue, deadline, pending slot, timer, and worker" "Scheduled executor, Reactor, atomic CAS"
      autolayout lr
    }

    dynamic magrathea.storageEngine "DeviceHealthDiscoveryRuntime" {
      title "Runtime: Restart-safe Bounded Storage-device Observation"
      description "Exact 0090b2b4 focused REQ-HEALTH-003 flow. Three independent real due pages prove maximum-plus-one canonical catalog reads, safe finite repetition after cursor loss, later cursor resume, unchanged configured device authority, aggregate redaction, and no provider-owned execution resource."
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.storageDeviceHealthProvider "1. At due d1, offer two records with finite deadline and no foreground pressure" "In-process Reactor calls"
      magrathea.storageEngine.storageDeviceHealthProvider -> magrathea.storageEngine.storageDeviceCatalog "2. Seek from start; read device-a/device-b plus device-c lookahead; inspect two and atomically publish cursor after device-b" "StorageDeviceCatalog reactive port"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.storageDeviceHealthProvider "3. After lifecycle stop, cursor loss, and reconstruction, admit independent due d2" "In-process Reactor calls"
      magrathea.storageEngine.storageDeviceHealthProvider -> magrathea.storageEngine.storageDeviceCatalog "4. Seek from start; safely repeat only the same bounded read-only page and republish the cursor" "StorageDeviceCatalog reactive port"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.storageDeviceHealthProvider "5. Reconstruct with cursor intact and admit independent due d3" "In-process Reactor calls"
      magrathea.storageEngine.storageDeviceHealthProvider -> magrathea.storageEngine.storageDeviceCatalog "6. Seek after device-b; read/inspect only absent-path device-c, publish aggregate finding, and remove cursor" "StorageDeviceCatalog reactive port"
      autolayout lr
    }

    dynamic magrathea.storageEngine "CertificateHealthRuntime" {
      title "Runtime: Configuration-bound Bounded Mounted-certificate Observation"
      description "Exact 9a31b632 focused REQ-HEALTH-003 flow. Seven validity/rotation pages and three failure-bound pages prove four configured public roles, canonical maximum-plus-one paging, shared byte/file bounds, role/path cursor invalidation, half-open expiry, inclusive warning, fail-closed source faults, redaction, and no key or PKI/listener mutation."
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.certificateHealthProvider "1. At d1, offer two roles and 8192 bytes without a request signal" "In-process Reactor calls"
      magrathea.storageEngine.certificateHealthProvider -> magrathea.clusterNode.clusterControlRatisInfrastructure "2. Read control leaf/trust one file at a time; publish a fingerprint-bound cursor after control trust" "Bounded filesystem observation"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.certificateHealthProvider "3. After configured control path change and reconstruction, invalidate old progress and safely repeat the control page" "In-process Reactor calls"
      magrathea.storageEngine.certificateHealthProvider -> magrathea.clusterNode.clusterDataGrpcInfrastructure "4. Seek after control trust; report data leaf expiring and data trust expired at exact boundaries" "Bounded filesystem observation"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.certificateHealthProvider "5. Later independent pages observe operator replacement, malformed trust failure, restoration, and four valid roles" "In-process Reactor calls"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.certificateHealthProvider "6. Separate one-byte pages classify absent/directory/oversized roles, then stop before opening a 627-byte valid file" "In-process Reactor calls"
      magrathea.storageEngine.certificateHealthProvider -> magrathea.clusterNode.clusterDataGrpcInfrastructure "7. A later 8192-byte offer reads the valid trust, completes, removes cursor, and changes no transport authority" "Bounded filesystem observation"
      autolayout lr
    }

    dynamic magrathea.s3ReactiveApiAdapter "AuditIntegrityRuntime" {
      title "Runtime: Pinned Bounded Local File-audit Integrity"
      description "Exact 485c550d focused REQ-HEALTH-003 flow. Four normal pages pin and verify completed prefixes around an independent foreground append; six exact fault pages and six remediations prove source/chain/record/byte bounds, source-session invalidation, aggregate redaction, and no append/retention authority."
      magrathea.s3ReactiveApiAdapter.securityAuditSink -> magrathea.s3ReactiveApiAdapter.securityAuditSink "1. Foreground commits r1-r3; after each exact append completion atomically publish the byte boundary and tail without signalling health" "Finite asynchronous append"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.s3ReactiveApiAdapter.auditIntegrityProvider "2. At d1, offer two records and 8192 bytes without a request signal" "In-process Reactor calls"
      magrathea.s3ReactiveApiAdapter.auditIntegrityProvider -> magrathea.s3ReactiveApiAdapter.securityAuditSink "3. Pin the three-record snapshot, verify r1/r2 with one fixed buffer/window, and force an opaque cursor" "Atomic snapshot and bounded filesystem read"
      magrathea.s3ReactiveApiAdapter.securityAuditSink -> magrathea.s3ReactiveApiAdapter.securityAuditSink "4. Foreground independently appends r4; the pinned prefix and maintenance state remain unchanged" "Finite asynchronous append"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.s3ReactiveApiAdapter.auditIntegrityProvider "5. Reconstructed d2 verifies only r3 and completes the pinned target; a fresh d3/d4 pass verifies all four" "In-process Reactor calls"
      magrathea.s3ReactiveApiAdapter.auditIntegrityProvider -> magrathea.s3ReactiveApiAdapter.securityAuditSink "6. Separate pages fail closed on missing/directory/tamper/oversize/incomplete/byte-starved facts, then verify six remediations" "Atomic snapshot and bounded filesystem read"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.s3ReactiveApiAdapter.auditIntegrityProvider "7. After sink reopen changes source session, invalidate the partial cursor and safely restart at genesis" "In-process Reactor calls"
      autolayout lr
    }

    dynamic magrathea.storageEngine "MetricsRegistryHealthRuntime" {
      title "Runtime: Finite Storage-metric Identity Admission and Read-only Health"
      description "Exact 220346c9 focused REQ-HEALTH-003 flow. Sequential and 16-caller saturation prove 256 timer plus 256 counter identities, two fixed overflow instruments, admitted-meter continuity, one calendar-only count snapshot, truthful process reset, aggregate redaction, and no registry retention authority."
      magrathea.storageEngine.storageEngineReactiveApplication -> magrathea.storageEngine.metricsRegistryHealthProvider "1. Before any due, 257 foreground stage-success events offer distinct timer/counter identities and all complete" "StorageEvent listener call"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.metricsRegistryHealthProvider "2. At independent d1, read one atomic source: 514 managed meters, two blocked offers, zero bytes, no cursor" "In-process Reactor calls"
      magrathea.storageEngine.storageEngineReactiveApplication -> magrathea.storageEngine.metricsRegistryHealthProvider "3. Reuse one admitted identity and offer 257 unseen pairs; retain 514 meters and count 516 blocked offers without waking health" "StorageEvent listener call"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.metricsRegistryHealthProvider "4. At independent d2, publish one sanitized aggregate finding without enumerating or mutating the registry" "In-process Reactor calls"
      magrathea.storageEngine.storageEngineReactiveApplication -> magrathea.storageEngine.metricsRegistryHealthProvider "5. In a fresh fixture, 512 distinct events through 16 callers retain 514 meters and block exactly 512 offers" "StorageEvent listener call"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.metricsRegistryHealthProvider "6. Reconstruct around the same listener, then a new process-local registry; report retained state first and truthful zero state next" "In-process Reactor calls"
      autolayout lr
    }

    dynamic magrathea.storageEngine "TraceRetentionHealthRuntime" {
      title "Runtime: Finite OpenTelemetry Request-parent Retention and Read-only Health"
      description "Exact 536105e2 focused REQ-HEALTH-003 flow. Sequential and 16-caller saturation prove 256 retained request parents, parentless overflow stages, exact terminal release, one calendar-only count snapshot, truthful process reset, aggregate redaction, and no tracing SDK/exporter lifecycle authority."
      magrathea.storageEngine.storageEngineReactiveApplication -> magrathea.storageEngine.traceRetentionHealthProvider "1. Before any due, 257 stage starts complete; retain 256 request parents and count one blocked admission" "StorageEvent listener call"
      magrathea.storageEngine.storageEngineReactiveApplication -> magrathea.storageEngine.traceRetentionHealthProvider "2. Terminal admitted trace-000 and blocked trace-256; complete one parent, emit the blocked stage standalone, and free one slot" "StorageEvent listener call"
      magrathea.storageEngine.storageEngineReactiveApplication -> magrathea.storageEngine.traceRetentionHealthProvider "3. Start trace-257; reuse the freed slot without another blocked admission or maintenance signal" "StorageEvent listener call"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.traceRetentionHealthProvider "4. At independent d1, read one atomic source: active 256/256, blocked 1, completed 1, zero bytes, no cursor" "In-process Reactor calls"
      magrathea.storageEngine.storageEngineReactiveApplication -> magrathea.storageEngine.traceRetentionHealthProvider "5. In a fresh fixture, 512 starts and terminals through 16 callers produce exact 256 admitted/blocked/completed and zero active" "StorageEvent listener call"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.traceRetentionHealthProvider "6. Reconstruct around the retained listener, then a new process; report unchanged aggregate state first and truthful zero next" "In-process Reactor calls"
      autolayout lr
    }

    dynamic magrathea.storageEngine "SpanRecorderHealthRuntime" {
      title "Runtime: Finite Optional Storage Span-recorder Retention and Read-only Health"
      description "Exact c3bf9a22 focused REQ-HEALTH-003 flow. Sequential and 16-caller saturation prove a stable 256-record immutable prefix, counted/dropped overflow, one calendar-only payload-blind snapshot, truthful process reset/default absence, aggregate redaction, and no recorder/span mutation authority."
      magrathea.storageEngine.storageEngineReactiveApplication -> magrathea.storageEngine.spanRecorderHealthProvider "1. With the explicit opt-in property, 257 terminal stage events complete before any due; retain 256 records and block one" "StorageEvent listener call"
      magrathea.storageEngine.storageEngineReactiveApplication -> magrathea.storageEngine.spanRecorderHealthProvider "2. Offer 257 further distinct records; retain the unchanged prefix and raise blocked offers to 258 without waking health" "StorageEvent listener call"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.spanRecorderHealthProvider "3. At independent d1, read one count-only source: retained 256/256, blocked 258, generation 514, zero bytes, no cursor" "In-process Reactor calls"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.spanRecorderHealthProvider "4. Publish one sanitized finding without enumerating, evicting, overwriting, clearing, exporting, or deleting records" "In-process Reactor calls"
      magrathea.storageEngine.storageEngineReactiveApplication -> magrathea.storageEngine.spanRecorderHealthProvider "5. In a fresh fixture, 512 distinct terminal events through 16 callers retain 256 and block exactly 256" "StorageEvent listener call"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.spanRecorderHealthProvider "6. Reconstruct around the same recorder, then a fresh process; report unchanged counts first and truthful zero next; missing property creates no task" "In-process Reactor calls"
      autolayout lr
    }

    dynamic magrathea.s3ReactiveApiAdapter "MultipartExpiryRuntime" {
      title "Runtime: Foreground-first Bounded Local Multipart Expiry"
      description "Exact 05af4d9f focused REQ-HEALTH-003 flow. Five independent real due pages prove strict latest-activity cutoff, bidirectional non-waiting CAS fencing, abort-before-delete ordering, exact 0/0/2/2/1 file charges, reconstruction, opaque cursor resume, retained terminal state, and aggregate redaction."
      magrathea.s3ReactiveApiAdapter.multipartHandler -> magrathea.s3ReactiveApiAdapter.multipartAccessFence "1. UploadPart holds the shared foreground try-lease for uploadaexpired" "Atomic CAS try-lease"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.s3ReactiveApiAdapter.multipartCleanupProvider "2. At d1, offer two states and two deletions without a request signal" "In-process Reactor calls"
      magrathea.s3ReactiveApiAdapter.multipartCleanupProvider -> magrathea.s3ReactiveApiAdapter.multipartAccessFence "3. Cleanup try-acquisition fails immediately; report one blocked scan and zero mutation" "Atomic CAS try-lease"
      magrathea.s3ReactiveApiAdapter.multipartHandler -> magrathea.s3ReactiveApiAdapter.multipartPartStore "4. Foreground commits part-4 and refreshed activity, then releases without waking maintenance" "Reactive filesystem calls"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.s3ReactiveApiAdapter.multipartCleanupProvider "5. Independent d2 observes both sessions current, including equality at the strict cutoff" "In-process Reactor calls"
      magrathea.s3ReactiveApiAdapter.multipartCleanupProvider -> magrathea.reactiveRepositoryApplication.multipartUploadMaintenanceRepository "6. At d3, acquire cleanup, re-read expiry, and force aborted authority before deletion" "Multipart maintenance port"
      magrathea.s3ReactiveApiAdapter.multipartCleanupProvider -> magrathea.s3ReactiveApiAdapter.multipartPartStore "7. Delete two files; reconstruct and delete two more; only then advance opaque cursor after upload A" "Reactive filesystem calls"
      magrathea.s3ReactiveApiAdapter.multipartCleanupProvider -> magrathea.reactiveRepositoryApplication.multipartUploadMaintenanceRepository "8. At reconstructed d5, seek after A and force upload B to aborted authority" "Multipart maintenance port"
      magrathea.s3ReactiveApiAdapter.multipartCleanupProvider -> magrathea.s3ReactiveApiAdapter.multipartPartStore "9. Delete B's one file, remove cursor, retain both terminal state documents, publish aggregates only" "Reactive filesystem calls"
      autolayout lr
    }

    dynamic magrathea.s3ReactiveApiAdapter "MultipartOrphanCleanupRuntime" {
      title "Runtime: Provenance-safe State-free Multipart Cleanup"
      description "Exact cbdac0a2 focused REQ-HEALTH-003/REQ-GC-003 flow. Six independent due pages prove prior-process provenance, strict cutoff, shared non-waiting fencing, exact state absence, charged artifact/provenance deletion, cursor loss, and protected unmarked/readable/unreadable/current-process evidence."
      magrathea.s3ReactiveApiAdapter.multipartHandler -> magrathea.s3ReactiveApiAdapter.multipartPartStore "1. Before part bytes, publish ordinary schema-1 upload/activity/process/token provenance; create no health job or signal" "Reactive filesystem calls"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.s3ReactiveApiAdapter.multipartOrphanCleanupProvider "2. At d1, offer three provenance records plus one continuation and two deletions" "In-process Reactor calls"
      magrathea.s3ReactiveApiAdapter.multipartOrphanCleanupProvider -> magrathea.s3ReactiveApiAdapter.multipartAccessFence "3. Acquire exclusive candidate admission without waiting for foreground work" "Atomic CAS try-lease"
      magrathea.s3ReactiveApiAdapter.multipartOrphanCleanupProvider -> magrathea.reactiveRepositoryApplication.multipartUploadMaintenanceRepository "4. Require exact ABSENT state after stopped-process/token/strict-cutoff revalidation" "Multipart maintenance port"
      magrathea.s3ReactiveApiAdapter.multipartOrphanCleanupProvider -> magrathea.s3ReactiveApiAdapter.multipartPartStore "5. d1/d2 charge three artifacts plus provenance; empty-directory removal is uncharged" "Reactive filesystem calls"
      magrathea.s3ReactiveApiAdapter.multipartOrphanCleanupProvider -> magrathea.s3ReactiveApiAdapter.multipartAccessFence "6. d3 fails fast on a held foreground lease; release wakes nothing" "Atomic CAS try-lease"
      magrathea.s3ReactiveApiAdapter.multipartOrphanCleanupProvider -> magrathea.s3ReactiveApiAdapter.multipartPartStore "7. d4 charges the released prior-process artifact and provenance; retain cursor after it" "Reactive filesystem calls"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.s3ReactiveApiAdapter.multipartOrphanCleanupProvider "8. After cursor loss, d5 repeats boundary/state/current-process candidates without deletion" "In-process Reactor calls"
      magrathea.s3ReactiveApiAdapter.multipartOrphanCleanupProvider -> magrathea.reactiveRepositoryApplication.multipartUploadMaintenanceRepository "9. After reconstruction, d6 preserves PRESENT/UNREADABLE and authorizes only exact ABSENT" "Multipart maintenance port"
      magrathea.s3ReactiveApiAdapter.multipartOrphanCleanupProvider -> magrathea.s3ReactiveApiAdapter.multipartPartStore "10. Charge the final prior-process artifact/provenance; unmarked legacy bytes remain outside authority" "Reactive filesystem calls"
      autolayout lr
    }

    dynamic magrathea.storageEngine "CapacityAuditRuntime" {
      title "Runtime: Stable-generation Bounded Referenced-bucket Capacity Audit"
      description "Exact bf55bd05 focused REQ-HEALTH-003 flow. Seven independent real due pages prove canonical maximum-plus-one paging, one-bucket memory, process epoch and logical-generation invalidation, post-page revalidation, lock-free observation, non-mutating drift evidence, cursor lifecycle, and redaction."
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.capacityAuditProvider "1. At d1, offer two reference records without a request signal" "In-process Reactor calls"
      magrathea.storageEngine.capacityAuditProvider -> magrathea.reactiveRepositoryApplication.bucketCapacityAuditRepository "2. Read A/alpha and A/bravo plus A/charlie lookahead; persist one opaque 100-byte accumulator" "Capacity audit observation port"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.capacityAuditProvider "3. At reconstructed d2, invoke the next independent page" "In-process Reactor calls"
      magrathea.storageEngine.capacityAuditProvider -> magrathea.reactiveRepositoryApplication.bucketCapacityAuditRepository "4. Reject the old process epoch before comparison, remove cursor, and later repeat the first bounded page" "Capacity audit observation port"
      magrathea.storageEngine.storageEngineRepositoryAdapter -> magrathea.storageEngine.storageEngineRepositoryAdapter "5. Durable A/charlie logical length changes 80 to 90 and advances the completed generation" "Atomic reference publication and generation counters"
      magrathea.storageEngine.capacityAuditProvider -> magrathea.reactiveRepositoryApplication.bucketCapacityAuditRepository "6. At d4, reject stale generation; d5 independently restarts the first bounded page" "Capacity audit observation port"
      magrathea.storageEngine.capacityAuditProvider -> magrathea.storageEngine.bucketCapacityStore "7. At d6, compare complete authoritative A=190 with lock-free observed A=170" "Atomic snapshot read"
      magrathea.storageEngine.capacityAuditProvider -> magrathea.reactiveRepositoryApplication.bucketCapacityAuditRepository "8. Revalidate the same epoch/generation before publishing one sanitized blocked finding" "Capacity audit observation port"
      magrathea.storageEngine.capacityAuditProvider -> magrathea.storageEngine.bucketCapacityStore "9. At d7, confirm B=150, remove cursor, and preserve all admission authority" "Atomic snapshot read"
      autolayout lr
    }

    dynamic magrathea.storageEngine "ConfiguredEmptyCapacityAuditRuntime" {
      title "Runtime: Dual-source Bounded Configured-empty Capacity Audit"
      description "Exact 33304b11 focused REQ-HEALTH-003 flow. Eight independent real due pages prove canonical durable-ledger paging, one O(1) restart-rebuilt reference-membership lookup per bucket, dual process epoch/generation invalidation, terminal revalidation, non-mutating zero-usage drift evidence, cursor lifecycle, and redaction."
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.configuredEmptyCapacityAuditProvider "1. At d1, offer two configured entries plus one lookahead without a request signal" "In-process Reactor calls"
      magrathea.storageEngine.configuredEmptyCapacityAuditProvider -> magrathea.storageEngine.bucketCapacityStore "2. Read configured A/B and retain C as continuation under the configured identity" "Configured capacity observation port"
      magrathea.storageEngine.configuredEmptyCapacityAuditProvider -> magrathea.reactiveRepositoryApplication.bucketCapacityAuditRepository "3. Perform one hash-index membership lookup per scanned bucket under the reference identity" "Capacity audit observation port"
      magrathea.storageEngine.configuredEmptyCapacityAuditProvider -> magrathea.storageEngine.bucketCapacityStore "4. Read immutable A/B observations, derive exact zero-versus-25 drift, and revalidate configured identity without mutation" "Configured capacity observation port"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.configuredEmptyCapacityAuditProvider "5. Reconstructed d2 rejects both old process identities as SOURCE_CHANGED; later d3 safely repeats" "In-process Reactor calls"
      magrathea.storageEngine.bucketCapacityStore -> magrathea.storageEngine.bucketCapacityStore "6. Foreground quota configuration advances configured generation; d4 suppresses stale findings" "Foreground capacity mutation"
      magrathea.storageEngine.storageEngineRepositoryAdapter -> magrathea.storageEngine.storageEngineRepositoryAdapter "7. Foreground deletion removes D's final reference, updates the hash count, and advances reference generation" "Atomic reference publication and generation counters"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.configuredEmptyCapacityAuditProvider "8. d6 rejects stale reference identity; independent d7/d8 scan A/B then C/D" "In-process Reactor calls"
      magrathea.storageEngine.configuredEmptyCapacityAuditProvider -> magrathea.reactiveRepositoryApplication.bucketCapacityAuditRepository "9. Skip referenced C, classify newly empty D with O(1) membership, and revalidate both identities" "Capacity audit observation port"
      magrathea.storageEngine.configuredEmptyCapacityAuditProvider -> magrathea.storageEngine.bucketCapacityStore "10. Read immutable D as zero-versus-30, revalidate configured identity, remove cursor, and preserve all accounting authority" "Configured capacity observation port"
      autolayout lr
    }

    dynamic magrathea.bootstrapApplication "SignedMaintenanceContentionRuntime" {
      title "Runtime: Signed Process-local Maintenance Contention"
      description "Exact 12f84c03 REQ-HEALTH-004 flow. Requests publish only ordinary atomic capacity/AIO evidence; the independent calendar polls configured thresholds and skips before task activation. Publication and prepared-reader fences make local GC return without waiting. A hard lifecycle timeout leaves work repeatable for a later bounded page."
      user -> magrathea.s3ReactiveApiAdapter.s3CapacityBoundary "1. Admit and hold 16 signed one-MiB PLAIN PUTs after their first 64 KiB" "HTTP/WebFlux filter"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.bootstrapApplication.systemHealthPressure "2. At independent due d1, poll pressure before cycle/task/worker activation" "Constant-time Java call"
      magrathea.bootstrapApplication.systemHealthPressure -> magrathea.s3ReactiveApiAdapter.s3CapacityBoundary "3. Read exactly 16 active requests; return ACTIVE_S3_REQUEST_LIMIT" "Atomic counter read"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.bootstrapApplication.systemHealthPressure "4. Record skip; requests later release and finish exact without a maintenance signal" "Constant-time Java call"
      magrathea.bootstrapApplication.systemHealthPressure -> magrathea.storageEngine.storageEngineReactiveInfrastructure "5. Independently observe test-owned shared-AIO activity; return FILESYSTEM_AIO_ACTIVE_LIMIT" "Atomic counter read"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.storageEngineRepositoryAdapter "6. After pressure clears, poll held publication; return zero-scan/delete FOREGROUND_PRESSURE" "In-process Reactor calls"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.storageEngineRepositoryAdapter "7. Try retirement while prepared g1 read spans signed g2 overwrite; CAS fence defers without waiting" "In-process Reactor calls"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.bootstrapApplication.systemHealthPressure "8. With pressure clear, admit d2 and enforce the sole two-second lifecycle timeout" "Constant-time Java call"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.storageEngine.storageEngineRepositoryAdapter "9. At later independent d3, remove only obsolete g1 payload/checksum/manifest under finite limits" "In-process Reactor calls"
      user -> magrathea.s3ReactiveApiAdapter.s3CapacityBoundary "10. Read exact current g2; no request triggered, woke, or waited for maintenance" "HTTP/WebFlux filter"
      autolayout lr
    }

    dynamic magrathea.browserFrontend "AdminStaticAssetRuntime" {
      title "Runtime: Object Storage Administration"
      description "The admin server delivers the independently built browser distribution and bundled documentation. The running browser application composes Product Shell with the Object Storage Product Extension and calls Admin Control Plane routes. Operational report routes return provider-not-configured when no provider exists; S3 HeadObject is attempted only when its separate endpoint and signer are configured."
      administrator -> magrathea.bootstrapApplication.adminServerConfig "1. GET /, /assets/**, or /docs/**" "HTTP"
      magrathea.bootstrapApplication.adminServerConfig -> magrathea.bootstrapApplication.staticResources "2. Resolve classpath static resource" "ClassPathResource"
      magrathea.bootstrapApplication.staticResources -> magrathea.browserFrontend.productApplication "3. Deliver application and documentation assets" "HTTP static assets"
      administrator -> magrathea.browserFrontend.productApplication "4. Navigate an administration screen" "Browser interaction"
      magrathea.browserFrontend.productApplication -> magrathea.browserFrontend.objectStorageExtension "5. Render the registered product route" "ProductExtension contract"
      magrathea.browserFrontend.objectStorageExtension -> magrathea.browserFrontend.adminApiClient "6. Request Admin Control Plane data" "Typed client interface"
      magrathea.browserFrontend.adminApiClient -> magrathea.adminApiAdapter.adminRouter "7. GET/POST/PUT /admin/**" "HTTP/JSON"
      autolayout lr
    }

    dynamic magrathea.s3ReactiveApiAdapter "ClusterCreateBucketRuntime" {
      title "Runtime: Bounded Fixed-Cluster CreateBucket"
      description "The S3 and Object Store boundaries submit an unconditional CreateBucket through the Storage Engine ACL. The fixed A/B/C voter group commits the new bucket generation before S3 success. Dynamic membership and broader bucket configuration are outside this runtime flow."
      user -> magrathea.s3ReactiveApiAdapter.bucketOperationsHandler "1. Submit unconditional S3 CreateBucket through node A" "HTTP"
      magrathea.s3ReactiveApiAdapter.bucketOperationsHandler -> magrathea.reactiveBucketManagement.reactiveBucketService "2. Invoke existing bucket use case" "Java service calls"
      magrathea.reactiveBucketManagement.reactiveBucketService -> magrathea.reactiveBucketManagement.bucketRepositoryPort "3. Persist through the existing repository boundary" "Repository interfaces"
      magrathea.reactiveBucketManagement.bucketRepositoryPort -> magrathea.reactiveRepositoryApplication.bucketCommandRepository "4. Select the cluster-profile repository" "Implemented by"
      magrathea.reactiveRepositoryApplication.bucketCommandRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "5. Enter the existing Storage Engine ACL" "Implements"
      magrathea.storageEngine.storageEngineRepositoryAdapter -> magrathea.clusterNode.storageEngineClusterApplication "6. Submit the transport-neutral CreateBucket command" "In-process Java calls"
      magrathea.clusterNode.storageEngineClusterApplication -> magrathea.clusterNode.clusterControlRatisInfrastructure "7. Commit the next bucket generation through A/B/C quorum" "Transport-neutral control ports"
      magrathea.clusterNode.clusterControlRatisInfrastructure -> magrathea.clusterNode.clusterControlRatisInfrastructure "8. Replicate and commit the generation before success" "Ratis gRPC/HTTP2 with mTLS"
      autolayout lr
    }

    dynamic magrathea.s3ReactiveApiAdapter "ClusterWriteRuntime" {
      title "Runtime: Bounded Fixed-Cluster Whole-Object Write"
      description "Node A coordinates one unconditional, single-part whole-object PUT. Pure storage placement selects fixed nodes A/B/C for N=3; direct replica transfer must obtain W=2 checksum-valid durable acknowledgements, then the A/B/C control quorum commits the object-reference generation before S3 success. There is no degraded write: fewer than two data acknowledgements or loss of control quorum fails publication."
      user -> magrathea.s3ReactiveApiAdapter.objectOperationsHandler "1. Submit unconditional whole-object S3 PutObject through node A" "HTTP"
      magrathea.s3ReactiveApiAdapter.objectOperationsHandler -> magrathea.reactiveObjectStore.reactiveObjectService "2. Invoke existing object write use case" "Java service calls"
      magrathea.reactiveObjectStore.reactiveObjectService -> magrathea.reactiveObjectStore.s3ObjectRepositoryPort "3. Persist through the existing repository boundary" "Repository interfaces"
      magrathea.reactiveObjectStore.s3ObjectRepositoryPort -> magrathea.reactiveRepositoryApplication.s3ObjectCommandRepository "4. Select the cluster-profile repository" "Implemented by"
      magrathea.reactiveRepositoryApplication.s3ObjectCommandRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "5. Enter the existing Storage Engine ACL" "Implements"
      magrathea.storageEngine.storageEngineRepositoryAdapter -> magrathea.clusterNode.storageEngineClusterApplication "6. Coordinate the transport-neutral whole-object write" "In-process Java calls"
      magrathea.clusterNode.storageEngineClusterApplication -> magrathea.storageEngine.storageEngineDomain "7. Use pure storage placement to select A/B/C at N=3/W=2" "In-process Java calls"
      magrathea.clusterNode.storageEngineClusterApplication -> magrathea.clusterNode.clusterDataGrpcInfrastructure "8. Stage and directly transfer the immutable whole-object artifact" "Transport-neutral replica ports"
      magrathea.clusterNode.clusterDataGrpcInfrastructure -> magrathea.clusterNode.clusterDataGrpcInfrastructure "9. Return identity-bound checksum-valid durable acknowledgements from selected nodes" "Application gRPC/HTTP2 streaming with mTLS"
      magrathea.clusterNode.storageEngineClusterApplication -> magrathea.clusterNode.clusterControlRatisInfrastructure "10. Only after W=2, submit the verified object-reference generation" "Transport-neutral control ports"
      magrathea.clusterNode.clusterControlRatisInfrastructure -> magrathea.clusterNode.clusterControlRatisInfrastructure "11. Commit the reference through A/B/C quorum before S3 success" "Ratis gRPC/HTTP2 with mTLS"
      autolayout lr
    }

    dynamic magrathea.s3ReactiveApiAdapter "ClusterFailoverReadRuntime" {
      title "Runtime: Exact-Byte GET After Coordinator A Stops"
      description "After a successful whole-object PUT, coordinator A is stopped. B and C retain the two-voter control quorum. A client uses node B's S3 endpoint; B resolves the committed object-reference generation and returns bytes from a referenced checksum-valid replica. This flow covers one stopped coordinator while B and C remain mutually reachable; it excludes dynamic membership, rebalance, broader partition faults, and rolling upgrades."
      user -> magrathea.s3ReactiveApiAdapter.objectOperationsHandler "1. After stopping A, submit S3 GetObject through node B" "HTTP"
      magrathea.s3ReactiveApiAdapter.objectOperationsHandler -> magrathea.reactiveObjectStore.reactiveObjectService "2. Invoke existing object read use case" "Java service calls"
      magrathea.reactiveObjectStore.reactiveObjectService -> magrathea.reactiveObjectStore.s3ObjectRepositoryPort "3. Read through the existing repository boundary" "Repository interfaces"
      magrathea.reactiveObjectStore.s3ObjectRepositoryPort -> magrathea.reactiveRepositoryApplication.s3ObjectQueryRepository "4. Select the cluster-profile repository" "Implemented by"
      magrathea.reactiveRepositoryApplication.s3ObjectQueryRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "5. Enter the existing Storage Engine ACL on B" "Implements"
      magrathea.storageEngine.storageEngineRepositoryAdapter -> magrathea.clusterNode.storageEngineClusterApplication "6. Coordinate the transport-neutral whole-object read" "In-process Java calls"
      magrathea.clusterNode.storageEngineClusterApplication -> magrathea.clusterNode.clusterControlRatisInfrastructure "7. B resolves the committed reference while B+C retain quorum" "Transport-neutral control ports"
      magrathea.clusterNode.clusterControlRatisInfrastructure -> magrathea.clusterNode.clusterControlRatisInfrastructure "8. B+C serve the authoritative committed generation; A is unavailable" "Ratis gRPC/HTTP2 with mTLS"
      magrathea.clusterNode.storageEngineClusterApplication -> magrathea.clusterNode.clusterDataGrpcInfrastructure "9. Read a referenced whole-object replica and validate checksum and length" "Transport-neutral replica ports"
      magrathea.clusterNode.clusterDataGrpcInfrastructure -> magrathea.clusterNode.clusterDataGrpcInfrastructure "10. Stream exact bytes to B from a surviving referenced replica when needed" "Application gRPC/HTTP2 streaming with mTLS"
      autolayout lr
    }

    dynamic magrathea.s3ReactiveApiAdapter "ClusterCompleteRestartRuntime" {
      title "Runtime: Complete A/B/C Restart Recovery"
      description "All three JVMs stop and discard process memory, then restart from their original non-empty roots. Each node recovers its stable UUID, Ratis state, immutable replicas, and committed bucket/object-reference generations. Reordered seeds do not rewrite persisted membership. An exact-byte GET proceeds through B after recovery; rolling upgrades and membership changes are outside this runtime flow."
      user -> magrathea.s3ReactiveApiAdapter.objectOperationsHandler "1. Before restart, address a consensus-committed whole object through S3" "HTTP"
      magrathea.clusterNode.clusterControlRatisInfrastructure -> magrathea.clusterNode.clusterControlRatisInfrastructure "2. Stop all A/B/C voters after persisted log and snapshots" "Ratis gRPC/HTTP2 with mTLS"
      magrathea.clusterNode.clusterDataGrpcInfrastructure -> magrathea.clusterNode.clusterDataGrpcInfrastructure "3. Stop all A/B/C replica servers with published artifacts on independent roots" "Application gRPC/HTTP2 streaming with mTLS"
      magrathea.clusterNode.clusterControlRatisInfrastructure -> magrathea.clusterNode.clusterControlRatisInfrastructure "4. Restart each voter from its stable UUID and non-empty Ratis root" "Ratis gRPC/HTTP2 with mTLS"
      magrathea.clusterNode.clusterDataGrpcInfrastructure -> magrathea.clusterNode.clusterDataGrpcInfrastructure "5. Restart each replica server from its object root" "Application gRPC/HTTP2 streaming with mTLS"
      magrathea.storageEngine.storageEngineRepositoryAdapter -> magrathea.clusterNode.storageEngineClusterApplication "6. Node B requests the committed object through the cluster profile" "In-process Java calls"
      magrathea.clusterNode.storageEngineClusterApplication -> magrathea.clusterNode.clusterControlRatisInfrastructure "7. Resolve recovered bucket and object-reference generations" "Transport-neutral control ports"
      magrathea.clusterNode.storageEngineClusterApplication -> magrathea.clusterNode.clusterDataGrpcInfrastructure "8. Validate length and checksum and return exact bytes" "Transport-neutral replica ports"
      autolayout lr
    }

    dynamic magrathea.clusterNode "InFlightDiscoveryLeaseFenceRuntime" {
      title "Runtime: Higher-term Discovery Lease Fences a Live Old Leader"
      description "The focused REQ-HEALTH-005 flow uses actual committed Ratis terms and ADR 0103 fixed-voter signed time rather than a process boolean or caller clock as side-effect authority. A successor replaces one active old-term page token while the old JVM remains paused after a missing-target probe; the old ensure is rejected, the successor ensures one canonical target job, and target-local dispatch converges without a request signal."
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.discoveryLeaseCoordinator "1. After leader-ready admission, request finite authority and canonical signed proof for due identity d1 and old term t1" "In-process Reactor calls"
      magrathea.clusterNode.discoveryLeaseCoordinator -> magrathea.clusterNode.clusterControlRatisInfrastructure "2. Verify fixed-voter proof and actual commit term, then commit active token f1" "Transport-neutral maintenance control port"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.wholeReplicaDiscoveryTask "3. Invoke the bounded page under fence (d1, owner/session, t1, f1)" "In-process Reactor calls"
      magrathea.clusterNode.wholeReplicaDiscoveryTask -> magrathea.clusterNode.clusterDataGrpcInfrastructure "4. Observe one missing named target through local or status-only mTLS probe" "Transport-neutral artifact-probe port"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.discoveryLeaseCoordinator "5. After ordinary leadership transfer, request successor authority and canonical signed proof in later term t2" "In-process Reactor calls"
      magrathea.clusterNode.discoveryLeaseCoordinator -> magrathea.clusterNode.clusterControlRatisInfrastructure "6. Verify proof and replace f1 with monotonic token f2 because t2 is the actual higher commit term" "Transport-neutral maintenance control port"
      magrathea.clusterNode.wholeReplicaDiscoveryTask -> magrathea.clusterNode.repairCoordinator "7. Release old t1/f1 page and attempt its target-specific ensure" "In-process Reactor calls"
      magrathea.clusterNode.repairCoordinator -> magrathea.clusterNode.clusterControlRatisInfrastructure "8. Commit rejected STALE_CYCLE_LEASE without creating or changing a job" "Transport-neutral repair control port"
      magrathea.clusterNode.wholeReplicaDiscoveryTask -> magrathea.clusterNode.repairCoordinator "9. Release successor t2/f2 page and submit the exact same target obligation" "In-process Reactor calls"
      magrathea.clusterNode.repairCoordinator -> magrathea.clusterNode.clusterControlRatisInfrastructure "10. Commit one canonical READY repair job under f2" "Transport-neutral repair control port"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.repairDispatchTask "11. A later target-local calendar page queries only its committed UUID work" "In-process Reactor calls"
      magrathea.clusterNode.repairDispatchTask -> magrathea.clusterNode.repairWorker "12. Claim and execute the exact job under repair claim/session fences" "In-process Reactor calls"
      magrathea.clusterNode.repairWorker -> magrathea.clusterNode.clusterDataGrpcInfrastructure "13. Fetch, verify, fsync, atomically publish, and fsync exact target bytes" "Transport-neutral replica and local-artifact ports"
      magrathea.clusterNode.repairWorker -> magrathea.clusterNode.clusterControlRatisInfrastructure "14. Commit SUCCEEDED; schema 9 can restore lease/replay/job authority" "Transport-neutral control ports"
      autolayout lr
    }

    dynamic magrathea.clusterNode "ExpiredDiscoveryLeaseRecoveryRuntime" {
      title "Runtime: Hard Page Timeout Requires Explicit Expired-token Recovery"
      description "The focused REQ-HEALTH-005 expiry flow keeps pages non-renewable and uses ADR 0103 fixed-voter signed time. A real lifecycle timeout cancels one post-probe page while its consensus token remains active but expired and no job exists. A later due page cannot silently acquire authority; the same owner/session must explicitly cite the expired token and a new command-bound proof before receiving a monotonic replacement and continuing discovery."
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.discoveryLeaseCoordinator "1. After leader-ready admission, request finite authority and canonical signed proof for due identity d1" "In-process Reactor calls"
      magrathea.clusterNode.discoveryLeaseCoordinator -> magrathea.clusterNode.clusterControlRatisInfrastructure "2. Verify fixed-voter proof and commit active token f1 with hard non-renewable deadline e1" "Transport-neutral maintenance control port"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.wholeReplicaDiscoveryTask "3. Invoke the bounded page under f1" "In-process Reactor calls"
      magrathea.clusterNode.wholeReplicaDiscoveryTask -> magrathea.clusterNode.clusterDataGrpcInfrastructure "4. Observe one missing target and pause before ensure" "Transport-neutral artifact-probe port"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.discoveryLeaseCoordinator "5. At e1, cancel the page; do not complete, renew, or create work" "In-process Reactor calls"
      magrathea.clusterNode.discoveryLeaseCoordinator -> magrathea.clusterNode.clusterControlRatisInfrastructure "6. On later due d2, signed ordinary acquisition returns EXPIRED_RECOVERY_REQUIRED with f1 unchanged" "Transport-neutral maintenance control port"
      magrathea.clusterNode.discoveryLeaseCoordinator -> magrathea.clusterNode.clusterControlRatisInfrastructure "7. Submit explicit recovery proof citing f1, same owner/session and actual term; commit f2/RECLAIMED_EXPIRED" "Transport-neutral maintenance control port"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.wholeReplicaDiscoveryTask "8. Invoke the later bounded page under f2" "In-process Reactor calls"
      magrathea.clusterNode.wholeReplicaDiscoveryTask -> magrathea.clusterNode.repairCoordinator "9. Submit the exact target obligation only under f2" "In-process Reactor calls"
      magrathea.clusterNode.repairCoordinator -> magrathea.clusterNode.clusterControlRatisInfrastructure "10. Commit one canonical READY job; delayed f1 ensure/completion remain stale" "Transport-neutral repair control port"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.repairDispatchTask "11. A later target-local page queries committed UUID work" "In-process Reactor calls"
      magrathea.clusterNode.repairDispatchTask -> magrathea.clusterNode.repairWorker "12. Claim and execute the exact job" "In-process Reactor calls"
      magrathea.clusterNode.repairWorker -> magrathea.clusterNode.clusterDataGrpcInfrastructure "13. Fetch, verify, fsync, atomically publish, and fsync exact target bytes" "Transport-neutral replica and local-artifact ports"
      magrathea.clusterNode.repairWorker -> magrathea.clusterNode.clusterControlRatisInfrastructure "14. Commit SUCCEEDED; schema 9 restores recovery replay and lease/job facts" "Transport-neutral control ports"
      autolayout lr
    }

    dynamic magrathea.clusterNode "SignedMaintenanceTimeAuthorityRuntime" {
      title "Runtime: Signed Fixed-voter Maintenance-time Authority"
      description "Exact 0e24a4ec focused REQ-HEALTH-005 flow. Acquire and RecoverExpired carry canonical command-bound fixed-A/B/C X.509 observations. Deterministic Ratis apply chooses a coherent two-of-three majority within one second, excludes one signer ten minutes fast, uses the earliest selected instant, reads no local clock, and exposes only sanitized evidence."
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.discoveryLeaseCoordinator "1. Admit a calendar due instant and request whole-replica Acquire for exact due, owner/session, actual term, and deadline" "In-process Reactor calls"
      magrathea.clusterNode.discoveryLeaseCoordinator -> magrathea.clusterNode.maintenanceTimeAuthority "2. Build the canonical Acquire challenge; no request or Admin read can trigger collection" "MaintenanceTimeProofSource"
      magrathea.clusterNode.maintenanceTimeAuthority -> magrathea.clusterNode.clusterDataGrpcInfrastructure "3. Sign locally and request bounded AttestTime from the other named UUID-bound mTLS voters" "Internal protobuf/gRPC"
      magrathea.clusterNode.maintenanceTimeAuthority -> magrathea.clusterNode.clusterDataGrpcInfrastructure "4. Collect three mounted-control-certificate attestations; one observation is ten minutes fast" "Internal protobuf/gRPC"
      magrathea.clusterNode.discoveryLeaseCoordinator -> magrathea.clusterNode.clusterControlRatisInfrastructure "5. Commit Acquire with the complete proof and actual transaction term" "Transport-neutral maintenance control port"
      magrathea.clusterNode.maintenanceTimeAuthority -> magrathea.clusterNode.clusterControlRatisInfrastructure "6. Validate trust, signed-time certificate validity, URI membership, uniqueness, challenge, signature, quorum and skew; select the coherent pair's earliest instant" "In-process control adapter"
      magrathea.clusterNode.discoveryLeaseCoordinator -> magrathea.clusterNode.clusterControlRatisInfrastructure "7. Observe committed f1 plus sanitized QUORUM_X509 evidence; invalid proof returns UNTRUSTED_TIME without authority" "Transport-neutral maintenance control port"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.discoveryLeaseCoordinator "8. After real hard timeout and later due d2, explicitly request RecoverExpired bound to exact f1 and same owner/session" "In-process Reactor calls"
      magrathea.clusterNode.discoveryLeaseCoordinator -> magrathea.clusterNode.maintenanceTimeAuthority "9. Collect a new canonical RecoverExpired proof; the fast voter remains excluded" "MaintenanceTimeProofSource"
      magrathea.clusterNode.discoveryLeaseCoordinator -> magrathea.clusterNode.clusterControlRatisInfrastructure "10. Deterministically commit monotonic f2/RECLAIMED_EXPIRED; schema 9 restores identical lease/replay/evidence facts" "Transport-neutral maintenance control port"
      magrathea.bootstrapApplication.clusterAdminStatusProvider -> magrathea.clusterNode.clusterControlRatisInfrastructure "11. Read only source, authoritative/earliest/latest instants, signer UUIDs, skew and challenge hash" "In-process control/status port"
      autolayout lr
    }

    dynamic magrathea.s3ReactiveApiAdapter "MissingReplicaRepairRuntime" {
      title "Runtime: Missing-local GET Isolation and Later Calendar Repair"
      description "Known local absence is checked before response commitment. The S3 request returns ServiceUnavailable and creates no repair job, transfer, signal, or task wake-up. At a later admitted calendar instant, bounded discovery and dispatch tasks derive the obligation from the current committed reference, repair under existing fences, and allow a later GET to read B locally."
      user -> magrathea.s3ReactiveApiAdapter.objectOperationsHandler "1. Submit S3 GetObject to fixed target node B" "HTTP"
      magrathea.s3ReactiveApiAdapter.objectOperationsHandler -> magrathea.reactiveObjectStore.reactiveObjectService "2. Invoke the existing object read use case" "Java service calls"
      magrathea.reactiveObjectStore.reactiveObjectService -> magrathea.reactiveObjectStore.s3ObjectRepositoryPort "3. Read through the object repository port" "Repository interfaces"
      magrathea.reactiveObjectStore.s3ObjectRepositoryPort -> magrathea.reactiveRepositoryApplication.s3ObjectQueryRepository "4. Select the cluster-profile query repository" "Implemented by"
      magrathea.reactiveRepositoryApplication.s3ObjectQueryRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "5. Resolve current reference and observe missing B bytes" "Implements"
      user -> magrathea.s3ReactiveApiAdapter.objectOperationsHandler "6. Observe typed ServiceUnavailable with no maintenance side effect" "HTTP"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.repairCoordinator "7. On a later calendar cycle, discover and ensure the canonical B obligation" "In-process Reactor calls"
      magrathea.clusterNode.repairCoordinator -> magrathea.clusterNode.clusterControlRatisInfrastructure "8. Commit or deduplicate READY work" "Transport-neutral repair control port"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.repairDispatchTask "9. Invoke one bounded target-local dispatch page" "In-process Reactor calls"
      magrathea.clusterNode.repairDispatchTask -> magrathea.clusterNode.repairWorker "10. Delegate the exact committed job" "In-process Reactor calls"
      magrathea.clusterNode.repairWorker -> magrathea.clusterNode.clusterDataGrpcInfrastructure "11. Fetch C through bounded mTLS frames, verify, fsync, atomically publish, and fsync B's directory" "Transport-neutral replica and local-artifact ports"
      magrathea.clusterNode.repairWorker -> magrathea.clusterNode.clusterControlRatisInfrastructure "12. Commit SUCCEEDED only after exact durable publication" "Transport-neutral control ports"
      user -> magrathea.s3ReactiveApiAdapter.objectOperationsHandler "13. Submit a later GET; B now serves its verified local artifact" "HTTP"
      autolayout lr
    }

    dynamic magrathea.s3ReactiveApiAdapter "CorruptReplicaRepairRuntime" {
      title "Runtime: Single-Pass Corruption Fails Without Scheduling and a Later Cycle Repairs"
      description "A present local artifact is opened once and streamed while length and SHA-256 are calculated incrementally. Corruption fails the current GET and is never transparently retried; that request creates no repair authority or wake-up. A later calendar cycle independently discovers, fences, and repairs the committed obligation; only a later GET may benefit."
      user -> magrathea.s3ReactiveApiAdapter.objectOperationsHandler "1. Submit S3 GetObject to fixed target node B" "HTTP"
      magrathea.s3ReactiveApiAdapter.objectOperationsHandler -> magrathea.reactiveObjectStore.reactiveObjectService "2. Invoke the existing object read use case" "Java service calls"
      magrathea.reactiveObjectStore.reactiveObjectService -> magrathea.reactiveObjectStore.s3ObjectRepositoryPort "3. Read through the object repository port" "Repository interfaces"
      magrathea.reactiveObjectStore.s3ObjectRepositoryPort -> magrathea.reactiveRepositoryApplication.s3ObjectQueryRepository "4. Select the cluster-profile query repository" "Implemented by"
      magrathea.reactiveRepositoryApplication.s3ObjectQueryRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "5. Stream B once and detect the committed checksum mismatch" "Implements"
      user -> magrathea.s3ReactiveApiAdapter.objectOperationsHandler "6. Observe integrity failure with no repair job, signal, or transparent retry" "HTTP"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.repairCoordinator "7. At a later admitted cycle, inspect current B and ensure canonical repair authority" "In-process Reactor calls"
      magrathea.clusterNode.repairCoordinator -> magrathea.clusterNode.clusterControlRatisInfrastructure "8. Commit or deduplicate the target-local job" "Transport-neutral repair control port"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.repairDispatchTask "9. Invoke one bounded target-local dispatch page" "In-process Reactor calls"
      magrathea.clusterNode.repairDispatchTask -> magrathea.clusterNode.repairWorker "10. Dispatch the exact committed job sequentially" "In-process Reactor calls"
      magrathea.clusterNode.repairWorker -> magrathea.clusterNode.clusterDataGrpcInfrastructure "11. Fetch C into token staging, verify completely, fsync, atomically replace, and fsync B's directory" "Transport-neutral replica and local-artifact ports"
      magrathea.clusterNode.repairWorker -> magrathea.clusterNode.clusterControlRatisInfrastructure "12. Commit SUCCEEDED only after durable exact publication" "Transport-neutral control ports"
      user -> magrathea.s3ReactiveApiAdapter.objectOperationsHandler "13. Submit a later GET; this is the first successful response after detection" "HTTP"
      autolayout lr
    }

    dynamic magrathea.clusterNode "RepairRestartRetryRuntime" {
      title "Runtime: Bounded Repair Reconciliation Across Restart or Leader Change"
      description "Snapshot version 2 and log replay preserve canonical jobs, attempt history, process sessions, claim generations, retry state, and deduplicated results; version 1 loads with no invented jobs. ClusterNodeRuntime creates a new process session and timer-free tasks; the bootstrap calendar resumes bounded committed-state queries after voter/data startup. Leader change has no job-bearing callback. Expired reclaim uses a newer generation that fences the old token, and an already-valid target completes idempotently."
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.repairCoordinator "1. Discover and ensure one canonical current-generation obligation" "In-process Reactor calls"
      magrathea.clusterNode.repairCoordinator -> magrathea.clusterNode.clusterControlRatisInfrastructure "2. Commit or deduplicate durable work" "Transport-neutral repair control port"
      magrathea.clusterNode.repairDispatchTask -> magrathea.clusterNode.repairWorker "3. Dispatch a committed job for claim generation g1" "In-process Reactor calls"
      magrathea.clusterNode.repairWorker -> magrathea.clusterNode.clusterControlRatisInfrastructure "4. Commit the g1 process-session claim and recheck currentness" "Transport-neutral control ports"
      magrathea.clusterNode.repairWorker -> magrathea.clusterNode.clusterDataGrpcInfrastructure "5. Perform a bounded side effect, potentially publishing exact bytes before completion is acknowledged" "Transport-neutral replica and local-artifact ports"
      magrathea.clusterNode.clusterDataGrpcInfrastructure -> magrathea.clusterNode.clusterDataGrpcInfrastructure "6. Keep payload bytes and token staging outside Ratis snapshots and logs" "Application gRPC/HTTP2 streaming with mTLS"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.repairDispatchTask "7. On process stop, cancel the active calendar-owned page; committed jobs remain authoritative" "In-process Reactor calls"
      magrathea.clusterNode.clusterControlRatisInfrastructure -> magrathea.clusterNode.clusterControlRatisInfrastructure "8. Restore snapshot v2 plus log, or elect another leader, while preserving monotonic fences" "Ratis gRPC/HTTP2 with mTLS"
      magrathea.bootstrapApplication.systemHealthCoordinator -> magrathea.clusterNode.repairDispatchTask "9. After voter and data startup, invoke a later bounded calendar page under the new process session" "In-process Reactor calls"
      magrathea.clusterNode.repairDispatchTask -> magrathea.clusterNode.clusterControlRatisInfrastructure "10. Query READY, due RETRY_WAIT, and expired CLAIMED work; reclaim only through generation g2" "Transport-neutral repair query port"
      magrathea.clusterNode.repairDispatchTask -> magrathea.clusterNode.repairWorker "11. Dispatch the current g2 claim" "In-process Reactor calls"
      magrathea.clusterNode.repairWorker -> magrathea.clusterNode.clusterDataGrpcInfrastructure "12. Probe the target and treat an already-valid exact artifact as idempotent success" "Transport-neutral replica and local-artifact ports"
      magrathea.clusterNode.repairWorker -> magrathea.clusterNode.clusterControlRatisInfrastructure "13. Commit SUCCEEDED for g2; reject any late g1 completion as stale with no state effect" "Transport-neutral control ports"
      autolayout lr
    }

    dynamic magrathea.s3ReactiveApiAdapter "CreateBucketRuntime" {
      title "Runtime: CreateBucket"
      description "PUT /{bucket} creates a Bucket aggregate root and persists it in reactive-infrastructure."
      user -> magrathea.s3ReactiveApiAdapter.bucketOperationsHandler "1. PUT /{bucket}" "HTTP"
      magrathea.s3ReactiveApiAdapter.bucketOperationsHandler -> magrathea.reactiveBucketManagement.reactiveBucketService "2. CreateBucket use case" "Java service calls"
      magrathea.reactiveBucketManagement.reactiveBucketService -> magrathea.reactiveBucketManagement.bucketRepositoryPort "3. Persist Bucket aggregate via domain repository port" "Repository interfaces"
      magrathea.reactiveBucketManagement.bucketRepositoryPort -> magrathea.reactiveRepositoryApplication.bucketCommandRepository "4. CQS command interface" "Implemented by"
      magrathea.reactiveRepositoryApplication.bucketCommandRepository -> magrathea.reactiveInfrastructure.inMemoryReactiveBucketRepository "5. Persist Bucket aggregate" "Implements"
      autolayout lr
    }

    dynamic magrathea.s3ReactiveApiAdapter "PutObjectRuntime" {
      title "Runtime: PutObject"
      description "PutObject verifies the bucket, then persists object metadata and content. Two persistence implementations exist: in-memory (reactive-infrastructure) and storage-engine profile (storage-engine)."
      user -> magrathea.s3ReactiveApiAdapter.objectOperationsHandler "1. PUT /{bucket}/{key}" "HTTP"
      magrathea.s3ReactiveApiAdapter.objectOperationsHandler -> magrathea.reactiveBucketManagement.reactiveBucketService "2. Verify bucket exists" "Java service calls"
      magrathea.reactiveBucketManagement.reactiveBucketService -> magrathea.reactiveBucketManagement.bucketRepositoryPort "3. Read bucket aggregate via domain repository port" "Repository interfaces"
      magrathea.reactiveBucketManagement.bucketRepositoryPort -> magrathea.reactiveRepositoryApplication.bucketQueryRepository "4. CQS query interface" "Implemented by"
      magrathea.reactiveRepositoryApplication.bucketQueryRepository -> magrathea.reactiveInfrastructure.inMemoryReactiveBucketRepository "5. Read bucket aggregate" "Implements"
      magrathea.s3ReactiveApiAdapter.objectOperationsHandler -> magrathea.reactiveObjectStore.reactiveObjectService "6. PutObject use case" "Java service calls"
      magrathea.reactiveObjectStore.reactiveObjectService -> magrathea.reactiveObjectStore.s3ObjectRepositoryPort "7. Persist object metadata and content via domain repository port" "Repository interfaces"
      magrathea.reactiveObjectStore.s3ObjectRepositoryPort -> magrathea.reactiveRepositoryApplication.s3ObjectCommandRepository "8. CQS command interface" "Implemented by"
      magrathea.reactiveRepositoryApplication.s3ObjectCommandRepository -> magrathea.reactiveInfrastructure.inMemoryReactiveS3ObjectRepository "9. Persist object metadata and bytes (in-memory profile)" "Implements"
      magrathea.reactiveRepositoryApplication.s3ObjectCommandRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "9b. Persist object metadata and bytes (storage-engine profile)" "Implements"
      autolayout lr
    }

    dynamic magrathea.s3ReactiveApiAdapter "GetObjectRuntime" {
      title "Runtime: GetObject"
      description "GetObject verifies the bucket, then loads object metadata and binary content. Two persistence implementations exist: in-memory (reactive-infrastructure) and storage-engine profile (storage-engine)."
      user -> magrathea.s3ReactiveApiAdapter.objectOperationsHandler "1. GET /{bucket}/{key}" "HTTP"
      magrathea.s3ReactiveApiAdapter.objectOperationsHandler -> magrathea.reactiveBucketManagement.reactiveBucketService "2. Verify bucket exists" "Java service calls"
      magrathea.reactiveBucketManagement.reactiveBucketService -> magrathea.reactiveBucketManagement.bucketRepositoryPort "3. Read bucket aggregate via domain repository port" "Repository interfaces"
      magrathea.reactiveBucketManagement.bucketRepositoryPort -> magrathea.reactiveRepositoryApplication.bucketQueryRepository "4. CQS query interface" "Implemented by"
      magrathea.reactiveRepositoryApplication.bucketQueryRepository -> magrathea.reactiveInfrastructure.inMemoryReactiveBucketRepository "5. Read bucket aggregate" "Implements"
      magrathea.s3ReactiveApiAdapter.objectOperationsHandler -> magrathea.reactiveObjectStore.reactiveObjectService "6. GetObject use case" "Java service calls"
      magrathea.reactiveObjectStore.reactiveObjectService -> magrathea.reactiveObjectStore.s3ObjectRepositoryPort "7. Read object metadata and content via domain repository port" "Repository interfaces"
      magrathea.reactiveObjectStore.s3ObjectRepositoryPort -> magrathea.reactiveRepositoryApplication.s3ObjectQueryRepository "8. CQS query interface" "Implemented by"
      magrathea.reactiveRepositoryApplication.s3ObjectQueryRepository -> magrathea.reactiveInfrastructure.inMemoryReactiveS3ObjectRepository "9. Read object metadata and bytes (in-memory profile)" "Implements"
      magrathea.reactiveRepositoryApplication.s3ObjectQueryRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "9b. Read object metadata and bytes (storage-engine profile)" "Implements"
      autolayout lr
    }

    dynamic magrathea.s3ReactiveApiAdapter "MultipartUploadRuntime" {
      title "Runtime: Multipart upload lifecycle"
      description "Multipart endpoints manage upload sessions and uploaded part state. Two persistence implementations exist: in-memory (reactive-infrastructure) and storage-engine profile (storage-engine)."
      user -> magrathea.s3ReactiveApiAdapter.multipartHandler "1. POST/PUT/GET/DELETE multipart endpoints" "HTTP"
      magrathea.s3ReactiveApiAdapter.multipartHandler -> magrathea.reactiveObjectStore.reactiveMultipartUploadService "2. Multipart upload lifecycle use cases" "Java service calls"
      magrathea.reactiveObjectStore.reactiveMultipartUploadService -> magrathea.reactiveObjectStore.multipartUploadRepositoryPort "3. Persist/load multipart upload state via domain repository port" "Repository interfaces"
      magrathea.reactiveObjectStore.multipartUploadRepositoryPort -> magrathea.reactiveRepositoryApplication.multipartUploadCommandRepository "4. CQS command interface" "Implemented by"
      magrathea.reactiveObjectStore.multipartUploadRepositoryPort -> magrathea.reactiveRepositoryApplication.multipartUploadQueryRepository "5. CQS query interface" "Implemented by"
      magrathea.reactiveRepositoryApplication.multipartUploadCommandRepository -> magrathea.reactiveInfrastructure.inMemoryReactiveMultipartUploadRepository "6. Persist multipart upload state (in-memory profile)" "Implements"
      magrathea.reactiveRepositoryApplication.multipartUploadQueryRepository -> magrathea.reactiveInfrastructure.inMemoryReactiveMultipartUploadRepository "7. Read multipart upload state (in-memory profile)" "Implements"
      magrathea.reactiveRepositoryApplication.multipartUploadCommandRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "6b. Persist multipart upload state (storage-engine profile)" "Implements"
      magrathea.reactiveRepositoryApplication.multipartUploadQueryRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "7b. Read multipart upload state (storage-engine profile)" "Implements"
      autolayout lr
    }

    dynamic magrathea.s3ReactiveApiAdapter "BucketConfigurationRuntime" {
      title "Runtime: Bucket Configuration"
      description "GET/PUT/DELETE /{bucket}?{config} dispatches to S3BucketConfigHandler which uses registry/strategy pattern to call ReactiveBucketService methods that update the Bucket aggregate root with dedicated with* config methods."
      user -> magrathea.s3ReactiveApiAdapter.bucketConfigHandler "1. GET/PUT/DELETE /{bucket}?{config}" "HTTP"
      magrathea.s3ReactiveApiAdapter.bucketConfigHandler -> magrathea.reactiveBucketManagement.reactiveBucketService "2. Dispatch to {get|put|delete}{Config} via registry strategy" "Java service calls"
      magrathea.reactiveBucketManagement.reactiveBucketService -> magrathea.reactiveBucketManagement.bucket "3. Read/update Bucket aggregate root with dedicated with* config method" "Java calls"
      magrathea.reactiveBucketManagement.reactiveBucketService -> magrathea.reactiveBucketManagement.bucketRepositoryPort "4. Persist Bucket aggregate via domain repository port" "Repository interfaces"
      magrathea.reactiveBucketManagement.bucketRepositoryPort -> magrathea.reactiveRepositoryApplication.bucketCommandRepository "5. CQS command interface" "Implemented by"
      magrathea.reactiveRepositoryApplication.bucketCommandRepository -> magrathea.reactiveInfrastructure.inMemoryReactiveBucketRepository "6. Persist updated Bucket aggregate with configuration" "Implements"
      autolayout lr
    }

    dynamic magrathea.s3ReactiveApiAdapter "PhaseFAdvancedOperationsRuntime" {
      title "Runtime: Advanced Object and Bucket Operations"
      description "Legal hold, retention, torrent, restore, select, Object Lambda, rename, encryption update, ABAC, object lock, session, and metadata/table configuration follow the RouterFunction dispatch and service delegation pattern. Two persistence implementations exist: in-memory (reactive-infrastructure) and the storage-engine profile (storage-engine)."
      user -> magrathea.s3ReactiveApiAdapter.objectOperationsHandler "1. Advanced object request (rename, torrent, restore, select, Object Lambda)" "HTTP"
      user -> magrathea.s3ReactiveApiAdapter.objectMetadataHandler "2. Advanced metadata request (legal hold, retention, encryption update)" "HTTP"
      user -> magrathea.s3ReactiveApiAdapter.sessionHandler "3. CreateSession request" "HTTP"
      user -> magrathea.s3ReactiveApiAdapter.bucketConfigHandler "4. Advanced config request (ABAC, object lock, metadata/table config)" "HTTP"
      magrathea.s3ReactiveApiAdapter.objectOperationsHandler -> magrathea.reactiveObjectStore.reactiveObjectService "5. Delegate object operations to ReactiveObjectService" "Java service calls"
      magrathea.s3ReactiveApiAdapter.objectMetadataHandler -> magrathea.reactiveObjectStore.reactiveObjectService "6. Delegate metadata operations to ReactiveObjectService" "Java service calls"
      magrathea.s3ReactiveApiAdapter.sessionHandler -> magrathea.reactiveBucketManagement.reactiveBucketService "7. Delegate session creation to ReactiveBucketService" "Java service calls"
      magrathea.s3ReactiveApiAdapter.bucketConfigHandler -> magrathea.reactiveBucketManagement.reactiveBucketService "8. Delegate advanced config to ReactiveBucketService" "Java service calls"
      magrathea.reactiveObjectStore.reactiveObjectService -> magrathea.reactiveObjectStore.s3ObjectRepositoryPort "9. Persist/load object data via repository port" "Repository interfaces"
      magrathea.reactiveBucketManagement.reactiveBucketService -> magrathea.reactiveBucketManagement.bucketRepositoryPort "10. Persist/load bucket data via repository port" "Repository interfaces"
      magrathea.reactiveObjectStore.s3ObjectRepositoryPort -> magrathea.reactiveRepositoryApplication.s3ObjectCommandRepository "11. CQS command interface" "Implemented by"
      magrathea.reactiveObjectStore.s3ObjectRepositoryPort -> magrathea.reactiveRepositoryApplication.s3ObjectQueryRepository "12. CQS query interface" "Implemented by"
      magrathea.reactiveBucketManagement.bucketRepositoryPort -> magrathea.reactiveRepositoryApplication.bucketCommandRepository "13. CQS command interface" "Implemented by"
      magrathea.reactiveBucketManagement.bucketRepositoryPort -> magrathea.reactiveRepositoryApplication.bucketQueryRepository "14. CQS query interface" "Implemented by"
      magrathea.reactiveRepositoryApplication.s3ObjectCommandRepository -> magrathea.reactiveInfrastructure.inMemoryReactiveS3ObjectRepository "15. Persist/load S3Object data (in-memory profile)" "Implements"
      magrathea.reactiveRepositoryApplication.bucketCommandRepository -> magrathea.reactiveInfrastructure.inMemoryReactiveBucketRepository "16. Persist/load bucket data (in-memory profile)" "Implements"
      magrathea.reactiveRepositoryApplication.s3ObjectCommandRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "15b. Persist/load S3Object data (storage-engine profile)" "Implements"
      magrathea.reactiveRepositoryApplication.s3ObjectQueryRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "16b. Load S3Object data (storage-engine profile)" "Implements"
      magrathea.reactiveRepositoryApplication.bucketCommandRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "17b. Persist/load bucket data (storage-engine profile)" "Implements"
      magrathea.reactiveRepositoryApplication.bucketQueryRepository -> magrathea.storageEngine.storageEngineRepositoryAdapter "18b. Load bucket data (storage-engine profile)" "Implements"
      autolayout lr
    }

    deployment magrathea "Fixed Three-Node Runtime" "FixedThreeNodeRuntimeDeployment" {
      title "Deployment: Fixed A/B/C Runtime with Bounded Repair"
      description "Each JVM co-locates ClusterNodeRuntime, one Ratis voter, one replica server/client set, timer-free health tasks, and fenced workers. Bootstrap owns the sole process UTC calendar and one maintenance bulkhead, starts it after control/data services, and stops it first. Ratis replicates authority metadata only; direct mTLS gRPC and token-specific filesystem staging carry payload. The topology excludes dynamic membership and broad production-scale lifecycle claims."
      include *
      autolayout tb
    }

    deployment magrathea "Fixed Three-Node Acceptance" "FixedThreeNodeAcceptanceDeployment" {
      title "Deployment: Isolated Real-Process A/B/C Acceptance Topology"
      description "Real child JVMs run isolated A/B/C roots with ephemeral test-local CA/certificate/trust fixtures. Node A is the initial S3 coordinator, node B is the surviving read and repair target, and node C is a surviving voter and named repair source. WebTestClient and AWS CLI drive the existing S3 endpoint. The ephemeral PKI is test-only; production certificate enrollment, custody, rotation, revocation, and expiry monitoring are outside this topology."
      include *
      autolayout tb
    }

    styles {
      element "Person" {
        shape person
        background #ffffff
        color #444444
      }
      element "Software System" {
        background #1168bd
        color #ffffff
      }
      element "Container" {
        background #438dd5
        color #ffffff
      }
      element "Database" {
        shape cylinder
        background #438dd5
        color #ffffff
      }
      element "Component" {
        background #85bbf0
        color #000000
      }
      element "FixedClusterRuntime" {
        background #2f855a
        color #ffffff
        stroke #22543d
      }
      element "ExcludedScope" {
        background #6b7280
        color #ffffff
        stroke #374151
      }
      relationship "ExcludedScope" {
        color #6b7280
        dashed true
      }
    }

    theme default
  }
}
