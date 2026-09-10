# Reactive-execution source coverage ledger

Companion to the [delivery roadmap](reactive-execution.md), anchored to production revision
`8f10d691f92e3a11afc97a2e4ba5e3ce6a244a4e`. This is a manually maintained **planning input**,
not generated acceptance evidence or the source of product requirements.

All 125 distinct files in the initial sync-I/O, lock, scheduler, aggregation and wait/subscription
candidate inventories are assigned below. Additional caller, lifecycle and library-composition
anchors are included because keyword inventories miss them. A row means **review and disposition
required**; it does not mean every method in that file is defective or that its bound is validated.
No row is closed by this document. Low-use, legacy, startup and opt-in code is not excluded.

RX-00 now provides a [deterministic AST inventory](reactive-execution-method-inventory.md) of the
complete production tree and a [reviewed caller/budget catalog](reactive-execution-budgets.md).
Exact syntax scopes and source hashes are available, but syntactic inbound names are not resolved
runtime callers. The [manual registry](reactive-execution-reviewed-boundaries.json) now source-binds
796 exact scopes in 26 caller/profile/terminal groups, including inherited/default composition,
after the duplicate multipart-store factory was removed in favor of a Spring alias.
The [request/audit budget review](reactive-execution-request-budgets.md) separates source-checked numeric
provenance and configured input allowance from actual retained bytes and provider termination.
The [library audit](reactive-execution-library-defaults.md) traces concrete factories and Maven scopes.
The [lifecycle continuation](reactive-execution-lifecycle-review.md) distinguishes 47 targeted Java files
from 72 source/POM guards; 111 ledger files still have no targeted scope review. Explicit RXA-001 accepts
ADRs 0105/0106 and PROP-EXPIRY as design, not any native call site or runtime. Technical reviews remain
partial; no row is closed automatically.
The [125 original paths](reactive-execution-initial-candidates.txt) are preserved separately so
regeneration cannot silently drop an initial candidate. RX-12 rechecks the entire production tree.
Libraries, inherited methods and files without a keyword hit remain in the reachability review.

The paths in each table are relative to the stated module/base. The final column describes the
**disposition to establish**: asynchronous conversion, bounded streaming, explicit platform residual,
verified removal/test isolation, or evidenced bounded pure computation. Multiple waves distinguish
request work from initialization and shutdown in the same class. Full wave gates live in the roadmap.

## admin-api-adapter

Base: `src/main/java/com/example/magrathea/admin/`

| Source | Waves | Disposition to establish |
|---|---|---|
| `infrastructure/ConfiguredAdminBackendStatusProvider.java` | RX-02, RX-11 | Explicit async filesystem-status provider/residual; no implicit global scheduler; status does not launch maintenance. |
| `web/AdminRouter.java` | RX-05, RX-11 | Finite catalog/report/validation bodies and fixed readiness collections; drain Admin mutations without losing their terminal outcome. |

## bootstrap-application

Base: `src/main/java/com/example/magrathea/bootstrap/`

| Source | Waves | Disposition to establish |
|---|---|---|
| `AdminServerConfig.java` | RX-10, RX-11 | Bind/disposal completion, partial-start failure and real graceful drain; explicit bounded framework lifecycle residual if required. |
| `ClusterNodeRuntime.java` | RX-06, RX-07, RX-10, RX-11 | Async client/port composition; bounded fixed-voter collection; transactional init and complete client/server/CPU lifecycle; no monitor-held slow work for status. |
| `ClusterMultipartExpiryTask.java` | RX-01, RX-09 | Typed lazy cycle result, pre-terminal scan release, shared deletion budget and retained continuation/failure semantics. |
| `ClusterMultipartPartReclaimStore.java` | RX-01, RX-09 | Emit page results after completion; distinguish absent/failed parts; stop finite traversal and preserve authority. |
| `LocalS3KeyManagementAdminAdapter.java` | RX-03, RX-11 | Owned asynchronous rotation boundary instead of implicit boundedElastic; completion/drain preserves the durable generation. |
| `SystemHealthCycleBudget.java` | RX-01, RX-09 | Retain finite synchronous accounting only with explicit bounds; consume actual page outcomes across providers. |
| `SystemHealthMaintenanceConfig.java` | RX-01, RX-09 | Remove eager status snapshot; verify every provider's execution context, signed authority and result mapping. |
| `SystemHealthMaintenanceCoordinator.java` | RX-09, RX-11 | Retain sole lifecycle subscription/calendar with finite tasks/queue/timers; prove cancel/drain and no timer-thread I/O. |

## cluster-control-ratis-infrastructure

Base: `src/main/java/com/example/magrathea/storageengine/cluster/infrastructure/control/ratis/`

| Source | Waves | Disposition to establish |
|---|---|---|
| `ClusterControlStateMachine.java` | RX-07, RX-10 | Preserve deterministic serialized decisions; bound enumeration/retention and isolate snapshot I/O within the Ratis lifecycle. |
| `ControlPlaneCodec.java` | RX-07, RX-08 | Bounded command/page encoding/decoding; ordinary String.join is not a wait; do not accept arbitrary field sizes. |
| `FixedThreeNodeRatisCluster.java` | RX-07, RX-11 | Remove implicit global scheduler/waits, or move verified test-only orchestration to test support; deterministic close. |
| `PersistedNodeIdentityStore.java` | RX-10, RX-11 | Owned bounded initialization/atomic identity publication; native force/move residual retains ordering. |
| `RatisControlPlaneAdapter.java` | RX-07 | Asynchronous reusable client, bounded in-flight/retry/cancel and committed-but-reply-lost outcomes. |
| `RatisPeerIdentity.java` | RX-08, RX-10 | Bounded certificate parse/load with immutable identity publication; no repeated hidden disk lookup. |
| `RatisTlsConfig.java` | RX-10 | Bounded file validation and library TLS initialization, including fail-before-start cleanup. |
| `SingleNodeRatisVoter.java` | RX-07, RX-11 | Async/owned voter lifecycle and leadership operations; status must not wait behind I/O; bounded termination. |
| `X509MaintenanceTimeProofVerifier.java` | RX-08, RX-10 | Bounded trust loading/signature verification; preserve fixed-voter fail-closed authority and safe resource ownership. |

## cluster-data-grpc-infrastructure

Base: `src/main/java/com/example/magrathea/cluster/data/grpc/`

| Source | Waves | Disposition to establish |
|---|---|---|
| `BoundedReplicaFaultEvidenceWriter.java` | RX-08, RX-11 | Replace polling with completion/admission signals; preserve finite evidence queue and drain. |
| `CommittedEcShardFaultAdapter.java` | RX-08, RX-11 | Compose gate/restore completion instead of parked await/join; explicit bounded file residuals and fail-closed evidence. |
| `FileLocalArtifactStore.java` | RX-06, RX-10 | Async source/sink/repair acceptance and verification; bounded initialization and publication residuals, no callback-blocking file channel. |
| `GrpcReplicaClient.java` | RX-06, RX-11 | Event-driven readiness; admitted async source/sink work; finite queues/deadlines and fully terminated producer/channel. |
| `GrpcReplicaServer.java` | RX-06, RX-11 | Finite callback/stream/timer/decision retention, async disk acceptance and terminal cleanup; isolate intentional slow-acceptance fault mode. |
| `ReplicaTransferLimits.java` | RX-06 | Every advertised queue/frame/retry/deadline field is enforced or removed with a revised contract. |
| `ReplicaTlsConfig.java` | RX-10 | Bound certificate/trust validation and TLS library initialization. |
| `X509MaintenanceTimeAttestationSigner.java` | RX-08, RX-10 | Bounded key/certificate load and signing execution; no disclosure or trust/authority weakening. |

## object-store-reactive-application

Base: `src/main/java/com/example/magrathea/reactive/application/service/`

| Source | Waves | Disposition to establish |
|---|---|---|
| `ReactiveObjectService.java` | RX-02, RX-03, RX-05 | Trace immediate cache-hit and async callers; compose metadata/object operations and paged queries without hidden subscriptions. |
| `ReactiveMultipartUploadService.java` | RX-03, RX-04, RX-05 | Compose async state/body verification and finite multipart queries while preserving complete/abort semantics. |

## object-store-reactive-infrastructure

Base: `src/main/java/com/example/magrathea/reactive/infrastructure/adapter/persistence/`

| Source | Waves | Disposition to establish |
|---|---|---|
| `FileSystemReactiveMultipartUploadRepository.java` | RX-03, RX-10 | Migrate legacy filesystem operations/global scheduler defaults or remove/move after profile/caller review; constructor/reset remain, with no reload method in the reviewed revision. |

## object-store-reactive-repository-storage-engine-infrastructure

Base: `src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/`

| Source | Waves | Disposition to establish |
|---|---|---|
| `BoundedReactiveStripedLease.java` | RX-03, RX-08 | Preserve bounded non-parking FIFO/iterative drain; evidence short monitor sections and cancellation slot ownership. |
| `BucketStore.java` | RX-03, RX-10 | Async durable mutation and bounded restart index; retain cache-only lookup rather than adding meaningless hops. |
| `ClusterReactiveS3ObjectRepository.java` | RX-06, RX-07, RX-08 | Compose async artifact/control ports; remove global scheduler fallbacks and bound cluster materialization. |
| `DirectoryForceBatcher.java` | RX-03 | Replace wait/notify parked generations with finite async completion; preserve force ordering, uncertain outcomes and interruption semantics. |
| `DurableFileCommit.java` | RX-03 | Async byte publication plus explicit narrow move/force/delete residual; preserve commit semantics. |
| `DurableJson.java` | RX-03, RX-10 | Bounded async records, parsing, reload and directory operations; no hidden synchronous helper under a reactive facade. |
| `FileSystemArtifactGarbageCollector.java` | RX-09 | Async bounded discovery/deletion/reachability pages and non-parking admission; calendar-only authority. |
| `LocalBucketCapacityAuditTask.java` | RX-09 | Async cursor/page file boundary with finite records/bytes and immutable source identity. |
| `LocalConfiguredEmptyBucketCapacityAuditTask.java` | RX-09 | Async durable pages/cursors; retain O(1) membership evidence and read-only accounting. |
| `MultipartUploadStateStore.java` | RX-03, RX-09, RX-10 | Async state commit/claim/authority inspection and bounded reload; keep shared foreground/cleanup serialization safe. |
| `ObjectConfigMetadataStore.java` | RX-03 | Async bounded configuration records and non-parking per-key mutation. |
| `S3ObjectManifestReferenceStore.java` | RX-02, RX-03, RX-05, RX-10 | Preserve async successful publication; fix terminal/delete boundaries, authoritative pages and bounded restart maps. |
| `StorageEngineReactiveBucketRepository.java` | RX-03, RX-05 | Remove implicit global scheduling from mutations; retain pure lookups; bound enumeration. |
| `StorageEngineReactiveMultipartUploadRepository.java` | RX-03, RX-05, RX-09 | Async durable request/maintenance calls; finite query pages; no reliance on caller thread accidents. |
| `StorageEngineReactiveS3ObjectRepository.java` | RX-03, RX-05, RX-10 | Async configuration/deletion, authoritative listing after partial cache warm-up, bounded cache/reconstruction. |

## s3-reactive-api-adapter

Base: `src/main/java/com/example/magrathea/s3api/`

| Source | Waves | Disposition to establish |
|---|---|---|
| `adapter/web/MultipartUploadAccessFence.java` | RX-01, RX-02, RX-08 | Preserve non-waiting cleanup/foreground admission and hold ownership through real cancellation termination. |
| `adapter/web/S3BucketOperationsHandler.java` | RX-05 | Real finite S3 pages and bounded multi-delete input/result; no whole-bucket assembly. |
| `adapter/web/S3MultipartPartStore.java` | RX-02, RX-03, RX-09, RX-10 | Async prepare/read/commit/delete/provenance/cursors; safe terminal cleanup; bounded initialization. |
| `adapter/web/S3ObjectAclStore.java` | RX-02, RX-10 | Async bounded ACL records with owned native residuals; handle constructor and test-clear paths too. |
| `adapter/web/S3ObjectMetadataHandler.java` | RX-02 | Compose ACL persistence explicitly for cache-hit/miss paths; no filesystem calls in direct callbacks. |
| `adapter/web/S3StreamingBody.java` | RX-04 | Verify demand and pooled-buffer ownership across overflow/error/cancel; retain proven streaming behavior. |
| `capacity/S3CapacityWebFilter.java` | RX-04, RX-08, RX-11 | Byte-aware admission, bounded cheap accounting, injected deadline owner; remove implicit production scheduler defaults. |
| `capacity/S3TokenBucket.java` | RX-08 | Evidence constant/bounded monitor work and contention; no arbitrary async rewrite of cheap admission. |
| `config/S3ApiConfig.java` | RX-04, RX-11 | Explicit provider/timer lifecycle; no per-request resource creation and finite timer registrations. |
| `dto/query/DeleteResultQuery.java` | RX-05 | Bound input count and key bytes before collecting one result page. |
| `dto/query/ListAllMyBucketsResultQuery.java` | RX-05 | Finite advertised listing contract, not unbounded collection. |
| `dto/query/ListMultipartUploadsQuery.java` | RX-05 | Bounded multipart upload pages with correct continuation. |
| `dto/query/ListObjectsQuery.java` | RX-05 | Bounded V1 pages, exact order/marker/prefix/delimiter/truncation. |
| `dto/query/ListObjectsV2Query.java` | RX-05 | Bounded V2 pages, exact tokens/order/truncation; no collect-all-then-slice. |
| `dto/query/ListPartsQuery.java` | RX-05 | Finite part pages and continuation with bounded metadata. |
| `dto/query/ListVersionsQuery.java` | RX-05 | Bounded truthful supported/unsupported contract; do not manufacture versioning semantics. |
| `maintenance/LocalMultipartOrphanCleanupTask.java` | RX-09 | Async cursor and provenance/absence-fenced cleanup, finite common budgets. |
| `maintenance/LocalMultipartUploadCleanupTask.java` | RX-09 | Async abort/cleanup/cursor pages; retain only explicitly bounded page collection. |
| `security/DurableS3SecurityPolicyStore.java` | RX-03, RX-10 | Async bounded durable mutation/load or isolate unused mutation APIs; retain published snapshot reads. |
| `security/FileS3SecurityAuditIntegrityTask.java` | RX-09 | Compose bounded read-only prefix/record/cursor I/O, without audit mutation or timer blocking. |
| `security/FileS3SecurityAuditSink.java` | RX-10, RX-11 | Retain bounded async append; replace full-file recovery/compatibility reads and blocking record; deterministic terminal drain. |
| `security/InMemoryS3SecurityAuditSink.java` | RX-11 | Explicit mode and finite retention/test isolation; no silent unbounded production fallback. |
| `security/LocalS3KeyManagementService.java` | RX-03, RX-04, RX-08, RX-10 | Framed object crypto; bounded legacy compatibility; async ring mutation/init and measured small-secret crypto. |
| `security/S3AwsChunkedBodyDecoder.java` | RX-04, RX-08 | Evidence bounded per-input/frame output and malformed/truncated/cancel ownership; keep proven streaming branch. |
| `security/S3CredentialStore.java` | RX-03, RX-10 | Async bounded initial/mutation files or verified unused API isolation; preserve immutable request lookup snapshots. |
| `security/S3ExactPayloadVerifier.java` | RX-04 | Incremental integrity before publication for all supported request shapes; preserve no-copy buffer views. |
| `security/S3SecurityAuditSink.java` | RX-11 | Remove synchronous blocking obligations from production reactive contracts; make mandatory audit outcomes explicit. |
| `security/S3SecurityAuthorizer.java` | RX-08 | Bound policy/resource inputs and retain pure snapshot evaluation; String.join is not a blocking wait. |
| `security/S3ServerSideEncryptionWebFilter.java` | RX-04 | Remove whole-body collection/crypto and optional direct inspection-file write; delegate bounded authenticated streaming. |
| `security/S3SigV4ServerAuthenticationConverter.java` | RX-04 | Remove fallback whole-body replay for admitted large payloads; bounded metadata fallback with exact integrity. |
| `security/S3SigV4Verifier.java` | RX-08 | Bounded canonicalization/HMAC inputs and measured pure execution; no meaningless scheduler for String.join. |

## storage-engine-cluster-application

Base: `src/main/java/com/example/magrathea/storageengine/cluster/application/`

| Source | Waves | Disposition to establish |
|---|---|---|
| `ClusterAntiEntropyTask.java` | RX-09 | Async finite discovery/probe/cursor pages with explicit caller execution, no immediate/default-scheduler assumption. |
| `ClusterEcCleanupTask.java` | RX-09 | Finite calendar-only composed cleanup and explicit context ownership. |
| `ClusterEcCleanupWorker.java` | RX-06, RX-09 | Async artifact/control effects; remove global scheduler default and verify await APIs return signals rather than park. |
| `ClusterEcObjectReader.java` | RX-06, RX-08 | Async artifact reads; prove per-shard/stripe bounds or eliminate full-artifact accumulation; no GET repair trigger. |
| `ClusterEcRebalanceCoordinator.java` | RX-06, RX-08, RX-09 | Async artifact movement and finite reconstruction/ack collection; timer-free authority-bound maintenance. |
| `ClusterEcShardHealingTask.java` | RX-09 | Explicit context, finite calendar pages and cancellation/continuation. |
| `ClusterEcShardMonitor.java` | RX-06, RX-09 | Async probes with explicit finite execution/admission rather than default global scheduler. |
| `ClusterEcShardRepairWorker.java` | RX-06, RX-08, RX-09 | Async sink/source/control composition, bounded reconstruction buffer and safe cancellation/fences. |
| `ClusterEcWriteCoordinator.java` | RX-06, RX-08 | Async local artifact preparation/transfer; finite admitted EC geometry and acknowledgements. |
| `ClusterRepairDispatchTask.java` | RX-09 | Explicit context and finite calendar dispatch, no implicit immediate-scheduler ownership. |
| `ClusterRepairWorker.java` | RX-06, RX-09 | Async repair sink/control calls; finite cancellation-aware admission instead of global default. |
| `ClusterWriteCoordinator.java` | RX-06, RX-07 | Async local verification/open/transfer and control publication; retain bounded fixed-member acknowledgement collection. |
| `EcArtifactRetirementId.java` | RX-08 | Bounded pure deterministic serialization with explicit field-size ceiling. |
| `MaintenanceTimeChallenge.java` | RX-08 | Bounded deterministic challenge encoding; preserve signature binding and finite input sizes. |
| `RepairJobId.java` | RX-08 | Bounded pure identity encoding; no false-positive future-wait classification. |
| `LocalArtifactPort.java` | RX-06 | Transport-neutral async source/sink contract, admission and cancellation ownership; no public object API. |

## storage-engine-fault-injection-application

Base: `src/main/java/com/example/magrathea/storageengine/fault/application/`

| Source | Waves | Disposition to establish |
|---|---|---|
| `CommittedEcShardTarget.java` | RX-08 | Bounded pure target serialization; String.join is not waiting. |
| `DeterministicLocalFaultInjectionPortV1.java` | RX-08 | Bound deterministic state/monitor work, evidence and input cardinality; no I/O hidden under locks. |
| `DeterministicStorageFaultInjectionPort.java` | RX-08 | Same explicit finite deterministic state/monitor contract for retained legacy fault execution. |
| `FaultEvent.java` | RX-08 | Bounded pure event serialization and field sizes. |
| `FaultRule.java` | RX-08 | Bounded pure rule encoding; no concurrency rewrite for String.join. |
| `LocalFaultEventV1.java` | RX-08 | Bounded pure event identity encoding. |
| `LocalFaultEvidenceV1.java` | RX-08 | Bound serialized evidence size; no unlimited field payload. |
| `LocalFaultRuleV1.java` | RX-08 | Bounded pure rule identity and field sizes. |

## storage-engine-reactive-application

Base: `src/main/java/com/example/magrathea/storageengine/application/`

| Source | Waves | Disposition to establish |
|---|---|---|
| `service/ReactiveStorageOrchestrator.java` | RX-03, RX-05, RX-08 | Verify collected work is bounded by one page/plan/stripe, not complete namespace or payload; compose actual async providers. |
| `pipeline/DataProcessingPipeline.java` | RX-04, RX-08 | Preserve demand, frame/byte budgets, single subscription and terminal resource ownership across compositions. |
| `pipeline/CompositeStorageEventPublisher.java` | RX-09, RX-11 | Compose event sinks with bounded fan-out/admission and explicit mandatory versus diagnostic failure semantics. |

## storage-engine-reactive-infrastructure

Base: `src/main/java/com/example/magrathea/storageengine/infrastructure/`

| Source | Waves | Disposition to establish |
|---|---|---|
| `chaos/FaultInjectingStorageCluster.java` | RX-08, RX-11 | Explicit bounded fault I/O/admission instead of global scheduler fallback; verify disabled and closed composition. |
| `filesystem/AesGcmEncryptionAdapter.java` | RX-04, RX-08 | Bound array-oriented compatibility by admitted units, migrate/remove unbounded paths; authenticated streaming target. |
| `filesystem/AesGcmKeyProvider.java` | RX-08, RX-10 | Bounded key-file initialization and cached key decisions; no request-time synchronous read. |
| `filesystem/AtomicChunkWriteProtocol.java` | RX-02, RX-03 | Explicit async publication/cleanup composition and narrow native namespace residuals. |
| `filesystem/BlockingFileSystemOperation.java` | RX-03 | Replace hidden global offload helper with explicit provider contract; do not describe it as non-blocking merely by naming. |
| `filesystem/DirectoryForceBatcher.java` | RX-03 | Second module-local wait/notify implementation also receives finite async generation completion and preserved force semantics. |
| `filesystem/FileSystemBucketCapacityStore.java` | RX-03, RX-08, RX-10 | Async quota/rejection persistence and bounded startup; retain cheap successful ledger-free transitions and bounded monitors. |
| `filesystem/FileSystemCapacityErrors.java` | RX-02 | No synchronous Files/getUsableSpace probe while translating a request error; explicit async/snapshot-based evidence. |
| `filesystem/FileSystemCertificateHealthTask.java` | RX-08, RX-09 | Async finite certificate/cursor inspection plus bounded parsing; remain read-only and exclude private keys. |
| `filesystem/FileSystemChunkStorePort.java` | RX-03, RX-06 | Async read/write/delete plus finite node acknowledgements; remove implicit global scheduler selection. |
| `filesystem/FileSystemContentAddressIndex.java` | RX-03, RX-10 | Async bounded index persistence/rebuild, retaining authoritative mapping and no unsafe eviction. |
| `filesystem/FileSystemDataTransformPort.java` | RX-04, RX-08 | Bound or migrate array-oriented adapter calls; do not expose complete-object byte arrays without admission. |
| `filesystem/FileSystemDurability.java` | RX-03 | Preserve strict file/move/directory ordering on owned residual provider; no caller-blocking helper under Mono. |
| `filesystem/FileSystemIntegrityScrubTask.java` | RX-09 | Async finite pages/cursors and caller-owned completion; no whole-root or timer-thread scan. |
| `filesystem/FileSystemIntegrityScrubber.java` | RX-09 | Bound payload/metadata verification and directory traversal; migrate/remove synchronous full-root compatibility paths. |
| `filesystem/FileSystemManifestRepository.java` | RX-02, RX-03, RX-10 | Preserve async writes; audit delete/cancel/read/list/rebuild and native open/namespace execution contexts. |
| `filesystem/FileSystemRecoveryScanner.java` | RX-09, RX-11 | Async/paged retained operations and composed event publication; no unowned subscribe; verify live callers versus test-only use. |
| `filesystem/FileSystemStorageCluster.java` | RX-10 | Owned bounded directory/index/node initialization and partial-failure cleanup. |
| `filesystem/FileSystemStorageDeviceHealthTask.java` | RX-09 | Async finite device/directory/cursor observations; bounded collection and unchanged read-only authority. |
| `filesystem/FileSystemStorageNode.java` | RX-03, RX-10 | Replace InputStream-generated reads with demand-aware AIO; prove shard bounds and explicit open/probe/close contexts. |
| `filesystem/FileSystemStoredObjectRepository.java` | RX-03, RX-10 | Async metadata persistence and bounded reconstruction, including unused/legacy API disposition. |
| `filesystem/FileSystemVirtualDeviceMapper.java` | RX-10 | Explicit bounded filesystem/layout probing during initialization. |
| `filesystem/PropertyControlledFileSystemWriteFaultInjector.java` | RX-08 | Bound activated fault-file effects and cleanup; keep disabled production behavior free of I/O/worker activation. |
| `filesystem/ZstdCompressionAdapter.java` | RX-08 | Bound input/output expansion and legacy arrays or migrate/remove; measured CPU placement. |
| `filesystem/config/StorageEngineFilesystemConfig.java` | RX-03, RX-10, RX-11 | Preserve finite shared AIO/read providers; explicit init/admission/close with no library default-pool fallback. |
| `filesystem/config/BoundedFilesystemAsyncIoExecutor.java` | RX-03, RX-11 | Evidence bounded queue/admission/rejection and terminal drain; shared workers do not imply async native syscalls. |
| `filesystem/config/StorageEnginePipelineConfig.java` | RX-04, RX-08, RX-11 | Only enabled transforms allocate finite CPU/AIO resources; no eager unused scheduler or per-request pool. |
| `observability/MicrometerStorageEventListener.java` | RX-08, RX-11 | Preserve validated identity cap; verify short registration monitors, exporter boundary and closed lifecycle. |
| `observability/OpenTelemetryStorageEventListener.java` | RX-11 | Preserve finite request-parent retention; verify SDK/exporter queue, terminal failure and shutdown beyond the local map. |
| `observability/InMemoryStorageSpanRecorder.java` | RX-11 | Preserve finite opt-in diagnostic retention and truthful disabled mode; verify terminal/close behavior. |
| `pipeline/AesGcmEncryptionDecoder.java` | RX-04, RX-08 | Authenticate before per-frame release; bound frame/input/expansion and CPU placement. |
| `pipeline/AesGcmEncryptionStep.java` | RX-04, RX-08 | Bounded authenticated frames/nonce/evidence, no whole-object accumulation; explicit measured execution. |
| `pipeline/BoundedLocalFaultExecutor.java` | RX-08, RX-11 | Explicit finite admission, cancellation and drain rather than only a finite factory constructor. |
| `pipeline/FileSystemStorePort.java` | RX-02, RX-03 | Safe error/cancel cleanup and async read/write/verify lifecycle; native open/rename/close context accounted. |
| `pipeline/FixedWindowDedupStep.java` | RX-08 | Bound window/fingerprint/retained-unit geometry and measure CPU; no hidden whole-object state. |
| `pipeline/GzipCompressionStep.java` | RX-04, RX-08 | Finite frame output and compression admission/CPU budget; no arbitrary per-frame scheduler. |
| `pipeline/GzipCompressionDecoder.java` | RX-04, RX-08 | Bounded decoding/expansion and cancellation disposal; preserve authentication supplied by the enclosing encrypted representation. |
| `pipeline/LocalPipelineFaultAdapter.java` | RX-08, RX-11 | Owned finite mutation/evidence I/O, bounded monitor work and protected terminal cleanup. |
| `yaml/YamlDiskSetCatalog.java` | RX-05, RX-10 | Bounded file/JAR parsing and atomic catalog publication; finite enumeration. |
| `yaml/YamlStorageDeviceCatalog.java` | RX-05, RX-10 | Bounded filesystem/classpath load and immutable snapshots; finite device query pages. |
| `yaml/YamlStoragePolicyCatalog.java` | RX-05, RX-10 | Bounded filesystem/classpath load, field/record limits and finite policy pages. |

## storage-engine-reactive-repository-application

Base: `src/main/java/com/example/magrathea/storageengine/application/port/`

| Source | Waves | Disposition to establish |
|---|---|---|
| `DataTransformPort.java` | RX-04, RX-08 | Replace unbounded object-array contracts or prove a finite admitted-unit contract; retain domain/transport neutrality. |

## Cross-cutting review outside a single source hit

These items are assigned work, not exclusions from the roadmap:

| Boundary | Waves | Required coverage |
|---|---|---|
| Libraries and runtime configuration | RX-00, RX-06, RX-07, RX-11 | Ratis/Netty/gRPC/TLS/DNS/resolver/exporter workers, queues, retry/timer registrations and shutdown; static source misses their defaults. |
| Domain classes and repositories without candidate hits | RX-00, RX-08, RX-12 | Trace called helpers; certify pure bounded work where applicable without introducing Reactor dependencies into value objects. |
| Implicit constructors/default overloads | RX-00, RX-10, RX-11 | Production selection must be explicit; test convenience must not reactivate global/default workers. |
| Short native operations and native close | RX-02, RX-03, RX-10, RX-11 | Include exists/size/open/move/delete/space/force/close even when no stall was sampled; either eliminate or approve exact provider residual. |
| Retry/repeat/timeout and dropped terminal signals | RX-01, RX-06, RX-07, RX-09, RX-11 | Finite attempts/age/pending signals; no hot retry loop, stale result, double subscription or untracked cleanup. |
| XML/JSON/property/PEM serialization and log formatting | RX-04, RX-05, RX-08, RX-10, RX-11 | Bound both record count and field/byte size, expansion and queueing; pure formatting is not automatically blocking I/O. |
| JVM/native packaging and disabled profiles | RX-10, RX-11, RX-12 | Verify packaged composition/resource ownership; no claim from a Spring-only fixture or dormant code comment. |
| S3/Admin consumers affected by pages | RX-05, RX-12 | Shared API semantics and paginated Admin UI adaptation; no parallel public storage-engine object API. |
| Reset/clear/reload and test-only compatibility | RX-03, RX-08, RX-10, RX-11 | Migrate retained operational APIs or move verified test support; do not delete reachable behavior without a requirement decision. |
| Existing validated bounds and non-waiting fences | All waves | Preserve them and revalidate changed composition; a regex hit is not grounds to replace correct bounded mechanisms. |

## Per-method closure record required by RX-00 / RX-12

For each final method/caller entry, record:

1. immutable baseline and replacement source identity;
2. exact method/caller/profile/trigger plus success, empty, error, cancellation and lifecycle contexts;
3. actual primitive/library, scheduler/provider and all relevant count/byte/time budgets;
4. selected disposition, architectural decision, and any explicitly approved platform residual;
5. shared requirement IDs, validation modes and actual semantic/runtime evidence;
6. removal/reference evidence for compatibility code, or measured bounds for retained pure work;
7. final status, remaining uncertainty and dependent gates.

A file-level assignment here does not substitute for that method-level closure evidence. The final
invariant is **zero unclassified or silently waived boundaries**, not zero occurrences of the word
`synchronized`, `collectList`, `join` or `subscribe`.
