package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ChecksumValue;
import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import com.example.magrathea.objectstore.domain.valueobject.DeleteObjectVersionOutcome;
import com.example.magrathea.objectstore.domain.valueobject.EncryptionConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.LegalHold;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectLockConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry;
import com.example.magrathea.objectstore.domain.valueobject.RestoreConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.S3ObjectKeyOrder;
import com.example.magrathea.objectstore.reactive.repository.application.BucketCapacityAuditRepository;
import com.example.magrathea.objectstore.reactive.repository.application.ConditionalS3ObjectWriteRepository;
import com.example.magrathea.objectstore.reactive.repository.application.DeleteMarkerMethodNotAllowedException;
import com.example.magrathea.objectstore.reactive.repository.application.NoSuchVersionException;
import com.example.magrathea.objectstore.reactive.repository.application.ObjectWritePreconditionFailedException;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectCommandRepository;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectMetadataSearchQuery;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectMetadataSearchResult;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectQueryRepository;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectListingPageQuery;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionRepository;
import com.example.magrathea.objectstore.reactive.repository.application.S3ReferenceIndexCompactionPort;
import com.example.magrathea.objectstore.reactive.repository.application.StitchedMultipartPart;
import com.example.magrathea.objectstore.reactive.repository.application.CommandResult;
import com.example.magrathea.objectstore.reactive.repository.application.StorageObjectIntegrityException;
import com.example.magrathea.objectstore.reactive.repository.application.ObjectStorageCapacityException;
import com.example.magrathea.storageengine.application.exception.ChunkIntegrityException;
import com.example.magrathea.storageengine.application.exception.StorageCapacityException;
import com.example.magrathea.storageengine.application.exception.ManifestIntegrityException;
import com.example.magrathea.storageengine.application.port.BucketCapacityPort;
import com.example.magrathea.storageengine.application.port.BucketQuotaExceededException;
import com.example.magrathea.storageengine.application.port.S3LifecycleMaintenancePort;
import com.example.magrathea.objectstorage.repository.storageengine.acl.ChecksumDescriptor;
import com.example.magrathea.objectstorage.repository.storageengine.acl.EncryptionDescriptor;
import com.example.magrathea.objectstorage.repository.storageengine.acl.ObjectStoreToStorageEngineTranslator;
import com.example.magrathea.objectstorage.repository.storageengine.acl.PartDescriptorS3;
import com.example.magrathea.storageengine.application.pipeline.StorePort;
import com.example.magrathea.storageengine.application.service.ReactiveStorageOrchestrator;
import com.example.magrathea.storageengine.domain.aggregate.ObjectState;
import com.example.magrathea.storageengine.domain.aggregate.StoredObject;
import com.example.magrathea.storageengine.domain.valueobject.BucketId;
import com.example.magrathea.storageengine.domain.valueobject.BucketRef;
import com.example.magrathea.storageengine.domain.valueobject.CompleteUploadCommand;
import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import com.example.magrathea.storageengine.domain.valueobject.ObjectId;
import com.example.magrathea.storageengine.domain.valueobject.ObjectManifest;
import com.example.magrathea.storageengine.domain.valueobject.VersionId;

import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import org.springframework.context.annotation.Profile;

/**
 * Implementation of S3Object repository interfaces backed by the Storage Engine.
 * <p>
 * Uses {@link ObjectStoreToStorageEngineTranslator} to convert between bounded contexts
 * and {@link ReactiveStorageOrchestrator} to persist objects.
 * Active only when the {@code storage-engine} Spring profile is enabled.
 * </p>
 */
@Repository
@Profile("storage-engine & !cluster")
public class StorageEngineReactiveS3ObjectRepository
        implements S3ObjectCommandRepository, ConditionalS3ObjectWriteRepository,
        S3ObjectQueryRepository, S3ObjectVersionRepository,
        BucketCapacityAuditRepository, S3LifecycleMaintenancePort,
        S3ReferenceIndexCompactionPort,
        DisposableBean, AutoCloseable {

    private static final int HOT_OBJECT_CACHE_SIZE = 8192;

    private final ObjectStoreToStorageEngineTranslator translator;
    private final ReactiveStorageOrchestrator orchestrator;
    private final S3ObjectManifestReferenceStore referenceStore;
    private final S3ObjectVersionStore versionStore;
    private final FileSystemArtifactGarbageCollector garbageCollector;
    private final ManifestAccessFence manifestAccessFence;
    private final BucketCapacityPort bucketCapacity;
    private final Map<String, S3Object> storeByKey = new BoundedLruCacheMap<>(HOT_OBJECT_CACHE_SIZE);
    private final Map<String, S3Object> metadataOnlyByKey = new ConcurrentHashMap<>();
    private final Map<String, ManifestId> manifestByKey = new BoundedLruCacheMap<>(HOT_OBJECT_CACHE_SIZE);
    private final AtomicLong versionCounter = new AtomicLong(1);
    private final AtomicInteger activeManifestPublications = new AtomicInteger();
    private static final String RESPONSE_BUFFER_FACTORY = "s3ResponseDataBufferFactory";
    private static final DataBufferFactory DEFAULT_RESPONSE_BUFFER_FACTORY =
        new DefaultDataBufferFactory();
    private static final int MAX_INLINE_BYTES_CAP = 1024 * 1024;
    private final DataBufferFactory responseBufferFactory;
    private final Path resolvedStorageRoot;
    private final Path referencesRoot;
    private final Path autoMultipartStagingRoot;
    private final ExecutorService asyncFileExecutor;
    private volatile int inlineMaxBytes;

    // Durable per-object configuration (legal hold, encryption, lock, retention, restore)
    private final ObjectConfigMetadataStore objectConfigStore;

    public StorageEngineReactiveS3ObjectRepository(
            ObjectStoreToStorageEngineTranslator translator,
            ReactiveStorageOrchestrator orchestrator) {
        this(translator, orchestrator, "");
    }

    public StorageEngineReactiveS3ObjectRepository(
            ObjectStoreToStorageEngineTranslator translator,
            ReactiveStorageOrchestrator orchestrator,
            String storageRoot) {
        this(translator, orchestrator, storageRoot, new UnboundedBucketCapacity(),
            DEFAULT_RESPONSE_BUFFER_FACTORY, null, 0);
    }

    StorageEngineReactiveS3ObjectRepository(
            ObjectStoreToStorageEngineTranslator translator,
            ReactiveStorageOrchestrator orchestrator,
            String storageRoot,
            DataBufferFactory responseBufferFactory) {
        this(translator, orchestrator, storageRoot, new UnboundedBucketCapacity(),
            responseBufferFactory, null, 0);
    }

    public StorageEngineReactiveS3ObjectRepository(
            ObjectStoreToStorageEngineTranslator translator,
            ReactiveStorageOrchestrator orchestrator,
            String storageRoot,
            BucketCapacityPort bucketCapacity,
            ExecutorService asyncFileExecutor,
            ObjectProvider<DataBufferFactory> responseBufferFactories) {
        this(translator, orchestrator, storageRoot, bucketCapacity,
            responseBufferFactories.getIfAvailable(() -> DEFAULT_RESPONSE_BUFFER_FACTORY),
            asyncFileExecutor,
            0);
    }

    @Autowired
    public StorageEngineReactiveS3ObjectRepository(
            ObjectStoreToStorageEngineTranslator translator,
            ReactiveStorageOrchestrator orchestrator,
            @Value("${storage.engine.filesystem.root:}") String storageRoot,
            BucketCapacityPort bucketCapacity,
            @Qualifier("storageEngineAsyncFileExecutor")
            ExecutorService asyncFileExecutor,
            @Qualifier(RESPONSE_BUFFER_FACTORY)
            ObjectProvider<DataBufferFactory> responseBufferFactories,
            @Value("${storage.engine.inline-max-bytes:0}") int inlineMaxBytes) {
        this(translator, orchestrator, storageRoot, bucketCapacity,
            responseBufferFactories.getIfAvailable(() -> DEFAULT_RESPONSE_BUFFER_FACTORY),
            asyncFileExecutor,
            inlineMaxBytes);
    }

    private StorageEngineReactiveS3ObjectRepository(
            ObjectStoreToStorageEngineTranslator translator,
            ReactiveStorageOrchestrator orchestrator,
            String storageRoot,
            BucketCapacityPort bucketCapacity,
            DataBufferFactory responseBufferFactory,
            ExecutorService asyncFileExecutor,
            int inlineMaxBytes) {
        this.translator = translator;
        this.orchestrator = orchestrator;
        this.bucketCapacity = bucketCapacity;
        this.responseBufferFactory = java.util.Objects.requireNonNull(
            responseBufferFactory, "responseBufferFactory must not be null");
        Path resolvedRoot = resolveStorageRoot(storageRoot);
        this.resolvedStorageRoot = resolvedRoot;
        Path metadataRoot = resolvedRoot.resolve("metadata");
        Path referencesRoot = metadataRoot.resolve("s3-object-references");
        this.referencesRoot = referencesRoot;
        this.autoMultipartStagingRoot = metadataRoot.resolve("auto-multipart-staging");
        this.asyncFileExecutor = asyncFileExecutor;
        this.inlineMaxBytes = clampInlineMaxBytes(inlineMaxBytes);
        this.referenceStore = asyncFileExecutor == null
            ? new S3ObjectManifestReferenceStore(referencesRoot)
            : new S3ObjectManifestReferenceStore(
                referencesRoot, asyncFileExecutor);
        this.versionStore = new S3ObjectVersionStore(
            metadataRoot.resolve("s3-object-versions"));
        this.garbageCollector = new FileSystemArtifactGarbageCollector(resolvedRoot);
        this.manifestAccessFence = new ManifestAccessFence();
        this.objectConfigStore = new ObjectConfigMetadataStore(
            metadataRoot.resolve("object-config"));
    }

    public int inlineMaxBytes() {
        return inlineMaxBytes;
    }

    public void setInlineMaxBytes(int inlineMaxBytes) {
        this.inlineMaxBytes = clampInlineMaxBytes(inlineMaxBytes);
    }

    private static int clampInlineMaxBytes(int configured) {
        if (configured <= 0) {
            return 0;
        }
        return Math.min(configured, MAX_INLINE_BYTES_CAP);
    }

    @Override
    public Mono<ReferencePage> findCapacityAuditPageAfter(
            Optional<ReferenceCoordinate> afterExclusive, long limit) {
        return Mono.fromSupplier(() -> {
            Optional<S3ObjectManifestReferenceStore.CapacityAuditCoordinate> after =
                afterExclusive.map(coordinate ->
                    new S3ObjectManifestReferenceStore.CapacityAuditCoordinate(
                        coordinate.bucket(), coordinate.objectKey()));
            S3ObjectManifestReferenceStore.CapacityAuditPage page =
                referenceStore.findCapacityAuditPageAfter(after, limit);
            return new ReferencePage(
                new SnapshotIdentity(page.processEpoch(), page.generation()),
                page.records().stream()
                    .map(record -> new CommittedLength(
                        new ReferenceCoordinate(
                            record.coordinate().bucket(),
                            record.coordinate().objectKey()),
                        record.length()))
                    .toList(),
                page.stable());
        });
    }

    @Override
    public Mono<S3LifecycleMaintenancePort.Page> findPageAfter(
            Optional<S3LifecycleMaintenancePort.Coordinate> afterExclusive,
            int limit) {
        return Mono.fromSupplier(() -> {
            Optional<S3ObjectManifestReferenceStore.CapacityAuditCoordinate> after =
                afterExclusive.map(coordinate ->
                    new S3ObjectManifestReferenceStore.CapacityAuditCoordinate(
                        coordinate.bucket(), coordinate.key()));
            S3ObjectManifestReferenceStore.LifecyclePage page =
                referenceStore.findLifecyclePageAfter(after, limit);
            return new S3LifecycleMaintenancePort.Page(
                page.candidates().stream()
                    .map(reference -> new S3LifecycleMaintenancePort.Candidate(
                        new S3LifecycleMaintenancePort.Coordinate(
                            reference.bucket(), reference.key()),
                        reference.createdAt(),
                        reference.manifestId(),
                        reference.versionId(),
                        reference.size()))
                    .toList(),
                page.hasMore());
        });
    }

    @Override
    public Mono<S3LifecycleMaintenancePort.DeleteOutcome> deleteIfCurrent(
            S3LifecycleMaintenancePort.Candidate candidate) {
        java.util.Objects.requireNonNull(candidate, "candidate must not be null");
        String bucket = candidate.coordinate().bucket();
        String key = candidate.coordinate().key();
        return Mono.fromCallable(() -> objectConfigStore.find(bucket, key)
                        .orElse(ObjectConfigMetadataStore.StoredObjectConfig.EMPTY))
            .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
            .flatMap(config -> {
                if (isLifecycleProtected(config)) {
                    return Mono.just(S3LifecycleMaintenancePort.DeleteOutcome.RETAINED);
                }
                return referenceStore.find(bucket, key).flatMap(current -> {
                    if (current.isEmpty()
                            || !matchesGeneration(current.orElseThrow(), candidate)) {
                        return Mono.just(
                            S3LifecycleMaintenancePort.DeleteOutcome.STALE_GENERATION);
                    }
                    long removedBytes = candidate.size();
                    var removed = new java.util.concurrent.atomic.AtomicBoolean();
                    return Mono.usingWhen(
                        bucketCapacity.reserve(bucket, key, 0, removedBytes),
                        reservation -> referenceStore.commitLatest(bucket, key, latest -> {
                                    if (latest.isPresent()
                                            && matchesGeneration(latest.orElseThrow(), candidate)) {
                                        removed.set(true);
                                        return Optional.empty();
                                    }
                                    return latest;
                                })
                                .onErrorResume(DurableCommitUncertainException.class, uncertainty ->
                                    uncertainty.replacementVisible()
                                        ? bucketCapacity.commit(reservation, 0)
                                            .then(Mono.<Void>error(uncertainty))
                                        : Mono.error(uncertainty))
                                .then(Mono.defer(() -> {
                                    if (!removed.get()) {
                                        return bucketCapacity.release(reservation)
                                            .thenReturn(S3LifecycleMaintenancePort.DeleteOutcome
                                                .STALE_GENERATION);
                                    }
                                    return Mono.fromRunnable(() -> {
                                                if (candidate.manifestId().equals(
                                                        manifestByKey.get(storeKey(bucket, key)))) {
                                                    storeByKey.remove(storeKey(bucket, key));
                                                    manifestByKey.remove(
                                                        storeKey(bucket, key), candidate.manifestId());
                                                }
                                                objectConfigStore.deleteIfUnchanged(
                                                    bucket, key, config);
                                            })
                                            .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
                                            .then(bucketCapacity.commit(reservation, 0))
                                            .thenReturn(
                                                S3LifecycleMaintenancePort.DeleteOutcome.DELETED);
                                })),
                        ignored -> Mono.empty(),
                        (reservation, error) -> bucketCapacity.release(reservation),
                        bucketCapacity::release);
                });
            });
    }

    private static boolean isLifecycleProtected(
            ObjectConfigMetadataStore.StoredObjectConfig config) {
        return config.legalHold() != null && config.legalHold().status()
            || config.lockConfiguration() != null
            || config.retention() != null;
    }

    private static boolean matchesGeneration(
            S3ObjectManifestReferenceStore.Reference reference,
            S3LifecycleMaintenancePort.Candidate candidate) {
        return reference.manifestId().equals(candidate.manifestId())
            && reference.versionId().equals(candidate.versionId());
    }

    @Override
    public SnapshotState currentCapacityAuditSnapshot() {
        S3ObjectManifestReferenceStore.CapacityAuditIdentity identity =
            referenceStore.currentCapacityAuditIdentity();
        return new SnapshotState(
            new SnapshotIdentity(
                identity.processEpoch(), identity.generation()),
            identity.stable());
    }

    @Override
    public BucketReferencePresence capacityAuditBucketPresence(String bucket) {
        S3ObjectManifestReferenceStore.CapacityAuditBucketPresence presence =
            referenceStore.capacityAuditBucketPresence(bucket);
        return new BucketReferencePresence(
            new SnapshotIdentity(
                presence.processEpoch(), presence.generation()),
            presence.referenced(), presence.stable());
    }

    @Override
    public Optional<CapacityObservation> capacityObservation(String bucket) {
        return bucketCapacity.maintenanceSnapshot(bucket)
            .map(observation -> new CapacityObservation(
                observation.bucket(),
                observation.usedBytes(),
                observation.reservedBytes(),
                observation.quotaBytes(),
                observation.rejectedReservations(),
                observation.lastRejectedBytes()));
    }

    // ── Aggregate operations ──

    @Override
    public Mono<CommandResult<S3Object>> save(S3Object object) {
        return Mono.defer(() -> {
            var storeKey = storeKey(object.key().bucket(), object.key().key());
            boolean exists = storeByKey.containsKey(storeKey)
                || metadataOnlyByKey.containsKey(storeKey);
            S3Object clean = object.clearEvents();
            long version = versionCounter.getAndIncrement();
            CommandResult<S3Object> result = exists
                ? new CommandResult.Updated<>(clean, object.domainEvents(), version)
                : new CommandResult.Created<>(clean, object.domainEvents(), version);
            // The whole read-compose-write of the latest reference (and the in-memory
            // view) runs inside one serialized per-key commit — no find/save window.
            return referenceStore.commitLatest(
                    object.key().bucket(), object.key().key(),
                    current -> {
                        if (current.isEmpty()) {
                            // No committed content reference — metadata-only aggregate.
                            storeByKey.put(storeKey, clean);
                            metadataOnlyByKey.put(storeKey, clean);
                            return current;
                        }
                        metadataOnlyByKey.remove(storeKey);
                        var committed = current.get();
                        if (!belongsToCommittedUpload(committed, clean)) {
                            // This metadata save belongs to an upload that lost a
                            // concurrent same-key race. Last writer wins: keep the
                            // winner's self-consistent reference and in-memory view
                            // untouched — never mix fields from different uploads.
                            return current;
                        }
                        storeByKey.put(storeKey, clean);
                        manifestByKey.put(storeKey, committed.manifestId());
                        versionStore.updateLatestMetadata(
                            committed.bucket(),
                            committed.key(),
                            clean.etag() != null ? clean.etag() : committed.etag(),
                            clean.size(),
                            clean.userMetadata(),
                            clean.objectTags());
                        // Overlay this save's metadata while keeping the committed
                        // (manifestId, versionId) pair together from ONE source —
                        // never merged with a possibly-stale in-memory manifest.
                        return Optional.of(new S3ObjectManifestReferenceStore.Reference(
                            committed.bucket(),
                            committed.key(),
                            clean.storageClass(),
                            clean.etag() != null ? clean.etag() : committed.etag(),
                            clean.userMetadata(),
                            clean.objectTags(),
                            clean.size(),
                            committed.manifestId(),
                            committed.versionId(),
                            clean.createdAt(),
                            committed.inline(),
                            committed.inlineSha256()));
                    })
                .onErrorResume(error -> {
                    storeByKey.remove(storeKey);
                    manifestByKey.remove(storeKey);
                    return Mono.error(error);
                })
                .thenReturn(result);
        });
    }

    /**
     * A metadata save may update the committed reference only when it provably belongs
     * to the same upload as the committed content (ETag correlation). A save carrying a
     * different ETag lost a concurrent same-key race and must not touch the winner.
     */
    private static boolean belongsToCommittedUpload(
            S3ObjectManifestReferenceStore.Reference committed, S3Object object) {
        if (committed.etag() == null
                || object.etag() == null
                || committed.etag().equals(object.etag())) {
            return true;
        }
        return object.userMetadata() != null
            && ("1".equals(object.userMetadata().get("x-magrathea-internal-sse"))
                || "1".equals(object.userMetadata().get("x-magrathea-internal-ssec")))
            && committed.createdAt() != null
            && committed.createdAt().equals(object.createdAt());
    }

    @Override
    public Mono<CommandResult<S3Object>> delete(S3Object object) {
        String bucket = object.key().bucket();
        String key = object.key().key();
        return referenceStore.find(bucket, key).flatMap(reference -> Mono.defer(() -> {
            var storeKey = storeKey(bucket, key);
            S3Object cachedRemoved = storeByKey.remove(storeKey);
            S3Object removedMetaOnly = metadataOnlyByKey.remove(storeKey);
            S3Object removed = cachedRemoved != null ? cachedRemoved : removedMetaOnly;
            manifestByKey.remove(storeKey);
            if (removed == null) {
                return Mono.error(new RuntimeException("S3Object not found: " + bucket + "/" + key));
            }
            long version = versionCounter.getAndIncrement();
            long removedBytes = reference.map(S3ObjectManifestReferenceStore.Reference::size)
                .orElse(Math.max(0, removed.size()));
            ManifestId obsoleteManifest = reference
                .map(S3ObjectManifestReferenceStore.Reference::manifestId).orElse(null);
            return Mono.usingWhen(
                bucketCapacity.reserve(bucket, key, 0, removedBytes),
                reservation -> referenceStore.delete(bucket, key)
                    .onErrorResume(DurableCommitUncertainException.class, uncertainty ->
                        uncertainty.replacementVisible()
                            ? bucketCapacity.commit(reservation, 0)
                                .then(Mono.<Void>error(uncertainty))
                            : Mono.error(uncertainty))
                    .then(Mono.fromRunnable(() -> objectConfigStore.delete(bucket, key))
                        .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic()))
                    .then(bucketCapacity.commit(reservation, 0))
                    .thenReturn((CommandResult<S3Object>) new CommandResult.Deleted<>(
                        removed, object.domainEvents(), version)),
                ignored -> Mono.empty(),
                (reservation, error) -> bucketCapacity.release(reservation),
                bucketCapacity::release);
        }));
    }

    @Override
    public Mono<S3Object> findByBucketAndKey(Bucket.Id bucketId,
                                              com.example.magrathea.objectstore.domain.valueobject.ObjectKey key) {
        return findObjectByBucketNameAndKey(key.bucket(), key);
    }

    @Override
    public Mono<S3Object> findByBucketAndKey(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key) {
        return findObjectByBucketNameAndKey(key.bucket(), key);
    }

    @Override
    public Flux<S3Object> findByBucket(String bucketName) {
        return referenceStore.findByBucket(bucketName)
            .map(this::cacheAndRestore);
    }

    @Override
    public Flux<S3Object> findByBucketPage(S3ObjectListingPageQuery query) {
        return Flux.defer(() -> {
            var page = referenceStore.findByBucketPage(
                query.bucket(), query.prefix(), query.afterExclusive(),
                query.candidateLimit(), query.excludedKeyPrefixes());
            return Flux.fromIterable(page.candidates()).map(this::cacheAndRestore);
        });
    }

    @Override
    public Mono<Boolean> hasObjectsInBucket(String bucketName) {
        return Mono.fromSupplier(() -> referenceStore
            .capacityAuditBucketPresence(bucketName).referenced()
            || versionStore.hasVersionsInBucket(bucketName));
    }

    @Override
    public Mono<CommandResult<S3Object>> saveWithContent(
            S3Object object, Flux<DataBuffer> content, String storageClass) {
        return saveWithContentIfCondition(
            object, content, storageClass, ConditionalWritePrecondition.unconditional());
    }

    @Override
    public Mono<CommandResult<S3Object>> saveWithContentIfCondition(
            S3Object object,
            Flux<DataBuffer> content,
            String storageClass,
            ConditionalWritePrecondition precondition) {
        java.util.Objects.requireNonNull(precondition, "precondition must not be null");
        Mono<Void> checkCurrent = precondition.isUnconditional()
            ? Mono.empty()
            : referenceStore.find(object.key().bucket(), object.key().key())
                .flatMap(current -> precondition.allows(currentEtag(current))
                    ? Mono.<Void>empty()
                    : Mono.<Void>error(new ObjectWritePreconditionFailedException()));
        return checkCurrent.then(Mono.defer(() ->
            saveWithContentAfterPrecondition(object, content, storageClass, precondition)));
    }

    private Mono<CommandResult<S3Object>> saveWithContentAfterPrecondition(
            S3Object object,
            Flux<DataBuffer> content,
            String storageClass,
            ConditionalWritePrecondition precondition) {
        // Translate to Storage Engine CompleteUploadCommand
        var checksumOpt = object.checksum() != null
            ? Optional.of(convertChecksum(object.checksum()))
            : Optional.<ChecksumDescriptor>empty();
        var encryptionOpt = object.encryption() != null
            ? Optional.of(convertEncryption(object.encryption()))
            : Optional.<EncryptionDescriptor>empty();

        var effectiveStorageClass = effectiveStorageClass(storageClass, object.storageClass());

        var command = translator.translatePutObject(
            object.key(),
            effectiveStorageClass,
            object.userMetadata(),
            object.size(),
            "application/octet-stream",
            checksumOpt,
            encryptionOpt);

        int configuredInlineMax = this.inlineMaxBytes;
        if (configuredInlineMax > 0
                && object.encryption() == null
                && object.size() <= configuredInlineMax
                && !isCompositeMultipartEtag(object.etag())) {
            return orchestrator.inlineEligibleDurabilityProfile(command)
                .flatMap(profileOpt -> {
                    if (profileOpt.isEmpty()) {
                        return saveWithContentViaOrchestrator(
                            object, content, effectiveStorageClass, precondition, command);
                    }
                    var durabilityProfile = profileOpt.get();
                    return InlinePrefixProbe.probe(content, configuredInlineMax, responseBufferFactory)
                        .flatMap(probed -> {
                            if (!probed.fitsInline()) {
                                return saveWithContentViaOrchestrator(
                                    object, probed.overflowStream(), effectiveStorageClass, precondition, command);
                            }
                            return commitInlinePayload(
                                object,
                                probed.inlineBytes(),
                                effectiveStorageClass,
                                precondition,
                                durabilityProfile);
                        });
                });
        }

        return saveWithContentViaOrchestrator(
            object, content, effectiveStorageClass, precondition, command);
    }

    private Mono<CommandResult<S3Object>> commitInlinePayload(
            S3Object object,
            byte[] inlineBytes,
            String effectiveStorageClass,
            ConditionalWritePrecondition precondition,
            com.example.magrathea.storageengine.domain.valueobject.DurabilityProfile durabilityProfile) {
        String bucket = object.key().bucket();
        String key = object.key().key();
        return withCapacityReservation(
                bucket, key, inlineBytes.length,
                reservation -> Mono.defer(() -> {
            UploadMeasurement measurement = new UploadMeasurement();
            measurement.updateBytes(inlineBytes);
            String sha256Hex = sha256Hex(inlineBytes);
            ManifestId syntheticManifestId = ManifestId.generate();
            VersionId syntheticVersionId = VersionId.of(java.util.UUID.randomUUID().toString());
            var storeKey = storeKey(bucket, key);
            S3Object committed = committedObject(object, effectiveStorageClass, measurement);
            long version = versionCounter.getAndIncrement();
            CommandResult<S3Object> result =
                new CommandResult.Created<>(committed, object.domainEvents(), version);

            return bucketCapacity.resize(reservation, inlineBytes.length)
                .flatMap(adjusted -> referenceStore.commitLatestInline(
                        bucket, key, inlineBytes,
                        current -> {
                            if (!precondition.allows(currentEtag(current))) {
                                throw new ObjectWritePreconditionFailedException();
                            }
                            storeByKey.put(storeKey, committed);
                            manifestByKey.put(storeKey, syntheticManifestId);
                            return Optional.of(S3ObjectManifestReferenceStore.Reference.inlineFrom(
                                committed, syntheticManifestId, syntheticVersionId, sha256Hex));
                        })
                    .then(enforceReferenceDurability(bucket, key, durabilityProfile))
                    .onErrorResume(error -> {
                        storeByKey.remove(storeKey);
                        manifestByKey.remove(storeKey);
                        return Mono.error(error);
                    })
                    .then(bucketCapacity.commit(adjusted, inlineBytes.length)))
                .thenReturn(result);
        })).onErrorMap(BucketQuotaExceededException.class,
                error -> capacityFailure(ObjectStorageCapacityException.Kind.QUOTA, error))
            .onErrorMap(StorageCapacityException.class,
                error -> capacityFailure(ObjectStorageCapacityException.Kind.BACKEND, error));
    }

    private Mono<CommandResult<S3Object>> saveWithContentViaOrchestrator(
            S3Object object,
            Flux<DataBuffer> content,
            String effectiveStorageClass,
            ConditionalWritePrecondition precondition,
            CompleteUploadCommand command) {
        // Use orchestrator to store content. The upload's own bytes are measured while
        // streaming so the committed reference is composed entirely from THIS upload's
        // result (versionId + manifestId + etag + size) — single-writer compose.
        return withManifestPublication(withCapacityReservation(
                object.key().bucket(), object.key().key(), object.size(),
                reservation -> Mono.defer(() -> {
            UploadMeasurement measurement = new UploadMeasurement();
            return orchestrator.store(command, content.doOnNext(measurement::update))
                .flatMap(storedObject -> {
                    var storeKey = storeKey(object.key().bucket(), object.key().key());
                    S3Object committed =
                        committedObject(object, effectiveStorageClass, measurement);
                    long version = versionCounter.getAndIncrement();
                    CommandResult<S3Object> result =
                        new CommandResult.Created<>(committed, object.domainEvents(), version);
                    return bucketCapacity.resize(reservation, measurement.size())
                        .flatMap(adjusted -> referenceStore.commitLatest(
                            object.key().bucket(), object.key().key(),
                            current -> {
                                if (!precondition.allows(currentEtag(current))) {
                                    throw new ObjectWritePreconditionFailedException();
                                }
                                storeByKey.put(storeKey, committed);
                                manifestByKey.put(storeKey, storedObject.manifestId());
                                return Optional.of(S3ObjectManifestReferenceStore.Reference.from(
                                    committed, storedObject.manifestId(), storedObject.versionId()));
                            })
                            .onErrorResume(error -> {
                                storeByKey.remove(storeKey);
                                manifestByKey.remove(storeKey);
                                if (error instanceof DurableCommitUncertainException uncertain) {
                                    // The exact reference was re-read and liveness reconciled.
                                    // Preserve both generations; if the replacement is visible,
                                    // reconcile logical capacity before returning retryable failure.
                                    return uncertain.replacementVisible()
                                        ? bucketCapacity.commit(adjusted, measurement.size())
                                            .then(Mono.<Void>error(error))
                                        : Mono.error(error);
                                }
                                // A durably published but unreachable manifest remains authoritative
                                // maintenance input. The request never submits cleanup work.
                                return Mono.error(error);
                            })
                            .then(bucketCapacity.commit(adjusted, measurement.size())))
                        .thenReturn(result);
                });
        }))).onErrorMap(BucketQuotaExceededException.class,
                error -> capacityFailure(ObjectStorageCapacityException.Kind.QUOTA, error))
            .onErrorMap(StorageCapacityException.class,
                error -> capacityFailure(ObjectStorageCapacityException.Kind.BACKEND, error))
            .onErrorMap(com.example.magrathea.storageengine.application.exception.UnsupportedTransformCompositionException.class,
                error -> new com.example.magrathea.objectstore.reactive.repository.application.UnsupportedTransformCompositionException(
                        error.getMessage(), error));
    }

    @Override
    public Mono<CommandResult<S3Object>> saveWithContent(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey objectKey,
            Flux<DataBuffer> content, String storageClass) {
        // Build a CompleteUploadCommand from just the key and content
        var command = translator.translatePutObject(
            objectKey,
            effectiveStorageClass(storageClass, null),
            Map.of(),
            -1L, // size unknown — will be determined from content
            "application/octet-stream",
            Optional.empty(),
            Optional.empty());

        return withManifestPublication(withCapacityReservation(
                objectKey.bucket(), objectKey.key(), 0,
                reservation -> Mono.defer(() -> {
            UploadMeasurement measurement = new UploadMeasurement();
            return orchestrator.store(command, content.doOnNext(measurement::update))
                .flatMap(storedObject -> {
                    // Create an ActiveS3Object from the stored result, completed with
                    // the ETag and size measured from THIS upload's own bytes.
                    var restored = translator.translateBack(storedObject, null);
                    var committed = ActiveS3Object.restoreActive(
                            restored.key(),
                            restored.storageClass(),
                            restored.userMetadata(),
                            restored.encryption(),
                            restored.checksum(),
                            measurement.size(),
                            restored.createdAt(),
                            java.util.List.of())
                        .withEtag(measurement.etag());
                    var storeKey = storeKey(
                        committed.key().bucket(), committed.key().key());
                    long version = versionCounter.getAndIncrement();
                    CommandResult<S3Object> result =
                        new CommandResult.Created<>(
                            committed, committed.domainEvents(), version);
                    return bucketCapacity.resize(reservation, measurement.size())
                        .flatMap(adjusted -> referenceStore.commitLatest(
                            committed.key().bucket(), committed.key().key(),
                            current -> {
                                storeByKey.put(storeKey, committed);
                                manifestByKey.put(storeKey, storedObject.manifestId());
                                return Optional.of(S3ObjectManifestReferenceStore.Reference.from(
                                    committed, storedObject.manifestId(), storedObject.versionId()));
                            })
                            .then(enforceReferenceDurability(
                                committed.key().bucket(), committed.key().key(),
                                storedObject.durabilityProfile()))
                            .onErrorResume(error -> {
                                storeByKey.remove(storeKey);
                                manifestByKey.remove(storeKey);
                                if (error instanceof DurableCommitUncertainException uncertain) {
                                    return uncertain.replacementVisible()
                                        ? bucketCapacity.commit(adjusted, measurement.size())
                                            .then(Mono.<Void>error(error))
                                        : Mono.error(error);
                                }
                                // Calendar discovery owns unreachable manifest cleanup.
                                return Mono.error(error);
                            })
                            .then(bucketCapacity.commit(adjusted, measurement.size())))
                        .thenReturn(result);
                });
        }))).onErrorMap(BucketQuotaExceededException.class,
                error -> capacityFailure(ObjectStorageCapacityException.Kind.QUOTA, error))
            .onErrorMap(StorageCapacityException.class,
                error -> capacityFailure(ObjectStorageCapacityException.Kind.BACKEND, error))
            .onErrorMap(com.example.magrathea.storageengine.application.exception.UnsupportedTransformCompositionException.class,
                error -> new com.example.magrathea.objectstore.reactive.repository.application.UnsupportedTransformCompositionException(
                        error.getMessage(), error));
    }

    @Override
    public Flux<DataBuffer> getContent(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key) {
        return Flux.defer(() -> referenceStore.find(key.bucket(), key.key())
                .flatMapMany(refOpt -> {
                    if (refOpt.isPresent() && refOpt.get().inline()) {
                        var ref = refOpt.get();
                        return referenceStore.readVerifiedInlinePayload(key.bucket(), key.key(), ref)
                            .flatMapMany(bytes -> bytes.length == 0
                                ? Flux.empty()
                                : Flux.just(responseBufferFactory.wrap(bytes)));
                    }
                    return acquireCurrentManifest(key)
                        .flatMapMany(lease -> Flux.using(
                            () -> lease,
                            acquired -> orchestrator.readBuffers(
                                acquired.manifestId(), key.bucket(), key.key(), responseBufferFactory),
                            ManifestAccessFence.ReadLease::close));
                }))
            .onErrorMap(
                e -> e instanceof ChunkIntegrityException || e instanceof ManifestIntegrityException,
                e -> new StorageObjectIntegrityException(e.getMessage(), e));
    }

    @Override
    public Mono<Void> validateContentIntegrity(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key) {
        return referenceStore.find(key.bucket(), key.key())
            .flatMap(refOpt -> {
                if (refOpt.isPresent() && refOpt.get().inline()) {
                    return referenceStore.readVerifiedInlinePayload(
                            key.bucket(), key.key(), refOpt.get())
                        .then();
                }
                return acquireCurrentManifest(key)
                    .flatMap(lease -> Mono.using(
                        () -> lease,
                        acquired -> orchestrator.validateReadable(
                            acquired.manifestId(), key.bucket(), key.key()),
                        ManifestAccessFence.ReadLease::close));
            })
            .onErrorMap(
                e -> e instanceof ChunkIntegrityException || e instanceof ManifestIntegrityException,
                e -> new StorageObjectIntegrityException(e.getMessage(), e));
    }

    @Override
    public Mono<Flux<DataBuffer>> prepareIntegrityVerifiedContent(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key) {
        return referenceStore.find(key.bucket(), key.key())
            .flatMap(refOpt -> {
                if (refOpt.isPresent() && refOpt.get().inline()) {
                    return referenceStore.readVerifiedInlinePayload(
                            key.bucket(), key.key(), refOpt.get())
                        .map(bytes -> bytes.length == 0
                            ? Flux.<DataBuffer>empty()
                            : Flux.just(responseBufferFactory.wrap(bytes)));
                }
                return acquireCurrentManifest(key)
                    .flatMap(lease -> orchestrator.prepareReadBuffers(
                            lease.manifestId(), key.bucket(), key.key(), responseBufferFactory)
                        .map(content -> content
                            .onErrorMap(
                                e -> e instanceof ChunkIntegrityException
                                    || e instanceof ManifestIntegrityException,
                                e -> new StorageObjectIntegrityException(e.getMessage(), e))
                            .doFinally(ignored -> lease.close()))
                        .doOnError(ignored -> lease.close())
                        .doOnCancel(lease::close));
            })
            .onErrorMap(
                e -> e instanceof ChunkIntegrityException || e instanceof ManifestIntegrityException,
                e -> new StorageObjectIntegrityException(e.getMessage(), e));
    }

    @Override
    public Mono<S3ObjectQueryRepository.RangeStreamResult> prepareIntegrityVerifiedRangeContent(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key,
            long startInclusive,
            long endInclusive) {
        return referenceStore.find(key.bucket(), key.key())
            .flatMap(refOpt -> {
                if (refOpt.isEmpty()) {
                    return Mono.empty();
                }
                var ref = refOpt.get();
                if (ref.inline()) {
                    return referenceStore.readVerifiedInlinePayload(key.bucket(), key.key(), ref)
                        .map(bytes -> {
                            int from = Math.toIntExact(Math.min(bytes.length, Math.max(0L, startInclusive)));
                            int to = Math.toIntExact(Math.min((long) bytes.length, endInclusive + 1L));
                            if (from >= to) {
                                return S3ObjectQueryRepository.RangeStreamResult.preSliced(Flux.empty());
                            }
                            byte[] slice = java.util.Arrays.copyOfRange(bytes, from, to);
                            return S3ObjectQueryRepository.RangeStreamResult.preSliced(
                                Flux.just(responseBufferFactory.wrap(slice)));
                        });
                }
                return acquireCurrentManifest(key)
                    .flatMap(lease -> orchestrator.prepareTargetedRangeReadBuffers(
                            lease.manifestId(), key.bucket(), key.key(),
                            startInclusive, endInclusive, responseBufferFactory)
                        .flatMap(targetedOpt -> {
                            if (targetedOpt.isPresent()) {
                                Flux<DataBuffer> content = targetedOpt.get()
                                    .onErrorMap(
                                        e -> e instanceof ChunkIntegrityException
                                            || e instanceof ManifestIntegrityException,
                                        e -> new StorageObjectIntegrityException(e.getMessage(), e))
                                    .doFinally(ignored -> lease.close());
                                return Mono.just(S3ObjectQueryRepository.RangeStreamResult.preSliced(content));
                            }
                            lease.close();
                            return prepareIntegrityVerifiedContent(key)
                                .map(S3ObjectQueryRepository.RangeStreamResult::fullStream);
                        })
                        .doOnError(ignored -> lease.close())
                        .doOnCancel(lease::close));
            })
            .onErrorMap(
                e -> e instanceof ChunkIntegrityException || e instanceof ManifestIntegrityException,
                e -> new StorageObjectIntegrityException(e.getMessage(), e));
    }

    private Mono<ManifestId> resolveManifestId(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key) {
        return Mono.defer(() -> {
            ManifestId manifestId = manifestByKey.get(storeKey(key.bucket(), key.key()));
            if (manifestId != null) {
                return Mono.just(manifestId);
            }
            return referenceStore.find(key.bucket(), key.key())
                .flatMap(optional -> optional
                    .map(reference -> {
                        cacheAndRestore(reference);
                        return Mono.just(reference.manifestId());
                    })
                    .orElseGet(Mono::empty));
        });
    }

    private Mono<ManifestAccessFence.ReadLease> acquireCurrentManifest(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key) {
        return acquireCurrentManifest(key, 4);
    }

    private Mono<ManifestAccessFence.ReadLease> acquireCurrentManifest(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key,
            int attemptsRemaining) {
        return resolveManifestId(key).flatMap(manifestId -> {
            Optional<ManifestAccessFence.ReadLease> lease =
                manifestAccessFence.tryAcquire(manifestId);
            if (lease.isPresent()) {
                return Mono.just(lease.get());
            }
            manifestByKey.remove(storeKey(key.bucket(), key.key()), manifestId);
            if (attemptsRemaining <= 1) {
                return Mono.error(new IllegalStateException(
                    "Object generation changed repeatedly while preparing a read"));
            }
            return acquireCurrentManifest(key, attemptsRemaining - 1);
        });
    }

    // ── Phase F object config queries ──

    @Override
    public Mono<LegalHold> findLegalHold(String bucketName,
                                          com.example.magrathea.objectstore.domain.valueobject.ObjectKey key) {
        return findObjectConfig(bucketName, key)
            .flatMap(config -> Mono.justOrEmpty(config.legalHold()));
    }

    @Override
    public Mono<ObjectLockConfiguration> findObjectLockConfiguration(
            String bucketName,
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key) {
        return findObjectConfig(bucketName, key)
            .flatMap(config -> Mono.justOrEmpty(config.lockConfiguration()));
    }

    @Override
    public Mono<ObjectLockConfiguration.RetentionPeriod> findRetention(
            String bucketName,
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key) {
        return findObjectConfig(bucketName, key)
            .flatMap(config -> Mono.justOrEmpty(config.retention()));
    }

    @Override
    public Mono<EncryptionConfiguration> findEncryption(
            String bucketName,
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key) {
        return findObjectConfig(bucketName, key)
            .flatMap(config -> Mono.justOrEmpty(config.encryption()));
    }

    @Override
    public Mono<RestoreConfiguration> findRestore(
            String bucketName,
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key) {
        return findObjectConfig(bucketName, key)
            .flatMap(config -> Mono.justOrEmpty(config.restore()));
    }

    @Override
    public Flux<DataBuffer> findTorrent(String bucketName,
                                         com.example.magrathea.objectstore.domain.valueobject.ObjectKey key) {
        return findObjectByBucketNameAndKey(bucketName, key)
            .flatMap(obj -> org.springframework.core.io.buffer.DataBufferUtils.join(getContent(obj.key()), 16 * 1024 * 1024)
                .map(buffer -> {
                    byte[] payload = new byte[buffer.readableByteCount()];
                    try {
                        buffer.read(payload);
                    } finally {
                        org.springframework.core.io.buffer.DataBufferUtils.release(buffer);
                    }
                    return buildBitTorrentV1Metainfo(bucketName, key.key(), payload);
                })
                .defaultIfEmpty(buildBitTorrentV1Metainfo(bucketName, key.key(), new byte[0])))
            .map(responseBufferFactory::wrap)
            .flux();
    }

    private static byte[] buildBitTorrentV1Metainfo(String bucketName, String key, byte[] payload) {
        final int pieceLength = 262_144;
        try {
            var sha1 = java.security.MessageDigest.getInstance("SHA-1");
            var pieces = new java.io.ByteArrayOutputStream();
            if (payload.length == 0) {
                pieces.write(sha1.digest(new byte[0]));
            } else {
                for (int offset = 0; offset < payload.length; offset += pieceLength) {
                    int len = Math.min(pieceLength, payload.length - offset);
                    sha1.reset();
                    sha1.update(payload, offset, len);
                    pieces.write(sha1.digest());
                }
            }
            byte[] piecesBytes = pieces.toByteArray();
            String announce = "http://localhost/" + bucketName + "/announce";
            byte[] announceBytes = announce.getBytes(StandardCharsets.UTF_8);
            byte[] nameBytes = key.getBytes(StandardCharsets.UTF_8);

            var out = new java.io.ByteArrayOutputStream();
            out.write('d');
            out.write(("8:announce" + announceBytes.length + ":").getBytes(StandardCharsets.US_ASCII));
            out.write(announceBytes);
            out.write("4:infod".getBytes(StandardCharsets.US_ASCII));
            out.write(("6:lengthi" + payload.length + "e").getBytes(StandardCharsets.US_ASCII));
            out.write(("4:name" + nameBytes.length + ":").getBytes(StandardCharsets.US_ASCII));
            out.write(nameBytes);
            out.write(("12:piece lengthi" + pieceLength + "e").getBytes(StandardCharsets.US_ASCII));
            out.write(("6:pieces" + piecesBytes.length + ":").getBytes(StandardCharsets.US_ASCII));
            out.write(piecesBytes);
            out.write("ee".getBytes(StandardCharsets.US_ASCII));
            return out.toByteArray();
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to build BitTorrent v1 metainfo", ex);
        }
    }

    // ── Phase F object config writes ──

    @Override
    public Mono<Void> saveLegalHold(String bucketName,
                                     com.example.magrathea.objectstore.domain.valueobject.ObjectKey key,
                                     LegalHold hold) {
        return updateObjectConfig(bucketName, key, config -> config.withLegalHold(hold));
    }

    @Override
    public Mono<Void> saveObjectLockConfiguration(
            String bucketName,
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key,
            ObjectLockConfiguration config) {
        return updateObjectConfig(bucketName, key, doc -> doc.withLockConfiguration(config));
    }

    @Override
    public Mono<Void> saveRetention(
            String bucketName,
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key,
            ObjectLockConfiguration.RetentionPeriod retention) {
        return updateObjectConfig(bucketName, key, config -> config.withRetention(retention));
    }

    @Override
    public Mono<Void> saveRestore(String bucketName,
                                   com.example.magrathea.objectstore.domain.valueobject.ObjectKey key,
                                   RestoreConfiguration config) {
        return updateObjectConfig(bucketName, key, doc -> doc.withRestore(config));
    }

    @Override
    public Mono<Void> saveEncryption(String bucketName,
                                      com.example.magrathea.objectstore.domain.valueobject.ObjectKey key,
                                      EncryptionConfiguration encryption) {
        return updateObjectConfig(bucketName, key, config -> config.withEncryption(encryption));
    }

    private Mono<ObjectConfigMetadataStore.StoredObjectConfig> findObjectConfig(
            String bucketName,
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key) {
        if (!objectConfigStore.hasPersistedConfig(bucketName, key.key())) {
            return Mono.empty();
        }
        return Mono.fromCallable(() -> objectConfigStore.find(bucketName, key.key()))
            .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
            .flatMap(Mono::justOrEmpty);
    }

    private Mono<Void> updateObjectConfig(
            String bucketName,
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key,
            java.util.function.UnaryOperator<ObjectConfigMetadataStore.StoredObjectConfig> mutation) {
        return Mono.fromRunnable(() ->
                objectConfigStore.update(bucketName, key.key(), mutation))
            .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
            .then();
    }

    @Override
    public Mono<Void> renameObject(String bucketName,
                                    com.example.magrathea.objectstore.domain.valueobject.ObjectKey oldKey,
                                    com.example.magrathea.objectstore.domain.valueobject.ObjectKey newKey) {
        if (oldKey.key().equals(newKey.key())) {
            return Mono.empty();
        }
        return findObjectByBucketNameAndKey(bucketName, oldKey)
            .switchIfEmpty(Mono.error(new RuntimeException(
                "S3Object not found for rename: " + bucketName + "/" + oldKey.key())))
            .flatMap(obj -> referenceStore.find(bucketName, oldKey.key())
                .flatMap(srcRefOpt -> referenceStore.find(bucketName, newKey.key())
                    .flatMap(dstRefOpt -> {
                        var checksum = obj.checksum() != null
                            ? obj.checksum()
                            : com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum.of(java.util.Set.of());
                        var clean = ActiveS3Object.restoreActive(
                                newKey,
                                obj.storageClass(),
                                obj.userMetadata(),
                                obj.encryption(),
                                checksum,
                                obj.size(),
                                obj.createdAt(),
                                obj.domainEvents())
                            .withEtag(obj.etag())
                            .withObjectTags(obj.objectTags())
                            .clearEvents();
                        var oldStoreKey = storeKey(bucketName, oldKey);
                        var newStoreKey = storeKey(bucketName, newKey);

                        if (srcRefOpt.isEmpty()) {
                            storeByKey.put(newStoreKey, clean);
                            storeByKey.remove(oldStoreKey);
                            ManifestId mid = manifestByKey.remove(oldStoreKey);
                            if (mid != null) {
                                manifestByKey.put(newStoreKey, mid);
                            }
                            return Mono.just(Boolean.TRUE);
                        }

                        var srcRef = srcRefOpt.get();
                        long overwrittenBytes = dstRefOpt
                            .map(S3ObjectManifestReferenceStore.Reference::size)
                            .orElse(0L);
                        var targetRef = new S3ObjectManifestReferenceStore.Reference(
                            bucketName,
                            newKey.key(),
                            clean.storageClass(),
                            clean.etag() != null ? clean.etag() : srcRef.etag(),
                            clean.userMetadata(),
                            clean.objectTags(),
                            clean.size(),
                            srcRef.manifestId(),
                            srcRef.versionId(),
                            clean.createdAt(),
                            srcRef.inline(),
                            srcRef.inlineSha256());

                        // 1. Publish destination reference first so liveManifestReferenceCounts
                        // increments 1 -> 2 before source deletion (crash-safe & GC-safe).
                        Mono<Void> publishDestination = srcRef.inline()
                            ? referenceStore.readVerifiedInlinePayload(bucketName, oldKey.key(), srcRef)
                                .flatMap(inlineBytes -> referenceStore.commitLatestInline(
                                    bucketName, newKey.key(), inlineBytes, current -> Optional.of(targetRef)))
                            : referenceStore.commitLatest(
                                bucketName, newKey.key(), current -> Optional.of(targetRef));
                        Mono<Void> durableRename = publishDestination
                            .then(Mono.fromRunnable(() -> {
                                storeByKey.put(newStoreKey, clean);
                                manifestByKey.put(newStoreKey, srcRef.manifestId());
                                objectConfigStore.find(bucketName, oldKey.key()).ifPresent(cfg -> {
                                    objectConfigStore.update(bucketName, newKey.key(), ignored -> cfg);
                                    objectConfigStore.delete(bucketName, oldKey.key());
                                });
                            }).subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic()))
                            .then(referenceStore.delete(bucketName, oldKey.key()))
                            .then(Mono.fromRunnable(() -> {
                                storeByKey.remove(oldStoreKey);
                                manifestByKey.remove(oldStoreKey);
                            }));

                        if (overwrittenBytes > 0L) {
                            return Mono.usingWhen(
                                bucketCapacity.reserve(bucketName, newKey.key(), 0L, overwrittenBytes),
                                reservation -> durableRename
                                    .then(bucketCapacity.commit(reservation, 0L))
                                    .thenReturn(Boolean.TRUE),
                                ignored -> Mono.empty(),
                                (reservation, err) -> bucketCapacity.release(reservation),
                                bucketCapacity::release);
                        }
                        return durableRename.thenReturn(Boolean.TRUE);
                    })))
            .then();
    }

    // ── Helper ──

    private static String storeKey(String bucketName,
                                    com.example.magrathea.objectstore.domain.valueobject.ObjectKey key) {
        return bucketName + "/" + key.key();
    }

    private static String storeKey(String bucketName, String keyName) {
        return bucketName + "/" + keyName;
    }

    private Mono<S3Object> findObjectByBucketNameAndKey(
            String bucketName,
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key) {
        return Mono.defer(() -> {
            String sk = storeKey(bucketName, key);
            S3Object cached = storeByKey.get(sk);
            if (cached == null) {
                cached = metadataOnlyByKey.get(sk);
            }
            return Mono.justOrEmpty(cached);
        }).switchIfEmpty(referenceStore.find(bucketName, key.key())
            .flatMap(optional -> optional
                .map(reference -> Mono.just((S3Object) cacheAndRestore(reference)))
                .orElseGet(Mono::empty)));
    }

    private S3Object cacheAndRestore(S3ObjectManifestReferenceStore.Reference reference) {
        S3Object object = reference.toS3Object().clearEvents();
        String storeKey = storeKey(reference.bucket(), reference.key());
        storeByKey.put(storeKey, object);
        manifestByKey.put(storeKey, reference.manifestId());
        return object;
    }

    private static ObjectStorageCapacityException capacityFailure(
            ObjectStorageCapacityException.Kind kind, Throwable error) {
        return new ObjectStorageCapacityException(kind, error.getMessage(), error);
    }

    private <T> Mono<T> withManifestPublication(Mono<T> publication) {
        return Mono.defer(() -> {
            activeManifestPublications.incrementAndGet();
            return publication.doFinally(ignored -> activeManifestPublications.decrementAndGet());
        });
    }

    private <T> Mono<T> withCapacityReservation(
            String bucket,
            String key,
            long declaredBytes,
            java.util.function.Function<BucketCapacityPort.Reservation, Mono<T>> operation) {
        return Mono.fromSupplier(() -> referenceStore.committedSize(bucket, key))
            .flatMap(replacedBytes -> Mono.usingWhen(
                bucketCapacity.reserve(bucket, key, Math.max(0, declaredBytes), replacedBytes),
                operation,
                ignored -> Mono.empty(),
                (reservation, error) -> bucketCapacity.release(reservation),
                bucketCapacity::release));
    }

    /**
     * Executes one request-independent, bounded obsolete-generation collection page.
     * The caller owns scheduling and blocking isolation; this method creates no thread,
     * timer, subscription, or request-path notification. The explicit overload shares one
     * physical regular-file deletion budget across every candidate in the page.
     */
    public Mono<ArtifactMaintenanceReport> runArtifactMaintenance(int maximumManifests) {
        return runArtifactMaintenance(
                maximumManifests, maximumManifests, () -> false);
    }

    public Mono<ArtifactMaintenanceReport> runArtifactMaintenance(
            int maximumManifests, BooleanSupplier foregroundPressure) {
        return runArtifactMaintenance(
                maximumManifests, maximumManifests, foregroundPressure);
    }

    public Mono<ArtifactMaintenanceReport> runArtifactMaintenance(
            int maximumManifests,
            int maximumDeletions,
            BooleanSupplier foregroundPressure) {
        if (maximumManifests <= 0) {
            return Mono.error(new IllegalArgumentException(
                "maximum manifests must be positive"));
        }
        if (maximumDeletions <= 0) {
            return Mono.error(new IllegalArgumentException(
                "maximum deletions must be positive"));
        }
        java.util.Objects.requireNonNull(foregroundPressure, "foregroundPressure");
        return Mono.fromCallable(() -> runArtifactMaintenanceNow(
                maximumManifests, maximumDeletions, foregroundPressure));
    }

    private ArtifactMaintenanceReport runArtifactMaintenanceNow(
            int maximumManifests,
            int maximumDeletions,
            BooleanSupplier foregroundPressure) {
        if (foregroundPressure.getAsBoolean()
                || activeManifestPublications.get() != 0) {
            return new ArtifactMaintenanceReport(
                    0, 0, 0, 1, 0, true, "FOREGROUND_PRESSURE");
        }
        var live = new java.util.HashSet<>(referenceStore.liveManifestIdsSnapshot());
        live.addAll(versionStore.liveManifestIdsSnapshot());
        var candidates = new java.util.LinkedHashSet<java.util.UUID>();
        candidates.addAll(garbageCollector.pendingManifestIds(maximumManifests));
        int remaining = maximumManifests - candidates.size();
        if (remaining > 0) {
            candidates.addAll(garbageCollector.orphanManifestIds(live, remaining));
        }

        var deletionBudget =
                new FileSystemArtifactGarbageCollector.DeletionBudget(maximumDeletions);
        long reclaimed = 0;
        long deleted = 0;
        long deferred = 0;
        long failures = 0;
        int scanned = 0;
        String exhaustedBudget = "NONE";
        for (java.util.UUID candidate : candidates) {
            if (deletionBudget.exhausted()) {
                exhaustedBudget = "DELETION_LIMIT";
                break;
            }
            if (scanned >= maximumManifests) {
                exhaustedBudget = "RECORD_LIMIT";
                break;
            }
            if (foregroundPressure.getAsBoolean()
                    || activeManifestPublications.get() != 0) {
                exhaustedBudget = "FOREGROUND_PRESSURE";
                break;
            }
            scanned++;
            if (isManifestLiveAnywhere(candidate)
                    || !manifestAccessFence.beginRetirement(candidate)) {
                deferred++;
                continue;
            }
            int deletionsBeforeCandidate = deletionBudget.charged();
            try {
                if (referenceStore.isManifestLive(candidate)
                        || versionStore.isManifestLive(candidate)) {
                    deferred++;
                    continue;
                }
                var report = garbageCollector.reclaim(
                        candidate, live, deletionBudget);
                int chargedForCandidate =
                        deletionBudget.charged() - deletionsBeforeCandidate;
                if (report.totalDeleted() != chargedForCandidate) {
                    throw new IllegalStateException(
                            "physical deletion report does not match charged budget");
                }
                deleted += chargedForCandidate;
                if (report.manifestsDeleted() > 0) {
                    reclaimed++;
                }
                if (!report.complete()) {
                    exhaustedBudget = deletionBudget.exhausted()
                            ? "DELETION_LIMIT" : "RECLAMATION_INCOMPLETE";
                    break;
                }
            } catch (RuntimeException failure) {
                deleted += deletionBudget.charged() - deletionsBeforeCandidate;
                failures++;
                exhaustedBudget = "FAILURE";
                break;
            } finally {
                manifestAccessFence.finishRetirement(candidate);
            }
        }
        if ("NONE".equals(exhaustedBudget)) {
            if (deletionBudget.exhausted()) {
                exhaustedBudget = "DELETION_LIMIT";
            } else if (foregroundPressure.getAsBoolean()
                    || activeManifestPublications.get() != 0) {
                exhaustedBudget = "FOREGROUND_PRESSURE";
            } else if (candidates.size() >= maximumManifests) {
                exhaustedBudget = "RECORD_LIMIT";
            }
        }
        boolean incomplete = !"NONE".equals(exhaustedBudget);
        return new ArtifactMaintenanceReport(
                scanned, reclaimed, deleted, deferred, failures,
                incomplete, exhaustedBudget);
    }

    public record ArtifactMaintenanceReport(
            long scanned,
            long reclaimedManifests,
            long deletedArtifacts,
            long deferred,
            long failures,
            boolean incomplete,
            String exhaustedBudget) {
    }

    @Override
    public Mono<S3ObjectMetadataSearchResult> searchMetadata(S3ObjectMetadataSearchQuery query) {
        java.util.Objects.requireNonNull(query, "query must not be null");
        return Mono.fromSupplier(() -> referenceStore.searchSecondary(query))
            .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic());
    }

    @Override
    public Mono<S3ReferenceIndexCompactionPort.CompactionReport> compactReferenceIndexes() {
        return Mono.fromSupplier(referenceStore::compactIndexes)
            .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic());
    }

    @Override
    public void close() {
        storeByKey.clear();
        metadataOnlyByKey.clear();
        manifestByKey.clear();
        referenceStore.close();
    }

    @Override
    public void destroy() {
        close();
    }

    private static Path resolveStorageRoot(String configuredRoot) {
        if (configuredRoot == null || configuredRoot.isBlank()) {
            return Path.of(System.getProperty("java.io.tmpdir"),
                "magrathea-objectstorage", "storage-engine");
        }
        return Path.of(configuredRoot);
    }

    /**
     * Build a CompleteUploadCommand from an S3Object's metadata (no content).
     */
    private CompleteUploadCommand buildCommandFromS3Object(S3Object object) {
        var checksumOpt = object.checksum() != null
            ? Optional.of(convertChecksum(object.checksum()))
            : Optional.<ChecksumDescriptor>empty();
        var encryptionOpt = object.encryption() != null
            ? Optional.of(convertEncryption(object.encryption()))
            : Optional.<EncryptionDescriptor>empty();

        return translator.translatePutObject(
            object.key(),
            effectiveStorageClass(object.storageClass(), null),
            object.userMetadata(),
            object.size(),
            "application/octet-stream",
            checksumOpt,
            encryptionOpt);
    }

    private ChecksumDescriptor convertChecksum(ObjectChecksum checksum) {
        if (checksum.checksums().isEmpty()) {
            return ChecksumDescriptor.of(
                com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.SHA256,
                "not-available");
        }
        var first = checksum.checksums().iterator().next();
        return ChecksumDescriptor.fromChecksumValue(first);
    }

    private EncryptionDescriptor convertEncryption(EncryptionConfiguration encryption) {
        return EncryptionDescriptor.of(
            encryption.algorithm(),
            encryption.keyReference(),
            encryption.encryptionContext());
    }

    private static String effectiveStorageClass(String primaryStorageClass, String fallbackStorageClass) {
        if (primaryStorageClass != null && !primaryStorageClass.isBlank()) {
            return primaryStorageClass.trim();
        }
        if (fallbackStorageClass != null && !fallbackStorageClass.isBlank()) {
            return fallbackStorageClass.trim();
        }
        return "STANDARD";
    }

    private static Optional<String> currentEtag(
            Optional<S3ObjectManifestReferenceStore.Reference> current) {
        return current.map(reference -> reference.etag() == null ? "" : reference.etag());
    }

    private static final java.util.regex.Pattern COMPOSITE_MULTIPART_ETAG =
        java.util.regex.Pattern.compile("^\"[0-9a-fA-F]{32}-[0-9]+\"$");

    private static boolean isCompositeMultipartEtag(String etag) {
        return etag != null && COMPOSITE_MULTIPART_ETAG.matcher(etag).matches();
    }

    private static S3Object committedObject(
            S3Object object, String effectiveStorageClass, UploadMeasurement measurement) {
        String effectiveEtag = isCompositeMultipartEtag(object.etag())
            ? object.etag()
            : measurement.etag();
        return ActiveS3Object.restoreActive(
                object.key(),
                effectiveStorageClass,
                object.userMetadata(),
                object.encryption(),
                object.checksum(),
                measurement.size(),
                object.createdAt(),
                java.util.List.of())
            .withEtag(effectiveEtag)
            .withObjectTags(object.objectTags());
    }

    /**
     * Measures the ETag (MD5) and byte length of an upload's own content stream, so the
     * committed reference is composed entirely from ONE upload's result and never needs
     * to be patched later from possibly-stale state.
     */
    private static final class UploadMeasurement {
        private final MessageDigest digest = md5();
        private final AtomicLong size = new AtomicLong();

        void updateBytes(byte[] bytes) {
            if (bytes != null && bytes.length > 0) {
                digest.update(bytes);
                size.addAndGet(bytes.length);
            }
        }

        void update(DataBuffer buffer) {
            size.addAndGet(buffer.readableByteCount());
            try (DataBuffer.ByteBufferIterator iterator = buffer.readableByteBuffers()) {
                while (iterator.hasNext()) {
                    digest.update(iterator.next());
                }
            }
        }

        long size() {
            return size.get();
        }

        String etag() {
            byte[] bytes = digest.digest();
            StringBuilder hex = new StringBuilder(bytes.length * 2 + 2).append('"');
            for (byte b : bytes) {
                hex.append(Character.forDigit((b >> 4) & 0xF, 16))
                    .append(Character.forDigit(b & 0xF, 16));
            }
            return hex.append('"').toString();
        }

        private static final ThreadLocal<MessageDigest> THREAD_LOCAL_MD5 = ThreadLocal.withInitial(() -> {
            try {
                return MessageDigest.getInstance("MD5");
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException("MD5 algorithm unavailable", e);
            }
        });

        private static MessageDigest md5() {
            try {
                return (MessageDigest) THREAD_LOCAL_MD5.get().clone();
            } catch (CloneNotSupportedException fallback) {
                try {
                    return MessageDigest.getInstance("MD5");
                } catch (NoSuchAlgorithmException e) {
                    throw new IllegalStateException("MD5 algorithm unavailable", e);
                }
            }
        }
    }

    private static final class UnboundedBucketCapacity implements BucketCapacityPort {
        @Override
        public Mono<Reservation> reserve(String bucket, String objectKey,
                long requestedBytes, long replacedBytes) {
            return Mono.just(new Reservation(java.util.UUID.randomUUID().toString(), bucket,
                    objectKey, requestedBytes, replacedBytes));
        }

        @Override
        public Mono<Reservation> resize(Reservation reservation, long requestedBytes) {
            return Mono.just(new Reservation(reservation.id(), reservation.bucket(),
                    reservation.objectKey(), requestedBytes, reservation.replacedBytes()));
        }

        @Override
        public Mono<BucketCapacity> configureQuota(String bucket, long quotaBytes) {
            return Mono.just(new BucketCapacity(bucket, 0, 0, quotaBytes, 0, 0));
        }

        @Override
        public Mono<BucketCapacity> capacity(String bucket) {
            return Mono.just(new BucketCapacity(bucket, 0, 0, -1, 0, 0));
        }

        @Override
        public Mono<BucketCapacity> commit(Reservation reservation, long committedBytes) {
            return capacity(reservation.bucket());
        }

        @Override
        public Mono<Void> release(Reservation reservation) {
            return Mono.empty();
        }
    }

    /**
     * Reset the in-memory store (for testing).
     */
    public void reset() {
        storeByKey.clear();
        metadataOnlyByKey.clear();
        manifestByKey.clear();
        versionCounter.set(1);
        objectConfigStore.wipe();
        versionStore.wipe();
    }

    /**
     * Restart simulation (for testing) — discards all in-memory caches while
     * keeping every durable file (object references, version histories, and per-object config),
     * so subsequent reads must reload state from the filesystem exactly like a
     * process restart would.
     */
    public void reloadFromDisk() {
        storeByKey.clear();
        metadataOnlyByKey.clear();
        manifestByKey.clear();
        referenceStore.reloadFromDisk();
        versionStore.reloadFromDisk();
        objectConfigStore.reloadFromDisk();
    }

    private boolean isManifestLiveAnywhere(java.util.UUID manifestId) {
        return referenceStore.isManifestLive(manifestId)
            || versionStore.isManifestLive(manifestId);
    }

    // ── S3ObjectVersionRepository (durable multi-versioning & delete markers) ──

    @Override
    public Mono<StagedAutoMultipartStream> stageStreamForAutoMultipart(
            com.example.magrathea.objectstore.domain.valueobject.UploadId uploadId,
            long thresholdBytes,
            long partSizeBytes,
            Flux<DataBuffer> content) {
        long effectiveThreshold = Math.max(1L, thresholdBytes);
        long effectivePartSize = Math.max(1L, partSizeBytes);
        String safeDir = "mp-" + uploadId.value().replaceAll("[^A-Za-z0-9._-]", "_");
        Path uploadStagingDir = autoMultipartStagingRoot.resolve(safeDir);
        return Mono.using(
            () -> new AutoMultipartStreamStager(uploadStagingDir, effectiveThreshold, effectivePartSize, responseBufferFactory),
            stager -> content
                .publishOn(reactor.core.scheduler.Schedulers.boundedElastic())
                .doOnNext(stager::acceptAndRelease)
                .then(Mono.fromCallable(stager::finish)
                    .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())),
            AutoMultipartStreamStager::abortIfIncomplete);
    }

    @Override
    public Mono<VersionedWriteResult> stitchMultipartWithFallback(
            S3Object object,
            java.util.List<StitchedMultipartPart> parts,
            java.util.function.Supplier<Flux<DataBuffer>> fallbackStreamSupplier,
            String storageClass,
            boolean bucketVersioningEnabled) {
        if (parts == null || parts.isEmpty() || object.encryption() != null) {
            return saveVersionedWithContent(
                object,
                fallbackStreamSupplier.get(),
                storageClass,
                ConditionalWritePrecondition.unconditional(),
                bucketVersioningEnabled);
        }
        String bucket = object.key().bucket();
        String key = object.key().key();
        var effectiveStorageClass = effectiveStorageClass(storageClass, object.storageClass());
        long totalSize = parts.stream().mapToLong(StitchedMultipartPart::size).reduce(0L, Math::addExact);

        var s3PartDescriptors = new java.util.ArrayList<PartDescriptorS3>(parts.size());
        var prepersistedParts = new java.util.ArrayList<StorePort.PrepersistedPart>(parts.size());
        for (int i = 0; i < parts.size(); i++) {
            StitchedMultipartPart part = parts.get(i);
            int sequentialPartIndex = i + 1;
            s3PartDescriptors.add(PartDescriptorS3.of(
                sequentialPartIndex, part.size(), part.etag(), Optional.empty()));
            prepersistedParts.add(new StorePort.PrepersistedPart(
                part.sourceFile(), part.size(), part.sha256Hex(), sequentialPartIndex));
        }
        var checksumOpt = object.checksum() != null
            ? Optional.of(convertChecksum(object.checksum()))
            : Optional.<ChecksumDescriptor>empty();
        var command = translator.translateCompleteMultipart(
            object.key(),
            effectiveStorageClass,
            object.userMetadata(),
            totalSize,
            "application/octet-stream",
            checksumOpt,
            Optional.empty(),
            s3PartDescriptors);

        boolean recordVersionHistory = bucketVersioningEnabled || versionStore.hasHistory(bucket, key);
        Mono<Void> promoteIfNeeded = recordVersionHistory
            ? promoteInlineReferenceBeforeVersioning(bucket, key)
            : Mono.empty();

        return promoteIfNeeded.then(withManifestPublication(withCapacityReservation(
                bucket, key, totalSize,
                reservation -> orchestrator.tryStitchMultipartParts(command, prepersistedParts)
                    .flatMap(stitchedOpt -> {
                        if (stitchedOpt.isEmpty()) {
                            return Mono.just(Optional.<VersionedWriteResult>empty());
                        }
                        StoredObject storedObject = stitchedOpt.get();
                        var storeKey = storeKey(bucket, key);
                        String finalEtag = object.etag() != null ? object.etag() : "\"\"";
                        S3Object committed = ActiveS3Object.restoreActive(
                                object.key(),
                                effectiveStorageClass,
                                object.userMetadata(),
                                object.encryption(),
                                object.checksum(),
                                totalSize,
                                object.createdAt(),
                                java.util.List.of())
                            .withEtag(finalEtag)
                            .withObjectTags(object.objectTags());
                        String assignedVersionId = recordVersionHistory
                            ? (bucketVersioningEnabled ? java.util.UUID.randomUUID().toString() : "null")
                            : null;

                        return bucketCapacity.resize(reservation, totalSize)
                            .flatMap(adjusted -> referenceStore.commitLatest(
                                    bucket, key,
                                    current -> {
                                        if (recordVersionHistory) {
                                            var newVersion = S3ObjectVersionStore.StoredVersion.objectVersion(
                                                assignedVersionId,
                                                storedObject.manifestId(),
                                                storedObject.versionId(),
                                                committed.etag(),
                                                committed.size(),
                                                effectiveStorageClass,
                                                committed.createdAt(),
                                                committed.userMetadata(),
                                                committed.objectTags());
                                            Optional<S3ObjectVersionStore.StoredVersion> preExisting =
                                                (!versionStore.hasHistory(bucket, key) && current.isPresent())
                                                    ? Optional.of(S3ObjectVersionStore.StoredVersion
                                                        .fromReference("null", current.get()))
                                                    : Optional.empty();
                                            versionStore.recordPutVersion(
                                                bucket, key, newVersion, preExisting, !bucketVersioningEnabled);
                                        }
                                        storeByKey.put(storeKey, committed);
                                        manifestByKey.put(storeKey, storedObject.manifestId());
                                        return Optional.of(S3ObjectManifestReferenceStore.Reference.from(
                                            committed, storedObject.manifestId(), storedObject.versionId()));
                                    })
                                    .then(enforceReferenceDurability(
                                        bucket, key, storedObject.durabilityProfile()))
                                    .onErrorResume(error -> {
                                        storeByKey.remove(storeKey);
                                        manifestByKey.remove(storeKey);
                                        if (error instanceof DurableCommitUncertainException uncertain) {
                                            return uncertain.replacementVisible()
                                                ? bucketCapacity.commit(adjusted, totalSize)
                                                    .then(Mono.<Void>error(error))
                                                : Mono.error(error);
                                        }
                                        return Mono.error(error);
                                    })
                                    .then(bucketCapacity.commit(adjusted, totalSize)))
                            .thenReturn(Optional.of(new VersionedWriteResult(committed, assignedVersionId)));
                    }))))
            .onErrorMap(BucketQuotaExceededException.class,
                error -> capacityFailure(ObjectStorageCapacityException.Kind.QUOTA, error))
            .onErrorMap(StorageCapacityException.class,
                error -> capacityFailure(ObjectStorageCapacityException.Kind.BACKEND, error))
            .flatMap(resultOpt -> resultOpt
                .map(Mono::just)
                .orElseGet(() -> saveVersionedWithContent(
                    object,
                    fallbackStreamSupplier.get(),
                    storageClass,
                    ConditionalWritePrecondition.unconditional(),
                    bucketVersioningEnabled)));
    }

    @Override
    public Mono<VersionedWriteResult> saveVersionedWithContent(
            S3Object object,
            Flux<DataBuffer> content,
            String storageClass,
            ConditionalWritePrecondition precondition,
            boolean bucketVersioningEnabled) {
        java.util.Objects.requireNonNull(precondition, "precondition must not be null");
        String bucket = object.key().bucket();
        String key = object.key().key();
        if (!bucketVersioningEnabled && !versionStore.hasHistory(bucket, key)) {
            return saveWithContentIfCondition(object, content, storageClass, precondition)
                .map(result -> new VersionedWriteResult(result.aggregate(), null));
        }

        Mono<Void> checkCurrent = precondition.isUnconditional()
            ? Mono.empty()
            : referenceStore.find(bucket, key)
                .flatMap(current -> precondition.allows(currentEtag(current))
                    ? Mono.<Void>empty()
                    : Mono.<Void>error(new ObjectWritePreconditionFailedException()));

        return checkCurrent
            .then(promoteInlineReferenceBeforeVersioning(bucket, key))
            .then(Mono.defer(() -> {
            var checksumOpt = object.checksum() != null
                ? Optional.of(convertChecksum(object.checksum()))
                : Optional.<ChecksumDescriptor>empty();
            var encryptionOpt = object.encryption() != null
                ? Optional.of(convertEncryption(object.encryption()))
                : Optional.<EncryptionDescriptor>empty();
            var effectiveStorageClass = effectiveStorageClass(storageClass, object.storageClass());
            var command = translator.translatePutObject(
                object.key(),
                effectiveStorageClass,
                object.userMetadata(),
                object.size(),
                "application/octet-stream",
                checksumOpt,
                encryptionOpt);

            return withManifestPublication(withCapacityReservation(
                    bucket, key, object.size(),
                    reservation -> Mono.defer(() -> {
                UploadMeasurement measurement = new UploadMeasurement();
                return orchestrator.store(command, content.doOnNext(measurement::update))
                    .flatMap(storedObject -> {
                        var storeKey = storeKey(bucket, key);
                        S3Object committed = committedObject(object, effectiveStorageClass, measurement);
                        String assignedVersionId = bucketVersioningEnabled
                            ? java.util.UUID.randomUUID().toString()
                            : "null";
                        var newVersion = S3ObjectVersionStore.StoredVersion.objectVersion(
                            assignedVersionId,
                            storedObject.manifestId(),
                            storedObject.versionId(),
                            committed.etag(),
                            committed.size(),
                            effectiveStorageClass,
                            committed.createdAt(),
                            committed.userMetadata(),
                            committed.objectTags());

                        return bucketCapacity.resize(reservation, measurement.size())
                            .flatMap(adjusted -> referenceStore.commitLatest(
                                bucket, key,
                                current -> {
                                    if (!precondition.allows(currentEtag(current))) {
                                        throw new ObjectWritePreconditionFailedException();
                                    }
                                    Optional<S3ObjectVersionStore.StoredVersion> preExisting =
                                        (!versionStore.hasHistory(bucket, key) && current.isPresent())
                                            ? Optional.of(S3ObjectVersionStore.StoredVersion
                                                .fromReference("null", current.get()))
                                            : Optional.empty();
                                    versionStore.recordPutVersion(
                                        bucket, key, newVersion, preExisting, !bucketVersioningEnabled);
                                    storeByKey.put(storeKey, committed);
                                    manifestByKey.put(storeKey, storedObject.manifestId());
                                    return Optional.of(S3ObjectManifestReferenceStore.Reference.from(
                                        committed, storedObject.manifestId(), storedObject.versionId()));
                                })
                                .then(enforceReferenceDurability(
                                    bucket, key, storedObject.durabilityProfile()))
                                .onErrorResume(error -> {
                                    storeByKey.remove(storeKey);
                                    manifestByKey.remove(storeKey);
                                    if (error instanceof DurableCommitUncertainException uncertain) {
                                        return uncertain.replacementVisible()
                                            ? bucketCapacity.commit(adjusted, measurement.size())
                                                .then(Mono.<Void>error(error))
                                            : Mono.error(error);
                                    }
                                    return Mono.error(error);
                                })
                                .then(bucketCapacity.commit(adjusted, measurement.size())))
                            .thenReturn(new VersionedWriteResult(committed, assignedVersionId));
                    });
            }))).onErrorMap(BucketQuotaExceededException.class,
                    error -> capacityFailure(ObjectStorageCapacityException.Kind.QUOTA, error))
                .onErrorMap(StorageCapacityException.class,
                    error -> capacityFailure(ObjectStorageCapacityException.Kind.BACKEND, error))
                .onErrorMap(com.example.magrathea.storageengine.application.exception.UnsupportedTransformCompositionException.class,
                    error -> new com.example.magrathea.objectstore.reactive.repository.application.UnsupportedTransformCompositionException(
                        error.getMessage(), error));
        }));
    }

    @Override
    public Mono<ObjectVersionEntry> findLatestVersionEntry(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key) {
        if (!versionStore.hasAnyHistory()) {
            return Mono.empty();
        }
        return Mono.defer(() -> Mono.justOrEmpty(
            versionStore.findLatest(key.bucket(), key.key())
                .map(stored -> stored.toDomainEntry(key, true))));
    }

    @Override
    public Mono<ObjectVersionEntry> findVersion(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key,
            String versionId) {
        return Mono.fromCallable(() -> versionStore.findVersion(key.bucket(), key.key(), versionId)
                .map(stored -> stored.toDomainEntry(
                    key, versionStore.isLatestVersion(key.bucket(), key.key(), versionId))))
            .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
            .flatMap(optional -> {
                if (optional.isPresent()) {
                    return Mono.just(optional.get());
                }
                if ("null".equals(versionId) && !versionStore.hasHistory(key.bucket(), key.key())) {
                    return referenceStore.find(key.bucket(), key.key())
                        .flatMap(refOpt -> refOpt
                            .map(ref -> Mono.just(ObjectVersionEntry.objectVersion(
                                key, "null", true, ref.etag(), ref.size(), ref.storageClass(),
                                ref.createdAt(), ref.userMetadata(), ref.objectTags())))
                            .orElseGet(Mono::empty));
                }
                return Mono.empty();
            });
    }

    @Override
    public Mono<Flux<DataBuffer>> prepareVersionContent(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key,
            String versionId) {
        if ("null".equals(versionId) && !versionStore.hasHistory(key.bucket(), key.key())) {
            return referenceStore.find(key.bucket(), key.key())
                .flatMap(refOpt -> {
                    if (refOpt.isEmpty()) {
                        return Mono.error(new NoSuchVersionException(key, versionId));
                    }
                    if (refOpt.get().inline()) {
                        return referenceStore.readVerifiedInlinePayload(key.bucket(), key.key(), refOpt.get())
                            .map(bytes -> bytes.length == 0
                                ? Flux.<DataBuffer>empty()
                                : Flux.just(responseBufferFactory.wrap(bytes)));
                    }
                    return prepareManifestVersionContent(key, versionId);
                });
        }
        return prepareManifestVersionContent(key, versionId);
    }

    private Mono<Flux<DataBuffer>> prepareManifestVersionContent(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key,
            String versionId) {
        return resolveVersionManifestId(key, versionId)
            .flatMap(manifestId -> {
                Optional<ManifestAccessFence.ReadLease> leaseOpt =
                    manifestAccessFence.tryAcquire(manifestId);
                if (leaseOpt.isEmpty()) {
                    return Mono.error(new NoSuchVersionException(key, versionId));
                }
                ManifestAccessFence.ReadLease lease = leaseOpt.get();
                return orchestrator.prepareReadBuffers(
                        lease.manifestId(), key.bucket(), key.key(), responseBufferFactory)
                    .map(content -> content
                        .onErrorMap(
                            e -> e instanceof ChunkIntegrityException
                                || e instanceof ManifestIntegrityException,
                            e -> new StorageObjectIntegrityException(e.getMessage(), e))
                        .doFinally(ignored -> lease.close()))
                    .doOnError(ignored -> lease.close())
                    .doOnCancel(lease::close);
            })
            .onErrorMap(
                e -> e instanceof ChunkIntegrityException || e instanceof ManifestIntegrityException,
                e -> new StorageObjectIntegrityException(e.getMessage(), e));
    }

    private Mono<ManifestId> resolveVersionManifestId(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key,
            String versionId) {
        return Mono.fromCallable(() -> versionStore.findVersion(key.bucket(), key.key(), versionId))
            .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
            .flatMap(optional -> {
                if (optional.isPresent()) {
                    var stored = optional.get();
                    if (stored.deleteMarker()) {
                        return Mono.error(new DeleteMarkerMethodNotAllowedException(key, versionId));
                    }
                    return Mono.just(stored.toManifestId());
                }
                if ("null".equals(versionId) && !versionStore.hasHistory(key.bucket(), key.key())) {
                    return referenceStore.find(key.bucket(), key.key())
                        .flatMap(refOpt -> refOpt
                            .map(ref -> Mono.just(ref.manifestId()))
                            .orElseGet(() -> Mono.error(new NoSuchVersionException(key, versionId))));
                }
                return Mono.error(new NoSuchVersionException(key, versionId));
            });
    }

    @Override
    public Mono<DeleteObjectVersionOutcome> createDeleteMarker(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key,
            boolean bucketVersioningEnabled) {
        String bucket = key.bucket();
        String keyName = key.key();
        String dmVersionId = bucketVersioningEnabled
            ? java.util.UUID.randomUUID().toString()
            : "null";
        var now = java.time.ZonedDateTime.now(java.time.ZoneOffset.UTC);

        return promoteInlineReferenceBeforeVersioning(bucket, keyName)
            .then(referenceStore.find(bucket, keyName)).flatMap(currentRef -> {
            long removedBytes = currentRef.map(S3ObjectManifestReferenceStore.Reference::size).orElse(0L);
            return Mono.usingWhen(
                bucketCapacity.reserve(bucket, keyName, 0, removedBytes),
                reservation -> referenceStore.commitLatest(bucket, keyName, current -> {
                        Optional<S3ObjectVersionStore.StoredVersion> preExisting =
                            (!versionStore.hasHistory(bucket, keyName) && current.isPresent())
                                ? Optional.of(S3ObjectVersionStore.StoredVersion
                                    .fromReference("null", current.get()))
                                : Optional.empty();
                        versionStore.recordDeleteMarker(
                            bucket, keyName, dmVersionId, now, preExisting, !bucketVersioningEnabled);
                        var sk = storeKey(bucket, keyName);
                        storeByKey.remove(sk);
                        manifestByKey.remove(sk);
                        return Optional.empty();
                    })
                    .then(bucketCapacity.commit(reservation, 0))
                    .thenReturn(DeleteObjectVersionOutcome.createdDeleteMarker(key, dmVersionId)),
                ignored -> Mono.empty(),
                (reservation, error) -> bucketCapacity.release(reservation),
                bucketCapacity::release);
        });
    }

    @Override
    public Mono<DeleteObjectVersionOutcome> deleteVersion(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key,
            String versionId) {
        String bucket = key.bucket();
        String keyName = key.key();
        return Mono.fromCallable(() -> versionStore.removeVersion(bucket, keyName, versionId))
            .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
            .flatMap(resultOpt -> {
                if (resultOpt.isEmpty()) {
                    if ("null".equals(versionId) && !versionStore.hasHistory(bucket, keyName)) {
                        return findObjectByBucketNameAndKey(bucket, key)
                            .switchIfEmpty(Mono.error(new NoSuchVersionException(key, versionId)))
                            .flatMap(obj -> delete(obj)
                                .thenReturn(DeleteObjectVersionOutcome.removedObjectVersion(key, "null")));
                    }
                    return Mono.error(new NoSuchVersionException(key, versionId));
                }
                var result = resultOpt.get();
                var outcome = result.removed().deleteMarker()
                    ? DeleteObjectVersionOutcome.removedDeleteMarker(key, versionId)
                    : DeleteObjectVersionOutcome.removedObjectVersion(key, versionId);
                if (!result.wasLatest()) {
                    return Mono.just(outcome);
                }
                // The latest version (or latest Delete Marker) was permanently removed:
                // promote the next non-delete-marker version to current, or clear referenceStore.
                Optional<S3ObjectVersionStore.StoredVersion> nextHead = result.newLatest();
                if (nextHead.isPresent() && !nextHead.get().deleteMarker()) {
                    var restoredRef = nextHead.get().toReference(bucket, keyName);
                    return referenceStore.commitLatest(bucket, keyName, current -> {
                            cacheAndRestore(restoredRef);
                            return Optional.of(restoredRef);
                        })
                        .thenReturn(outcome);
                }
                return referenceStore.commitLatest(bucket, keyName, current -> {
                        var sk = storeKey(bucket, keyName);
                        storeByKey.remove(sk);
                        manifestByKey.remove(sk);
                        return Optional.empty();
                    })
                    .thenReturn(outcome);
            });
    }

    @Override
    public Flux<ObjectVersionEntry> listVersions(String bucketName, String prefix) {
        String effectivePrefix = prefix == null ? "" : prefix;
        return Flux.defer(() -> {
            var firstQuery = new com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPageQuery(
                bucketName, effectivePrefix, "", "", 1_000, List.of());
            return expandVersionPages(firstQuery);
        });
    }

    private Flux<ObjectVersionEntry> expandVersionPages(
            com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPageQuery query) {
        return listVersionsPage(query).flatMapMany(page -> {
            if (!page.truncated() || page.nextKeyMarker() == null) {
                return Flux.fromIterable(page.entries());
            }
            var nextQuery = new com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPageQuery(
                query.bucket(),
                query.prefix(),
                page.nextKeyMarker(),
                page.nextVersionIdMarker() == null ? "" : page.nextVersionIdMarker(),
                query.maxKeys(),
                query.excludedKeyPrefixes());
            return Flux.fromIterable(page.entries()).concatWith(expandVersionPages(nextQuery));
        });
    }

    @Override
    public Mono<com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPage> listVersionsPage(
            com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPageQuery query) {
        if (query.maxKeys() == 0) {
            return Mono.just(com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPage.empty());
        }
        return Mono.fromSupplier(() -> computeVersionPage(query));
    }

    private com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPage computeVersionPage(
            com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPageQuery query) {
        String bucket = query.bucket();
        String prefix = query.prefix();
        String keyMarker = query.keyMarker();
        String versionIdMarker = query.versionIdMarker();
        int candidateLimit = query.maxKeys() + 1;
        List<String> excluded = query.excludedKeyPrefixes();

        boolean includeKeyMarkerInVersionTail = !keyMarker.isEmpty() && !versionIdMarker.isEmpty();
        var versionIterator = versionStore.tailHistories(
            bucket, prefix, keyMarker, includeKeyMarkerInVersionTail).iterator();

        // Pull unversioned current references in bounded slices so memory remains O(maxKeys).
        int refPageSize = Math.min(Math.max(query.maxKeys(), 64), 256);
        String refCursor = keyMarker;
        List<S3ObjectManifestReferenceStore.Reference> refBatch = referenceStore.findByBucketPage(
            bucket, prefix, refCursor, refPageSize, excluded).candidates();
        int refIdx = 0;

        S3ObjectVersionStore.StoredVersionHistory nextHistory = advanceValidHistory(
            versionIterator, bucket, prefix, excluded);

        var collected = new java.util.ArrayList<ObjectVersionEntry>(Math.min(candidateLimit, 256));

        while (collected.size() < candidateLimit) {
            if (refIdx >= refBatch.size() && !refBatch.isEmpty()) {
                refCursor = refBatch.getLast().key();
                refBatch = referenceStore.findByBucketPage(
                    bucket, prefix, refCursor, refPageSize, excluded).candidates();
                refIdx = 0;
            }
            S3ObjectManifestReferenceStore.Reference nextRef =
                refIdx < refBatch.size() ? refBatch.get(refIdx) : null;

            if (nextHistory == null && nextRef == null) {
                break;
            }

            int pick;
            if (nextHistory == null) {
                pick = 1;
            } else if (nextRef == null) {
                pick = -1;
            } else {
                pick = S3ObjectKeyOrder.compare(nextHistory.key(), nextRef.key());
            }

            if (pick <= 0) {
                // Versioned history takes precedence; if nextRef has the exact same key, skip nextRef too.
                var history = nextHistory;
                nextHistory = advanceValidHistory(versionIterator, bucket, prefix, excluded);
                if (pick == 0) {
                    refIdx++;
                }
                appendHistoryVersions(history, keyMarker, versionIdMarker, candidateLimit, collected);
            } else {
                refIdx++;
                if (versionStore.hasHistory(bucket, nextRef.key())) {
                    // Concurrent race guard: key already covered by versionStore.
                    continue;
                }
                var objKey = com.example.magrathea.objectstore.domain.valueobject.ObjectKey.of(
                    nextRef.bucket(), nextRef.key());
                collected.add(ObjectVersionEntry.objectVersion(
                    objKey, "null", true, nextRef.etag(), nextRef.size(), nextRef.storageClass(),
                    nextRef.createdAt(), nextRef.userMetadata(), nextRef.objectTags()));
            }
        }

        boolean truncated = collected.size() > query.maxKeys();
        List<ObjectVersionEntry> page = truncated
            ? collected.subList(0, query.maxKeys())
            : collected;
        String nextKey = truncated && !page.isEmpty() ? page.getLast().key().key() : null;
        String nextVer = truncated && !page.isEmpty() ? page.getLast().versionId() : null;
        return new com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPage(
            page, truncated, nextKey, nextVer);
    }

    private static S3ObjectVersionStore.StoredVersionHistory advanceValidHistory(
            java.util.Iterator<S3ObjectVersionStore.StoredVersionHistory> iterator,
            String bucket,
            String prefix,
            List<String> excluded) {
        while (iterator.hasNext()) {
            var h = iterator.next();
            if (!bucket.equals(h.bucket()) || !h.key().startsWith(prefix)) {
                return null;
            }
            if (h.versions().isEmpty()) {
                continue;
            }
            boolean isExcluded = false;
            for (String ex : excluded) {
                if (!ex.isEmpty() && h.key().startsWith(ex)) {
                    isExcluded = true;
                    break;
                }
            }
            if (!isExcluded) {
                return h;
            }
        }
        return null;
    }

    private static void appendHistoryVersions(
            S3ObjectVersionStore.StoredVersionHistory history,
            String keyMarker,
            String versionIdMarker,
            int candidateLimit,
            List<ObjectVersionEntry> collected) {
        var objKey = com.example.magrathea.objectstore.domain.valueobject.ObjectKey.of(
            history.bucket(), history.key());
        boolean skipUntilVersionMarker = !keyMarker.isEmpty()
            && history.key().equals(keyMarker)
            && !versionIdMarker.isEmpty();
        boolean markerPassed = !skipUntilVersionMarker;
        var versions = history.versions();
        for (int i = 0; i < versions.size() && collected.size() < candidateLimit; i++) {
            var v = versions.get(i);
            if (!markerPassed) {
                if (versionIdMarker.equals(v.versionId())) {
                    markerPassed = true;
                }
                continue;
            }
            collected.add(v.toDomainEntry(objKey, i == 0));
        }
    }

    @Override
    public Mono<Map<String, String>> findVersionTags(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key,
            String versionId) {
        return Mono.fromCallable(() -> versionStore.findVersion(key.bucket(), key.key(), versionId))
            .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
            .flatMap(optional -> {
                if (optional.isPresent()) {
                    var stored = optional.get();
                    if (stored.deleteMarker()) {
                        return Mono.error(new DeleteMarkerMethodNotAllowedException(key, versionId));
                    }
                    return Mono.just(stored.objectTags());
                }
                if ("null".equals(versionId) && !versionStore.hasHistory(key.bucket(), key.key())) {
                    return referenceStore.find(key.bucket(), key.key())
                        .flatMap(refOpt -> refOpt
                            .map(ref -> Mono.just(ref.objectTags()))
                            .orElseGet(() -> Mono.error(new NoSuchVersionException(key, versionId))));
                }
                return Mono.error(new NoSuchVersionException(key, versionId));
            });
    }

    @Override
    public Mono<String> updateVersionTags(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key,
            String versionId,
            Map<String, String> tags) {
        String bucket = key.bucket();
        String keyName = key.key();
        return Mono.fromCallable(() -> versionStore.updateTags(bucket, keyName, versionId, tags))
            .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
            .flatMap(resultOpt -> {
                if (resultOpt.isEmpty()) {
                    if ("null".equals(versionId) && !versionStore.hasHistory(bucket, keyName)) {
                        return findObjectByBucketNameAndKey(bucket, key)
                            .switchIfEmpty(Mono.error(new NoSuchVersionException(key, versionId)))
                            .flatMap(obj -> {
                                if (obj instanceof ActiveS3Object active) {
                                    return save(active.withObjectTags(tags)).thenReturn("null");
                                }
                                return Mono.error(new NoSuchVersionException(key, versionId));
                            });
                    }
                    return Mono.error(new NoSuchVersionException(key, versionId));
                }
                var result = resultOpt.get();
                if (result.updated().deleteMarker()) {
                    return Mono.error(new DeleteMarkerMethodNotAllowedException(key, versionId));
                }
                if (!result.isLatest()) {
                    return Mono.just(versionId);
                }
                return referenceStore.commitLatest(bucket, keyName, current -> {
                        if (current.isEmpty()) {
                            return current;
                        }
                        var committed = current.get();
                        var updatedRef = new S3ObjectManifestReferenceStore.Reference(
                            committed.bucket(),
                            committed.key(),
                            committed.storageClass(),
                            committed.etag(),
                            committed.userMetadata(),
                            tags == null ? Map.of() : Map.copyOf(tags),
                            committed.size(),
                            committed.manifestId(),
                            committed.versionId(),
                            committed.createdAt());
                        cacheAndRestore(updatedRef);
                        return Optional.of(updatedRef);
                    })
                    .thenReturn(versionId);
            });
    }

    @Override
    public Mono<Boolean> hasVersionHistory(
            com.example.magrathea.objectstore.domain.valueobject.ObjectKey key) {
        return Mono.fromSupplier(() -> versionStore.hasHistory(key.bucket(), key.key()));
    }

    private Mono<Void> enforceReferenceDurability(
            String bucket,
            String key,
            com.example.magrathea.storageengine.domain.valueobject.DurabilityProfile profile) {
        if (profile == null || !profile.requiresSyncBarriers()) {
            return Mono.empty();
        }
        Path refPath = referencesRoot
            .resolve(java.util.Base64.getUrlEncoder().withoutPadding()
                .encodeToString(bucket.getBytes(java.nio.charset.StandardCharsets.UTF_8)))
            .resolve(java.util.Base64.getUrlEncoder().withoutPadding()
                .encodeToString(key.getBytes(java.nio.charset.StandardCharsets.UTF_8))
                + ".properties");
        if (asyncFileExecutor != null) {
            return Mono.create(sink -> asyncFileExecutor.execute(() -> {
                try {
                    syncCommittedReferenceFile(refPath, profile);
                    sink.success();
                } catch (Exception failure) {
                    sink.error(new DurableCommitUncertainException(refPath, failure)
                        .withReplacementVisible(true));
                }
            }));
        }
        return Mono.fromCallable(() -> {
            try {
                syncCommittedReferenceFile(refPath, profile);
                return Boolean.TRUE;
            } catch (Exception failure) {
                throw new DurableCommitUncertainException(refPath, failure)
                    .withReplacementVisible(true);
            }
        }).then();
    }

    private static void syncCommittedReferenceFile(
            Path refPath,
            com.example.magrathea.storageengine.domain.valueobject.DurabilityProfile profile)
            throws IOException {
        boolean strict = profile == com.example.magrathea.storageengine.domain.valueobject.DurabilityProfile.STRICT_FSYNC;
        if (Files.isRegularFile(refPath)) {
            DurableFileCommit.forceFile(refPath, strict);
        }
        Path parent = refPath.toAbsolutePath().normalize().getParent();
        if (parent != null && Files.isDirectory(parent)) {
            if (strict) {
                DurableFileCommit.forceDirectory(parent);
            } else {
                DurableFileCommit.forceDirectoryAfterChange(parent);
            }
        }
    }

    /**
     * If a bucket enables versioning after a key was previously persisted as an unversioned
     * single-file inline reference, promotes that single key into a standard storage-engine
     * manifest once so {@link S3ObjectVersionStore} historical versions always reference a
     * physical {@link ManifestId}.
     */
    private Mono<Void> promoteInlineReferenceBeforeVersioning(String bucket, String key) {
        if (versionStore.hasHistory(bucket, key)) {
            return Mono.empty();
        }
        return referenceStore.find(bucket, key)
            .flatMap(refOpt -> {
                if (refOpt.isEmpty() || !refOpt.get().inline()) {
                    return Mono.empty();
                }
                var inlineRef = refOpt.get();
                var restored = inlineRef.toS3Object();
                var command = buildCommandFromS3Object(restored);
                return referenceStore.readVerifiedInlinePayload(bucket, key, inlineRef)
                    .flatMap(bytes -> withManifestPublication(
                        orchestrator.store(
                            command,
                            bytes.length == 0
                                ? Flux.empty()
                                : Flux.just(responseBufferFactory.wrap(bytes)))
                        .flatMap(stored -> referenceStore.commitLatest(
                            bucket, key,
                            current -> {
                                if (current.isEmpty()
                                        || !current.get().manifestId().equals(inlineRef.manifestId())) {
                                    return current;
                                }
                                var storeKey = storeKey(bucket, key);
                                manifestByKey.put(storeKey, stored.manifestId());
                                return Optional.of(S3ObjectManifestReferenceStore.Reference.from(
                                    restored, stored.manifestId(), stored.versionId()));
                            }))));
            });
    }

    private static final ThreadLocal<MessageDigest> THREAD_LOCAL_SHA256 = ThreadLocal.withInitial(() -> {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    });

    private static String sha256Hex(byte[] bytes) {
        MessageDigest digest = THREAD_LOCAL_SHA256.get();
        digest.reset();
        return java.util.HexFormat.of().formatHex(digest.digest(bytes));
    }

    /**
     * Single-subscription reactive prefix probe for inline object packing.
     * Buffers at most {@code maxInlineBytes + 1 frame} with {@code request(1)} demand; if the
     * stream completes within {@code maxInlineBytes}, returns the exact {@code byte[]}; otherwise
     * seamlessly hands the live upstream {@link org.reactivestreams.Subscription} over to a
     * backpressure-propagating continuation {@link Flux} with zero re-subscription or lost bytes.
     */
    private static final class InlinePrefixProbe {

        record Result(boolean fitsInline, byte[] inlineBytes, Flux<DataBuffer> overflowStream) {}

        static Mono<Result> probe(
                Flux<DataBuffer> source,
                int maxInlineBytes,
                DataBufferFactory bufferFactory) {
            return Mono.create(monoSink -> {
                ProbeSubscriber subscriber = new ProbeSubscriber(maxInlineBytes, bufferFactory, monoSink);
                monoSink.onCancel(subscriber::cancelFromMono);
                source.subscribe(subscriber);
            });
        }

        private static final class ProbeSubscriber implements reactor.core.CoreSubscriber<DataBuffer> {
            private final int maxInlineBytes;
            private final DataBufferFactory bufferFactory;
            private final reactor.core.publisher.MonoSink<Result> monoSink;
            private final java.io.ByteArrayOutputStream prefix = new java.io.ByteArrayOutputStream(4096);

            private org.reactivestreams.Subscription upstream;
            private boolean overflowed;
            private byte[] overflowFirstChunk;
            private volatile reactor.core.publisher.FluxSink<DataBuffer> downstreamSink;
            private volatile boolean upstreamDone;
            private volatile Throwable upstreamError;
            private final java.util.concurrent.atomic.AtomicBoolean downstreamAttached =
                new java.util.concurrent.atomic.AtomicBoolean();
            private final java.util.concurrent.atomic.AtomicBoolean cancelled =
                new java.util.concurrent.atomic.AtomicBoolean();

            private ProbeSubscriber(
                    int maxInlineBytes,
                    DataBufferFactory bufferFactory,
                    reactor.core.publisher.MonoSink<Result> monoSink) {
                this.maxInlineBytes = maxInlineBytes;
                this.bufferFactory = bufferFactory;
                this.monoSink = monoSink;
            }

            void cancelFromMono() {
                if (!overflowed && cancelled.compareAndSet(false, true)) {
                    org.reactivestreams.Subscription s = this.upstream;
                    if (s != null) {
                        s.cancel();
                    }
                }
            }

            @Override
            public void onSubscribe(org.reactivestreams.Subscription s) {
                this.upstream = s;
                if (cancelled.get()) {
                    s.cancel();
                    return;
                }
                s.request(1);
            }

            @Override
            public void onNext(DataBuffer buffer) {
                if (!overflowed) {
                    byte[] chunk;
                    try {
                        int n = buffer.readableByteCount();
                        chunk = new byte[n];
                        buffer.read(chunk);
                    } finally {
                        org.springframework.core.io.buffer.DataBufferUtils.release(buffer);
                    }
                    if (prefix.size() + chunk.length <= maxInlineBytes) {
                        prefix.writeBytes(chunk);
                        upstream.request(1);
                        return;
                    }
                    overflowed = true;
                    overflowFirstChunk = chunk;
                    byte[] accumulatedPrefix = prefix.toByteArray();
                    prefix.reset();

                    Flux<DataBuffer> continuation = Flux.create(fluxSink -> {
                        if (!downstreamAttached.compareAndSet(false, true)) {
                            fluxSink.error(new IllegalStateException("Overflow stream can only be subscribed once"));
                            return;
                        }
                        if (accumulatedPrefix.length > 0) {
                            fluxSink.next(bufferFactory.wrap(accumulatedPrefix));
                        }
                        if (overflowFirstChunk != null && overflowFirstChunk.length > 0) {
                            fluxSink.next(bufferFactory.wrap(overflowFirstChunk));
                            overflowFirstChunk = null;
                        }
                        if (upstreamError != null) {
                            fluxSink.error(upstreamError);
                            return;
                        }
                        if (upstreamDone) {
                            fluxSink.complete();
                            return;
                        }
                        downstreamSink = fluxSink;
                        fluxSink.onCancel(() -> {
                            if (cancelled.compareAndSet(false, true)) {
                                upstream.cancel();
                            }
                        });
                        fluxSink.onRequest(n -> {
                            if (!cancelled.get() && !upstreamDone && upstreamError == null) {
                                upstream.request(n);
                            }
                        });
                    });
                    monoSink.success(new Result(false, null, continuation));
                    return;
                }

                reactor.core.publisher.FluxSink<DataBuffer> sink = this.downstreamSink;
                if (sink != null && !sink.isCancelled()) {
                    sink.next(buffer);
                } else {
                    org.springframework.core.io.buffer.DataBufferUtils.release(buffer);
                }
            }

            @Override
            public void onError(Throwable t) {
                upstreamError = t;
                if (!overflowed) {
                    monoSink.error(t);
                    return;
                }
                reactor.core.publisher.FluxSink<DataBuffer> sink = this.downstreamSink;
                if (sink != null && !sink.isCancelled()) {
                    sink.error(t);
                }
            }

            @Override
            public void onComplete() {
                upstreamDone = true;
                if (!overflowed) {
                    monoSink.success(new Result(true, prefix.toByteArray(), null));
                    return;
                }
                reactor.core.publisher.FluxSink<DataBuffer> sink = this.downstreamSink;
                if (sink != null && !sink.isCancelled()) {
                    sink.complete();
                }
            }
        }
    }

    /**
     * Bounded {@code O(1)}-memory part stager for {@link #stageStreamForAutoMultipart}.
     * Writes sequential {@code partSizeBytes} files onto the storage-engine filesystem so
     * {@link #stitchMultipartWithFallback} can hard-link parts directly into {@code chunks/}
     * without copying payload bytes.
     */
    private static final class AutoMultipartStreamStager {
        private static final int READ_CHUNK_BYTES = 64 * 1024;

        private final Path stagingDir;
        private final long thresholdBytes;
        private final long partSizeBytes;
        private final DataBufferFactory bufferFactory;
        private final java.util.List<StitchedMultipartPart> finishedParts = new java.util.ArrayList<>();
        private final MessageDigest compositeMd5 = newMd5();
        private final byte[] scratch = new byte[READ_CHUNK_BYTES];

        private java.nio.channels.FileChannel currentChannel;
        private Path currentPartPath;
        private MessageDigest currentPartMd5;
        private MessageDigest currentPartSha256;
        private long currentPartBytes;
        private int nextPartNumber = 1;
        private long totalBytes;
        private volatile boolean completed;

        AutoMultipartStreamStager(
                Path stagingDir,
                long thresholdBytes,
                long partSizeBytes,
                DataBufferFactory bufferFactory) throws IOException {
            this.stagingDir = stagingDir;
            this.thresholdBytes = thresholdBytes;
            this.partSizeBytes = partSizeBytes;
            this.bufferFactory = bufferFactory;
            Files.createDirectories(stagingDir);
        }

        void acceptAndRelease(DataBuffer buffer) {
            try {
                int remainingInBuf = buffer.readableByteCount();
                while (remainingInBuf > 0) {
                    if (currentChannel == null) {
                        openNextPart();
                    }
                    long remainingInPart = partSizeBytes - currentPartBytes;
                    int step = (int) Math.min(Math.min(remainingInBuf, scratch.length), remainingInPart);
                    buffer.read(scratch, 0, step);
                    java.nio.ByteBuffer bb = java.nio.ByteBuffer.wrap(scratch, 0, step);
                    while (bb.hasRemaining()) {
                        currentChannel.write(bb);
                    }
                    currentPartMd5.update(scratch, 0, step);
                    currentPartSha256.update(scratch, 0, step);
                    currentPartBytes += step;
                    totalBytes += step;
                    remainingInBuf -= step;
                    if (currentPartBytes >= partSizeBytes) {
                        closeAndRecordCurrentPart();
                    }
                }
            } catch (IOException e) {
                throw new java.io.UncheckedIOException("Failed to stage auto-multipart part stream", e);
            } finally {
                org.springframework.core.io.buffer.DataBufferUtils.release(buffer);
            }
        }

        StagedAutoMultipartStream finish() throws IOException {
            if (currentChannel != null) {
                closeAndRecordCurrentPart();
            }
            boolean exceeded = totalBytes > thresholdBytes;
            String compositeEtag = finishedParts.isEmpty()
                ? "\"d41d8cd98f00b204e9800998ecf8427e\""
                : "\"" + java.util.HexFormat.of().formatHex(compositeMd5.digest()) + "-" + finishedParts.size() + "\"";
            java.util.List<StitchedMultipartPart> snapshot = java.util.List.copyOf(finishedParts);
            java.util.List<Path> partFiles = snapshot.stream().map(StitchedMultipartPart::sourceFile).toList();
            java.util.function.Supplier<Flux<DataBuffer>> streamSupplier = () -> partFiles.isEmpty()
                ? Flux.empty()
                : Flux.fromIterable(partFiles)
                    .concatMap(p -> org.springframework.core.io.buffer.DataBufferUtils.read(
                        p, bufferFactory, READ_CHUNK_BYTES));
            Runnable cleanup = () -> deleteDirectoryQuietly(stagingDir);
            completed = true;
            return new StagedAutoMultipartStream(
                totalBytes,
                exceeded,
                compositeEtag,
                snapshot,
                streamSupplier,
                cleanup);
        }

        void abortIfIncomplete() {
            if (completed) {
                return;
            }
            if (currentChannel != null) {
                try {
                    currentChannel.close();
                } catch (IOException ignored) {
                }
                currentChannel = null;
            }
            deleteDirectoryQuietly(stagingDir);
        }

        private void openNextPart() throws IOException {
            currentPartPath = stagingDir.resolve("part-" + nextPartNumber + ".bin");
            currentChannel = java.nio.channels.FileChannel.open(
                currentPartPath,
                java.nio.file.StandardOpenOption.CREATE,
                java.nio.file.StandardOpenOption.TRUNCATE_EXISTING,
                java.nio.file.StandardOpenOption.WRITE);
            currentPartMd5 = newMd5();
            try {
                currentPartSha256 = MessageDigest.getInstance("SHA-256");
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException("SHA-256 unavailable", e);
            }
            currentPartBytes = 0L;
        }

        private static MessageDigest newMd5() {
            try {
                return MessageDigest.getInstance("MD5");
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException("MD5 unavailable", e);
            }
        }

        private void closeAndRecordCurrentPart() throws IOException {
            currentChannel.close();
            currentChannel = null;
            byte[] md5Bytes = currentPartMd5.digest();
            compositeMd5.update(md5Bytes);
            String partEtag = "\"" + java.util.HexFormat.of().formatHex(md5Bytes) + "\"";
            String partShaHex = java.util.HexFormat.of().formatHex(currentPartSha256.digest());
            finishedParts.add(new StitchedMultipartPart(
                nextPartNumber,
                currentPartPath,
                currentPartBytes,
                partEtag,
                partShaHex));
            nextPartNumber++;
        }

        private static void deleteDirectoryQuietly(Path dir) {
            if (dir == null || !Files.exists(dir)) {
                return;
            }
            try (var walk = Files.walk(dir)) {
                for (Path p : walk.sorted(java.util.Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(p);
                }
            } catch (IOException ignored) {
            }
        }
    }
}
