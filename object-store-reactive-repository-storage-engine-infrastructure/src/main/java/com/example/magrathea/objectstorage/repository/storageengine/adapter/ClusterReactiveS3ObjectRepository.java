package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.objectstore.domain.valueobject.ChecksumValue;
import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import com.example.magrathea.objectstore.domain.valueobject.DeleteObjectVersionOutcome;
import com.example.magrathea.objectstore.domain.valueobject.EncryptionConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.LegalHold;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.ObjectLockConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry;
import com.example.magrathea.objectstore.domain.valueobject.RestoreConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.S3ObjectKeyOrder;
import com.example.magrathea.objectstore.reactive.repository.application.BucketNotFoundException;
import com.example.magrathea.objectstore.reactive.repository.application.CommandResult;
import com.example.magrathea.objectstore.reactive.repository.application.ConditionalS3ObjectWriteRepository;
import com.example.magrathea.objectstore.reactive.repository.application.DeleteMarkerMethodNotAllowedException;
import com.example.magrathea.objectstore.reactive.repository.application.NoSuchVersionException;
import com.example.magrathea.objectstore.reactive.repository.application.ObjectWritePreconditionFailedException;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectCommandRepository;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectListingPageQuery;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectNotFoundException;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectQueryRepository;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionRepository;
import com.example.magrathea.objectstore.reactive.repository.application.StorageObjectIntegrityException;
import com.example.magrathea.objectstore.reactive.repository.application.StorageObjectUnavailableException;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterDeleteVersionResult;
import com.example.magrathea.storageengine.cluster.application.ClusterEcObjectReader;
import com.example.magrathea.storageengine.cluster.application.ClusterEcReadException;
import com.example.magrathea.storageengine.cluster.application.ClusterObjectMetadata;
import com.example.magrathea.storageengine.cluster.application.ClusterObjectVersionRecord;
import com.example.magrathea.storageengine.cluster.application.ClusterVersionedPublishResult;
import com.example.magrathea.storageengine.cluster.application.ClusterWriteCoordinator;
import com.example.magrathea.storageengine.cluster.application.ClusterWritePrecondition;
import com.example.magrathea.storageengine.cluster.application.ControlPlaneException;
import com.example.magrathea.storageengine.cluster.application.LocalArtifactPort;
import com.example.magrathea.storageengine.cluster.application.ObjectDeleteProposal;
import com.example.magrathea.storageengine.cluster.application.ObjectReferenceGeneration;
import com.example.magrathea.storageengine.cluster.application.PreparedArtifact;
import com.example.magrathea.storageengine.cluster.application.ReferencePageQuery;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.UnaryOperator;

/**
 * Consensus-backed S3 object repository for the distributed cluster profile (ADR 0135).
 *
 * <p>Provides linearizable conditional writes ({@code If-Match} / {@code If-None-Match}),
 * multi-version object history and delete markers, consensus metadata/tagging/lock/retention/legal-hold
 * updates, bounded cursor listing, and atomic object rename while preserving EP-10 verified local
 * replica and distributed EC read contracts.</p>
 */
@Repository
@Profile("storage-engine & cluster")
public final class ClusterReactiveS3ObjectRepository
        implements S3ObjectCommandRepository,
        ConditionalS3ObjectWriteRepository,
        S3ObjectQueryRepository,
        S3ObjectVersionRepository {
    private static final int FRAME_BYTES = 65_536;
    private static final int MAX_STALE_RETRIES = 4;
    private static final DefaultDataBufferFactory BUFFERS = new DefaultDataBufferFactory();

    private final ClusterControlPlanePort controlPlane;
    private final LocalArtifactPort localArtifacts;
    private final ClusterWriteCoordinator writeCoordinator;
    private final ClusterEcObjectReader ecObjectReader;
    private final AtomicLong versions = new AtomicLong(1);

    public ClusterReactiveS3ObjectRepository(
            ClusterControlPlanePort controlPlane,
            LocalArtifactPort localArtifacts,
            ClusterWriteCoordinator writeCoordinator,
            ClusterEcObjectReader ecObjectReader) {
        this.controlPlane = controlPlane;
        this.localArtifacts = localArtifacts;
        this.writeCoordinator = writeCoordinator;
        this.ecObjectReader = ecObjectReader;
    }

    @Override
    public Mono<CommandResult<S3Object>> save(S3Object object) {
        return updateCommittedMetadataWithRetry(object.key(), 0, reference -> {
                    String requestedEtag = normalizeEtag(object.etag());
                    ClusterObjectMetadata currentMeta = reference.metadata();
                    ClusterObjectConfigEnvelope currentCfg =
                            parseObjectConfig(currentMeta.objectConfigJson());
                    Long logicalSizeOverride = object.size() != reference.length()
                            ? object.size()
                            : null;
                    ClusterObjectConfigEnvelope updatedCfg =
                            currentCfg.withLogicalSizeOverride(logicalSizeOverride);
                    String serializedCfg = updatedCfg.isEmpty()
                            ? ""
                            : serializeObjectConfig(updatedCfg);
                    return new ClusterObjectMetadata(
                            effectiveStorageClass(object.storageClass(), currentMeta.storageClass()),
                            object.userMetadata(),
                            object.objectTags(),
                            requestedEtag.isEmpty() ? currentMeta.etag() : requestedEtag,
                            object.createdAt().toInstant(),
                            serializedCfg);
                })
                .map(updatedRef -> (CommandResult<S3Object>) new CommandResult.Updated<>(
                        restore(updatedRef),
                        object.domainEvents(),
                        versions.getAndIncrement()));
    }

    @Override
    public Mono<CommandResult<S3Object>> saveWithContent(
            S3Object object, Flux<DataBuffer> content, String storageClass) {
        ObjectKey key = object.key();
        return requireBucket(key.bucket())
                .then(stageIncoming(object, content, storageClass))
                .flatMap(prepared -> publishSimpleWithRetry(key.bucket(), key.key(), prepared, 0))
                .map(reference -> {
                    S3Object committed = restore(reference);
                    return reference.generation() == 1
                            ? new CommandResult.Created<>(
                                    committed, object.domainEvents(), versions.getAndIncrement())
                            : new CommandResult.Updated<>(
                                    committed, object.domainEvents(), versions.getAndIncrement());
                });
    }

    @Override
    public Mono<CommandResult<S3Object>> saveWithContent(
            ObjectKey objectKey, Flux<DataBuffer> content, String storageClass) {
        ActiveS3Object pending = ActiveS3Object.createPending(
                objectKey, effectiveStorageClass(storageClass, null), Map.of(), null);
        return saveWithContent(pending, content, storageClass);
    }

    @Override
    public Mono<CommandResult<S3Object>> saveWithContentIfCondition(
            S3Object object,
            Flux<DataBuffer> content,
            String storageClass,
            ConditionalWritePrecondition precondition) {
        return saveVersionedWithContent(object, content, storageClass, precondition, false)
                .map(result -> (CommandResult<S3Object>) new CommandResult.Created<>(
                        result.object(), object.domainEvents(), versions.getAndIncrement()));
    }

    @Override
    public Mono<VersionedWriteResult> saveVersionedWithContent(
            S3Object object,
            Flux<DataBuffer> content,
            String storageClass,
            ConditionalWritePrecondition precondition,
            boolean bucketVersioningEnabled) {
        ObjectKey key = object.key();
        ConditionalWritePrecondition effectiveCond = precondition == null
                ? ConditionalWritePrecondition.unconditional()
                : precondition;
        ClusterWritePrecondition clusterCond = new ClusterWritePrecondition(
                effectiveCond.ifMatch(), effectiveCond.ifNoneMatch());
        String candidateVersionId = bucketVersioningEnabled
                ? UUID.randomUUID().toString()
                : null;
        return requireBucket(key.bucket())
                .then(stageIncoming(object, content, storageClass))
                .flatMap(prepared -> publishVersionedWithRetry(
                        key.bucket(),
                        key.key(),
                        prepared,
                        clusterCond,
                        bucketVersioningEnabled,
                        candidateVersionId,
                        0))
                .map(result -> new VersionedWriteResult(
                        restore(result.reference()),
                        result.versionId()))
                .onErrorMap(ClusterReactiveS3ObjectRepository::preconditionFailed,
                        ignored -> new ObjectWritePreconditionFailedException());
    }

    @Override
    public Mono<CommandResult<S3Object>> delete(S3Object object) {
        ObjectKey key = object.key();
        return controlPlane.objectReference(key.bucket(), key.key())
                .flatMap(reference -> controlPlane.deleteObject(new ObjectDeleteProposal(
                        key.bucket(), key.key(), reference.generation(),
                        "delete-" + UUID.randomUUID(), Instant.now())))
                .map(ignored -> (CommandResult<S3Object>) new CommandResult.Deleted<>(
                        object, object.domainEvents(), versions.getAndIncrement()));
    }

    @Override
    public Mono<S3Object> findByBucketAndKey(Bucket.Id bucketId, ObjectKey key) {
        return findByBucketAndKey(key);
    }

    @Override
    public Mono<S3Object> findByBucketAndKey(ObjectKey key) {
        return controlPlane.objectReference(key.bucket(), key.key())
                .map(ClusterReactiveS3ObjectRepository::restore)
                .onErrorResume(ClusterReactiveS3ObjectRepository::notFound, ignored -> Mono.empty());
    }

    @Override
    public Flux<S3Object> findByBucket(String bucketName) {
        return currentReferences(null)
                .takeWhile(reference -> reference.bucket().compareTo(bucketName) <= 0)
                .filter(reference -> reference.bucket().equals(bucketName))
                .map(ClusterReactiveS3ObjectRepository::restore);
    }

    @Override
    public Flux<S3Object> findByBucketPage(S3ObjectListingPageQuery query) {
        java.util.Objects.requireNonNull(query, "query must not be null");
        ReferencePageQuery.Cursor startCursor = query.afterExclusive().isEmpty()
                ? null
                : new ReferencePageQuery.Cursor(query.bucket(), query.afterExclusive(), 1L);
        return currentReferences(startCursor)
                .takeWhile(reference -> reference.bucket().compareTo(query.bucket()) <= 0)
                .filter(reference -> reference.bucket().equals(query.bucket()))
                .filter(reference -> reference.objectKey().startsWith(query.prefix()))
                .filter(reference -> S3ObjectKeyOrder.compare(
                        reference.objectKey(), query.afterExclusive()) > 0)
                .filter(reference -> query.excludedKeyPrefixes().stream()
                        .noneMatch(reference.objectKey()::startsWith))
                .take(query.candidateLimit())
                .map(ClusterReactiveS3ObjectRepository::restore);
    }

    @Override
    public Mono<Boolean> hasObjectsInBucket(String bucketName) {
        return findByBucket(bucketName)
                .hasElements()
                .flatMap(hasActive -> hasActive
                        ? Mono.just(true)
                        : controlPlane.listObjectVersions(bucketName, "")
                                .map(versionsList -> !versionsList.isEmpty())
                                .onErrorResume(
                                        UnsupportedOperationException.class,
                                        ignored -> Mono.just(false)));
    }

    @Override
    public Flux<DataBuffer> getContent(ObjectKey key) {
        return controlPlane.objectReference(key.bucket(), key.key())
                .flatMapMany(this::streamCommittedReference);
    }

    @Override
    public Mono<Void> validateContentIntegrity(ObjectKey key) {
        return getContent(key).doOnNext(DataBufferUtils::release).then();
    }

    @Override
    public boolean requiresPreResponseIntegrityValidation() {
        return false;
    }

    @Override
    public Mono<Flux<DataBuffer>> prepareIntegrityVerifiedContent(ObjectKey key) {
        return controlPlane.objectReference(key.bucket(), key.key())
                .flatMap(this::prepareCommittedReferenceStream);
    }

    // ── S3ObjectVersionRepository ──

    @Override
    public Mono<ObjectVersionEntry> findLatestVersionEntry(ObjectKey key) {
        return controlPlane.latestObjectVersion(key.bucket(), key.key())
                .map(ClusterReactiveS3ObjectRepository::toVersionEntry)
                .onErrorResume(ClusterReactiveS3ObjectRepository::notFound, ignored -> Mono.empty());
    }

    @Override
    public Mono<ObjectVersionEntry> findVersion(ObjectKey key, String versionId) {
        return controlPlane.objectVersion(key.bucket(), key.key(), versionId)
                .map(ClusterReactiveS3ObjectRepository::toVersionEntry)
                .onErrorResume(ClusterReactiveS3ObjectRepository::notFound, ignored -> Mono.empty());
    }

    @Override
    public Mono<Flux<DataBuffer>> prepareVersionContent(ObjectKey key, String versionId) {
        return controlPlane.objectVersion(key.bucket(), key.key(), versionId)
                .onErrorMap(ClusterReactiveS3ObjectRepository::notFound,
                        ignored -> new NoSuchVersionException(key, versionId))
                .flatMap(record -> record.deleteMarker()
                        ? Mono.error(new DeleteMarkerMethodNotAllowedException(key, versionId))
                        : prepareCommittedReferenceStream(record.reference()));
    }

    @Override
    public Mono<DeleteObjectVersionOutcome> createDeleteMarker(
            ObjectKey key, boolean bucketVersioningEnabled) {
        return controlPlane.createDeleteMarker(
                        key.bucket(),
                        key.key(),
                        UUID.randomUUID().toString(),
                        bucketVersioningEnabled,
                        Instant.now())
                .map(result -> toDeleteOutcome(key, result));
    }

    @Override
    public Mono<DeleteObjectVersionOutcome> deleteVersion(ObjectKey key, String versionId) {
        return controlPlane.deleteObjectVersion(key.bucket(), key.key(), versionId, Instant.now())
                .map(result -> toDeleteOutcome(key, result))
                .onErrorMap(ClusterReactiveS3ObjectRepository::notFound,
                        ignored -> new NoSuchVersionException(key, versionId));
    }

    @Override
    public Flux<ObjectVersionEntry> listVersions(String bucketName, String prefix) {
        return controlPlane.listObjectVersions(bucketName, prefix == null ? "" : prefix)
                .flatMapMany(Flux::fromIterable)
                .map(ClusterReactiveS3ObjectRepository::toVersionEntry);
    }

    @Override
    public Mono<Map<String, String>> findVersionTags(ObjectKey key, String versionId) {
        return controlPlane.objectVersion(key.bucket(), key.key(), versionId)
                .onErrorMap(ClusterReactiveS3ObjectRepository::notFound,
                        ignored -> new NoSuchVersionException(key, versionId))
                .flatMap(record -> record.deleteMarker()
                        ? Mono.error(new DeleteMarkerMethodNotAllowedException(key, versionId))
                        : Mono.just(record.versionTags()));
    }

    @Override
    public Mono<String> updateVersionTags(
            ObjectKey key, String versionId, Map<String, String> tags) {
        return controlPlane.updateObjectVersionTags(key.bucket(), key.key(), versionId, tags)
                .onErrorMap(ClusterReactiveS3ObjectRepository::notFound,
                        ignored -> new NoSuchVersionException(key, versionId))
                .onErrorMap(ClusterReactiveS3ObjectRepository::deleteMarkerConflict,
                        ignored -> new DeleteMarkerMethodNotAllowedException(key, versionId));
    }

    @Override
    public Mono<Boolean> hasVersionHistory(ObjectKey key) {
        return controlPlane.latestObjectVersion(key.bucket(), key.key())
                .map(ignored -> true)
                .onErrorResume(ClusterReactiveS3ObjectRepository::notFound,
                        ignored -> Mono.just(false));
    }

    // ── Per-Object Configuration & Rename Parity ──

    @Override
    public Mono<LegalHold> findLegalHold(String bucketName, ObjectKey key) {
        return loadObjectConfig(key)
                .flatMap(cfg -> Mono.justOrEmpty(cfg.stored().legalHold()));
    }

    @Override
    public Mono<ObjectLockConfiguration> findObjectLockConfiguration(
            String bucketName, ObjectKey key) {
        return loadObjectConfig(key)
                .flatMap(cfg -> Mono.justOrEmpty(cfg.stored().lockConfiguration()));
    }

    @Override
    public Mono<ObjectLockConfiguration.RetentionPeriod> findRetention(
            String bucketName, ObjectKey key) {
        return loadObjectConfig(key)
                .flatMap(cfg -> Mono.justOrEmpty(cfg.stored().retention()));
    }

    @Override
    public Mono<EncryptionConfiguration> findEncryption(String bucketName, ObjectKey key) {
        return loadObjectConfig(key)
                .flatMap(cfg -> Mono.justOrEmpty(cfg.stored().encryption()));
    }

    @Override
    public Mono<RestoreConfiguration> findRestore(String bucketName, ObjectKey key) {
        return loadObjectConfig(key)
                .flatMap(cfg -> Mono.justOrEmpty(cfg.stored().restore()));
    }

    @Override
    public Flux<DataBuffer> findTorrent(String bucketName, ObjectKey key) {
        return Flux.error(unsupportedFailure("cluster torrent"));
    }

    @Override
    public Mono<Void> saveLegalHold(String bucketName, ObjectKey key, LegalHold hold) {
        return mutateObjectConfig(key, cfg -> cfg.withStored(cfg.stored().withLegalHold(hold)));
    }

    @Override
    public Mono<Void> saveObjectLockConfiguration(
            String bucketName, ObjectKey key, ObjectLockConfiguration config) {
        return mutateObjectConfig(
                key, cfg -> cfg.withStored(cfg.stored().withLockConfiguration(config)));
    }

    @Override
    public Mono<Void> saveRetention(
            String bucketName, ObjectKey key, ObjectLockConfiguration.RetentionPeriod retention) {
        return mutateObjectConfig(
                key, cfg -> cfg.withStored(cfg.stored().withRetention(retention)));
    }

    @Override
    public Mono<Void> saveRestore(String bucketName, ObjectKey key, RestoreConfiguration config) {
        return mutateObjectConfig(
                key, cfg -> cfg.withStored(cfg.stored().withRestore(config)));
    }

    @Override
    public Mono<Void> saveEncryption(
            String bucketName, ObjectKey key, EncryptionConfiguration encryption) {
        return mutateObjectConfig(
                key, cfg -> cfg.withStored(cfg.stored().withEncryption(encryption)));
    }

    @Override
    public Mono<Void> renameObject(String bucketName, ObjectKey oldKey, ObjectKey newKey) {
        return controlPlane.renameObject(
                        bucketName,
                        oldKey.key(),
                        newKey.key(),
                        "rename-" + UUID.randomUUID(),
                        Instant.now())
                .onErrorMap(ClusterReactiveS3ObjectRepository::notFound,
                        ignored -> new S3ObjectNotFoundException(oldKey))
                .then();
    }

    private Mono<ClusterObjectConfigEnvelope> loadObjectConfig(ObjectKey key) {
        return controlPlane.objectReference(key.bucket(), key.key())
                .map(ref -> parseObjectConfig(ref.metadata().objectConfigJson()))
                .onErrorResume(ClusterReactiveS3ObjectRepository::notFound, ignored -> Mono.empty());
    }

    private Mono<Void> mutateObjectConfig(
            ObjectKey key, UnaryOperator<ClusterObjectConfigEnvelope> mutation) {
        return updateCommittedMetadataWithRetry(key, 0, reference -> {
                    ClusterObjectMetadata currentMeta = reference.metadata();
                    ClusterObjectConfigEnvelope currentCfg =
                            parseObjectConfig(currentMeta.objectConfigJson());
                    ClusterObjectConfigEnvelope nextCfg = mutation.apply(currentCfg);
                    String serialized = nextCfg.isEmpty() ? "" : serializeObjectConfig(nextCfg);
                    return currentMeta.withObjectConfigJson(serialized);
                })
                .then();
    }

    private Mono<ObjectReferenceGeneration> updateCommittedMetadataWithRetry(
            ObjectKey key,
            int attempt,
            java.util.function.Function<ObjectReferenceGeneration, ClusterObjectMetadata> updater) {
        return controlPlane.objectReference(key.bucket(), key.key())
                .onErrorMap(ClusterReactiveS3ObjectRepository::notFound,
                        ignored -> new S3ObjectNotFoundException(key))
                .flatMap(reference -> {
                    ClusterObjectMetadata nextMeta = updater.apply(reference);
                    if (nextMeta.equals(reference.metadata())) {
                        return Mono.just(reference);
                    }
                    return controlPlane.updateObjectMetadata(
                            key.bucket(),
                            key.key(),
                            reference.generation(),
                            "meta-" + UUID.randomUUID(),
                            nextMeta);
                })
                .onErrorResume(failure -> staleGeneration(failure) && attempt < MAX_STALE_RETRIES,
                        ignored -> updateCommittedMetadataWithRetry(key, attempt + 1, updater));
    }

    private Mono<ObjectReferenceGeneration> publishSimpleWithRetry(
            String bucket, String key, PreparedArtifact prepared, int attempt) {
        return writeCoordinator.publish(bucket, key, prepared)
                .onErrorResume(failure -> staleGeneration(failure) && attempt < MAX_STALE_RETRIES,
                        ignored -> publishSimpleWithRetry(bucket, key, prepared, attempt + 1));
    }

    private Mono<ClusterVersionedPublishResult> publishVersionedWithRetry(
            String bucket,
            String key,
            PreparedArtifact prepared,
            ClusterWritePrecondition precondition,
            boolean bucketVersioningEnabled,
            String candidateVersionId,
            int attempt) {
        return writeCoordinator.publishVersioned(
                        bucket,
                        key,
                        prepared,
                        precondition,
                        bucketVersioningEnabled,
                        candidateVersionId)
                .onErrorResume(failure -> staleGeneration(failure) && attempt < MAX_STALE_RETRIES,
                        ignored -> publishVersionedWithRetry(
                                bucket,
                                key,
                                prepared,
                                precondition,
                                bucketVersioningEnabled,
                                candidateVersionId,
                                attempt + 1));
    }

    private Flux<DataBuffer> streamCommittedReference(ObjectReferenceGeneration reference) {
        // Missing or corrupt local bytes never create or signal repair from this request.
        // The next admitted system-health cycle discovers the committed obligation.
        return reference.erasureCoded()
                ? reconstructedEcStream(reference)
                : verifiedLocalStream(reference)
                        .onErrorMap(failure ->
                                failure instanceof StorageObjectIntegrityException
                                        ? failure
                                        : new StorageObjectUnavailableException(
                                                "current local replica is unavailable; "
                                                    + "calendar maintenance owns repair",
                                                failure));
    }

    private Mono<Flux<DataBuffer>> prepareCommittedReferenceStream(
            ObjectReferenceGeneration reference) {
        if (reference.erasureCoded()) {
            return Mono.just(reconstructedEcStream(reference));
        }
        return Mono.fromCallable(() -> localArtifacts.publishedExists(reference.artifactId()))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(exists -> exists
                        ? Mono.just(verifiedLocalStream(reference))
                        : Mono.error(new StorageObjectUnavailableException(
                                "current local replica is unavailable; "
                                    + "calendar maintenance owns repair",
                                null)));
    }

    private Flux<ObjectReferenceGeneration> currentReferences(
            ReferencePageQuery.Cursor cursor) {
        return controlPlane.currentReferences(new ReferencePageQuery(
                        cursor, ReferencePageQuery.MAXIMUM_LIMIT))
                .flatMapMany(page -> Flux.fromIterable(page.references())
                        .concatWith(page.terminal()
                                ? Flux.empty()
                                : Flux.defer(() -> currentReferences(
                                        page.nextExclusiveCursor()))));
    }

    private Mono<Void> requireBucket(String bucket) {
        return controlPlane.bucket(bucket)
                .then()
                .onErrorMap(ClusterReactiveS3ObjectRepository::notFound,
                        ignored -> new BucketNotFoundException(bucket));
    }

    private Mono<PreparedArtifact> stageIncoming(
            S3Object object, Flux<DataBuffer> content, String storageClass) {
        String operationId = "put-" + UUID.randomUUID();
        String artifactId = "whole-" + UUID.randomUUID();
        return Mono.usingWhen(
                Mono.fromCallable(() -> localArtifacts.beginIncoming(operationId, artifactId))
                        .subscribeOn(Schedulers.boundedElastic()),
                sink -> content.concatMap(buffer -> writeBuffer(sink, buffer), 1)
                        .then(Mono.fromCallable(sink::publish)
                                .subscribeOn(Schedulers.boundedElastic())),
                sink -> closeIncoming(sink, false),
                (sink, error) -> closeIncoming(sink, true),
                sink -> closeIncoming(sink, true))
                .map(incoming -> {
                    ClusterObjectMetadata metadata = new ClusterObjectMetadata(
                            effectiveStorageClass(storageClass, object.storageClass()),
                            object.userMetadata(),
                            object.objectTags(),
                            normalizeEtag(object.etag()).isEmpty()
                                    ? incoming.md5() : normalizeEtag(object.etag()),
                            object.createdAt().toInstant());
                    PreparedArtifact artifact = incoming.artifact();
                    return new PreparedArtifact(
                            artifact.operationId(), artifact.artifactId(), artifact.localNode(),
                            artifact.length(), artifact.sha256(), metadata);
                });
    }

    private static Mono<Void> writeBuffer(
            LocalArtifactPort.IncomingSink sink, DataBuffer dataBuffer) {
        return Mono.fromRunnable(() -> {
                    try (DataBuffer.ByteBufferIterator iterator = dataBuffer.readableByteBuffers()) {
                        while (iterator.hasNext()) {
                            ByteBuffer source = iterator.next();
                            while (source.hasRemaining()) {
                                int count = Math.min(FRAME_BYTES, source.remaining());
                                ByteBuffer frame = source.slice();
                                frame.limit(count);
                                sink.accept(frame);
                                source.position(source.position() + count);
                            }
                        }
                    } catch (IOException failure) {
                        throw new RuntimeException(failure);
                    } finally {
                        DataBufferUtils.release(dataBuffer);
                    }
                })
                .subscribeOn(Schedulers.boundedElastic())
                .then();
    }

    private Flux<DataBuffer> reconstructedEcStream(ObjectReferenceGeneration reference) {
        return ecObjectReader.read(reference)
                .flatMapMany(result -> Flux.<DataBuffer, Integer>generate(
                        () -> 0,
                        (offset, sink) -> {
                            if (offset >= result.logicalLength()) {
                                sink.complete();
                                return offset;
                            }
                            int count = Math.min(FRAME_BYTES,
                                    result.logicalLength() - offset);
                            sink.next(BUFFERS.wrap(result.frame(offset, count)));
                            return offset + count;
                        }))
                .onErrorMap(ClusterEcReadException.class, failure ->
                        new StorageObjectIntegrityException(
                                "current EC object has fewer than committed k valid survivors",
                                failure));
    }

    private Flux<DataBuffer> verifiedLocalStream(ObjectReferenceGeneration reference) {
        return Flux.using(
                        () -> new VerifiedReader(
                                localArtifacts.openPublished(reference.artifactId()), reference),
                        reader -> Flux.<DataBuffer>generate(sink -> reader.read(sink)),
                        VerifiedReader::close)
                .subscribeOn(Schedulers.boundedElastic());
    }

    private static S3Object restore(ObjectReferenceGeneration reference) {
        byte[] sha = HexFormat.of().parseHex(reference.sha256());
        ObjectChecksum checksum = ObjectChecksum.of(Set.of(new ChecksumValue(
                ChecksumAlgorithm.SHA256, Base64.getEncoder().encodeToString(sha))));
        ClusterObjectMetadata metadata = reference.metadata();
        ClusterObjectConfigEnvelope cfg = parseObjectConfig(metadata.objectConfigJson());
        long logicalSize = cfg.logicalSizeOverride() != null
                ? cfg.logicalSizeOverride()
                : reference.length();
        ZonedDateTime createdAt = ZonedDateTime.ofInstant(metadata.createdAt(), ZoneOffset.UTC);
        return ActiveS3Object.restoreActive(
                        ObjectKey.of(reference.bucket(), reference.objectKey()),
                        metadata.storageClass(),
                        metadata.userMetadata(),
                        cfg.stored().encryption(),
                        checksum,
                        logicalSize,
                        createdAt,
                        List.of())
                .withEtag(metadata.etag().isEmpty() ? null : '"' + metadata.etag() + '"')
                .withObjectTags(metadata.objectTags());
    }

    private static ObjectVersionEntry toVersionEntry(ClusterObjectVersionRecord record) {
        ObjectKey key = ObjectKey.of(record.bucket(), record.objectKey());
        ZonedDateTime lastModified = ZonedDateTime.ofInstant(record.lastModified(), ZoneOffset.UTC);
        if (record.deleteMarker()) {
            return ObjectVersionEntry.deleteMarker(
                    key, record.versionId(), record.latest(), lastModified);
        }
        ObjectReferenceGeneration ref = record.reference();
        ClusterObjectMetadata meta = ref.metadata();
        ClusterObjectConfigEnvelope cfg = parseObjectConfig(meta.objectConfigJson());
        long logicalSize = cfg.logicalSizeOverride() != null
                ? cfg.logicalSizeOverride()
                : ref.length();
        String quotedEtag = meta.etag().isEmpty() ? "\"\"" : '"' + meta.etag() + '"';
        return ObjectVersionEntry.objectVersion(
                key,
                record.versionId(),
                record.latest(),
                quotedEtag,
                logicalSize,
                meta.storageClass(),
                lastModified,
                meta.userMetadata(),
                record.versionTags());
    }

    private static DeleteObjectVersionOutcome toDeleteOutcome(
            ObjectKey key, ClusterDeleteVersionResult res) {
        if (res.deleteMarker()) {
            if (res.versionId() == null) {
                return DeleteObjectVersionOutcome.createdDeleteMarker(
                        key, res.deleteMarkerVersionId());
            }
            return DeleteObjectVersionOutcome.removedDeleteMarker(
                    key, res.deleteMarkerVersionId());
        }
        if (res.versionId() != null) {
            return DeleteObjectVersionOutcome.removedObjectVersion(key, res.versionId());
        }
        return DeleteObjectVersionOutcome.removedUnversioned(key);
    }

    private static ClusterObjectConfigEnvelope parseObjectConfig(String json) {
        if (json == null || json.isBlank()) {
            return ClusterObjectConfigEnvelope.EMPTY;
        }
        return DurableJson.mapper().readValue(json, ClusterObjectConfigEnvelope.class);
    }

    private static String serializeObjectConfig(ClusterObjectConfigEnvelope envelope) {
        return DurableJson.mapper().writeValueAsString(envelope);
    }

    record ClusterObjectConfigEnvelope(
            ObjectConfigMetadataStore.StoredObjectConfig stored,
            Long logicalSizeOverride) {
        static final ClusterObjectConfigEnvelope EMPTY = new ClusterObjectConfigEnvelope(
                ObjectConfigMetadataStore.StoredObjectConfig.EMPTY, null);

        ClusterObjectConfigEnvelope {
            if (stored == null) {
                stored = ObjectConfigMetadataStore.StoredObjectConfig.EMPTY;
            }
        }

        boolean isEmpty() {
            return ObjectConfigMetadataStore.StoredObjectConfig.EMPTY.equals(stored)
                    && logicalSizeOverride == null;
        }

        ClusterObjectConfigEnvelope withStored(ObjectConfigMetadataStore.StoredObjectConfig next) {
            return new ClusterObjectConfigEnvelope(next, logicalSizeOverride);
        }

        ClusterObjectConfigEnvelope withLogicalSizeOverride(Long nextSize) {
            return new ClusterObjectConfigEnvelope(stored, nextSize);
        }
    }

    private static Mono<Void> closeIncoming(
            LocalArtifactPort.IncomingSink sink, boolean abort) {
        return Mono.fromRunnable(() -> {
                    if (abort) sink.abort();
                    try {
                        sink.close();
                    } catch (IOException ignored) {
                        // The primary terminal signal owns the outcome.
                    }
                })
                .subscribeOn(Schedulers.boundedElastic())
                .then();
    }

    private static String effectiveStorageClass(String primary, String fallback) {
        if (primary != null && !primary.isBlank()) return primary.trim();
        if (fallback != null && !fallback.isBlank()) return fallback.trim();
        return "STANDARD";
    }

    private static String normalizeEtag(String etag) {
        return etag == null ? "" : etag.replace("\"", "");
    }

    private static boolean notFound(Throwable failure) {
        return failure instanceof ControlPlaneException exception
                && exception.code() == ControlPlaneException.Code.NOT_FOUND;
    }

    private static boolean staleGeneration(Throwable failure) {
        return failure instanceof ControlPlaneException exception
                && exception.code() == ControlPlaneException.Code.STALE_GENERATION;
    }

    private static boolean preconditionFailed(Throwable failure) {
        return failure instanceof ControlPlaneException exception
                && exception.code() == ControlPlaneException.Code.PRECONDITION_FAILED;
    }

    private static boolean deleteMarkerConflict(Throwable failure) {
        return failure instanceof ControlPlaneException exception
                && exception.code() == ControlPlaneException.Code.DELETE_MARKER_CONFLICT;
    }

    private static UnsupportedOperationException unsupportedFailure(String capability) {
        return new UnsupportedOperationException(
                capability + " is not implemented by the EP-10 cluster profile");
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    private static final class VerifiedReader implements AutoCloseable {
        private final LocalArtifactPort.Source source;
        private final ObjectReferenceGeneration reference;
        private final MessageDigest digest = sha256();
        private long length;
        private byte[] pending;
        private boolean terminal;

        private VerifiedReader(
                LocalArtifactPort.Source source, ObjectReferenceGeneration reference) {
            this.source = source;
            this.reference = reference;
        }

        private void read(reactor.core.publisher.SynchronousSink<DataBuffer> sink) {
            if (terminal) {
                sink.complete();
                return;
            }
            try {
                while (true) {
                    ByteBuffer target = ByteBuffer.allocate(FRAME_BYTES);
                    int count = source.read(target);
                    if (count < 0) {
                        terminal = true;
                        byte[] expected = HexFormat.of().parseHex(reference.sha256());
                        if (length != reference.length()
                                || !MessageDigest.isEqual(digest.digest(), expected)) {
                            pending = null;
                            sink.error(new StorageObjectIntegrityException(
                                    "cluster artifact length or SHA-256 differs from committed reference"));
                        } else if (pending == null) {
                            sink.complete();
                        } else {
                            byte[] verifiedFinalFrame = pending;
                            pending = null;
                            sink.next(BUFFERS.wrap(verifiedFinalFrame));
                        }
                        return;
                    }
                    if (count == 0) continue;
                    target.flip();
                    byte[] bytes = new byte[count];
                    target.get(bytes);
                    digest.update(bytes);
                    length += count;
                    if (pending == null) {
                        pending = bytes;
                        continue;
                    }
                    byte[] verifiedPriorFrame = pending;
                    pending = bytes;
                    sink.next(BUFFERS.wrap(verifiedPriorFrame));
                    return;
                }
            } catch (IOException failure) {
                terminal = true;
                pending = null;
                sink.error(new StorageObjectIntegrityException(
                        "cannot stream committed cluster artifact", failure));
            }
        }

        @Override
        public void close() {
            try {
                source.close();
            } catch (IOException ignored) {
                // Stream termination already owns the observable signal.
            }
        }
    }
}
