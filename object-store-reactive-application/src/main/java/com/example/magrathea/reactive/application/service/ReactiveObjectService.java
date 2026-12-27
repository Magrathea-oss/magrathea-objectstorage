package com.example.magrathea.reactive.application.service;

import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.LockedS3Object;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.EncryptionConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.LegalHold;
import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import com.example.magrathea.objectstore.domain.valueobject.DeleteObjectVersionOutcome;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.ObjectLockConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.ObjectLambdaResponse;
import com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry;
import com.example.magrathea.objectstore.domain.valueobject.RestoreConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.SelectRequest;
import com.example.magrathea.objectstore.domain.valueobject.SelectResponse;
import com.example.magrathea.objectstore.domain.valueobject.UserMetadata;
import com.example.magrathea.objectstore.reactive.repository.application.BucketQueryRepository;
import com.example.magrathea.objectstore.reactive.repository.application.ConditionalS3ObjectWriteRepository;
import com.example.magrathea.objectstore.reactive.repository.application.ConditionalWriteNotSupportedException;
import com.example.magrathea.objectstore.reactive.repository.application.DeleteMarkerMethodNotAllowedException;
import com.example.magrathea.objectstore.reactive.repository.application.NoSuchVersionException;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectCommandRepository;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectQueryRepository;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectListingPageQuery;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionRepository;
import com.example.magrathea.objectstore.reactive.repository.application.StitchedMultipartPart;
import com.example.magrathea.objectstore.reactive.repository.application.CommandResult;
import com.example.magrathea.objectstore.reactive.repository.application.BucketNotFoundException;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.buffer.DataBuffer;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Flux;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Map;

@Service
public class ReactiveObjectService {

    private final S3ObjectCommandRepository commandRepository;
    private final S3ObjectQueryRepository queryRepository;
    private final BucketQueryRepository bucketQueryRepository;
    private final Clock clock;

    public ReactiveObjectService(S3ObjectCommandRepository commandRepository,
                                  S3ObjectQueryRepository queryRepository,
                                  BucketQueryRepository bucketQueryRepository) {
        this(commandRepository, queryRepository, bucketQueryRepository, Clock.systemUTC());
    }

    @Autowired
    public ReactiveObjectService(S3ObjectCommandRepository commandRepository,
                                  S3ObjectQueryRepository queryRepository,
                                  BucketQueryRepository bucketQueryRepository,
                                  ObjectProvider<Clock> clocks) {
        this(commandRepository, queryRepository, bucketQueryRepository,
            clocks.getIfAvailable(Clock::systemUTC));
    }

    private ReactiveObjectService(S3ObjectCommandRepository commandRepository,
                                  S3ObjectQueryRepository queryRepository,
                                  BucketQueryRepository bucketQueryRepository,
                                  Clock clock) {
        this.commandRepository = commandRepository;
        this.queryRepository = queryRepository;
        this.bucketQueryRepository = bucketQueryRepository;
        this.clock = java.util.Objects.requireNonNull(clock, "clock must not be null");
    }

    // ── Core object operations ──

    /**
     * Save an S3Object (metadata-only, no content).
     */
    public Mono<CommandResult<S3Object>> saveObject(S3Object object) {
        return commandRepository.save(object);
    }

    /**
     * Save an S3Object with streaming content.
     * Creates an ActiveS3Object via the domain factory, then delegates to the repository
     * which computes checksums and stores content.
     */
    public Mono<CommandResult<S3Object>> saveObjectWithContent(
            ObjectKey key,
            String storageClass,
            ObjectChecksum checksum,
            EncryptionConfiguration encryption,
            String contentType,
            long contentLength,
            Map<String, String> userMetadata,
            Flux<DataBuffer> content) {
        return saveObjectWithContent(key, storageClass, checksum, encryption, contentType,
            contentLength, userMetadata, content, ConditionalWritePrecondition.unconditional());
    }

    /** Saves content only when the committed destination satisfies the S3 write conditions. */
    public Mono<CommandResult<S3Object>> saveObjectWithContent(
            ObjectKey key,
            String storageClass,
            ObjectChecksum checksum,
            EncryptionConfiguration encryption,
            String contentType,
            long contentLength,
            Map<String, String> userMetadata,
            Flux<DataBuffer> content,
            ConditionalWritePrecondition precondition) {
        java.util.Objects.requireNonNull(precondition, "precondition must not be null");
        var active = ActiveS3Object.create(key, storageClass,
            userMetadata, encryption, checksum, contentLength,
            ZonedDateTime.ofInstant(clock.instant(), ZoneOffset.UTC));
        if (precondition.isUnconditional()) {
            return commandRepository.saveWithContent(active, content, storageClass);
        }
        return verifyBucketExists(key.bucket()).then(Mono.defer(() -> {
            if (commandRepository instanceof ConditionalS3ObjectWriteRepository conditionalRepository) {
                return conditionalRepository.saveWithContentIfCondition(
                    active, content, storageClass, precondition);
            }
            return Mono.error(new ConditionalWriteNotSupportedException());
        }));
    }

    /**
     * Save an S3Object with streaming content (accepts pre-built S3Object).
     */
    public Mono<CommandResult<S3Object>> saveObjectWithContent(S3Object object, Flux<DataBuffer> content,
                                                                 String storageClass) {
        return commandRepository.saveWithContent(object, content, storageClass);
    }

    /**
     * Save an S3Object with streaming content, using the new domain container types
     * ({@link ObjectChecksum}, {@link UserMetadata}).
     * <p>
     * The {@code ObjectKey} carries both bucket name and object key. The service looks
     * up the bucket, creates the domain aggregate internally, and delegates to the
     * repository for persistence.
     * </p>
     * <p>
     * <strong>Note:</strong> The {@code checksum} parameter is accepted but not yet
     * validated against the computed checksum. The repository computes checksums
     * internally.
     * </p>
     */
    public Mono<CommandResult<S3Object>> saveObjectWithContent(
            ObjectKey objectKey,
            String storageClass,
            ObjectChecksum checksum,
            EncryptionConfiguration encryption,
            String contentType,
            long contentLength,
            UserMetadata userMetadata,
            Flux<DataBuffer> content) {
        var userMetadataMap = userMetadata != null ? userMetadata.entries() : Map.<String, String>of();
        var active = ActiveS3Object.create(objectKey, storageClass,
            userMetadataMap, encryption, checksum, contentLength,
            ZonedDateTime.ofInstant(clock.instant(), ZoneOffset.UTC));
        return commandRepository.saveWithContent(active, content, storageClass);
    }

    /**
     * Save an S3Object with streaming content (legacy signature for backward compat).
     */
    public Mono<CommandResult<S3Object>> saveObjectWithContent(S3Object object, Flux<DataBuffer> content) {
        return commandRepository.saveWithContent(object, content, null);
    }

    /**
     * Delete an S3Object via state machine transition.
     */
    public Mono<CommandResult<S3Object>> deleteObject(S3Object object) {
        var deleted = switch (object) {
            case ActiveS3Object a -> a.delete();
            case LockedS3Object l -> l.removeLegalHold().delete();
            default -> object; // Archived or Deleted
        };
        return commandRepository.delete(deleted);
    }

    /**
     * Find an S3Object by its natural key (ObjectKey carries both bucket name and key).
     */
    public Mono<S3Object> findByBucketAndKey(ObjectKey key) {
        return queryRepository.findByBucketAndKey(key);
    }

    /**
     * Find an S3Object by bucket ID and ObjectKey.
     */
    public Mono<S3Object> findByBucketAndKey(Bucket.Id bucketId, ObjectKey key) {
        return queryRepository.findByBucketAndKey(bucketId, key);
    }

    public Flux<S3Object> findByBucket(String bucketName) {
        return queryRepository.findByBucket(bucketName);
    }

    /** Retrieves one ordered candidate page without changing the external S3 adapter boundary. */
    public Flux<S3Object> findByBucketPage(S3ObjectListingPageQuery query) {
        return queryRepository.findByBucketPage(query);
    }

    /** Checks bucket occupancy using the repository's cheapest authoritative query. */
    public Mono<Boolean> hasObjectsInBucket(String bucketName) {
        return queryRepository.hasObjectsInBucket(bucketName);
    }

    /**
     * Get content for an object by its ObjectKey.
     */
    public Flux<DataBuffer> getContent(ObjectKey key) {
        return queryRepository.getContent(key);
    }

    /**
     * Check if a bucket exists by name. Returns error Mono if not found.
     */
    public Mono<Bucket> verifyBucketExists(String bucketName) {
        return bucketQueryRepository.findByName(bucketName)
            .switchIfEmpty(Mono.error(new BucketNotFoundException(bucketName)));
    }

    // ── Phase F: Legal hold ──

    public Mono<LegalHold> getObjectLegalHold(String bucketName, ObjectKey key) {
        return queryRepository.findLegalHold(bucketName, key);
    }

    public Mono<Void> putObjectLegalHold(String bucketName, ObjectKey key, LegalHold hold) {
        return commandRepository.saveLegalHold(bucketName, key, hold);
    }

    // ── Phase F: Object lock configuration ──

    public Mono<ObjectLockConfiguration> getObjectLockConfiguration(String bucketName, ObjectKey key) {
        return queryRepository.findObjectLockConfiguration(bucketName, key);
    }

    public Mono<Void> putObjectLockConfiguration(String bucketName, ObjectKey key, ObjectLockConfiguration config) {
        return commandRepository.saveObjectLockConfiguration(bucketName, key, config);
    }

    // ── Phase F: Retention ──

    public Mono<ObjectLockConfiguration.RetentionPeriod> getObjectRetention(String bucketName, ObjectKey key) {
        return queryRepository.findRetention(bucketName, key);
    }

    public Mono<Void> putObjectRetention(String bucketName, ObjectKey key, ObjectLockConfiguration.RetentionPeriod retention) {
        return commandRepository.saveRetention(bucketName, key, retention);
    }

    // ── Phase F: Restore ──

    public Mono<RestoreConfiguration> getObjectRestore(String bucketName, ObjectKey key) {
        return queryRepository.findRestore(bucketName, key);
    }

    public Mono<Void> restoreObject(String bucketName, ObjectKey key, RestoreConfiguration config) {
        return commandRepository.saveRestore(bucketName, key, config);
    }

    // ── Phase F: Encryption update ──

    public Mono<EncryptionConfiguration> getObjectEncryption(String bucketName, ObjectKey key) {
        return queryRepository.findEncryption(bucketName, key);
    }

    public Mono<Void> updateObjectEncryption(String bucketName, ObjectKey key, EncryptionConfiguration encryption) {
        return commandRepository.saveEncryption(bucketName, key, encryption);
    }

    // ── Phase F: Rename ──

    public Mono<Void> renameObject(String bucketName, ObjectKey sourceKey, ObjectKey destinationKey) {
        return commandRepository.renameObject(bucketName, sourceKey, destinationKey);
    }

    // ── Phase F: Torrent ──

    public Flux<DataBuffer> getObjectTorrent(String bucketName, ObjectKey key) {
        return queryRepository.findTorrent(bucketName, key);
    }

    // ── Phase F: Select content ──

    public Mono<SelectResponse> selectObjectContent(String bucketName, ObjectKey key, SelectRequest request) {
        return bucketQueryRepository.findByName(bucketName)
            .flatMap(bucket -> queryRepository.findByBucketAndKey(key))
            .map(obj -> SelectResponse.of(obj.size(), "OK", "placeholder-request-id"))
            .switchIfEmpty(Mono.just(SelectResponse.of(0L, "NoSuchKey", "placeholder-request-id")));
    }

    // ── Phase F: Object Lambda response ──

    public Mono<ObjectLambdaResponse> writeGetObjectResponse(ObjectLambdaResponse response) {
        return Mono.just(response);
    }

    // ── ObjectKey-based convenience methods ──

    /**
     * Simple record holding both an S3Object and its streaming content.
     */
    public record ObjectWithContent(S3Object object, Flux<DataBuffer> content) {}

    /**
     * Update object tags on an existing object identified by its natural {@link ObjectKey}.
     * Gets the current object, applies the new tags, and persists.
     */
    public Mono<CommandResult<S3Object>> updateObjectTags(ObjectKey objectKey, Map<String, String> tags) {
        return getObject(objectKey)
            .flatMap(obj -> {
                if (obj instanceof ActiveS3Object active) {
                    return commandRepository.save(active.withObjectTags(tags));
                }
                return Mono.error(new IllegalStateException(
                    "Object is not in active state: " + objectKey));
            });
    }

    /**
     * Delete an object identified by its natural {@link ObjectKey}.
     * Looks up the bucket internally.
     * <p>If the bucket is not found, returns {@code Mono.error(BucketNotFoundException)}.
     * If the object is not found, returns {@code Mono.empty()}.</p>
     */
    public Mono<Void> deleteObject(ObjectKey objectKey) {
        return bucketQueryRepository.findByName(objectKey.bucket())
            .switchIfEmpty(Mono.error(new BucketNotFoundException(objectKey.bucket())))
            .flatMap(bucket -> queryRepository.findByBucketAndKey(bucket.id(), objectKey))
            .flatMap(obj -> commandRepository.delete(obj).then());
    }

    /**
     * Get an object identified by its natural {@link ObjectKey}.
     * Looks up the bucket internally.
     * <p>If the bucket is not found, returns {@code Mono.error(BucketNotFoundException)}.
     * If the object is not found, returns {@code Mono.empty()}.</p>
     */
    public Mono<S3Object> getObject(ObjectKey objectKey) {
        return bucketQueryRepository.findByName(objectKey.bucket())
            .switchIfEmpty(Mono.error(new BucketNotFoundException(objectKey.bucket())))
            .flatMap(bucket -> queryRepository.findByBucketAndKey(bucket.id(), objectKey));
    }

    /**
     * Get an object with its streaming content, identified by its natural {@link ObjectKey}.
     * Looks up the bucket internally.
     * <p>If the bucket is not found, returns {@code Mono.error(BucketNotFoundException)}.
     * If the object is not found, returns {@code Mono.empty()}.</p>
     */
    public Mono<ObjectWithContent> getObjectWithContent(ObjectKey objectKey) {
        return bucketQueryRepository.findByName(objectKey.bucket())
            .switchIfEmpty(Mono.error(new BucketNotFoundException(objectKey.bucket())))
            .flatMap(bucket -> queryRepository.findByBucketAndKey(bucket.id(), objectKey))
            .flatMap(obj -> Mono.just(new ObjectWithContent(obj, queryRepository.getContent(obj.key()))));
    }

    /**
     * Prepares durable manifest and artifact metadata before exposing a fresh streaming read.
     *
     * <p>This boundary lets a repository reject a corrupt manifest before response commitment
     * while retaining the REQ-FS-003 single payload pass and client-visible checksum/ETag
     * contract. Prepared metadata retains no object bytes, and the content stream exposed by
     * the use case remains the repository's bounded response stream.</p>
     */
    public Mono<ObjectWithContent> getIntegrityVerifiedObjectWithContent(ObjectKey objectKey) {
        return getObject(objectKey)
            .flatMap(object -> queryRepository
                .prepareIntegrityVerifiedContent(object.key())
                .map(content -> new ObjectWithContent(object, content)));
    }

    /**
     * Get torrent data for an object identified by its natural {@link ObjectKey}.
     * Looks up the bucket internally.
     * <p>If the bucket is not found, returns {@code Mono.error(BucketNotFoundException)}.
     * If the object is not found, returns {@code Mono.empty()}.</p>
     */
    public Mono<Flux<DataBuffer>> getObjectTorrent(ObjectKey objectKey) {
        return bucketQueryRepository.findByName(objectKey.bucket())
            .switchIfEmpty(Mono.error(new BucketNotFoundException(objectKey.bucket())))
            .flatMap(bucket -> queryRepository.findByBucketAndKey(bucket.id(), objectKey))
            .flatMap(obj -> Mono.just(queryRepository.findTorrent(objectKey.bucket(), objectKey)));
    }

    /**
     * Check whether an object exists by its natural {@link ObjectKey}.
     * Looks up the bucket internally.
     * <p>If the bucket is not found, returns {@code Mono.error(BucketNotFoundException)}.
     * If the object is not found, returns {@code Mono.just(false)}.</p>
     */
    public Mono<Boolean> objectExists(ObjectKey objectKey) {
        return bucketQueryRepository.findByName(objectKey.bucket())
            .switchIfEmpty(Mono.error(new BucketNotFoundException(objectKey.bucket())))
            .flatMap(bucket -> queryRepository.findByBucketAndKey(bucket.id(), objectKey))
            .map(obj -> true)
            .switchIfEmpty(Mono.just(false));
    }

    // ── Durable multi-versioning operations ──

    /** Result of a version-aware object write (versionId is null on unversioned keys). */
    public record VersionedObjectResult(S3Object object, String versionId) {}

    /** Pair of a specific historical/current ObjectVersionEntry and its streaming bytes. */
    public record VersionedObjectWithContent(ObjectVersionEntry version, Flux<DataBuffer> content) {}

    /**
     * Stores an object with content while honoring the bucket's versioning status.
     * Assigns and persists a versionId when bucket versioning is Enabled or when the key
     * already has version history (Suspended); returns {@code versionId == null} otherwise.
     */
    public Mono<VersionedObjectResult> saveVersionedObjectWithContent(
            ObjectKey key,
            String storageClass,
            ObjectChecksum checksum,
            EncryptionConfiguration encryption,
            String contentType,
            long contentLength,
            Map<String, String> userMetadata,
            Flux<DataBuffer> content,
            ConditionalWritePrecondition precondition) {
        java.util.Objects.requireNonNull(precondition, "precondition must not be null");
        var active = ActiveS3Object.create(key, storageClass,
            userMetadata, encryption, checksum, contentLength,
            ZonedDateTime.ofInstant(clock.instant(), ZoneOffset.UTC));
        return verifyBucketExists(key.bucket()).flatMap(bucket -> {
            if (commandRepository instanceof S3ObjectVersionRepository versionRepo) {
                if (!precondition.isUnconditional()
                        && !(commandRepository instanceof ConditionalS3ObjectWriteRepository)) {
                    return Mono.error(new ConditionalWriteNotSupportedException());
                }
                return versionRepo.saveVersionedWithContent(
                        active, content, storageClass, precondition, bucket.versioningEnabled())
                    .map(r -> new VersionedObjectResult(r.object(), r.versionId()));
            }
            return saveObjectWithContent(key, storageClass, checksum, encryption,
                    contentType, contentLength, userMetadata, content, precondition)
                .map(r -> new VersionedObjectResult(r.aggregate(), null));
        });
    }

    /**
     * Stores a pre-built object with streaming content (CopyObject / CompleteMultipartUpload)
     * while honoring bucket versioning status.
     */
    public Mono<VersionedObjectResult> saveVersionedObjectWithContent(
            S3Object object,
            Flux<DataBuffer> content,
            String storageClass) {
        return verifyBucketExists(object.key().bucket()).flatMap(bucket -> {
            if (commandRepository instanceof S3ObjectVersionRepository versionRepo) {
                return versionRepo.saveVersionedWithContent(
                        object, content, storageClass,
                        ConditionalWritePrecondition.unconditional(),
                        bucket.versioningEnabled())
                    .map(r -> new VersionedObjectResult(r.object(), r.versionId()));
            }
            return commandRepository.saveWithContent(object, content, storageClass)
                .map(r -> new VersionedObjectResult(r.aggregate(), null));
        });
    }

    /**
     * Completes a multipart upload using zero-copy manifest stitching when supported by the
     * storage backend and policy, falling back lazily to the concatenated part stream otherwise.
     */
    public Mono<VersionedObjectResult> completeMultipartObject(
            S3Object object,
            java.util.List<StitchedMultipartPart> stitchedParts,
            java.util.function.Supplier<Flux<DataBuffer>> fallbackStreamSupplier,
            String storageClass) {
        return verifyBucketExists(object.key().bucket()).flatMap(bucket -> {
            if (commandRepository instanceof S3ObjectVersionRepository versionRepo) {
                return versionRepo.stitchMultipartWithFallback(
                        object,
                        stitchedParts == null ? java.util.List.of() : stitchedParts,
                        fallbackStreamSupplier,
                        storageClass,
                        bucket.versioningEnabled())
                    .map(r -> new VersionedObjectResult(r.object(), r.versionId()));
            }
            return commandRepository.saveWithContent(object, fallbackStreamSupplier.get(), storageClass)
                .map(r -> new VersionedObjectResult(r.aggregate(), null));
        });
    }

    /** Returns the latest version entry (including a Delete Marker) if version history exists. */
    public Mono<ObjectVersionEntry> findLatestVersionEntry(ObjectKey key) {
        if (commandRepository instanceof S3ObjectVersionRepository versionRepo) {
            return versionRepo.findLatestVersionEntry(key);
        }
        return Mono.empty();
    }

    /** Looks up a specific version entry (object version or delete marker) for a key. */
    public Mono<ObjectVersionEntry> getObjectVersion(ObjectKey key, String versionId) {
        return verifyBucketExists(key.bucket()).flatMap(bucket -> {
            if (commandRepository instanceof S3ObjectVersionRepository versionRepo) {
                return versionRepo.findVersion(key, versionId);
            }
            return Mono.error(new NoSuchVersionException(key, versionId));
        });
    }

    /**
     * Prepares an integrity-verified read stream for a specific versionId.
     * Emits {@link NoSuchVersionException} if absent, or
     * {@link DeleteMarkerMethodNotAllowedException} if the target version is a delete marker.
     */
    public Mono<VersionedObjectWithContent> getIntegrityVerifiedVersionWithContent(
            ObjectKey key, String versionId) {
        return verifyBucketExists(key.bucket()).flatMap(bucket -> {
            if (commandRepository instanceof S3ObjectVersionRepository versionRepo) {
                return versionRepo.findVersion(key, versionId)
                    .switchIfEmpty(Mono.error(new NoSuchVersionException(key, versionId)))
                    .flatMap(entry -> {
                        if (entry.deleteMarker()) {
                            return Mono.error(new DeleteMarkerMethodNotAllowedException(key, versionId));
                        }
                        return versionRepo.prepareVersionContent(key, versionId)
                            .map(content -> new VersionedObjectWithContent(entry, content));
                    });
            }
            return Mono.error(new NoSuchVersionException(key, versionId));
        });
    }

    /**
     * Performs a version-aware delete:
     * - When {@code versionId != null}: permanently removes that specific version or delete marker
     *   (automatically restoring the next version as current if the latest entry was removed).
     * - When {@code versionId == null} on a versioned bucket (or a key with prior version history):
     *   inserts a Delete Marker hiding the object from current listings/reads while keeping history.
     * - Otherwise performs an unversioned delete.
     */
    public Mono<DeleteObjectVersionOutcome> deleteObjectVersioned(ObjectKey key, String versionId) {
        return verifyBucketExists(key.bucket()).flatMap(bucket -> {
            if (versionId != null) {
                if (commandRepository instanceof S3ObjectVersionRepository versionRepo) {
                    return versionRepo.deleteVersion(key, versionId);
                }
                return Mono.error(new NoSuchVersionException(key, versionId));
            }
            if (commandRepository instanceof S3ObjectVersionRepository versionRepo) {
                if (bucket.versioningEnabled()) {
                    return versionRepo.createDeleteMarker(key, true);
                }
                return versionRepo.hasVersionHistory(key).flatMap(hasHistory -> {
                    if (hasHistory) {
                        return versionRepo.createDeleteMarker(key, false);
                    }
                    return queryRepository.findByBucketAndKey(bucket.id(), key)
                        .flatMap(obj -> commandRepository.delete(obj)
                            .thenReturn(DeleteObjectVersionOutcome.removedUnversioned(key)))
                        .defaultIfEmpty(DeleteObjectVersionOutcome.removedUnversioned(key));
                });
            }
            return queryRepository.findByBucketAndKey(bucket.id(), key)
                .flatMap(obj -> commandRepository.delete(obj)
                    .thenReturn(DeleteObjectVersionOutcome.removedUnversioned(key)))
                .defaultIfEmpty(DeleteObjectVersionOutcome.removedUnversioned(key));
        });
    }

    /** Lists all object versions and delete markers in a bucket matching an optional prefix. */
    public Flux<ObjectVersionEntry> listObjectVersions(String bucketName, String prefix) {
        String effectivePrefix = prefix == null ? "" : prefix;
        if (commandRepository instanceof S3ObjectVersionRepository versionRepo) {
            return versionRepo.listVersions(bucketName, effectivePrefix);
        }
        return queryRepository.findByBucket(bucketName)
            .filter(obj -> obj.key().key().startsWith(effectivePrefix))
            .map(obj -> ObjectVersionEntry.objectVersion(
                obj.key(),
                "null",
                true,
                obj.etag(),
                obj.size(),
                obj.storageClass(),
                obj.createdAt() != null ? obj.createdAt() : ZonedDateTime.ofInstant(clock.instant(), ZoneOffset.UTC),
                obj.userMetadata(),
                obj.objectTags()));
    }

    /**
     * Lists one bounded cursor-paginated page of object versions and delete markers without
     * materialising the entire bucket in memory.
     */
    public Mono<com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPage> listObjectVersionsPage(
            com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPageQuery query) {
        if (commandRepository instanceof S3ObjectVersionRepository versionRepo) {
            return versionRepo.listVersionsPage(query);
        }
        if (query.maxKeys() == 0) {
            return Mono.just(com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPage.empty());
        }
        return queryRepository.findByBucketPage(new S3ObjectListingPageQuery(
                query.bucket(),
                query.prefix(),
                query.keyMarker(),
                query.maxKeys() + 1,
                query.excludedKeyPrefixes()))
            .collectList()
            .map(candidates -> {
                boolean truncated = candidates.size() > query.maxKeys();
                java.util.List<S3Object> page = truncated ? candidates.subList(0, query.maxKeys()) : candidates;
                java.util.List<ObjectVersionEntry> entries = page.stream()
                    .map(obj -> ObjectVersionEntry.objectVersion(
                        obj.key(),
                        "null",
                        true,
                        obj.etag(),
                        obj.size(),
                        obj.storageClass(),
                        obj.createdAt() != null ? obj.createdAt() : ZonedDateTime.ofInstant(clock.instant(), ZoneOffset.UTC),
                        obj.userMetadata(),
                        obj.objectTags()))
                    .toList();
                String nextKey = truncated && !entries.isEmpty() ? entries.getLast().key().key() : null;
                String nextVer = truncated && !entries.isEmpty() ? entries.getLast().versionId() : null;
                return new com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPage(
                    entries, truncated, nextKey, nextVer);
            });
    }

    /** Reads the isolated tag set for a specific object versionId. */
    public Mono<Map<String, String>> getObjectVersionTags(ObjectKey key, String versionId) {
        return verifyBucketExists(key.bucket()).flatMap(bucket -> {
            if (commandRepository instanceof S3ObjectVersionRepository versionRepo) {
                return versionRepo.findVersionTags(key, versionId);
            }
            return Mono.error(new NoSuchVersionException(key, versionId));
        });
    }

    /** Replaces the isolated tag set for a specific object versionId. */
    public Mono<String> updateObjectVersionTags(
            ObjectKey key, String versionId, Map<String, String> tags) {
        return verifyBucketExists(key.bucket()).flatMap(bucket -> {
            if (commandRepository instanceof S3ObjectVersionRepository versionRepo) {
                return versionRepo.updateVersionTags(key, versionId, tags);
            }
            return Mono.error(new NoSuchVersionException(key, versionId));
        });
    }
}
