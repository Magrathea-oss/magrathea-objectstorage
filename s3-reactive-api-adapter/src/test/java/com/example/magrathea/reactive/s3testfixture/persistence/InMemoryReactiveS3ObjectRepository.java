package com.example.magrathea.reactive.s3testfixture.persistence;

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
import com.example.magrathea.objectstore.reactive.repository.application.DeleteMarkerMethodNotAllowedException;
import com.example.magrathea.objectstore.reactive.repository.application.InvalidObjectChecksumException;
import com.example.magrathea.objectstore.reactive.repository.application.NoSuchVersionException;
import com.example.magrathea.objectstore.reactive.repository.application.ObjectChecksumMismatchException;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectCommandRepository;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectQueryRepository;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionRepository;
import com.example.magrathea.objectstore.reactive.repository.application.CommandResult;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Flux;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Repository;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/** Test-only in-memory object fixture for isolated S3 adapter scenarios. */
@Repository
@Profile({"single-node", "default"})
public class InMemoryReactiveS3ObjectRepository
        implements S3ObjectCommandRepository, S3ObjectQueryRepository, S3ObjectVersionRepository {

    private record InMemoryVersion(ObjectVersionEntry entry, S3Object object, byte[] bytes) {}

    private final Map<String, S3Object> storeByObjectKey = new ConcurrentHashMap<>();
    private final Map<String, byte[]> contentByKey = new ConcurrentHashMap<>();
    private final Map<String, java.util.List<InMemoryVersion>> versionsByKey = new ConcurrentHashMap<>();
    private final AtomicLong versionCounter = new AtomicLong(1);
    private static final DefaultDataBufferFactory DATA_BUFFER_FACTORY = new DefaultDataBufferFactory();

    // Separate maps for Phase F data not supported by sealed hierarchy transitions
    private final Map<String, LegalHold> legalHoldByKey = new ConcurrentHashMap<>();
    private final Map<String, EncryptionConfiguration> encryptionByKey = new ConcurrentHashMap<>();
    private final Map<String, ObjectLockConfiguration> lockConfigByKey = new ConcurrentHashMap<>();
    private final Map<String, ObjectLockConfiguration.RetentionPeriod> retentionByKey = new ConcurrentHashMap<>();
    private final Map<String, RestoreConfiguration> restoreByKey = new ConcurrentHashMap<>();

    // ── Aggregate operations ──

    @Override
    public Mono<CommandResult<S3Object>> save(S3Object object) {
        return Mono.defer(() -> {
            var storeKey = objectKeyStoreKey(object);
            boolean exists = storeByObjectKey.containsKey(storeKey);
            S3Object clean = object.clearEvents();
            storeByObjectKey.put(storeKey, clean);
            versionsByKey.computeIfPresent(storeKey, (k, list) -> {
                if (list.isEmpty() || list.get(0).entry().deleteMarker()) {
                    return list;
                }
                var head = list.get(0);
                var updatedEntry = ObjectVersionEntry.objectVersion(
                    clean.key(), head.entry().versionId(), true,
                    clean.etag() != null ? clean.etag() : head.entry().etag(),
                    clean.size(), clean.storageClass(),
                    head.entry().lastModified(),
                    clean.userMetadata(), clean.objectTags());
                var next = new java.util.ArrayList<>(list);
                next.set(0, new InMemoryVersion(updatedEntry, clean, head.bytes()));
                return next;
            });
            long version = versionCounter.getAndIncrement();
            CommandResult<S3Object> result = exists
                ? new CommandResult.Updated<>(clean, object.domainEvents(), version)
                : new CommandResult.Created<>(clean, object.domainEvents(), version);
            return Mono.just(result);
        });
    }

    @Override
    public Mono<CommandResult<S3Object>> delete(S3Object object) {
        return Mono.defer(() -> {
            var storeKey = objectKeyStoreKey(object);
            S3Object removed = storeByObjectKey.remove(storeKey);
            if (removed == null) {
                return Mono.error(new com.example.magrathea.objectstore.reactive.repository.application.S3ObjectNotFoundException(
                    ObjectKey.of("unknown", object.key().key())));
            }
            long version = versionCounter.getAndIncrement();
            return Mono.just(new CommandResult.Deleted<>(removed, object.domainEvents(), version));
        });
    }

    @Override
    public Mono<S3Object> findByBucketAndKey(Bucket.Id bucketId, ObjectKey key) {
        return Mono.defer(() -> Mono.justOrEmpty(
            storeByObjectKey.get(objectKeyStoreKey(key))
        ));
    }

    @Override
    public Mono<S3Object> findByBucketAndKey(ObjectKey key) {
        return Mono.defer(() -> Mono.justOrEmpty(
            storeByObjectKey.get(objectKeyStoreKey(key))
        ));
    }

    @Override
    public Flux<S3Object> findByBucket(String bucketName) {
        return Flux.defer(() -> Flux.fromIterable(storeByObjectKey.values())
            .filter(obj -> obj.key().bucket().equals(bucketName)));
    }

    @Override
    public Mono<CommandResult<S3Object>> saveWithContent(S3Object object, Flux<DataBuffer> content,
                                                          String storageClass) {
        return content.reduceWith(
                () -> new byte[0],
                (acc, buf) -> {
                    try {
                        int readableBytes = buf.readableByteCount();
                        var bytes = new byte[acc.length + readableBytes];
                        System.arraycopy(acc, 0, bytes, 0, acc.length);
                        buf.read(bytes, acc.length, readableBytes);
                        return bytes;
                    } finally {
                        DataBufferUtils.release(buf);
                    }
                }
            )
            .flatMap(bytes -> {
                var md5Hash = md5Base64(bytes);
                verifyDeclaredMd5(object.checksum(), md5Hash);

                // Build ObjectChecksum with MD5 checksum
                var existingChecksum = object.checksum();
                Set<ChecksumValue> allChecksums = new java.util.HashSet<>();
                if (existingChecksum != null) {
                    allChecksums.addAll(existingChecksum.checksums());
                }
                // Use existing MD5 checksum if present (from Content-MD5 header), otherwise compute
                boolean hasExistingMd5 = existingChecksum != null && existingChecksum.checksums().stream()
                    .anyMatch(cv -> cv.algorithm() == com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.MD5);
                if (!hasExistingMd5) {
                    var md5Checksum = new ChecksumValue(
                        com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.MD5, md5Hash);
                    allChecksums.add(md5Checksum);
                }
                var sdkAlgorithm = existingChecksum != null ? existingChecksum.sdkAlgorithm() : null;
                var combinedChecksum = ObjectChecksum.of(allChecksums, sdkAlgorithm);

                // Store the content keyed by ObjectKey string
                var storeKey = objectKeyStoreKey(object);
                contentByKey.put(storeKey, bytes);

                String hexEtag = hexMd5ETag(bytes);

                S3Object storedObject;
                if (object instanceof ActiveS3Object active) {
                    storedObject = ActiveS3Object.restoreActive(
                        active.key(), active.storageClass(), active.userMetadata(),
                        active.encryption(), combinedChecksum, bytes.length,
                        active.createdAt(), active.domainEvents()).withObjectTags(active.objectTags()).clearEvents();
                    if (hexEtag != null) {
                        storedObject = ((ActiveS3Object) storedObject).withEtag(hexEtag);
                    }
                } else {
                    storedObject = ActiveS3Object.restoreActive(
                        object.key(), object.storageClass(), object.userMetadata(),
                        object.encryption(), combinedChecksum, bytes.length,
                        object.createdAt(), object.domainEvents()).withObjectTags(object.objectTags()).clearEvents();
                    if (hexEtag != null) {
                        storedObject = ((ActiveS3Object) storedObject).withEtag(hexEtag);
                    }
                }

                storeByObjectKey.put(storeKey, storedObject);
                long version = versionCounter.getAndIncrement();
                boolean exists = version > 1;
                CommandResult<S3Object> result = exists
                    ? new CommandResult.Updated<>(storedObject, object.domainEvents(), version)
                    : new CommandResult.Created<>(storedObject, object.domainEvents(), version);
                return Mono.just(result);
            });
    }

    @Override
    public Mono<CommandResult<S3Object>> saveWithContent(ObjectKey objectKey, Flux<DataBuffer> content,
                                                          String storageClass) {
        return content.reduceWith(
                () -> new byte[0],
                (acc, buf) -> {
                    try {
                        int readableBytes = buf.readableByteCount();
                        var bytes = new byte[acc.length + readableBytes];
                        System.arraycopy(acc, 0, bytes, 0, acc.length);
                        buf.read(bytes, acc.length, readableBytes);
                        return bytes;
                    } finally {
                        DataBufferUtils.release(buf);
                    }
                }
            )
            .flatMap(bytes -> {
                var md5Hash = md5Base64(bytes);
                var md5Checksum = new ChecksumValue(
                    com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.MD5, md5Hash);
                var combinedChecksum = ObjectChecksum.of(Set.of(md5Checksum), null);
                // Note: for the ObjectKey-based saveWithContent, there's no pre-existing checksum,
                // so always compute from content.

                // Create the S3Object domain aggregate directly as ActiveS3Object
                var storedObject = ActiveS3Object.create(objectKey, storageClass,
                    Map.<String, String>of(), null, combinedChecksum, bytes.length);

                var storeKey = objectKeyStoreKey(storedObject);
                storeByObjectKey.put(storeKey, storedObject);
                contentByKey.put(storeKey, bytes);
                long version = versionCounter.getAndIncrement();
                CommandResult<S3Object> result = new CommandResult.Created<>(storedObject, storedObject.domainEvents(), version);
                return Mono.just(result);
            });
    }

    @Override
    public Flux<DataBuffer> getContent(ObjectKey key) {
        return Flux.defer(() -> {
            var bytes = contentByKey.get(objectKeyStoreKey(key));
            if (bytes == null) {
                return Flux.empty();
            }
            return Flux.just(DATA_BUFFER_FACTORY.wrap(bytes));
        });
    }

    // ── Phase F object config queries ──

    @Override
    public Mono<LegalHold> findLegalHold(String bucketName, ObjectKey key) {
        return Mono.defer(() -> Mono.justOrEmpty(
            legalHoldByKey.get(storeKey(bucketName, key))
        ));
    }

    @Override
    public Mono<ObjectLockConfiguration> findObjectLockConfiguration(String bucketName, ObjectKey key) {
        return Mono.defer(() -> Mono.justOrEmpty(
            lockConfigByKey.get(storeKey(bucketName, key))
        ));
    }

    @Override
    public Mono<ObjectLockConfiguration.RetentionPeriod> findRetention(String bucketName, ObjectKey key) {
        return Mono.defer(() -> Mono.justOrEmpty(
            retentionByKey.get(storeKey(bucketName, key))
        ));
    }

    @Override
    public Mono<EncryptionConfiguration> findEncryption(String bucketName, ObjectKey key) {
        return Mono.defer(() -> Mono.justOrEmpty(
            encryptionByKey.get(storeKey(bucketName, key))
        ));
    }

    @Override
    public Mono<RestoreConfiguration> findRestore(String bucketName, ObjectKey key) {
        return Mono.defer(() -> Mono.justOrEmpty(
            restoreByKey.get(storeKey(bucketName, key))
        ));
    }

    @Override
    public Flux<DataBuffer> findTorrent(String bucketName, ObjectKey key) {
        return findObjectByBucketNameAndKey(bucketName, key)
            .flatMapMany(obj -> {
                byte[] payload = contentByKey.getOrDefault(objectKeyStoreKey(obj.key()), new byte[0]);
                byte[] torrentBytes = buildBitTorrentV1Metainfo(bucketName, key.key(), payload);
                return Flux.just(DATA_BUFFER_FACTORY.wrap(torrentBytes));
            });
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
    public Mono<Void> saveLegalHold(String bucketName, ObjectKey key, LegalHold hold) {
        if (hold == null) {
            legalHoldByKey.remove(storeKey(bucketName, key));
        } else {
            legalHoldByKey.put(storeKey(bucketName, key), hold);
        }
        return Mono.empty();
    }

    @Override
    public Mono<Void> saveObjectLockConfiguration(String bucketName, ObjectKey key, ObjectLockConfiguration config) {
        if (config == null) {
            lockConfigByKey.remove(storeKey(bucketName, key));
        } else {
            lockConfigByKey.put(storeKey(bucketName, key), config);
        }
        return Mono.empty();
    }

    @Override
    public Mono<Void> saveRetention(String bucketName, ObjectKey key, ObjectLockConfiguration.RetentionPeriod retention) {
        if (retention == null) {
            retentionByKey.remove(storeKey(bucketName, key));
        } else {
            retentionByKey.put(storeKey(bucketName, key), retention);
        }
        return Mono.empty();
    }

    @Override
    public Mono<Void> saveRestore(String bucketName, ObjectKey key, RestoreConfiguration config) {
        restoreByKey.put(storeKey(bucketName, key), config);
        return Mono.empty();
    }

    @Override
    public Mono<Void> saveEncryption(String bucketName, ObjectKey key, EncryptionConfiguration encryption) {
        encryptionByKey.put(storeKey(bucketName, key), encryption);
        return Mono.empty();
    }

    @Override
    public Mono<Void> renameObject(String bucketName, ObjectKey oldKey, ObjectKey newKey) {
        return findObjectByBucketNameAndKey(bucketName, oldKey)
            .flatMap(obj -> {
                // Update the stored object's key by creating a new ActiveS3Object with the new key
                var storedObject = ActiveS3Object.restoreActive(
                    newKey, obj.storageClass(), obj.userMetadata(),
                    obj.encryption(), obj.checksum(), obj.size(),
                    obj.createdAt(), obj.domainEvents());
                var clean = storedObject.clearEvents();
                var oldStoreKey = objectKeyStoreKey(oldKey);
                var newStoreKey = objectKeyStoreKey(newKey);
                storeByObjectKey.remove(oldStoreKey);
                storeByObjectKey.put(newStoreKey, clean);
                // Move content if present
                var content = contentByKey.remove(oldStoreKey);
                if (content != null) {
                    contentByKey.put(newStoreKey, content);
                }
                return Mono.<Void>empty();
            })
            .switchIfEmpty(Mono.<Void>error(
                new com.example.magrathea.objectstore.reactive.repository.application.S3ObjectNotFoundException(ObjectKey.of(bucketName, oldKey.key()))));
    }

    // ── Helper ──

    private static String storeKey(String bucketName, ObjectKey key) {
        return bucketName + "/" + key.key();
    }

    private static String objectKeyStoreKey(S3Object object) {
        return object.key().bucket() + "/" + object.key().key();
    }

    private static String objectKeyStoreKey(ObjectKey key) {
        return key.bucket() + "/" + key.key();
    }

    /**
     * Finds an S3Object by bucket name and key.
     */
    private Mono<S3Object> findObjectByBucketNameAndKey(String bucketName, ObjectKey key) {
        return Mono.defer(() -> Mono.justOrEmpty(
            storeByObjectKey.get(objectKeyStoreKey(key))
        ));
    }

    public void reset() {
        storeByObjectKey.clear();
        contentByKey.clear();
        versionsByKey.clear();
        versionCounter.set(1);
        legalHoldByKey.clear();
        encryptionByKey.clear();
        lockConfigByKey.clear();
        retentionByKey.clear();
        restoreByKey.clear();
    }

    @Override
    public Mono<Boolean> hasObjectsInBucket(String bucketName) {
        return Mono.fromSupplier(() -> {
            boolean hasCurrent = storeByObjectKey.values().stream()
                .anyMatch(obj -> obj.key().bucket().equals(bucketName));
            if (hasCurrent) {
                return true;
            }
            return versionsByKey.values().stream()
                .anyMatch(list -> !list.isEmpty() && list.get(0).entry().key().bucket().equals(bucketName));
        });
    }

    @Override
    public Mono<VersionedWriteResult> saveVersionedWithContent(
            S3Object object,
            Flux<DataBuffer> content,
            String storageClass,
            ConditionalWritePrecondition precondition,
            boolean bucketVersioningEnabled) {
        String storeKey = objectKeyStoreKey(object);
        boolean hasHistory = versionsByKey.containsKey(storeKey) && !versionsByKey.get(storeKey).isEmpty();
        if (!bucketVersioningEnabled && !hasHistory) {
            return saveWithContent(object, content, storageClass)
                .map(r -> new VersionedWriteResult(r.aggregate(), null));
        }
        S3Object preExistingObj = storeByObjectKey.get(storeKey);
        byte[] preExistingBytes = contentByKey.get(storeKey);
        return saveWithContent(object, content, storageClass).map(r -> {
            S3Object committed = r.aggregate();
            byte[] committedBytes = contentByKey.getOrDefault(storeKey, new byte[0]);
            String assignedVersionId = bucketVersioningEnabled
                ? java.util.UUID.randomUUID().toString()
                : "null";
            var now = committed.createdAt() != null
                ? committed.createdAt()
                : java.time.ZonedDateTime.now(java.time.ZoneOffset.UTC);
            var newEntry = ObjectVersionEntry.objectVersion(
                committed.key(), assignedVersionId, true, committed.etag(),
                committed.size(), committed.storageClass(), now,
                committed.userMetadata(), committed.objectTags());
            versionsByKey.compute(storeKey, (k, existing) -> {
                var next = new java.util.ArrayList<InMemoryVersion>();
                next.add(new InMemoryVersion(newEntry, committed, committedBytes));
                if (existing == null || existing.isEmpty()) {
                    if (preExistingObj != null && bucketVersioningEnabled) {
                        var oldTs = preExistingObj.createdAt() != null
                            ? preExistingObj.createdAt()
                            : now;
                        var oldEntry = ObjectVersionEntry.objectVersion(
                            preExistingObj.key(), "null", false, preExistingObj.etag(),
                            preExistingObj.size(), preExistingObj.storageClass(), oldTs,
                            preExistingObj.userMetadata(), preExistingObj.objectTags());
                        next.add(new InMemoryVersion(oldEntry, preExistingObj,
                            preExistingBytes != null ? preExistingBytes : new byte[0]));
                    }
                } else {
                    for (var v : existing) {
                        if (!bucketVersioningEnabled && "null".equals(v.entry().versionId())) {
                            continue;
                        }
                        next.add(new InMemoryVersion(v.entry().withLatest(false), v.object(), v.bytes()));
                    }
                }
                return next;
            });
            return new VersionedWriteResult(committed, assignedVersionId);
        });
    }

    @Override
    public Mono<ObjectVersionEntry> findLatestVersionEntry(ObjectKey key) {
        return Mono.defer(() -> {
            var list = versionsByKey.get(objectKeyStoreKey(key));
            if (list == null || list.isEmpty()) {
                return Mono.empty();
            }
            return Mono.just(list.get(0).entry());
        });
    }

    @Override
    public Mono<ObjectVersionEntry> findVersion(ObjectKey key, String versionId) {
        return Mono.defer(() -> {
            String storeKey = objectKeyStoreKey(key);
            var list = versionsByKey.get(storeKey);
            if (list != null && !list.isEmpty()) {
                for (var v : list) {
                    if (v.entry().versionId().equals(versionId)) {
                        return Mono.just(v.entry());
                    }
                }
                return Mono.empty();
            }
            if ("null".equals(versionId)) {
                S3Object current = storeByObjectKey.get(storeKey);
                if (current != null) {
                    var ts = current.createdAt() != null
                        ? current.createdAt()
                        : java.time.ZonedDateTime.now(java.time.ZoneOffset.UTC);
                    return Mono.just(ObjectVersionEntry.objectVersion(
                        key, "null", true, current.etag(), current.size(),
                        current.storageClass(), ts, current.userMetadata(), current.objectTags()));
                }
            }
            return Mono.empty();
        });
    }

    @Override
    public Mono<Flux<DataBuffer>> prepareVersionContent(ObjectKey key, String versionId) {
        return Mono.defer(() -> {
            String storeKey = objectKeyStoreKey(key);
            var list = versionsByKey.get(storeKey);
            if (list != null && !list.isEmpty()) {
                for (var v : list) {
                    if (v.entry().versionId().equals(versionId)) {
                        if (v.entry().deleteMarker()) {
                            return Mono.error(new DeleteMarkerMethodNotAllowedException(key, versionId));
                        }
                        return Mono.just(Flux.just(DATA_BUFFER_FACTORY.wrap(v.bytes().clone())));
                    }
                }
                return Mono.error(new NoSuchVersionException(key, versionId));
            }
            if ("null".equals(versionId) && storeByObjectKey.containsKey(storeKey)) {
                byte[] bytes = contentByKey.getOrDefault(storeKey, new byte[0]);
                return Mono.just(Flux.just(DATA_BUFFER_FACTORY.wrap(bytes.clone())));
            }
            return Mono.error(new NoSuchVersionException(key, versionId));
        });
    }

    @Override
    public Mono<DeleteObjectVersionOutcome> createDeleteMarker(ObjectKey key, boolean bucketVersioningEnabled) {
        return Mono.fromSupplier(() -> {
            String storeKey = objectKeyStoreKey(key);
            String dmId = bucketVersioningEnabled ? java.util.UUID.randomUUID().toString() : "null";
            var now = java.time.ZonedDateTime.now(java.time.ZoneOffset.UTC);
            S3Object preExistingObj = storeByObjectKey.remove(storeKey);
            byte[] preExistingBytes = contentByKey.remove(storeKey);
            var dmEntry = ObjectVersionEntry.deleteMarker(key, dmId, true, now);
            versionsByKey.compute(storeKey, (k, existing) -> {
                var next = new java.util.ArrayList<InMemoryVersion>();
                next.add(new InMemoryVersion(dmEntry, null, new byte[0]));
                if (existing == null || existing.isEmpty()) {
                    if (preExistingObj != null && bucketVersioningEnabled) {
                        var oldTs = preExistingObj.createdAt() != null ? preExistingObj.createdAt() : now;
                        var oldEntry = ObjectVersionEntry.objectVersion(
                            preExistingObj.key(), "null", false, preExistingObj.etag(),
                            preExistingObj.size(), preExistingObj.storageClass(), oldTs,
                            preExistingObj.userMetadata(), preExistingObj.objectTags());
                        next.add(new InMemoryVersion(oldEntry, preExistingObj,
                            preExistingBytes != null ? preExistingBytes : new byte[0]));
                    }
                } else {
                    for (var v : existing) {
                        if (!bucketVersioningEnabled && "null".equals(v.entry().versionId())) {
                            continue;
                        }
                        next.add(new InMemoryVersion(v.entry().withLatest(false), v.object(), v.bytes()));
                    }
                }
                return next;
            });
            return DeleteObjectVersionOutcome.createdDeleteMarker(key, dmId);
        });
    }

    @Override
    public Mono<DeleteObjectVersionOutcome> deleteVersion(ObjectKey key, String versionId) {
        return Mono.defer(() -> {
            String storeKey = objectKeyStoreKey(key);
            var list = versionsByKey.get(storeKey);
            if (list == null || list.isEmpty()) {
                if ("null".equals(versionId) && storeByObjectKey.containsKey(storeKey)) {
                    storeByObjectKey.remove(storeKey);
                    contentByKey.remove(storeKey);
                    return Mono.just(DeleteObjectVersionOutcome.removedObjectVersion(key, "null"));
                }
                return Mono.error(new NoSuchVersionException(key, versionId));
            }
            int match = -1;
            for (int i = 0; i < list.size(); i++) {
                if (list.get(i).entry().versionId().equals(versionId)) {
                    match = i;
                    break;
                }
            }
            if (match < 0) {
                return Mono.error(new NoSuchVersionException(key, versionId));
            }
            InMemoryVersion removed = list.get(match);
            var remaining = new java.util.ArrayList<InMemoryVersion>(list.size() - 1);
            for (int i = 0; i < list.size(); i++) {
                if (i != match) {
                    var item = list.get(i);
                    boolean isLatest = remaining.isEmpty();
                    remaining.add(new InMemoryVersion(item.entry().withLatest(isLatest), item.object(), item.bytes()));
                }
            }
            if (remaining.isEmpty()) {
                versionsByKey.remove(storeKey);
            } else {
                versionsByKey.put(storeKey, remaining);
            }
            if (match == 0) {
                if (!remaining.isEmpty() && !remaining.get(0).entry().deleteMarker()) {
                    var promoted = remaining.get(0);
                    storeByObjectKey.put(storeKey, promoted.object());
                    contentByKey.put(storeKey, promoted.bytes());
                } else {
                    storeByObjectKey.remove(storeKey);
                    contentByKey.remove(storeKey);
                }
            }
            return Mono.just(removed.entry().deleteMarker()
                ? DeleteObjectVersionOutcome.removedDeleteMarker(key, versionId)
                : DeleteObjectVersionOutcome.removedObjectVersion(key, versionId));
        });
    }

    @Override
    public Flux<ObjectVersionEntry> listVersions(String bucketName, String prefix) {
        String effectivePrefix = prefix == null ? "" : prefix;
        return Flux.defer(() -> {
            var combined = new java.util.TreeMap<String, java.util.List<ObjectVersionEntry>>(
                S3ObjectKeyOrder::compare);
            for (var list : versionsByKey.values()) {
                if (list.isEmpty()) continue;
                var firstKey = list.get(0).entry().key();
                if (firstKey.bucket().equals(bucketName) && firstKey.key().startsWith(effectivePrefix)) {
                    combined.put(firstKey.key(), list.stream().map(InMemoryVersion::entry).toList());
                }
            }
            for (var obj : storeByObjectKey.values()) {
                if (obj.key().bucket().equals(bucketName)
                        && obj.key().key().startsWith(effectivePrefix)
                        && !combined.containsKey(obj.key().key())) {
                    var ts = obj.createdAt() != null
                        ? obj.createdAt()
                        : java.time.ZonedDateTime.now(java.time.ZoneOffset.UTC);
                    combined.put(obj.key().key(), java.util.List.of(ObjectVersionEntry.objectVersion(
                        obj.key(), "null", true, obj.etag(), obj.size(),
                        obj.storageClass(), ts, obj.userMetadata(), obj.objectTags())));
                }
            }
            var flattened = new java.util.ArrayList<ObjectVersionEntry>();
            combined.values().forEach(flattened::addAll);
            return Flux.fromIterable(flattened);
        });
    }

    @Override
    public Mono<Map<String, String>> findVersionTags(ObjectKey key, String versionId) {
        return findVersion(key, versionId)
            .switchIfEmpty(Mono.error(new NoSuchVersionException(key, versionId)))
            .flatMap(entry -> {
                if (entry.deleteMarker()) {
                    return Mono.error(new DeleteMarkerMethodNotAllowedException(key, versionId));
                }
                return Mono.just(entry.objectTags());
            });
    }

    @Override
    public Mono<String> updateVersionTags(ObjectKey key, String versionId, Map<String, String> tags) {
        return Mono.defer(() -> {
            String storeKey = objectKeyStoreKey(key);
            var list = versionsByKey.get(storeKey);
            if (list == null || list.isEmpty()) {
                if ("null".equals(versionId)) {
                    S3Object current = storeByObjectKey.get(storeKey);
                    if (current instanceof ActiveS3Object active) {
                        storeByObjectKey.put(storeKey, active.withObjectTags(tags));
                        return Mono.just("null");
                    }
                }
                return Mono.error(new NoSuchVersionException(key, versionId));
            }
            int match = -1;
            for (int i = 0; i < list.size(); i++) {
                if (list.get(i).entry().versionId().equals(versionId)) {
                    match = i;
                    break;
                }
            }
            if (match < 0) {
                return Mono.error(new NoSuchVersionException(key, versionId));
            }
            var target = list.get(match);
            if (target.entry().deleteMarker()) {
                return Mono.error(new DeleteMarkerMethodNotAllowedException(key, versionId));
            }
            var updatedEntry = target.entry().withObjectTags(tags);
            var updatedObj = target.object() instanceof ActiveS3Object active
                ? active.withObjectTags(tags)
                : target.object();
            var next = new java.util.ArrayList<>(list);
            next.set(match, new InMemoryVersion(updatedEntry, updatedObj, target.bytes()));
            versionsByKey.put(storeKey, next);
            if (match == 0 && updatedObj != null) {
                storeByObjectKey.put(storeKey, updatedObj);
            }
            return Mono.just(versionId);
        });
    }

    @Override
    public Mono<Boolean> hasVersionHistory(ObjectKey key) {
        return Mono.fromSupplier(() -> {
            var list = versionsByKey.get(objectKeyStoreKey(key));
            return list != null && !list.isEmpty();
        });
    }

    private static void verifyDeclaredMd5(ObjectChecksum checksum, String actualBase64) {
        if (checksum == null) return;
        checksum.checksums().stream()
            .filter(value -> value.algorithm() == ChecksumAlgorithm.MD5)
            .findFirst()
            .ifPresent(value -> {
                final byte[] expected;
                final byte[] actual;
                try {
                    expected = java.util.Base64.getDecoder().decode(value.base64Value());
                    actual = java.util.Base64.getDecoder().decode(actualBase64);
                } catch (IllegalArgumentException invalidEncoding) {
                    throw new InvalidObjectChecksumException("MD5", invalidEncoding);
                }
                if (expected.length != 16) {
                    throw new InvalidObjectChecksumException("MD5",
                        new IllegalArgumentException("MD5 digest must contain 16 bytes"));
                }
                if (!MessageDigest.isEqual(expected, actual)) {
                    throw new ObjectChecksumMismatchException("MD5");
                }
            });
    }

    private static String md5Base64(byte[] bytes) {
        try {
            var md = MessageDigest.getInstance("MD5");
            md.update(bytes);
            var digest = md.digest();
            return java.util.Base64.getEncoder().encodeToString(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException("MD5 not available", e);
        }
    }

    private static String hexMd5ETag(byte[] bytes) {
        try {
            var md = MessageDigest.getInstance("MD5");
            md.update(bytes);
            var digest = md.digest();
            var sb = new StringBuilder(digest.length * 2);
            for (byte b : digest) {
                sb.append(String.format("%02x", b & 0xff));
            }
            return "\"" + sb + "\"";
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException("MD5 not available", e);
        }
    }
}
