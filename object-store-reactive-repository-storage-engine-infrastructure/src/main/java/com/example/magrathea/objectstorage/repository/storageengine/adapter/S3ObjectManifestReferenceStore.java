package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import com.example.magrathea.storageengine.domain.valueobject.VersionId;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.io.StringReader;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.ZonedDateTime;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.UnaryOperator;

/**
 * Internal filesystem index from S3 bucket/key to the latest storage-engine manifest.
 * This is repository-local durable state, not an external storage-engine API.
 *
 * <p>Concurrency contract: every mutation of the latest-reference record for a given
 * bucket/key is serialized through a striped per-key lock (see {@link #commitLatest}).
 * Mutations share a lifecycle read lock, while explicit physical validation scans take
 * the write lock; a scanner therefore cannot traverse temp names while concurrent atomic
 * publication consumes them. Startup reconstructs a counted live-manifest index and each
 * successful mutation updates it before returning, so request-time reclamation can test one
 * manifest without a directory scan. A committed reference is always written
 * as one complete, self-consistent record
 * (manifestId + versionId + metadata from a single upload) via a temp-file write
 * followed by an atomic rename, so readers and crash recovery never observe a torn
 * or partially written reference.</p>
 */
final class S3ObjectManifestReferenceStore {

    private static final String SCHEMA_VERSION_PROPERTY = "reference.schemaVersion";
    private static final int CURRENT_SCHEMA_VERSION = 1;
    private static final int LEGACY_SCHEMA_VERSION = 0;
    private static final String LATEST_MARKER = "true";
    private static final int LOCK_STRIPES = 64;

    private final Path referencesRoot;
    private final ReentrantLock[] keyLocks;
    private final ReentrantReadWriteLock referencesLifecycleLock;
    private final ConcurrentHashMap<UUID, Integer> liveManifestReferenceCounts;
    private final ConcurrentHashMap<String, Long> committedSizesByKey;
    private final ReferenceDurability durability;

    S3ObjectManifestReferenceStore(Path referencesRoot) {
        this(referencesRoot, ReferenceDurability.strict());
    }

    S3ObjectManifestReferenceStore(Path referencesRoot, ReferenceDurability durability) {
        this.referencesRoot = java.util.Objects.requireNonNull(
            referencesRoot, "referencesRoot must not be null");
        this.durability = java.util.Objects.requireNonNull(
            durability, "durability must not be null");
        this.keyLocks = new ReentrantLock[LOCK_STRIPES];
        for (int i = 0; i < LOCK_STRIPES; i++) {
            keyLocks[i] = new ReentrantLock();
        }
        this.referencesLifecycleLock = new ReentrantReadWriteLock(true);
        this.liveManifestReferenceCounts = new ConcurrentHashMap<>();
        this.committedSizesByKey = new ConcurrentHashMap<>();
        try {
            durability.createDirectories(referencesRoot);
            rebuildLiveManifestIndex();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to initialize S3 object reference directory", e);
        }
    }

    Mono<Void> save(S3Object object, ManifestId manifestId, VersionId versionId) {
        return commitLatest(object.key().bucket(), object.key().key(),
            current -> Optional.of(Reference.from(object, manifestId, versionId)));
    }

    /**
     * Atomically reads, composes, and commits the latest reference for one bucket/key.
     *
     * <p>The whole read-compose-write cycle runs under the per-key lock, so concurrent
     * same-key commits are serialized and can never interleave between the read and the
     * write. Unrelated keys use independent lock stripes and are not serialized against
     * each other. The mutation receives the currently committed reference (if any) and
     * returns the reference to commit: returning a value equal to the current one skips
     * the write, returning {@link Optional#empty()} removes the reference.</p>
     */
    Mono<Void> commitLatest(String bucket, String key,
                            UnaryOperator<Optional<Reference>> mutation) {
        return Mono.fromRunnable(() -> {
                var lifecycle = referencesLifecycleLock.readLock();
                ReentrantLock lock = lockFor(bucket, key);
                lifecycle.lock();
                lock.lock();
                try {
                    Optional<Reference> current = readReference(bucket, key);
                    Optional<Reference> next = mutation.apply(current);
                    if (next.equals(current)) {
                        return;
                    }
                    try {
                        if (next.isEmpty()) {
                            deleteReferenceFile(bucket, key);
                        } else {
                            writeReference(next.get());
                        }
                        updateLiveManifestIndex(current, next);
                    } catch (DurableCommitUncertainException uncertain) {
                        // The namespace mutation is already visible. Reconcile derived liveness
                        // before propagating uncertainty so cleanup cannot treat a referenced
                        // replacement manifest as orphaned.
                        Optional<Reference> observed = readReference(bucket, key);
                        updateLiveManifestIndex(current, observed);
                        throw uncertain.withReplacementVisible(observed.equals(next));
                    }
                } finally {
                    lock.unlock();
                    lifecycle.unlock();
                }
            })
            .subscribeOn(Schedulers.boundedElastic())
            .then();
    }

    Mono<Optional<Reference>> find(String bucket, String key) {
        return Mono.fromCallable(() -> readReference(bucket, key))
            .subscribeOn(Schedulers.boundedElastic());
    }

    Flux<Reference> findByBucket(String bucket) {
        return Mono.fromCallable(() -> readBucketReferences(bucket))
            .subscribeOn(Schedulers.boundedElastic())
            .flatMapMany(Flux::fromIterable);
    }

    boolean isManifestLive(UUID manifestId) {
        return liveManifestReferenceCounts.containsKey(manifestId);
    }

    Set<UUID> liveManifestIdsSnapshot() {
        return Set.copyOf(liveManifestReferenceCounts.keySet());
    }

    Set<UUID> liveManifestIdsBlocking() {
        var lifecycle = referencesLifecycleLock.writeLock();
        lifecycle.lock();
        try {
            return Set.copyOf(scanReferenceIndex().liveManifestCounts().keySet());
        } finally {
            lifecycle.unlock();
        }
    }

    long committedSize(String bucket, String key) {
        return committedSizesByKey.getOrDefault(indexKey(bucket, key), 0L);
    }

    private void rebuildLiveManifestIndex() throws IOException {
        ReferenceIndexSnapshot snapshot = scanReferenceIndex();
        liveManifestReferenceCounts.clear();
        liveManifestReferenceCounts.putAll(snapshot.liveManifestCounts());
        committedSizesByKey.clear();
        committedSizesByKey.putAll(snapshot.committedSizes());
    }

    private ReferenceIndexSnapshot scanReferenceIndex() {
        if (!Files.isDirectory(referencesRoot)) {
            return ReferenceIndexSnapshot.empty();
        }
        Map<UUID, Integer> live = new java.util.HashMap<>();
        Map<String, Long> sizes = new java.util.HashMap<>();
        try {
            Files.walkFileTree(referencesRoot, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path path, BasicFileAttributes attributes)
                        throws IOException {
                    if (!path.getFileName().toString().endsWith(".properties")) {
                        return FileVisitResult.CONTINUE;
                    }
                    Reference reference = deserialize(Files.readString(path));
                    live.merge(reference.manifestId().value(), 1, Integer::sum);
                    sizes.put(indexKey(reference.bucket(), reference.key()), reference.size());
                    return FileVisitResult.CONTINUE;
                }
            });
            return new ReferenceIndexSnapshot(Map.copyOf(live), Map.copyOf(sizes));
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to list S3 object references", error);
        }
    }

    private void updateLiveManifestIndex(Optional<Reference> current,
                                         Optional<Reference> next) {
        current.or(() -> next).ifPresent(reference -> {
            String key = indexKey(reference.bucket(), reference.key());
            if (next.isEmpty()) {
                committedSizesByKey.remove(key);
            } else {
                committedSizesByKey.put(key, next.orElseThrow().size());
            }
        });
        UUID currentId = current.map(reference -> reference.manifestId().value()).orElse(null);
        UUID nextId = next.map(reference -> reference.manifestId().value()).orElse(null);
        if (java.util.Objects.equals(currentId, nextId)) {
            return;
        }
        if (currentId != null) {
            liveManifestReferenceCounts.computeIfPresent(currentId,
                (ignored, count) -> count > 1 ? count - 1 : null);
        }
        if (nextId != null) {
            liveManifestReferenceCounts.merge(nextId, 1, Integer::sum);
        }
    }

    Mono<Void> delete(String bucket, String key) {
        return commitLatest(bucket, key, current -> Optional.empty());
    }

    private void deleteReferenceFile(String bucket, String key) {
        try {
            durability.deleteAndForceParent(referencePath(bucket, key));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to delete S3 object reference", e);
        }
    }

    /**
     * Durable, crash-safe reference write: the record is written to a temp file in the
     * same directory (same filesystem), forced, atomically moved over the target, and followed
     * by a parent-directory force before success, so a reader or crash never observes a torn
     * or acknowledged-but-unpersisted reference on the required Linux filesystem contract.
     */
    private void writeReference(Reference reference) {
        try {
            Path path = referencePath(reference.bucket(), reference.key());
            durability.createDirectories(path.getParent());
            Path temp = Files.createTempFile(
                path.getParent(), path.getFileName().toString() + ".", ".tmp");
            try {
                durability.writeAndForce(temp, serialize(reference));
                durability.atomicReplaceAndForceParent(temp, path);
                // A successful move consumes the source name. Do not run a second
                // delete against that now-absent path: cleanup failure must never turn
                // an already-published reference into an HTTP 500 response.
            } catch (IOException | RuntimeException failure) {
                try {
                    Files.deleteIfExists(temp);
                } catch (IOException cleanupFailure) {
                    failure.addSuppressed(cleanupFailure);
                }
                throw failure;
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to save S3 object reference", e);
        }
    }

    private ReentrantLock lockFor(String bucket, String key) {
        int hash = (bucket + "\u0000" + key).hashCode();
        return keyLocks[Math.floorMod(hash, LOCK_STRIPES)];
    }

    private Optional<Reference> readReference(String bucket, String key) {
        Path path = referencePath(bucket, key);
        if (!Files.exists(path)) {
            return Optional.empty();
        }
        try {
            return Optional.of(deserialize(Files.readString(path)));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read S3 object reference", e);
        }
    }

    private List<Reference> readBucketReferences(String bucket) {
        Path bucketDir = referencesRoot.resolve(encode(bucket));
        if (!Files.isDirectory(bucketDir)) {
            return List.of();
        }
        try (var paths = Files.list(bucketDir)) {
            return paths
                .filter(Files::isRegularFile)
                .filter(path -> path.getFileName().toString().endsWith(".properties"))
                .map(path -> {
                    try {
                        return deserialize(Files.readString(path));
                    } catch (IOException e) {
                        throw new UncheckedIOException("Failed to read S3 object reference", e);
                    }
                })
                .filter(reference -> reference.bucket().equals(bucket))
                .toList();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to list S3 object references", e);
        }
    }

    private String serialize(Reference reference) {
        Properties properties = new Properties();
        properties.setProperty(SCHEMA_VERSION_PROPERTY, Integer.toString(CURRENT_SCHEMA_VERSION));
        properties.setProperty("bucket", reference.bucket());
        properties.setProperty("key", reference.key());
        if (reference.storageClass() != null) {
            properties.setProperty("storageClass", reference.storageClass());
        }
        if (reference.etag() != null) {
            properties.setProperty("etag", reference.etag());
        }
        properties.setProperty("size", Long.toString(reference.size()));
        properties.setProperty("manifestId", reference.manifestId().value().toString());
        properties.setProperty("versionId", reference.versionId().value());
        properties.setProperty("latest", LATEST_MARKER);
        properties.setProperty("createdAt", reference.createdAt().toString());
        properties.setProperty("userMetadata.count", Integer.toString(reference.userMetadata().size()));
        int index = 0;
        for (Map.Entry<String, String> entry : reference.userMetadata().entrySet()) {
            String prefix = "userMetadata." + index + ".";
            properties.setProperty(prefix + "key", entry.getKey());
            properties.setProperty(prefix + "value", entry.getValue());
            index++;
        }
        properties.setProperty("objectTags.count", Integer.toString(reference.objectTags().size()));
        int tagIndex = 0;
        for (Map.Entry<String, String> entry : reference.objectTags().entrySet()) {
            String prefix = "objectTags." + tagIndex + ".";
            properties.setProperty(prefix + "key", entry.getKey());
            properties.setProperty(prefix + "value", entry.getValue());
            tagIndex++;
        }

        try (StringWriter writer = new StringWriter()) {
            properties.store(writer, "Magrathea storage-engine S3 object manifest reference");
            return writer.toString();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to serialize S3 object reference", e);
        }
    }

    private Reference deserialize(String data) {
        Properties properties = new Properties();
        try {
            properties.load(new StringReader(data));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to parse S3 object reference", e);
        }

        int schemaVersion = Integer.parseInt(
            properties.getProperty(SCHEMA_VERSION_PROPERTY, Integer.toString(LEGACY_SCHEMA_VERSION)));
        if (schemaVersion != LEGACY_SCHEMA_VERSION && schemaVersion != CURRENT_SCHEMA_VERSION) {
            throw new IllegalArgumentException(
                "Unsupported object manifest reference schema version: " + schemaVersion);
        }

        int metadataCount = Integer.parseInt(properties.getProperty("userMetadata.count", "0"));
        java.util.LinkedHashMap<String, String> metadata = new java.util.LinkedHashMap<>();
        for (int index = 0; index < metadataCount; index++) {
            String prefix = "userMetadata." + index + ".";
            String metadataKey = properties.getProperty(prefix + "key");
            String metadataValue = properties.getProperty(prefix + "value");
            if (metadataKey != null && metadataValue != null) {
                metadata.put(metadataKey, metadataValue);
            }
        }

        int tagCount = Integer.parseInt(properties.getProperty("objectTags.count", "0"));
        java.util.LinkedHashMap<String, String> tags = new java.util.LinkedHashMap<>();
        for (int index = 0; index < tagCount; index++) {
            String prefix = "objectTags." + index + ".";
            String tagKey = properties.getProperty(prefix + "key");
            String tagValue = properties.getProperty(prefix + "value");
            if (tagKey != null && tagValue != null) {
                tags.put(tagKey, tagValue);
            }
        }

        return new Reference(
            required(properties, "bucket"),
            required(properties, "key"),
            properties.getProperty("storageClass"),
            properties.getProperty("etag"),
            Map.copyOf(metadata),
            Map.copyOf(tags),
            Long.parseLong(required(properties, "size")),
            ManifestId.of(UUID.fromString(required(properties, "manifestId"))),
            VersionId.of(required(properties, "versionId")),
            ZonedDateTime.parse(required(properties, "createdAt")));
    }

    private Path referencePath(String bucket, String key) {
        return referencesRoot
            .resolve(encode(bucket))
            .resolve(encode(key) + ".properties");
    }

    private static String required(Properties properties, String key) {
        String value = properties.getProperty(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("S3 object reference is missing required property: " + key);
        }
        return value;
    }

    private static String encode(String value) {
        return Base64.getUrlEncoder().withoutPadding()
            .encodeToString(value.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    private static String indexKey(String bucket, String key) {
        return bucket + "\u0000" + key;
    }

    private record ReferenceIndexSnapshot(
        Map<UUID, Integer> liveManifestCounts,
        Map<String, Long> committedSizes) {

        private static ReferenceIndexSnapshot empty() {
            return new ReferenceIndexSnapshot(Map.of(), Map.of());
        }
    }

    interface ReferenceDurability {
        void createDirectories(Path directory) throws IOException;

        void forceFile(Path file) throws IOException;

        default void writeAndForce(Path file, String content) throws IOException {
            Files.writeString(file, content);
            forceFile(file);
        }

        void atomicReplaceAndForceParent(Path temporary, Path target) throws IOException;

        boolean deleteAndForceParent(Path path) throws IOException;

        static ReferenceDurability strict() {
            return new ReferenceDurability() {
                @Override
                public void createDirectories(Path directory) throws IOException {
                    DurableFileCommit.createDirectories(directory);
                }

                @Override
                public void forceFile(Path file) throws IOException {
                    DurableFileCommit.forceFile(file);
                }

                @Override
                public void writeAndForce(Path file, String content) throws IOException {
                    DurableFileCommit.writeAndForce(
                        file, content.getBytes(StandardCharsets.UTF_8));
                }

                @Override
                public void atomicReplaceAndForceParent(Path temporary, Path target)
                        throws IOException {
                    DurableFileCommit.atomicReplaceAndForceParent(temporary, target);
                }

                @Override
                public boolean deleteAndForceParent(Path path) throws IOException {
                    return DurableFileCommit.deleteAndForceParent(path);
                }
            };
        }
    }

    record Reference(
        String bucket,
        String key,
        String storageClass,
        String etag,
        Map<String, String> userMetadata,
        Map<String, String> objectTags,
        long size,
        ManifestId manifestId,
        VersionId versionId,
        ZonedDateTime createdAt) {

        Reference {
            objectTags = objectTags == null ? Map.of() : Map.copyOf(objectTags);
        }

        static Reference from(S3Object object, ManifestId manifestId, VersionId versionId) {
            return new Reference(
                object.key().bucket(),
                object.key().key(),
                object.storageClass(),
                object.etag(),
                object.userMetadata(),
                object.objectTags(),
                object.size(),
                manifestId,
                versionId,
                object.createdAt());
        }

        ActiveS3Object toS3Object() {
            return ActiveS3Object.restoreActive(
                    ObjectKey.of(bucket, key),
                    storageClass,
                    userMetadata,
                    null,
                    ObjectChecksum.of(Set.of()),
                    size,
                    createdAt,
                    List.of())
                .withEtag(etag)
                .withObjectTags(objectTags);
        }
    }
}
