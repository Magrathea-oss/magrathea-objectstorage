package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry;
import com.example.magrathea.objectstore.domain.valueobject.S3ObjectKeyOrder;
import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import com.example.magrathea.storageengine.domain.valueobject.VersionId;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;

/**
 * Durable per-key S3 object version history store for the storage-engine backend.
 *
 * <p>Each versioned (bucket, key) pair is stored as one crash-safe JSON document under
 * {@code {storageRoot}/metadata/s3-object-versions/{encoded-bucket}/{encoded-key}.json},
 * committed with temp-file + fsync + atomic-rename via {@link DurableJson}.
 * Historical object versions reference immutable storage-engine {@link ManifestId}s
 * with zero payload byte duplication, and this store tracks live manifest reference counts
 * so {@link FileSystemArtifactGarbageCollector} never reclaims a live historical version.</p>
 */
final class S3ObjectVersionStore {

    private static final int CURRENT_SCHEMA_VERSION = 1;
    private static final int LOCK_STRIPES = 64;
    private static final Comparator<String> KEY_ORDER = S3ObjectKeyOrder::compare;
    private static final Comparator<String> COORDINATE_ORDER = S3ObjectVersionStore::compareCoordinates;

    private final Path versionsRoot;
    private final ReentrantLock[] locks;
    private final ConcurrentSkipListMap<String, StoredVersionHistory> historiesByCoordinate =
        new ConcurrentSkipListMap<>(COORDINATE_ORDER);
    private final ConcurrentHashMap<UUID, Integer> liveManifestReferenceCounts = new ConcurrentHashMap<>();

    S3ObjectVersionStore(Path versionsRoot) {
        this.versionsRoot = java.util.Objects.requireNonNull(versionsRoot, "versionsRoot must not be null");
        this.locks = new ReentrantLock[LOCK_STRIPES];
        for (int i = 0; i < LOCK_STRIPES; i++) {
            locks[i] = new ReentrantLock();
        }
        try {
            DurableFileCommit.createDirectories(versionsRoot);
            reloadFromDisk();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to initialize S3 object version store", e);
        }
    }

    /** Rebuilds the in-memory history and live-manifest indexes strictly from disk (startup & restart). */
    void reloadFromDisk() {
        historiesByCoordinate.clear();
        liveManifestReferenceCounts.clear();
        if (!Files.isDirectory(versionsRoot)) {
            return;
        }
        try (var paths = Files.walk(versionsRoot)) {
            paths.filter(Files::isRegularFile)
                .filter(path -> path.getFileName().toString().endsWith(".json"))
                .forEach(path -> DurableJson.read(path, StoredVersionHistory.class).ifPresent(history -> {
                    if (history.bucket() != null && history.key() != null
                            && history.versions() != null && !history.versions().isEmpty()) {
                        String coord = coordinate(history.bucket(), history.key());
                        historiesByCoordinate.put(coord, history);
                        for (StoredVersion version : history.versions()) {
                            incrementManifestRef(version);
                        }
                    }
                }));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to reload S3 object versions from disk", e);
        }
    }

    /** Clears all persisted version histories (test reset only). */
    void wipe() {
        historiesByCoordinate.clear();
        liveManifestReferenceCounts.clear();
        DurableJson.wipeDirectory(versionsRoot);
    }

    boolean hasAnyHistory() {
        return !historiesByCoordinate.isEmpty();
    }

    boolean hasHistory(String bucket, String key) {
        if (historiesByCoordinate.isEmpty()) {
            return false;
        }
        StoredVersionHistory history = historiesByCoordinate.get(coordinate(bucket, key));
        return history != null && !history.versions().isEmpty();
    }

    boolean hasVersionsInBucket(String bucket) {
        if (historiesByCoordinate.isEmpty()) {
            return false;
        }
        for (StoredVersionHistory history : historiesByCoordinate.tailMap(coordinate(bucket, ""), true).values()) {
            if (!bucket.equals(history.bucket())) {
                return false;
            }
            if (!history.versions().isEmpty()) {
                return true;
            }
        }
        return false;
    }

    Optional<StoredVersion> findLatest(String bucket, String key) {
        if (historiesByCoordinate.isEmpty()) {
            return Optional.empty();
        }
        StoredVersionHistory history = historiesByCoordinate.get(coordinate(bucket, key));
        if (history == null || history.versions().isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(history.versions().get(0));
    }

    Optional<StoredVersion> findVersion(String bucket, String key, String versionId) {
        StoredVersionHistory history = historiesByCoordinate.get(coordinate(bucket, key));
        if (history == null || history.versions().isEmpty()) {
            return Optional.empty();
        }
        for (StoredVersion version : history.versions()) {
            if (version.versionId().equals(versionId)) {
                return Optional.of(version);
            }
        }
        return Optional.empty();
    }

    boolean isLatestVersion(String bucket, String key, String versionId) {
        return findLatest(bucket, key)
            .map(latest -> latest.versionId().equals(versionId))
            .orElse(false);
    }

    /**
     * Records a new object version at the head of the key's history.
     *
     * <p>If no history exists yet and {@code preExistingUnversioned} is present (an object written
     * before versioning was enabled), that pre-existing object is preserved as a historical
     * {@code "null"} version immediately behind the new head.</p>
     * <p>When {@code replaceNullVersion} is true (Suspended bucket), any existing {@code "null"}
     * entry is replaced so at most one {@code "null"} version exists per key (per S3 semantics).</p>
     */
    StoredVersion recordPutVersion(
            String bucket,
            String key,
            StoredVersion newHead,
            Optional<StoredVersion> preExistingUnversioned,
            boolean replaceNullVersion) {
        return mutateHistory(bucket, key, current -> {
            List<StoredVersion> next = new ArrayList<>();
            next.add(newHead);
            if (current.isEmpty()) {
                if (preExistingUnversioned.isPresent()
                        && (!replaceNullVersion || !"null".equals(preExistingUnversioned.get().versionId()))) {
                    next.add(preExistingUnversioned.get());
                }
            } else {
                for (StoredVersion existing : current) {
                    if (replaceNullVersion && "null".equals(existing.versionId())) {
                        continue;
                    }
                    next.add(existing);
                }
            }
            return next;
        });
    }

    /**
     * Inserts a Delete Marker at the head of the key's version history.
     */
    StoredVersion recordDeleteMarker(
            String bucket,
            String key,
            String deleteMarkerVersionId,
            ZonedDateTime timestamp,
            Optional<StoredVersion> preExistingUnversioned,
            boolean replaceNullVersion) {
        StoredVersion marker = StoredVersion.deleteMarker(deleteMarkerVersionId, timestamp);
        return recordPutVersion(bucket, key, marker, preExistingUnversioned, replaceNullVersion);
    }

    record DeleteVersionResult(
        StoredVersion removed,
        boolean wasLatest,
        Optional<StoredVersion> newLatest
    ) {}

    /**
     * Removes a specific versionId from the key's history and persists the updated history.
     * Returns empty if the versionId does not exist in this store.
     */
    Optional<DeleteVersionResult> removeVersion(String bucket, String key, String versionId) {
        ReentrantLock lock = lockFor(bucket, key);
        lock.lock();
        try {
            String coord = coordinate(bucket, key);
            StoredVersionHistory currentHistory = historiesByCoordinate.get(coord);
            if (currentHistory == null || currentHistory.versions().isEmpty()) {
                return Optional.empty();
            }
            List<StoredVersion> current = currentHistory.versions();
            int matchIndex = -1;
            for (int i = 0; i < current.size(); i++) {
                if (current.get(i).versionId().equals(versionId)) {
                    matchIndex = i;
                    break;
                }
            }
            if (matchIndex < 0) {
                return Optional.empty();
            }
            StoredVersion removed = current.get(matchIndex);
            List<StoredVersion> remaining = new ArrayList<>(current.size() - 1);
            for (int i = 0; i < current.size(); i++) {
                if (i != matchIndex) {
                    remaining.add(current.get(i));
                }
            }
            commitMutatedHistory(bucket, key, coord, current, remaining);
            Optional<StoredVersion> newLatest = remaining.isEmpty()
                ? Optional.empty()
                : Optional.of(remaining.get(0));
            return Optional.of(new DeleteVersionResult(removed, matchIndex == 0, newLatest));
        } finally {
            lock.unlock();
        }
    }

    record TagUpdateResult(StoredVersion updated, boolean isLatest) {}

    /**
     * Replaces the isolated tag set for a specific versionId.
     * Returns empty if the versionId does not exist in this store.
     */
    Optional<TagUpdateResult> updateTags(
            String bucket, String key, String versionId, Map<String, String> newTags) {
        ReentrantLock lock = lockFor(bucket, key);
        lock.lock();
        try {
            String coord = coordinate(bucket, key);
            StoredVersionHistory currentHistory = historiesByCoordinate.get(coord);
            if (currentHistory == null || currentHistory.versions().isEmpty()) {
                return Optional.empty();
            }
            List<StoredVersion> current = currentHistory.versions();
            int matchIndex = -1;
            for (int i = 0; i < current.size(); i++) {
                if (current.get(i).versionId().equals(versionId)) {
                    matchIndex = i;
                    break;
                }
            }
            if (matchIndex < 0) {
                return Optional.empty();
            }
            StoredVersion target = current.get(matchIndex);
            if (target.deleteMarker()) {
                return Optional.of(new TagUpdateResult(target, matchIndex == 0));
            }
            StoredVersion updated = target.withObjectTags(newTags);
            List<StoredVersion> next = new ArrayList<>(current);
            next.set(matchIndex, updated);
            commitMutatedHistory(bucket, key, coord, current, next);
            return Optional.of(new TagUpdateResult(updated, matchIndex == 0));
        } finally {
            lock.unlock();
        }
    }

    /**
     * Updates the latest object version's metadata/tags/etag/size when an unversioned metadata save
     * (such as inline PutObject tagging, SSE plaintext measurement reconciliation, or unversioned
     * PutObjectTagging/DeleteObjectTagging) updates the committed current object.
     */
    void updateLatestMetadata(
            String bucket,
            String key,
            String etag,
            long size,
            Map<String, String> userMetadata,
            Map<String, String> objectTags) {
        ReentrantLock lock = lockFor(bucket, key);
        lock.lock();
        try {
            String coord = coordinate(bucket, key);
            StoredVersionHistory currentHistory = historiesByCoordinate.get(coord);
            if (currentHistory == null || currentHistory.versions().isEmpty()) {
                return;
            }
            List<StoredVersion> current = currentHistory.versions();
            StoredVersion head = current.get(0);
            if (head.deleteMarker()) {
                return;
            }
            StoredVersion updated = new StoredVersion(
                head.versionId(),
                false,
                head.manifestId(),
                head.storageEngineVersionId(),
                etag != null ? etag : head.etag(),
                size >= 0 ? size : head.size(),
                head.storageClass(),
                head.lastModifiedIso(),
                userMetadata != null ? new LinkedHashMap<>(userMetadata) : head.userMetadata(),
                objectTags != null ? new LinkedHashMap<>(objectTags) : head.objectTags());
            if (updated.equals(head)) {
                return;
            }
            List<StoredVersion> next = new ArrayList<>(current);
            next.set(0, updated);
            commitMutatedHistory(bucket, key, coord, current, next);
        } finally {
            lock.unlock();
        }
    }

    /** Lists all keys with version history in {@code bucket} matching {@code prefix}, keyed by S3 key. */
    Map<String, List<ObjectVersionEntry>> listByBucket(String bucket, String prefix) {
        String effectivePrefix = prefix == null ? "" : prefix;
        Map<String, List<ObjectVersionEntry>> result = new LinkedHashMap<>();
        for (StoredVersionHistory history : historiesByCoordinate
                .tailMap(coordinate(bucket, effectivePrefix), true)
                .values()) {
            if (!bucket.equals(history.bucket()) || !history.key().startsWith(effectivePrefix)) {
                break;
            }
            if (history.versions().isEmpty()) {
                continue;
            }
            List<ObjectVersionEntry> entries = new ArrayList<>(history.versions().size());
            ObjectKey objectKey = ObjectKey.of(history.bucket(), history.key());
            for (int i = 0; i < history.versions().size(); i++) {
                entries.add(history.versions().get(i).toDomainEntry(objectKey, i == 0));
            }
            result.put(history.key(), entries);
        }
        return result;
    }

    /**
     * Returns a lazily navigable view of version histories for {@code bucket} starting at
     * {@code max(prefix, keyMarker)} in UTF-8 key order without copying or scanning the whole bucket.
     */
    Iterable<StoredVersionHistory> tailHistories(
            String bucket, String prefix, String keyMarker, boolean inclusiveLowerBound) {
        String effectivePrefix = prefix == null ? "" : prefix;
        String effectiveKeyMarker = keyMarker == null ? "" : keyMarker;
        int cmp = S3ObjectKeyOrder.compare(effectiveKeyMarker, effectivePrefix);
        if (cmp >= 0 && !effectiveKeyMarker.startsWith(effectivePrefix)) {
            return List.of();
        }
        String lowerBound = cmp < 0 ? effectivePrefix : effectiveKeyMarker;
        boolean inclusive = cmp < 0 || inclusiveLowerBound;
        return historiesByCoordinate.tailMap(coordinate(bucket, lowerBound), inclusive).values();
    }

    /** Snapshot of all manifest UUIDs currently referenced by any live version entry. */
    Set<UUID> liveManifestIdsSnapshot() {
        return Set.copyOf(liveManifestReferenceCounts.keySet());
    }

    /** Returns true if {@code manifestId} is referenced by at least one live version entry. */
    boolean isManifestLive(UUID manifestId) {
        return liveManifestReferenceCounts.getOrDefault(manifestId, 0) > 0;
    }

    // ── Internal atomic persistence helpers ──

    private StoredVersion mutateHistory(
            String bucket,
            String key,
            Function<List<StoredVersion>, List<StoredVersion>> mutation) {
        ReentrantLock lock = lockFor(bucket, key);
        lock.lock();
        try {
            String coord = coordinate(bucket, key);
            StoredVersionHistory currentHistory = historiesByCoordinate.get(coord);
            List<StoredVersion> current = currentHistory == null ? List.of() : currentHistory.versions();
            List<StoredVersion> next = mutation.apply(current);
            commitMutatedHistory(bucket, key, coord, current, next);
            return next.get(0);
        } finally {
            lock.unlock();
        }
    }

    private void commitMutatedHistory(
            String bucket,
            String key,
            String coord,
            List<StoredVersion> previous,
            List<StoredVersion> next) {
        Path path = historyPath(bucket, key);
        if (next.isEmpty()) {
            DurableJson.delete(path);
            historiesByCoordinate.remove(coord);
        } else {
            StoredVersionHistory updatedHistory = new StoredVersionHistory(
                CURRENT_SCHEMA_VERSION, bucket, key, List.copyOf(next));
            DurableJson.writeAtomic(path, updatedHistory);
            historiesByCoordinate.put(coord, updatedHistory);
        }
        reconcileManifestCounts(previous, next);
    }

    private void reconcileManifestCounts(List<StoredVersion> previous, List<StoredVersion> next) {
        Map<UUID, Integer> delta = new HashMap<>();
        for (StoredVersion version : previous) {
            UUID id = version.manifestUuid();
            if (id != null) {
                delta.merge(id, -1, Integer::sum);
            }
        }
        for (StoredVersion version : next) {
            UUID id = version.manifestUuid();
            if (id != null) {
                delta.merge(id, 1, Integer::sum);
            }
        }
        for (var entry : delta.entrySet()) {
            int change = entry.getValue();
            if (change == 0) {
                continue;
            }
            liveManifestReferenceCounts.compute(entry.getKey(), (k, oldVal) -> {
                int updated = (oldVal == null ? 0 : oldVal) + change;
                return updated <= 0 ? null : updated;
            });
        }
    }

    private void incrementManifestRef(StoredVersion version) {
        UUID id = version.manifestUuid();
        if (id != null) {
            liveManifestReferenceCounts.merge(id, 1, Integer::sum);
        }
    }

    private ReentrantLock lockFor(String bucket, String key) {
        int hash = coordinate(bucket, key).hashCode();
        return locks[Math.floorMod(hash, LOCK_STRIPES)];
    }

    private Path historyPath(String bucket, String key) {
        return versionsRoot
            .resolve(encodeSegment(bucket))
            .resolve(encodeSegment(key) + ".json");
    }

    private static String encodeSegment(String raw) {
        return Base64.getUrlEncoder().withoutPadding()
            .encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    private static String coordinate(String bucket, String key) {
        return bucket + "\0" + key;
    }

    private static int compareCoordinates(String left, String right) {
        int leftSep = left.indexOf('\0');
        int rightSep = right.indexOf('\0');
        String leftBucket = leftSep < 0 ? left : left.substring(0, leftSep);
        String rightBucket = rightSep < 0 ? right : right.substring(0, rightSep);
        int bucketCmp = S3ObjectKeyOrder.compare(leftBucket, rightBucket);
        if (bucketCmp != 0) {
            return bucketCmp;
        }
        String leftKey = leftSep < 0 ? "" : left.substring(leftSep + 1);
        String rightKey = rightSep < 0 ? "" : right.substring(rightSep + 1);
        return S3ObjectKeyOrder.compare(leftKey, rightKey);
    }

    // ── Durable JSON DTOs ──

    record StoredVersionHistory(
        int schemaVersion,
        String bucket,
        String key,
        List<StoredVersion> versions
    ) {}

    record StoredVersion(
        String versionId,
        boolean deleteMarker,
        String manifestId,
        String storageEngineVersionId,
        String etag,
        long size,
        String storageClass,
        String lastModifiedIso,
        Map<String, String> userMetadata,
        Map<String, String> objectTags
    ) {
        StoredVersion {
            userMetadata = userMetadata == null ? Map.of() : Map.copyOf(userMetadata);
            objectTags = objectTags == null ? Map.of() : Map.copyOf(objectTags);
        }

        static StoredVersion objectVersion(
                String versionId,
                ManifestId manifestId,
                VersionId storageEngineVersionId,
                String etag,
                long size,
                String storageClass,
                ZonedDateTime lastModified,
                Map<String, String> userMetadata,
                Map<String, String> objectTags) {
            ZonedDateTime ts = lastModified != null ? lastModified : ZonedDateTime.now(ZoneOffset.UTC);
            return new StoredVersion(
                versionId,
                false,
                manifestId.value().toString(),
                storageEngineVersionId != null ? storageEngineVersionId.value() : versionId,
                etag == null ? "\"\"" : etag,
                size,
                (storageClass == null || storageClass.isBlank()) ? "STANDARD" : storageClass,
                ts.toInstant().toString(),
                userMetadata == null ? Map.of() : userMetadata,
                objectTags == null ? Map.of() : objectTags);
        }

        static StoredVersion deleteMarker(String versionId, ZonedDateTime lastModified) {
            ZonedDateTime ts = lastModified != null ? lastModified : ZonedDateTime.now(ZoneOffset.UTC);
            return new StoredVersion(
                versionId,
                true,
                null,
                null,
                null,
                0L,
                "STANDARD",
                ts.toInstant().toString(),
                Map.of(),
                Map.of());
        }

        static StoredVersion fromReference(
                String versionId, S3ObjectManifestReferenceStore.Reference ref) {
            return objectVersion(
                versionId,
                ref.manifestId(),
                ref.versionId(),
                ref.etag(),
                ref.size(),
                ref.storageClass(),
                ref.createdAt(),
                ref.userMetadata(),
                ref.objectTags());
        }

        StoredVersion withObjectTags(Map<String, String> newTags) {
            return new StoredVersion(
                versionId, deleteMarker, manifestId, storageEngineVersionId,
                etag, size, storageClass, lastModifiedIso, userMetadata,
                newTags == null ? Map.of() : newTags);
        }

        UUID manifestUuid() {
            return manifestId == null || manifestId.isBlank() ? null : UUID.fromString(manifestId);
        }

        ManifestId toManifestId() {
            return ManifestId.of(UUID.fromString(manifestId));
        }

        VersionId toStorageEngineVersionId() {
            return VersionId.of(storageEngineVersionId != null ? storageEngineVersionId : versionId);
        }

        ZonedDateTime lastModified() {
            return ZonedDateTime.parse(lastModifiedIso).withZoneSameInstant(ZoneOffset.UTC);
        }

        ObjectVersionEntry toDomainEntry(ObjectKey key, boolean isLatest) {
            if (deleteMarker) {
                return ObjectVersionEntry.deleteMarker(key, versionId, isLatest, lastModified());
            }
            return ObjectVersionEntry.objectVersion(
                key, versionId, isLatest, etag, size, storageClass,
                lastModified(), userMetadata, objectTags);
        }

        S3ObjectManifestReferenceStore.Reference toReference(String bucket, String key) {
            return new S3ObjectManifestReferenceStore.Reference(
                bucket,
                key,
                storageClass,
                etag,
                userMetadata,
                objectTags,
                size,
                toManifestId(),
                toStorageEngineVersionId(),
                lastModified());
        }
    }
}
