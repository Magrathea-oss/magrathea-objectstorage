package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.objectstorage.repository.storageengine.adapter.lsm.OrderedDiskReferenceIndex;
import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.S3ObjectKeyOrder;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectMetadataSearchQuery;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectMetadataSearchResult;
import com.example.magrathea.objectstore.reactive.repository.application.S3ReferenceIndexCompactionPort;
import com.example.magrathea.objectstore.reactive.repository.application.StorageObjectIntegrityException;
import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import com.example.magrathea.storageengine.domain.valueobject.VersionId;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.MonoSink;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousFileChannel;
import java.nio.channels.CompletionHandler;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.ZonedDateTime;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;

import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.WRITE;

/**
 * Internal filesystem index from S3 bucket/key to the latest storage-engine manifest.
 * This is repository-local durable state, not an external storage-engine API.
 *
 * <p>Concurrency contract: every mutation of the latest-reference record for a given
 * bucket/key is serialized through a bounded cancellation-aware reactive stripe (see
 * {@link #commitLatest}). No worker is parked while asynchronous bytes are in flight.
 * Startup reconstructs current-reference, counted-live-manifest, and committed-size snapshots;
 * each successful mutation updates them only after exact byte completion and atomic replacement.
 * A committed reference is one complete self-consistent record (manifestId + versionId + metadata
 * from a single upload). Atomic rename prevents torn runtime visibility and supports normal restart,
 * but this baseline performs no file/directory force and makes no power-loss durability claim.</p>
 */
final class S3ObjectManifestReferenceStore implements AutoCloseable {

    private static final String SCHEMA_VERSION_PROPERTY = "reference.schemaVersion";
    private static final int INLINE_SCHEMA_VERSION = 2;
    private static final int CURRENT_SCHEMA_VERSION = 1;
    private static final int LEGACY_SCHEMA_VERSION = 0;
    private static final String INLINE_PAYLOAD_MARKER = "\n---MAGRATHEA-INLINE-V2---\n";
    private static final byte[] INLINE_PAYLOAD_MARKER_BYTES =
        INLINE_PAYLOAD_MARKER.getBytes(StandardCharsets.US_ASCII);
    private static final String LATEST_MARKER = "true";
    private static final String TEMP_MARKER = ".tmp.";
    private static final Comparator<String> INDEX_KEY_ORDER =
        S3ObjectManifestReferenceStore::compareIndexKeys;

    private static final String LSM_PRIMARY_DIR = ".lsm-primary";
    private static final String LSM_SECONDARY_DIR = ".lsm-secondary";

    private final Path referencesRoot;
    private final boolean lsmOnlyAuthoritative;
    private final OrderedDiskReferenceMap currentReferences;
    private final SecondaryObjectMetadataIndex secondaryMetadataIndex;
    private final ConcurrentHashMap<UUID, Integer> liveManifestReferenceCounts;
    private final OrderedDiskReferenceMap.BoundedCommittedSizeMap committedSizesByKey;
    private final ConcurrentHashMap<String, Integer>
        committedBucketReferenceCounts;
    private final AtomicReference<String> capacityAuditEpoch =
        new AtomicReference<>(UUID.randomUUID().toString());
    private final AtomicInteger activeLogicalMutations = new AtomicInteger();
    private final AtomicLong completedLogicalMutationGeneration = new AtomicLong();
    private final BoundedReactiveStripedLease mutationLeases;
    private final ReferencePublication publication;
    private final ReferenceChannelFactory channelFactory;

    S3ObjectManifestReferenceStore(Path referencesRoot) {
        this(referencesRoot, ReferencePublication.atomicVisibility());
    }

    S3ObjectManifestReferenceStore(
            Path referencesRoot,
            OrderedDiskReferenceIndex.Config lsmConfig,
            boolean lsmOnlyAuthoritative) {
        this(referencesRoot,
            ReferencePublication.atomicVisibility(),
            S3ObjectManifestReferenceStore::openAsynchronousReferenceChannel,
            new BoundedReactiveStripedLease(),
            lsmConfig,
            lsmOnlyAuthoritative);
    }

    S3ObjectManifestReferenceStore(
            Path referencesRoot, ExecutorService asyncFileExecutor) {
        this(referencesRoot, ReferencePublication.atomicVisibility(),
            path -> openAsynchronousReferenceChannel(path, asyncFileExecutor),
            new BoundedReactiveStripedLease());
    }

    S3ObjectManifestReferenceStore(
            Path referencesRoot, ReferencePublication publication) {
        this(referencesRoot, publication,
            S3ObjectManifestReferenceStore::openAsynchronousReferenceChannel,
            new BoundedReactiveStripedLease());
    }

    S3ObjectManifestReferenceStore(
            Path referencesRoot,
            ReferencePublication publication,
            ReferenceChannelFactory channelFactory,
            BoundedReactiveStripedLease mutationLeases) {
        this(referencesRoot, publication, channelFactory, mutationLeases,
            OrderedDiskReferenceIndex.Config.defaults(), false);
    }

    S3ObjectManifestReferenceStore(
            Path referencesRoot,
            ReferencePublication publication,
            ReferenceChannelFactory channelFactory,
            BoundedReactiveStripedLease mutationLeases,
            OrderedDiskReferenceIndex.Config lsmConfig,
            boolean lsmOnlyAuthoritative) {
        this.referencesRoot = java.util.Objects.requireNonNull(
            referencesRoot, "referencesRoot must not be null");
        this.publication = java.util.Objects.requireNonNull(
            publication, "publication must not be null");
        this.channelFactory = java.util.Objects.requireNonNull(
            channelFactory, "channelFactory must not be null");
        this.mutationLeases = java.util.Objects.requireNonNull(
            mutationLeases, "mutationLeases must not be null");
        this.lsmOnlyAuthoritative = lsmOnlyAuthoritative;
        OrderedDiskReferenceIndex.Config effectiveConfig = lsmConfig == null
            ? OrderedDiskReferenceIndex.Config.defaults() : lsmConfig;
        try {
            publication.createDirectories(referencesRoot);
            this.currentReferences = new OrderedDiskReferenceMap(
                referencesRoot.resolve(LSM_PRIMARY_DIR), effectiveConfig);
            this.secondaryMetadataIndex = new SecondaryObjectMetadataIndex(
                referencesRoot.resolve(LSM_SECONDARY_DIR), effectiveConfig);
            this.liveManifestReferenceCounts = new ConcurrentHashMap<>();
            this.committedSizesByKey = new OrderedDiskReferenceMap.BoundedCommittedSizeMap(
                this.currentReferences);
            this.committedBucketReferenceCounts = new ConcurrentHashMap<>();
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
     * <p>A bounded cancellation-aware reactive lease serializes the complete operation without
     * parking a worker while asynchronous bytes are in flight. The current value comes from the
     * startup-reconstructed process snapshot, so a normal commit does not reread the reference
     * file. Exact byte completion and atomic replacement precede publication into that snapshot.</p>
     */
    Mono<Void> commitLatest(String bucket, String key,
                            UnaryOperator<Optional<Reference>> mutation) {
        String coordinate = indexKey(bucket, key);
        return mutationLeases.<Void>withLease(coordinate, () -> Mono.defer(() -> {
            Optional<Reference> current = Optional.ofNullable(
                currentReferences.get(coordinate));
            Optional<Reference> next = java.util.Objects.requireNonNull(
                mutation.apply(current), "reference mutation must not return null");
            if (next.equals(current)) {
                return Mono.<Void>empty();
            }

            Mono<Void> persisted;
            if (lsmOnlyAuthoritative && next.map(r -> !r.inline()).orElse(true)) {
                persisted = Mono.empty();
            } else if (next.isEmpty()) {
                persisted = deleteReferenceFile(bucket, key);
            } else {
                Reference nextRef = next.orElseThrow();
                if (nextRef.inline()
                        && current.isPresent()
                        && current.get().inline()
                        && current.get().manifestId().equals(nextRef.manifestId())) {
                    persisted = readVerifiedInlinePayload(bucket, key, current.get())
                        .flatMap(existingPayload -> writeReferenceBytes(
                            nextRef, buildInlineFileBytes(nextRef, existingPayload)));
                } else {
                    persisted = writeReference(nextRef);
                }
            }
            return persisted
                .then(Mono.<Void>fromRunnable(() -> updateLiveManifestIndex(current, next)))
                .onErrorResume(DurableCommitUncertainException.class, uncertain ->
                    readReferenceFromDisk(bucket, key).flatMap(observed -> {
                        // The namespace mutation may already be visible. Reconcile the process
                        // snapshots before propagating uncertainty so cleanup cannot retire it.
                        updateLiveManifestIndex(current, observed);
                        return Mono.<Void>error(uncertain.withReplacementVisible(
                            observed.equals(next)));
                    }));
        }));
    }

    Mono<Optional<Reference>> find(String bucket, String key) {
        return Mono.fromSupplier(() -> Optional.ofNullable(
            currentReferences.get(indexKey(bucket, key))));
    }

    Flux<Reference> findByBucket(String bucket) {
        return Flux.using(
            () -> currentReferences.openCursor(indexKey(bucket, ""), true),
            cursor -> Flux.generate(sink -> {
                if (!cursor.hasNext()) {
                    sink.complete();
                    return;
                }
                Reference reference = ReferenceBinaryCodec.decode(cursor.next().value());
                if (!reference.bucket().equals(bucket)) {
                    sink.complete();
                    return;
                }
                sink.next(reference);
            }),
            OrderedDiskReferenceIndex.Cursor::close);
    }

    /** Returns one bounded page and the number of index entries inspected to produce it. */
    BucketListingPage findByBucketPage(
            String bucket,
            String prefix,
            String afterExclusive,
            int limit,
            List<String> excludedKeyPrefixes) {
        if (limit <= 0) {
            throw new IllegalArgumentException("object reference page limit must be positive");
        }
        java.util.Objects.requireNonNull(bucket, "bucket must not be null");
        java.util.Objects.requireNonNull(prefix, "prefix must not be null");
        java.util.Objects.requireNonNull(afterExclusive, "afterExclusive must not be null");
        List<String> excluded = List.copyOf(excludedKeyPrefixes);
        if (excluded.contains("") || excluded.stream().anyMatch(prefix::startsWith)) {
            return new BucketListingPage(List.of(), 0);
        }

        int cursorToPrefix = S3ObjectKeyOrder.compare(afterExclusive, prefix);
        if (cursorToPrefix >= 0 && !afterExclusive.startsWith(prefix)) {
            return new BucketListingPage(List.of(), 0);
        }
        boolean prefixIsLowerBound = cursorToPrefix < 0;
        String lowerBound = prefixIsLowerBound ? prefix : afterExclusive;
        var page = new java.util.ArrayList<Reference>(Math.min(limit, 256));
        int examined = 0;
        try (OrderedDiskReferenceIndex.Cursor cursor = currentReferences.openCursor(
                indexKey(bucket, lowerBound), prefixIsLowerBound)) {
            while (cursor.hasNext() && page.size() < limit) {
                Reference reference = ReferenceBinaryCodec.decode(cursor.next().value());
                examined++;
                if (!reference.bucket().equals(bucket)) {
                    break;
                }
                String key = reference.key();
                if (!key.startsWith(prefix)) {
                    break;
                }
                if (S3ObjectKeyOrder.compare(key, afterExclusive) <= 0) {
                    continue;
                }
                String excludedPrefix = excluded.stream()
                    .filter(key::startsWith)
                    .findFirst()
                    .orElse(null);
                if (excludedPrefix != null) {
                    String successor = S3ObjectKeyOrder.prefixSuccessor(excludedPrefix);
                    if (successor != null) {
                        cursor.seekTo(
                            ReferenceBinaryCodec.encodeKeyString(indexKey(bucket, successor)),
                            true);
                    }
                    continue;
                }
                page.add(reference);
            }
        }
        return new BucketListingPage(page, examined);
    }

    LifecyclePage findLifecyclePageAfter(
            Optional<CapacityAuditCoordinate> afterExclusive, int limit) {
        if (limit <= 0) {
            throw new IllegalArgumentException("lifecycle reference page limit must be positive");
        }
        String startKey = afterExclusive
            .map(coordinate -> indexKey(coordinate.bucket(), coordinate.objectKey()))
            .orElse("");
        boolean inclusive = afterExclusive.isEmpty();
        var candidates = new java.util.ArrayList<Reference>(limit);
        boolean hasMore;
        try (OrderedDiskReferenceIndex.Cursor cursor =
                currentReferences.openCursor(startKey, inclusive)) {
            while (cursor.hasNext() && candidates.size() < limit) {
                candidates.add(ReferenceBinaryCodec.decode(cursor.next().value()));
            }
            hasMore = cursor.hasNext();
        }
        return new LifecyclePage(candidates, hasMore);
    }

    boolean isManifestLive(UUID manifestId) {
        return liveManifestReferenceCounts.containsKey(manifestId);
    }

    Set<UUID> liveManifestIdsSnapshot() {
        return Set.copyOf(liveManifestReferenceCounts.keySet());
    }

    Set<UUID> liveManifestIdsBlocking() {
        return Set.copyOf(scanReferenceIndex().liveManifestCounts().keySet());
    }

    long committedSize(String bucket, String key) {
        return committedSizesByKey.getOrDefault(indexKey(bucket, key), 0L);
    }

    /** Returns the current logical-reference identity without reading a reference record. */
    CapacityAuditIdentity currentCapacityAuditIdentity() {
        String epochBefore = capacityAuditEpoch.get();
        long generationBefore = completedLogicalMutationGeneration.get();
        int activeBefore = activeLogicalMutations.get();
        int activeAfter = activeLogicalMutations.get();
        long generationAfter = completedLogicalMutationGeneration.get();
        String epochAfter = capacityAuditEpoch.get();
        return new CapacityAuditIdentity(
            epochBefore,
            generationBefore,
            activeBefore == 0
                && activeAfter == 0
                && generationBefore == generationAfter
                && epochBefore.equals(epochAfter));
    }

    /** Performs one hash-index lookup for a bucket's committed reference membership. */
    CapacityAuditBucketPresence capacityAuditBucketPresence(String bucket) {
        if (bucket == null || bucket.isBlank()) {
            throw new IllegalArgumentException(
                "capacity audit bucket must not be blank");
        }
        String epochBefore = capacityAuditEpoch.get();
        long generationBefore = completedLogicalMutationGeneration.get();
        int activeBefore = activeLogicalMutations.get();
        boolean referenced = committedBucketReferenceCounts.containsKey(bucket);
        int activeAfter = activeLogicalMutations.get();
        long generationAfter = completedLogicalMutationGeneration.get();
        String epochAfter = capacityAuditEpoch.get();
        boolean stable = activeBefore == 0
            && activeAfter == 0
            && generationBefore == generationAfter
            && epochBefore.equals(epochAfter);
        return new CapacityAuditBucketPresence(
            epochBefore, generationBefore, referenced, stable);
    }

    /** Returns one stable-at-a-point bounded page for referenced-bucket capacity observation. */
    CapacityAuditPage findCapacityAuditPageAfter(
            Optional<CapacityAuditCoordinate> afterExclusive,
            long maximumRecords) {
        if (maximumRecords <= 0) {
            throw new IllegalArgumentException(
                "capacity audit maximumRecords must be positive");
        }
        String epochBefore = capacityAuditEpoch.get();
        long generationBefore = completedLogicalMutationGeneration.get();
        int activeBefore = activeLogicalMutations.get();
        String startKey = afterExclusive
            .map(after -> indexKey(after.bucket(), after.objectKey()))
            .orElse("");
        boolean inclusive = afterExclusive.isEmpty();
        var records = new java.util.ArrayList<CapacityAuditLength>(
            (int) Math.min(maximumRecords, 256L));
        try (OrderedDiskReferenceIndex.Cursor cursor =
                currentReferences.openCursor(startKey, inclusive)) {
            while (cursor.hasNext() && records.size() < maximumRecords) {
                Reference reference = ReferenceBinaryCodec.decode(cursor.next().value());
                records.add(new CapacityAuditLength(
                    new CapacityAuditCoordinate(reference.bucket(), reference.key()),
                    reference.size()));
            }
        }
        int activeAfter = activeLogicalMutations.get();
        long generationAfter = completedLogicalMutationGeneration.get();
        String epochAfter = capacityAuditEpoch.get();
        boolean stable = activeBefore == 0
            && activeAfter == 0
            && generationBefore == generationAfter
            && epochBefore.equals(epochAfter);
        return new CapacityAuditPage(
            epochBefore, generationBefore, List.copyOf(records), stable);
    }

    /** Test/restart hook used only after request processing has been drained. */
    void reloadFromDisk() {
        try {
            rebuildLiveManifestIndex();
        } catch (IOException failure) {
            throw new UncheckedIOException(
                "Failed to reload S3 object references", failure);
        }
    }

    private void rebuildLiveManifestIndex() throws IOException {
        if (lsmOnlyAuthoritative && currentReferences.primaryIndex().hasPersistedState()) {
            liveManifestReferenceCounts.clear();
            committedSizesByKey.clear();
            committedBucketReferenceCounts.clear();
            try (OrderedDiskReferenceIndex.Cursor cursor = currentReferences.openCursor("", true)) {
                while (cursor.hasNext()) {
                    Reference ref = ReferenceBinaryCodec.decode(cursor.next().value());
                    committedBucketReferenceCounts.merge(ref.bucket(), 1, Integer::sum);
                    if (!ref.inline()) {
                        liveManifestReferenceCounts.merge(ref.manifestId().value(), 1, Integer::sum);
                    }
                }
            }
            capacityAuditEpoch.set(UUID.randomUUID().toString());
            completedLogicalMutationGeneration.set(0);
            activeLogicalMutations.set(0);
            return;
        }
        ReferenceIndexSnapshot snapshot = scanReferenceIndex();
        currentReferences.clear();
        currentReferences.putAll(snapshot.references());
        secondaryMetadataIndex.clearAll();
        rebuildSecondaryIndexFromReferences(snapshot.references());
        liveManifestReferenceCounts.clear();
        liveManifestReferenceCounts.putAll(snapshot.liveManifestCounts());
        committedSizesByKey.clear();
        committedSizesByKey.putAll(snapshot.committedSizes());
        committedBucketReferenceCounts.clear();
        committedBucketReferenceCounts.putAll(
            snapshot.committedBucketReferenceCounts());
        capacityAuditEpoch.set(UUID.randomUUID().toString());
        completedLogicalMutationGeneration.set(0);
        activeLogicalMutations.set(0);
    }

    private void rebuildSecondaryIndexFromReferences(Map<String, Reference> references) {
        if (references.isEmpty()) {
            return;
        }
        List<OrderedDiskReferenceIndex.BatchMutation> batch = new java.util.ArrayList<>(4096);
        for (Reference ref : references.values()) {
            SecondaryObjectMetadataIndex.appendMutations(batch, ref, false);
            if (batch.size() >= 4096) {
                secondaryMetadataIndex.rawIndex().writeBatch(batch);
                batch.clear();
            }
        }
        if (!batch.isEmpty()) {
            secondaryMetadataIndex.rawIndex().writeBatch(batch);
        }
    }

    private ReferenceIndexSnapshot scanReferenceIndex() {
        if (!Files.isDirectory(referencesRoot)) {
            return ReferenceIndexSnapshot.empty();
        }
        Map<String, Reference> references = new java.util.HashMap<>();
        Map<UUID, Integer> live = new java.util.HashMap<>();
        Map<String, Long> sizes = new java.util.HashMap<>();
        Map<String, Integer> bucketCounts = new java.util.HashMap<>();
        try {
            Files.walkFileTree(referencesRoot, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
                    Path name = dir.getFileName();
                    if (name != null) {
                        String n = name.toString();
                        if (LSM_PRIMARY_DIR.equals(n) || LSM_SECONDARY_DIR.equals(n)) {
                            return FileVisitResult.SKIP_SUBTREE;
                        }
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFile(Path path, BasicFileAttributes attributes)
                        throws IOException {
                    if (!path.getFileName().toString().endsWith(".properties")) {
                        return FileVisitResult.CONTINUE;
                    }
                    Reference reference = deserializeFileBytes(Files.readAllBytes(path));
                    String coordinate = indexKey(reference.bucket(), reference.key());
                    Reference duplicate = references.putIfAbsent(coordinate, reference);
                    if (duplicate != null) {
                        throw new IOException(
                            "Duplicate latest-reference coordinate: " + coordinate);
                    }
                    if (!reference.inline()) {
                        live.merge(reference.manifestId().value(), 1, Integer::sum);
                    }
                    sizes.put(coordinate, reference.size());
                    bucketCounts.merge(reference.bucket(), 1, Integer::sum);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFileFailed(Path path, IOException failure)
                        throws IOException {
                    if (failure instanceof NoSuchFileException
                            && path.getFileName().toString().contains(TEMP_MARKER)) {
                        return FileVisitResult.CONTINUE;
                    }
                    throw failure;
                }
            });
            return new ReferenceIndexSnapshot(
                Map.copyOf(references), Map.copyOf(live), Map.copyOf(sizes),
                Map.copyOf(bucketCounts));
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to list S3 object references", error);
        }
    }

    private void updateLiveManifestIndex(Optional<Reference> current,
                                         Optional<Reference> next) {
        Reference coordinateSource = current.or(() -> next).orElse(null);
        if (coordinateSource == null) {
            return;
        }
        boolean logicalCapacityChanged = logicalCapacityChanged(current, next);
        if (logicalCapacityChanged) {
            activeLogicalMutations.incrementAndGet();
        }
        try {
            String coordinate = indexKey(
                coordinateSource.bucket(), coordinateSource.key());
            if (next.isEmpty()) {
                currentReferences.remove(coordinate);
                committedSizesByKey.remove(coordinate);
            } else {
                Reference committed = next.orElseThrow();
                currentReferences.put(coordinate, committed);
                committedSizesByKey.put(coordinate, committed.size());
            }
            secondaryMetadataIndex.update(current, next);
            updateCommittedBucketReferenceCounts(current, next);

            UUID currentId = current
                .filter(reference -> !reference.inline())
                .map(reference -> reference.manifestId().value()).orElse(null);
            UUID nextId = next
                .filter(reference -> !reference.inline())
                .map(reference -> reference.manifestId().value()).orElse(null);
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
        } finally {
            if (logicalCapacityChanged) {
                completedLogicalMutationGeneration.incrementAndGet();
                activeLogicalMutations.decrementAndGet();
            }
        }
    }

    private void updateCommittedBucketReferenceCounts(
            Optional<Reference> current, Optional<Reference> next) {
        String currentBucket = current.map(Reference::bucket).orElse(null);
        String nextBucket = next.map(Reference::bucket).orElse(null);
        if (java.util.Objects.equals(currentBucket, nextBucket)) {
            return;
        }
        if (currentBucket != null) {
            committedBucketReferenceCounts.computeIfPresent(
                currentBucket, (ignored, count) -> count > 1 ? count - 1 : null);
        }
        if (nextBucket != null) {
            committedBucketReferenceCounts.merge(nextBucket, 1, Integer::sum);
        }
    }

    private static boolean logicalCapacityChanged(
            Optional<Reference> current, Optional<Reference> next) {
        if (current.isEmpty() || next.isEmpty()) {
            return !current.equals(next);
        }
        Reference before = current.orElseThrow();
        Reference after = next.orElseThrow();
        return before.size() != after.size()
            || !before.bucket().equals(after.bucket())
            || !before.key().equals(after.key());
    }

    Mono<Void> delete(String bucket, String key) {
        return commitLatest(bucket, key, current -> Optional.empty());
    }

    private Mono<Void> deleteReferenceFile(String bucket, String key) {
        Path path = referencePath(bucket, key);
        return Mono.fromRunnable(() -> {
            try {
                publication.delete(path);
            } catch (IOException failure) {
                throw new UncheckedIOException(
                    "Failed to delete S3 object reference", failure);
            }
        }).subscribeOn(Schedulers.boundedElastic()).then();
    }

    private Mono<Optional<Reference>> readReferenceFromDisk(String bucket, String key) {
        return Mono.fromCallable(() -> readReferenceFile(bucket, key));
    }

    /**
     * Atomically commits an inline-packed latest reference (metadata header + raw binary payload
     * in one single atomic file replacement, eliminating separate chunk, checksum sidecar, and
     * manifest files for small {@code PLAIN} objects).
     */
    Mono<Void> commitLatestInline(
            String bucket,
            String key,
            byte[] inlinePayload,
            UnaryOperator<Optional<Reference>> mutation) {
        byte[] safePayload = inlinePayload == null ? new byte[0] : inlinePayload;
        String coordinate = indexKey(bucket, key);
        return mutationLeases.<Void>withLease(coordinate, () -> Mono.defer(() -> {
            Optional<Reference> current = Optional.ofNullable(currentReferences.get(coordinate));
            Optional<Reference> next = java.util.Objects.requireNonNull(
                mutation.apply(current), "reference mutation must not return null");
            if (next.isEmpty()) {
                return Mono.empty();
            }
            Reference nextRef = next.orElseThrow();
            byte[] fileBytes = buildInlineFileBytes(nextRef, safePayload);
            return writeReferenceBytes(nextRef, fileBytes)
                .then(Mono.<Void>fromRunnable(() -> updateLiveManifestIndex(current, next)));
        }));
    }

    Mono<byte[]> readVerifiedInlinePayload(String bucket, String key, Reference expected) {
        return Mono.fromCallable(() -> readInlinePayloadFromFile(referencePath(bucket, key), expected))
            .subscribeOn(Schedulers.boundedElastic());
    }

    private byte[] buildInlineFileBytes(Reference reference, byte[] payload) {
        byte[] header = serialize(reference).getBytes(StandardCharsets.UTF_8);
        byte[] combined = new byte[header.length + INLINE_PAYLOAD_MARKER_BYTES.length + payload.length];
        System.arraycopy(header, 0, combined, 0, header.length);
        System.arraycopy(INLINE_PAYLOAD_MARKER_BYTES, 0, combined, header.length, INLINE_PAYLOAD_MARKER_BYTES.length);
        System.arraycopy(payload, 0, combined, header.length + INLINE_PAYLOAD_MARKER_BYTES.length, payload.length);
        return combined;
    }

    private static byte[] readInlinePayloadFromFile(Path path, Reference expected) throws IOException {
        byte[] raw = Files.readAllBytes(path);
        int markerPos = indexOfMarker(raw, INLINE_PAYLOAD_MARKER_BYTES);
        if (markerPos < 0) {
            throw new StorageObjectIntegrityException(
                "Inline object payload framing is missing for " + expected.bucket() + "/" + expected.key(),
                null);
        }
        int payloadStart = markerPos + INLINE_PAYLOAD_MARKER_BYTES.length;
        int payloadLen = raw.length - payloadStart;
        if (payloadLen != expected.size()) {
            throw new StorageObjectIntegrityException(
                "Inline object payload length mismatch for " + expected.bucket() + "/" + expected.key()
                    + ": expected " + expected.size() + " but found " + payloadLen,
                null);
        }
        byte[] payload = java.util.Arrays.copyOfRange(raw, payloadStart, raw.length);
        if (expected.inlineSha256() != null && !expected.inlineSha256().isBlank()) {
            String actualSha = sha256Hex(payload);
            if (!actualSha.equalsIgnoreCase(expected.inlineSha256())) {
                throw new StorageObjectIntegrityException(
                    "Inline object SHA-256 mismatch for " + expected.bucket() + "/" + expected.key(),
                    null);
            }
        }
        return payload;
    }

    private static final ThreadLocal<java.security.MessageDigest> THREAD_LOCAL_SHA256 =
        ThreadLocal.withInitial(() -> {
            try {
                return java.security.MessageDigest.getInstance("SHA-256");
            } catch (java.security.NoSuchAlgorithmException e) {
                throw new IllegalStateException("SHA-256 unavailable", e);
            }
        });

    private static String sha256Hex(byte[] bytes) {
        java.security.MessageDigest digest = THREAD_LOCAL_SHA256.get();
        digest.reset();
        return java.util.HexFormat.of().formatHex(digest.digest(bytes));
    }

    private static int indexOfMarker(byte[] haystack, byte[] needle) {
        int limit = haystack.length - needle.length;
        outer:
        for (int i = 0; i <= limit; i++) {
            if (haystack[i] != needle[0]) {
                continue;
            }
            for (int j = 1; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return i;
        }
        return -1;
    }

    /**
     * Writes one complete deterministic reference asynchronously and atomically replaces its
     * visible name. This is runtime atomic visibility and normal-restart behavior, not a
     * stable-media or power-loss durability claim.
     */
    private Mono<Void> writeReference(Reference reference) {
        return writeReferenceBytes(reference, serialize(reference).getBytes(StandardCharsets.UTF_8));
    }

    private Mono<Void> writeReferenceBytes(Reference reference, byte[] content) {
        Path target = referencePath(reference.bucket(), reference.key());
        return Mono.usingWhen(
                prepareReferenceWrite(target),
                pending -> writeTemporaryReference(pending.temporary(), content)
                    .flatMap(written -> {
                        if (written != content.length) {
                            return Mono.<Void>error(new IllegalStateException(
                                "Temporary latest-reference length mismatch before publication"));
                        }
                        return Mono.<Void>fromRunnable(() -> {
                            try {
                                publication.atomicReplace(
                                    pending.temporary(), pending.target());
                                pending.markPublished();
                            } catch (IOException failure) {
                                throw new UncheckedIOException(
                                    "Failed to publish S3 object reference", failure);
                            }
                        });
                    }),
                this::cleanupPendingReference,
                (pending, ignored) -> cleanupPendingReference(pending),
                this::cleanupPendingReference)
            .onErrorMap(IOException.class, failure -> new UncheckedIOException(
                "Failed to save S3 object reference", failure));
    }

    private Mono<PendingReferenceWrite> prepareReferenceWrite(Path target) {
        return Mono.fromCallable(() -> {
            publication.createDirectories(target.getParent());
            Path temporary = target.resolveSibling(
                target.getFileName() + TEMP_MARKER + UUID.randomUUID());
            return new PendingReferenceWrite(temporary, target);
        });
    }

    private Mono<Void> cleanupPendingReference(PendingReferenceWrite pending) {
        if (pending.published()) {
            return Mono.empty();
        }
        return Mono.<Void>fromRunnable(() -> {
            try {
                publication.delete(pending.temporary());
            } catch (IOException failure) {
                throw new UncheckedIOException(
                    "Failed to clean unpublished S3 object reference", failure);
            }
        }).onErrorResume(ignored -> Mono.empty());
    }

    Mono<Long> writeTemporaryReference(Path path, byte[] content) {
        return Mono.usingWhen(
            Mono.fromCallable(() -> channelFactory.open(path)),
            channel -> Mono.create(sink -> {
                AsynchronousReferenceWriter writer = new AsynchronousReferenceWriter(
                    channel, ByteBuffer.wrap(content), sink);
                sink.onCancel(writer::cancel);
                writer.start();
            }),
            S3ObjectManifestReferenceStore::closeAsynchronousReferenceChannel,
            (channel, ignored) -> closeAsynchronousReferenceChannel(channel),
            S3ObjectManifestReferenceStore::closeAsynchronousReferenceChannel);
    }

    private static AsynchronousFileChannel openAsynchronousReferenceChannel(
            Path path) {
        try {
            return AsynchronousFileChannel.open(path, CREATE_NEW, WRITE);
        } catch (IOException failure) {
            throw new UncheckedIOException(
                "Cannot open asynchronous latest-reference target", failure);
        }
    }

    private static AsynchronousFileChannel openAsynchronousReferenceChannel(
            Path path, ExecutorService asyncFileExecutor) {
        try {
            return AsynchronousFileChannel.open(
                path, Set.of(CREATE_NEW, WRITE),
                java.util.Objects.requireNonNull(
                    asyncFileExecutor, "asyncFileExecutor must not be null"));
        } catch (IOException failure) {
            throw new UncheckedIOException(
                "Cannot open asynchronous latest-reference target", failure);
        }
    }

    private static Mono<Void> closeAsynchronousReferenceChannel(
            AsynchronousFileChannel channel) {
        return Mono.fromRunnable(() -> {
            try {
                channel.close();
            } catch (IOException failure) {
                throw new UncheckedIOException(
                    "Cannot close asynchronous latest-reference channel", failure);
            }
        });
    }

    private Optional<Reference> readReferenceFile(String bucket, String key) {
        Path path = referencePath(bucket, key);
        if (!Files.exists(path)) {
            return Optional.empty();
        }
        try {
            return Optional.of(deserializeFileBytes(Files.readAllBytes(path)));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read S3 object reference", e);
        }
    }

    private Reference deserializeFileBytes(byte[] raw) {
        int markerPos = indexOfMarker(raw, INLINE_PAYLOAD_MARKER_BYTES);
        int headerLen = markerPos >= 0 ? markerPos : raw.length;
        return deserialize(new String(raw, 0, headerLen, StandardCharsets.UTF_8));
    }

    private String serialize(Reference reference) {
        Properties properties = new Properties();
        properties.setProperty(
            SCHEMA_VERSION_PROPERTY,
            Integer.toString(reference.inline() ? INLINE_SCHEMA_VERSION : CURRENT_SCHEMA_VERSION));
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
        if (reference.inline()) {
            properties.setProperty("reference.inline", "true");
            if (reference.inlineSha256() != null) {
                properties.setProperty("reference.inlineSha256", reference.inlineSha256());
            }
        }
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

        return DeterministicProperties.serialize(properties);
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
        if (schemaVersion != LEGACY_SCHEMA_VERSION
                && schemaVersion != CURRENT_SCHEMA_VERSION
                && schemaVersion != INLINE_SCHEMA_VERSION) {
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

        boolean inline = schemaVersion == INLINE_SCHEMA_VERSION
            || Boolean.parseBoolean(properties.getProperty("reference.inline", "false"));
        String inlineSha256 = properties.getProperty("reference.inlineSha256");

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
            ZonedDateTime.parse(required(properties, "createdAt")),
            inline,
            inlineSha256);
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

    private static int compareIndexKeys(String left, String right) {
        int leftSeparator = left.indexOf('\u0000');
        int rightSeparator = right.indexOf('\u0000');
        if (leftSeparator < 0 || rightSeparator < 0) {
            return S3ObjectKeyOrder.compare(left, right);
        }
        int bucketOrder = S3ObjectKeyOrder.compare(
            left.substring(0, leftSeparator), right.substring(0, rightSeparator));
        if (bucketOrder != 0) {
            return bucketOrder;
        }
        return S3ObjectKeyOrder.compare(
            left.substring(leftSeparator + 1), right.substring(rightSeparator + 1));
    }

    private static String indexKey(String bucket, String key) {
        return bucket + "\u0000" + key;
    }

    record CapacityAuditCoordinate(String bucket, String objectKey) {
        CapacityAuditCoordinate {
            if (bucket == null || bucket.isBlank()
                    || objectKey == null || objectKey.isBlank()) {
                throw new IllegalArgumentException(
                    "capacity audit coordinate must be complete");
            }
        }
    }

    record CapacityAuditLength(CapacityAuditCoordinate coordinate, long length) {
        CapacityAuditLength {
            java.util.Objects.requireNonNull(
                coordinate, "capacity audit coordinate must not be null");
            if (length < 0) {
                throw new IllegalArgumentException(
                    "capacity audit length must be non-negative");
            }
        }
    }

    record CapacityAuditBucketPresence(
            String processEpoch,
            long generation,
            boolean referenced,
            boolean stable) {
        CapacityAuditBucketPresence {
            if (processEpoch == null || processEpoch.isBlank()
                    || generation < 0) {
                throw new IllegalArgumentException(
                    "capacity audit bucket presence identity is invalid");
            }
        }
    }

    record CapacityAuditIdentity(
            String processEpoch, long generation, boolean stable) {
        CapacityAuditIdentity {
            if (processEpoch == null || processEpoch.isBlank()
                    || generation < 0) {
                throw new IllegalArgumentException(
                    "capacity audit identity is invalid");
            }
        }
    }

    record LifecyclePage(List<Reference> candidates, boolean hasMore) {
        LifecyclePage {
            candidates = List.copyOf(candidates);
        }
    }

    record CapacityAuditPage(
            String processEpoch,
            long generation,
            List<CapacityAuditLength> records,
            boolean stable) {
        CapacityAuditPage {
            if (processEpoch == null || processEpoch.isBlank()
                    || generation < 0) {
                throw new IllegalArgumentException(
                    "capacity audit page identity is invalid");
            }
            records = List.copyOf(records);
        }
    }

    private record ReferenceIndexSnapshot(
        Map<String, Reference> references,
        Map<UUID, Integer> liveManifestCounts,
        Map<String, Long> committedSizes,
        Map<String, Integer> committedBucketReferenceCounts) {

        private static ReferenceIndexSnapshot empty() {
            return new ReferenceIndexSnapshot(
                Map.of(), Map.of(), Map.of(), Map.of());
        }
    }

    private static final class PendingReferenceWrite {
        private final Path temporary;
        private final Path target;
        private final AtomicBoolean published = new AtomicBoolean();

        private PendingReferenceWrite(Path temporary, Path target) {
            this.temporary = temporary;
            this.target = target;
        }

        private Path temporary() {
            return temporary;
        }

        private Path target() {
            return target;
        }

        private boolean published() {
            return published.get();
        }

        private void markPublished() {
            published.set(true);
        }
    }

    @FunctionalInterface
    interface ReferenceChannelFactory {
        AsynchronousFileChannel open(Path path);
    }

    interface ReferencePublication {
        void createDirectories(Path directory) throws IOException;

        void atomicReplace(Path temporary, Path target) throws IOException;

        boolean delete(Path path) throws IOException;

        static ReferencePublication atomicVisibility() {
            return new ReferencePublication() {
                @Override
                public void createDirectories(Path directory) throws IOException {
                    Files.createDirectories(directory);
                }

                @Override
                public void atomicReplace(Path temporary, Path target)
                        throws IOException {
                    Path temporaryParent = temporary.toAbsolutePath().normalize().getParent();
                    Path targetParent = target.toAbsolutePath().normalize().getParent();
                    if (temporaryParent == null || !temporaryParent.equals(targetParent)) {
                        throw new IOException(
                            "Latest-reference atomic replacement requires one directory");
                    }
                    Files.move(temporary, target,
                        StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
                }

                @Override
                public boolean delete(Path path) throws IOException {
                    return Files.deleteIfExists(path);
                }
            };
        }
    }

    private static final class AsynchronousReferenceWriter
            implements CompletionHandler<Integer, Void> {

        private final AsynchronousFileChannel channel;
        private final ByteBuffer content;
        private final MonoSink<Long> sink;
        private final AtomicBoolean terminal = new AtomicBoolean();
        private long position;

        private AsynchronousReferenceWriter(
                AsynchronousFileChannel channel,
                ByteBuffer content,
                MonoSink<Long> sink) {
            this.channel = channel;
            this.content = content;
            this.sink = sink;
        }

        private void start() {
            writeNext();
        }

        private void cancel() {
            terminal.set(true);
        }

        private void writeNext() {
            if (terminal.get()) {
                return;
            }
            try {
                channel.write(content, position, null, this);
            } catch (RuntimeException failure) {
                failed(failure, null);
            }
        }

        @Override
        public void completed(Integer written, Void ignored) {
            if (terminal.get()) {
                return;
            }
            if (written < 0) {
                failed(new IOException(
                    "Asynchronous latest-reference write ended before byte completion"), null);
                return;
            }
            position += written;
            if (content.hasRemaining()) {
                writeNext();
            } else if (terminal.compareAndSet(false, true)) {
                sink.success(position);
            }
        }

        @Override
        public void failed(Throwable failure, Void ignored) {
            if (terminal.compareAndSet(false, true)) {
                sink.error(failure);
            }
        }
    }

    /**
     * Batch-commits a list of references directly into the primary and secondary LSM indexes in
     * {@code O(1)} heap memory (without writing individual {@code .properties} files), enabling
     * high-density million-key indexing and instant secondary metadata queries.
     */
    void putBatchLsmAuthoritative(List<Reference> batch, boolean trackLiveManifestUuids) {
        if (batch == null || batch.isEmpty()) {
            return;
        }
        List<OrderedDiskReferenceIndex.BatchMutation> primaryBatch =
            new java.util.ArrayList<>(batch.size());
        List<OrderedDiskReferenceIndex.BatchMutation> secondaryBatch =
            new java.util.ArrayList<>(batch.size() * 4);
        for (Reference ref : batch) {
            String coordinate = indexKey(ref.bucket(), ref.key());
            primaryBatch.add(new OrderedDiskReferenceIndex.BatchPut(
                ReferenceBinaryCodec.encodeKeyString(coordinate),
                ReferenceBinaryCodec.encode(ref)));
            SecondaryObjectMetadataIndex.appendMutations(secondaryBatch, ref, false);
            committedBucketReferenceCounts.merge(ref.bucket(), 1, Integer::sum);
            if (trackLiveManifestUuids && !ref.inline()) {
                liveManifestReferenceCounts.merge(ref.manifestId().value(), 1, Integer::sum);
            }
        }
        currentReferences.primaryIndex().writeBatch(primaryBatch);
        secondaryMetadataIndex.rawIndex().writeBatch(secondaryBatch);
    }

    S3ObjectMetadataSearchResult searchSecondary(S3ObjectMetadataSearchQuery query) {
        return secondaryMetadataIndex.search(
            query,
            (b, k) -> Optional.ofNullable(currentReferences.get(indexKey(b, k))),
            currentReferences.primaryIndex());
    }

    S3ReferenceIndexCompactionPort.CompactionReport compactIndexes() {
        long started = System.nanoTime();
        int[] pri = currentReferences.primaryIndex().compactAll();
        int[] sec = secondaryMetadataIndex.compactAll();
        long elapsedMs = (System.nanoTime() - started) / 1_000_000L;
        return new S3ReferenceIndexCompactionPort.CompactionReport(
            pri[0], pri[1], sec[0], sec[1], elapsedMs);
    }

    OrderedDiskReferenceIndex.IndexStats primaryLsmStats() {
        return currentReferences.primaryIndex().stats();
    }

    OrderedDiskReferenceIndex.IndexStats secondaryLsmStats() {
        return secondaryMetadataIndex.rawIndex().stats();
    }

    @Override
    public void close() {
        currentReferences.close();
        secondaryMetadataIndex.close();
    }

    record BucketListingPage(List<Reference> candidates, int indexEntriesExamined) {
        BucketListingPage {
            candidates = List.copyOf(candidates);
            if (indexEntriesExamined < 0) {
                throw new IllegalArgumentException(
                    "indexEntriesExamined must not be negative");
            }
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
        ZonedDateTime createdAt,
        boolean inline,
        String inlineSha256) {

        Reference {
            objectTags = objectTags == null ? Map.of() : Map.copyOf(objectTags);
        }

        Reference(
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
            this(bucket, key, storageClass, etag, userMetadata, objectTags,
                size, manifestId, versionId, createdAt, false, null);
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
                object.createdAt(),
                false,
                null);
        }

        static Reference inlineFrom(
                S3Object object,
                ManifestId syntheticManifestId,
                VersionId versionId,
                String inlineSha256) {
            return new Reference(
                object.key().bucket(),
                object.key().key(),
                object.storageClass(),
                object.etag(),
                object.userMetadata(),
                object.objectTags(),
                object.size(),
                syntheticManifestId,
                versionId,
                object.createdAt(),
                true,
                inlineSha256);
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
