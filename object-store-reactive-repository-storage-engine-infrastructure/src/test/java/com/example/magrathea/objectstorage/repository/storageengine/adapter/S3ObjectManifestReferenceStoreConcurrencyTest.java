package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import com.example.magrathea.storageengine.domain.valueobject.VersionId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Concurrency unit tests for the atomic read-compose-write reference commit of
 * {@link S3ObjectManifestReferenceStore} (REQ-FS-006 defect regression: torn S3 object
 * reference under concurrent same-key PUTs).
 *
 * <p>These are pure JUnit tests (no Spring context) against the real filesystem store
 * in a temporary directory. They verify:</p>
 * <ul>
 *   <li>concurrent same-key commits always leave a single self-consistent reference —
 *       versionId, manifestId, etag, and size all belong to ONE winning commit and are
 *       never mixed across commits;</li>
 *   <li>concurrent readers never observe a torn or partially written reference while
 *       same-key commits are racing (temp-file + atomic-move contract);</li>
 *   <li>the read-compose-write cycle is serialized per key (no lost updates);</li>
 *   <li>unrelated keys committed concurrently with a contended hot key are never
 *       corrupted or cross-contaminated.</li>
 * </ul>
 */
class S3ObjectManifestReferenceStoreConcurrencyTest {

    private static final int THREADS = 16;
    private static final int ITERATIONS_PER_THREAD = 50;
    private static final String BUCKET = "fs-concurrency-bucket";
    private static final String HOT_KEY = "concurrent/2026/put/object.bin";
    private static final ZonedDateTime FIXED_CREATED_AT =
        ZonedDateTime.of(2026, 7, 2, 12, 0, 0, 0, ZoneOffset.UTC);

    @TempDir
    Path tempDir;

    private final List<S3ObjectManifestReferenceStore> openedStores = new ArrayList<>();

    @AfterEach
    void closeStores() {
        openedStores.forEach(S3ObjectManifestReferenceStore::close);
    }

    @Test
    void concurrentSameKeyCommitsAlwaysLeaveOneSelfConsistentReference() throws Exception {
        S3ObjectManifestReferenceStore store = newStore();
        ExecutorService executor = Executors.newFixedThreadPool(THREADS + 1);
        try {
            CyclicBarrier startBarrier = new CyclicBarrier(THREADS);
            AtomicBoolean writersDone = new AtomicBoolean(false);
            List<Future<?>> writers = new ArrayList<>();
            for (int thread = 0; thread < THREADS; thread++) {
                int threadId = thread;
                writers.add(executor.submit(() -> {
                    awaitQuietly(startBarrier);
                    for (int iteration = 0; iteration < ITERATIONS_PER_THREAD; iteration++) {
                        S3ObjectManifestReferenceStore.Reference next =
                            selfConsistentReference(BUCKET, HOT_KEY, threadId, iteration);
                        store.commitLatest(BUCKET, HOT_KEY, current -> Optional.of(next)).block();
                    }
                    return null;
                }));
            }

            // Concurrent reader: while same-key commits are racing, every observed
            // reference must already be complete and self-consistent — never torn.
            Future<Integer> reader = executor.submit(() -> {
                int observed = 0;
                while (!writersDone.get()) {
                    Optional<S3ObjectManifestReferenceStore.Reference> current =
                        store.find(BUCKET, HOT_KEY).block();
                    if (current != null && current.isPresent()) {
                        assertSelfConsistent(current.get());
                        observed++;
                    }
                }
                return observed;
            });

            for (Future<?> writer : writers) {
                writer.get(120, TimeUnit.SECONDS);
            }
            writersDone.set(true);
            int observedDuringRace = reader.get(30, TimeUnit.SECONDS);
            assertTrue(observedDuringRace > 0,
                "reader must observe committed references while commits are racing");

            Optional<S3ObjectManifestReferenceStore.Reference> winner =
                store.find(BUCKET, HOT_KEY).block();
            assertTrue(winner != null && winner.isPresent(),
                "a winning reference must be committed after all concurrent commits");
            assertSelfConsistent(winner.get());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void readComposeWriteIsSerializedPerKeyWithoutLostUpdates() throws Exception {
        S3ObjectManifestReferenceStore store = newStore();
        // Seed with size 0; every commit increments the currently committed size by one.
        S3ObjectManifestReferenceStore.Reference seed =
            withSize(selfConsistentReference(BUCKET, HOT_KEY, 0, 0), 0);
        store.commitLatest(BUCKET, HOT_KEY, current -> Optional.of(seed)).block();

        int increments = 100;
        ExecutorService executor = Executors.newFixedThreadPool(THREADS);
        try {
            CyclicBarrier startBarrier = new CyclicBarrier(THREADS);
            List<Future<?>> futures = new ArrayList<>();
            for (int thread = 0; thread < THREADS; thread++) {
                futures.add(executor.submit(() -> {
                    awaitQuietly(startBarrier);
                    for (int i = 0; i < increments; i++) {
                        store.commitLatest(BUCKET, HOT_KEY, current ->
                            Optional.of(withSize(
                                current.orElseThrow(),
                                current.orElseThrow().size() + 1))).block();
                    }
                    return null;
                }));
            }
            for (Future<?> future : futures) {
                future.get(120, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
        }

        long finalSize = store.find(BUCKET, HOT_KEY).block().orElseThrow().size();
        assertEquals((long) THREADS * increments, finalSize,
            "read-compose-write must be serialized per key: no increment may be lost");
        assertEquals(finalSize, store.committedSize(BUCKET, HOT_KEY));
    }

    @Test
    void liveManifestScanToleratesConcurrentAtomicPublicationNames() throws Exception {
        S3ObjectManifestReferenceStore store = newStore();
        int writers = 8;
        int iterations = 200;
        ExecutorService executor = Executors.newFixedThreadPool(writers + 1);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(writers);
        List<Future<?>> futures = new ArrayList<>();
        try {
            for (int writer = 0; writer < writers; writer++) {
                int writerId = writer;
                String key = "concurrent/live-scan/object-" + writerId + ".bin";
                futures.add(executor.submit(() -> {
                    start.await();
                    try {
                        for (int iteration = 0; iteration < iterations; iteration++) {
                            int commitIteration = iteration;
                            store.commitLatest(BUCKET, key, current -> Optional.of(
                                    selfConsistentReference(BUCKET, key, writerId,
                                            commitIteration))).block();
                        }
                    } finally {
                        done.countDown();
                    }
                    return null;
                }));
            }
            Future<Integer> scanner = executor.submit(() -> {
                start.await();
                int scans = 0;
                while (done.getCount() > 0) {
                    store.liveManifestIdsBlocking();
                    scans++;
                }
                return scans;
            });
            start.countDown();
            for (Future<?> future : futures) {
                future.get(120, TimeUnit.SECONDS);
            }
            assertTrue(scanner.get(30, TimeUnit.SECONDS) > 0,
                    "reachability must be sampled while temp names are consumed by publication");
        } finally {
            executor.shutdownNow();
        }

        Set<UUID> finalLive = store.liveManifestIdsBlocking();
        assertEquals(writers, finalLive.size());
        for (int writer = 0; writer < writers; writer++) {
            String key = "concurrent/live-scan/object-" + writer + ".bin";
            ManifestId committed = store.find(BUCKET, key).block().orElseThrow().manifestId();
            assertTrue(finalLive.contains(committed.value()),
                    "live=" + finalLive + " missing=" + committed + " key=" + key);
        }
    }

    @Test
    void unrelatedKeysAreNotCorruptedWhileAHotKeyIsContended() throws Exception {
        S3ObjectManifestReferenceStore store = newStore();
        int distinctKeys = THREADS;
        ExecutorService executor = Executors.newFixedThreadPool(THREADS * 2);
        try {
            CyclicBarrier startBarrier = new CyclicBarrier(THREADS * 2);
            CountDownLatch done = new CountDownLatch(THREADS * 2);
            List<Future<?>> futures = new ArrayList<>();

            // Contending writers on the hot key.
            for (int thread = 0; thread < THREADS; thread++) {
                int threadId = thread;
                futures.add(executor.submit(() -> {
                    awaitQuietly(startBarrier);
                    try {
                        for (int iteration = 0; iteration < ITERATIONS_PER_THREAD; iteration++) {
                            int commitIteration = iteration;
                            store.commitLatest(BUCKET, HOT_KEY, current -> Optional.of(
                                selfConsistentReference(
                                    BUCKET, HOT_KEY, threadId, commitIteration))).block();
                        }
                    } finally {
                        done.countDown();
                    }
                    return null;
                }));
            }

            // One writer per unrelated key, racing alongside the hot-key contention.
            for (int thread = 0; thread < distinctKeys; thread++) {
                int threadId = thread;
                String key = "concurrent/2026/put/unrelated-object-" + threadId + ".bin";
                futures.add(executor.submit(() -> {
                    awaitQuietly(startBarrier);
                    try {
                        for (int iteration = 0; iteration < ITERATIONS_PER_THREAD; iteration++) {
                            int commitIteration = iteration;
                            store.commitLatest(BUCKET, key, current -> Optional.of(
                                selfConsistentReference(
                                    BUCKET, key, threadId, commitIteration))).block();
                        }
                    } finally {
                        done.countDown();
                    }
                    return null;
                }));
            }

            assertTrue(done.await(120, TimeUnit.SECONDS), "all concurrent writers must finish");
            for (Future<?> future : futures) {
                future.get(10, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
        }

        // Every unrelated key must hold exactly its own final, self-consistent reference.
        for (int thread = 0; thread < distinctKeys; thread++) {
            String key = "concurrent/2026/put/unrelated-object-" + thread + ".bin";
            S3ObjectManifestReferenceStore.Reference reference =
                store.find(BUCKET, key).block().orElseThrow();
            assertEquals(key, reference.key(), "reference must belong to its own key");
            assertSelfConsistent(reference);
            assertEquals(
                selfConsistentReference(BUCKET, key, thread, ITERATIONS_PER_THREAD - 1),
                reference,
                "unrelated key must end with its own last commit, uncorrupted by hot-key contention");
        }

        // The hot key itself must also end self-consistent.
        assertSelfConsistent(store.find(BUCKET, HOT_KEY).block().orElseThrow());
    }

    @Test
    void liveManifestSnapshotTracksCommittedReplacementWithoutRequestTimeDirectoryScan()
            throws Exception {
        S3ObjectManifestReferenceStore store = newStore();
        S3ObjectManifestReferenceStore.Reference first =
            selfConsistentReference(BUCKET, HOT_KEY, 1, 1);
        S3ObjectManifestReferenceStore.Reference second =
            selfConsistentReference(BUCKET, HOT_KEY, 2, 2);

        store.commitLatest(BUCKET, HOT_KEY, ignored -> Optional.of(first)).block();
        assertTrue(store.isManifestLive(first.manifestId().value()));

        store.commitLatest(BUCKET, HOT_KEY, ignored -> Optional.of(second)).block();
        assertFalse(store.isManifestLive(first.manifestId().value()));
        assertTrue(store.isManifestLive(second.manifestId().value()));

        Path references = tempDir.resolve("metadata/s3-object-references");
        Files.move(references, tempDir.resolve("references-offline"));
        assertTrue(store.isManifestLive(second.manifestId().value()),
            "request-time reachability must use the committed in-memory index");
        assertEquals(second.size(), store.committedSize(BUCKET, HOT_KEY),
            "capacity admission must use the same committed startup snapshot");
        assertEquals(Set.of(), store.liveManifestIdsBlocking(),
            "the physical inspection control must observe the unavailable directory");
    }

    @Test
    void committedSizeSnapshotRebuildsAndTracksReplacementAndDelete() {
        S3ObjectManifestReferenceStore store = newStore();
        S3ObjectManifestReferenceStore.Reference first = withSize(
            selfConsistentReference(BUCKET, HOT_KEY, 1, 1), 1_048_576);
        S3ObjectManifestReferenceStore.Reference second = withSize(
            selfConsistentReference(BUCKET, HOT_KEY, 2, 2), 2_097_152);

        store.commitLatest(BUCKET, HOT_KEY, ignored -> Optional.of(first)).block();
        assertEquals(first.size(), store.committedSize(BUCKET, HOT_KEY));

        S3ObjectManifestReferenceStore restarted = newStore();
        assertEquals(first.size(), restarted.committedSize(BUCKET, HOT_KEY));

        restarted.commitLatest(BUCKET, HOT_KEY, ignored -> Optional.of(second)).block();
        assertEquals(second.size(), restarted.committedSize(BUCKET, HOT_KEY));
        restarted.delete(BUCKET, HOT_KEY).block();
        assertEquals(0, restarted.committedSize(BUCKET, HOT_KEY));
    }

    @Test
    void capacityAuditPagesSeekCanonicallyAndFenceLogicalLengthChanges() {
        S3ObjectManifestReferenceStore store = newStore();
        var aAlpha = withSize(
            selfConsistentReference("archive-a", "objects/alpha", 1, 1), 40);
        var aCharlie = withSize(
            selfConsistentReference("archive-a", "objects/charlie", 1, 2), 80);
        var bBravo = withSize(
            selfConsistentReference("archive-b", "objects/bravo", 1, 3), 60);
        store.commitLatest("archive-b", "objects/bravo",
            ignored -> Optional.of(bBravo)).block();
        store.commitLatest("archive-a", "objects/charlie",
            ignored -> Optional.of(aCharlie)).block();
        store.commitLatest("archive-a", "objects/alpha",
            ignored -> Optional.of(aAlpha)).block();

        var first = store.findCapacityAuditPageAfter(Optional.empty(), 3);
        assertTrue(first.stable());
        assertEquals(List.of(
                new S3ObjectManifestReferenceStore.CapacityAuditCoordinate(
                    "archive-a", "objects/alpha"),
                new S3ObjectManifestReferenceStore.CapacityAuditCoordinate(
                    "archive-a", "objects/charlie"),
                new S3ObjectManifestReferenceStore.CapacityAuditCoordinate(
                    "archive-b", "objects/bravo")),
            first.records().stream().map(
                S3ObjectManifestReferenceStore.CapacityAuditLength::coordinate).toList());

        var afterAlpha = store.findCapacityAuditPageAfter(Optional.of(
            new S3ObjectManifestReferenceStore.CapacityAuditCoordinate(
                "archive-a", "objects/alpha")), 2);
        assertEquals(List.of(80L, 60L), afterAlpha.records().stream()
            .map(S3ObjectManifestReferenceStore.CapacityAuditLength::length).toList());

        long generationBeforeMetadata = afterAlpha.generation();
        var sameLengthNewManifest = withSize(
            selfConsistentReference("archive-a", "objects/charlie", 2, 2), 80);
        store.commitLatest("archive-a", "objects/charlie",
            ignored -> Optional.of(sameLengthNewManifest)).block();
        assertEquals(generationBeforeMetadata,
            store.findCapacityAuditPageAfter(Optional.empty(), 1).generation(),
            "same-length metadata replacement cannot invalidate logical usage");

        var changedLength = withSize(sameLengthNewManifest, 90);
        store.commitLatest("archive-a", "objects/charlie",
            ignored -> Optional.of(changedLength)).block();
        assertEquals(generationBeforeMetadata + 1,
            store.findCapacityAuditPageAfter(Optional.empty(), 1).generation(),
            "logical length replacement must invalidate partial capacity accumulators");

        S3ObjectManifestReferenceStore restarted = newStore();
        assertFalse(first.processEpoch().equals(
            restarted.findCapacityAuditPageAfter(Optional.empty(), 1).processEpoch()));
    }

    @Test
    void capacityAuditBucketPresenceUsesTheSameLogicalIdentityAcrossAddAndDelete() {
        S3ObjectManifestReferenceStore store = newStore();
        var absent = store.capacityAuditBucketPresence("configured-empty");
        assertTrue(absent.stable());
        assertFalse(absent.referenced());

        var reference = withSize(
            selfConsistentReference("configured-empty", "objects/value", 1, 1), 30);
        store.commitLatest("configured-empty", "objects/value",
            ignored -> Optional.of(reference)).block();
        var present = store.capacityAuditBucketPresence("configured-empty");
        assertTrue(present.stable());
        assertTrue(present.referenced());
        assertEquals(absent.processEpoch(), present.processEpoch());
        assertEquals(absent.generation() + 1, present.generation());

        store.delete("configured-empty", "objects/value").block();
        var deleted = store.capacityAuditBucketPresence("configured-empty");
        assertTrue(deleted.stable());
        assertFalse(deleted.referenced());
        assertEquals(present.generation() + 1, deleted.generation());
    }

    @Test
    void capacityAuditBucketPresenceKeepsOtherKeysAndRebuildsItsHashIndex() {
        S3ObjectManifestReferenceStore store = newStore();
        var first = withSize(
            selfConsistentReference("configured-empty", "objects/first", 1, 1), 30);
        var second = withSize(
            selfConsistentReference("configured-empty", "objects/second", 2, 2), 40);
        store.commitLatest("configured-empty", "objects/first",
            ignored -> Optional.of(first)).block();
        store.commitLatest("configured-empty", "objects/second",
            ignored -> Optional.of(second)).block();

        store.delete("configured-empty", "objects/first").block();
        assertTrue(store.capacityAuditBucketPresence("configured-empty").referenced(),
            "deleting one key cannot hide another committed key in the bucket");

        S3ObjectManifestReferenceStore restarted = newStore();
        assertTrue(restarted.capacityAuditBucketPresence("configured-empty").referenced(),
            "startup must rebuild constant-time bucket membership from durable references");

        restarted.delete("configured-empty", "objects/second").block();
        assertFalse(restarted.capacityAuditBucketPresence("configured-empty").referenced());
    }

    @Test
    void visibleReferenceIsReconciledWhenAtomicReplacementReportsUncertainty() {
        AtomicBoolean failAfterMove = new AtomicBoolean();
        S3ObjectManifestReferenceStore.ReferencePublication atomic =
            S3ObjectManifestReferenceStore.ReferencePublication.atomicVisibility();
        S3ObjectManifestReferenceStore.ReferencePublication fault =
            new S3ObjectManifestReferenceStore.ReferencePublication() {
                @Override
                public void createDirectories(Path directory) throws IOException {
                    atomic.createDirectories(directory);
                }

                @Override
                public void atomicReplace(Path temporary, Path target)
                        throws IOException {
                    if (!failAfterMove.compareAndSet(true, false)) {
                        atomic.atomicReplace(temporary, target);
                        return;
                    }
                    Files.move(temporary, target,
                        StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                    throw new DurableCommitUncertainException(
                        target, new IOException("injected post-move uncertainty"));
                }

                @Override
                public boolean delete(Path path) throws IOException {
                    return atomic.delete(path);
                }
            };
        S3ObjectManifestReferenceStore store = track(
            new S3ObjectManifestReferenceStore(
                tempDir.resolve("metadata/s3-object-references"), fault));
        S3ObjectManifestReferenceStore.Reference first =
            selfConsistentReference(BUCKET, HOT_KEY, 1, 1);
        S3ObjectManifestReferenceStore.Reference second =
            selfConsistentReference(BUCKET, HOT_KEY, 2, 2);
        store.commitLatest(BUCKET, HOT_KEY, ignored -> Optional.of(first)).block();

        failAfterMove.set(true);
        DurableCommitUncertainException uncertainty =
            assertThrows(DurableCommitUncertainException.class, () ->
                store.commitLatest(BUCKET, HOT_KEY, ignored -> Optional.of(second)).block());

        assertTrue(uncertainty.replacementVisible());
        assertEquals(second, store.find(BUCKET, HOT_KEY).block().orElseThrow());
        assertFalse(store.isManifestLive(first.manifestId().value()));
        assertTrue(store.isManifestLive(second.manifestId().value()),
            "visible uncertain publication must remain live and ineligible for cleanup");
        assertEquals(second.size(), store.committedSize(BUCKET, HOT_KEY),
            "visible uncertain publication must reconcile its committed-size snapshot");
    }

    // ── helpers ──

    private S3ObjectManifestReferenceStore newStore() {
        return track(new S3ObjectManifestReferenceStore(
            tempDir.resolve("metadata").resolve("s3-object-references")));
    }

    private S3ObjectManifestReferenceStore track(
            S3ObjectManifestReferenceStore store) {
        openedStores.add(store);
        return store;
    }

    /**
     * Builds a reference whose versionId, manifestId, etag, size, and user metadata are
     * all deterministically derived from one (bucket, key, thread, iteration) commit
     * token, so any field mixed in from a different commit is detectable.
     */
    private static S3ObjectManifestReferenceStore.Reference selfConsistentReference(
            String bucket, String key, int thread, int iteration) {
        String token = commitToken(bucket, key, thread, iteration);
        return new S3ObjectManifestReferenceStore.Reference(
            bucket,
            key,
            "STANDARD",
            expectedEtag(token),
            Map.of("commit-token", token),
            Map.of(),
            expectedSize(token),
            expectedManifestId(token),
            VersionId.of("v-" + token),
            FIXED_CREATED_AT);
    }

    private static void assertSelfConsistent(S3ObjectManifestReferenceStore.Reference reference) {
        String versionId = reference.versionId().value();
        assertTrue(versionId.startsWith("v-"),
            "versionId must carry a commit token, got: " + versionId);
        String token = versionId.substring(2);
        assertEquals(expectedManifestId(token), reference.manifestId(),
            "manifestId must come from the same commit as versionId " + versionId);
        assertEquals(expectedEtag(token), reference.etag(),
            "etag must come from the same commit as versionId " + versionId);
        assertEquals(expectedSize(token), reference.size(),
            "size must come from the same commit as versionId " + versionId);
        assertEquals(token, reference.userMetadata().get("commit-token"),
            "user metadata must come from the same commit as versionId " + versionId);
    }

    private static S3ObjectManifestReferenceStore.Reference withSize(
            S3ObjectManifestReferenceStore.Reference reference, long size) {
        return new S3ObjectManifestReferenceStore.Reference(
            reference.bucket(),
            reference.key(),
            reference.storageClass(),
            reference.etag(),
            reference.userMetadata(),
            reference.objectTags(),
            size,
            reference.manifestId(),
            reference.versionId(),
            reference.createdAt());
    }

    private static String commitToken(String bucket, String key, int thread, int iteration) {
        return bucket + ":" + key + ":t" + thread + ":i" + iteration;
    }

    private static ManifestId expectedManifestId(String token) {
        return ManifestId.of(UUID.nameUUIDFromBytes(
            ("manifest:" + token).getBytes(StandardCharsets.UTF_8)));
    }

    private static String expectedEtag(String token) {
        return "\"" + UUID.nameUUIDFromBytes(
            ("etag:" + token).getBytes(StandardCharsets.UTF_8)).toString().replace("-", "") + "\"";
    }

    private static long expectedSize(String token) {
        return Math.floorMod(("size:" + token).hashCode(), 1_000_000);
    }

    private static void awaitQuietly(CyclicBarrier barrier) {
        try {
            barrier.await(60, TimeUnit.SECONDS);
        } catch (Exception e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Barrier wait interrupted", e);
        }
    }
}
