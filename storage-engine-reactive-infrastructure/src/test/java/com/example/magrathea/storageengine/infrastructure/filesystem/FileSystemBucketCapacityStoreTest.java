package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.application.port.BucketQuotaExceededException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class FileSystemBucketCapacityStoreTest {

    @TempDir
    Path storageRoot;

    @Test
    void reserveResizeAndReleaseDoNotRewriteTheDurableLedger() throws Exception {
        FileSystemBucketCapacityStore store = new FileSystemBucketCapacityStore(storageRoot);
        store.configureQuota("bucket", 1_000).block();
        Path ledger = storageRoot.resolve("metadata/bucket-capacity.properties");
        byte[] before = Files.readAllBytes(ledger);

        var reservation = store.reserve("bucket", "key", 100, 0).block();
        assertEquals(100, store.capacity("bucket").block().reservedBytes());
        var resized = store.resize(reservation, 200).block();
        assertEquals(200, store.capacity("bucket").block().reservedBytes());
        store.release(resized).block();
        assertEquals(0, store.capacity("bucket").block().reservedBytes());

        assertArrayEquals(before, Files.readAllBytes(ledger));
    }

    @Test
    void commitDoesNotRewriteLedgerAndRestartReconstructsUsageFromReferences()
            throws Exception {
        FileSystemBucketCapacityStore store = new FileSystemBucketCapacityStore(storageRoot);
        store.configureQuota("bucket", 1_000).block();
        Path ledger = storageRoot.resolve("metadata/bucket-capacity.properties");
        byte[] before = Files.readAllBytes(ledger);

        var reservation = store.reserve("bucket", "committed", 120, 0).block();
        writeReference("bucket", "committed", 120);
        store.commit(reservation, 120).block();

        assertEquals(120, store.capacity("bucket").block().usedBytes());
        assertArrayEquals(before, Files.readAllBytes(ledger));
        FileSystemBucketCapacityStore restarted = new FileSystemBucketCapacityStore(storageRoot);
        assertEquals(0, restarted.capacity("bucket").block().reservedBytes());
        assertEquals(120, restarted.capacity("bucket").block().usedBytes());
        assertEquals(1_000, restarted.capacity("bucket").block().quotaBytes());
    }

    @Test
    void restartUsesPublishedReferencesWhenProcessLocalCommitNeverRan() throws Exception {
        FileSystemBucketCapacityStore store = new FileSystemBucketCapacityStore(storageRoot);
        store.configureQuota("bucket", 1_000).block();
        store.reserve("bucket", "visible-before-crash", 145, 0).block();
        overwriteLedgerUsedBytes("bucket", 999);
        writeReference("bucket", "visible-before-crash", 145);

        FileSystemBucketCapacityStore restarted = new FileSystemBucketCapacityStore(storageRoot);

        assertEquals(145, restarted.capacity("bucket").block().usedBytes());
        assertEquals(0, restarted.capacity("bucket").block().reservedBytes());
        assertEquals(1_000, restarted.capacity("bucket").block().quotaBytes());
    }

    @Test
    void successfulCapacityTransitionsStayOnTheSubscribingThread() throws Exception {
        FileSystemBucketCapacityStore store = new FileSystemBucketCapacityStore(storageRoot);
        store.configureQuota("bucket", 1_000).block();
        List<String> executionThreads = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<Throwable> failure = new AtomicReference<>();

        Thread subscriber = new Thread(() -> {
            try {
                var reservation = store.reserve("bucket", "committed", 100, 0)
                    .doOnNext(ignored -> executionThreads.add(
                        Thread.currentThread().getName()))
                    .block();
                var resized = store.resize(reservation, 120)
                    .doOnNext(ignored -> executionThreads.add(
                        Thread.currentThread().getName()))
                    .block();
                store.commit(resized, 120)
                    .doOnNext(ignored -> executionThreads.add(
                        Thread.currentThread().getName()))
                    .block();
                var released = store.reserve("bucket", "released", 10, 0)
                    .doOnNext(ignored -> executionThreads.add(
                        Thread.currentThread().getName()))
                    .block();
                store.release(released)
                    .doOnSuccess(ignored -> executionThreads.add(
                        Thread.currentThread().getName()))
                    .block();
                store.capacity("bucket")
                    .doOnNext(ignored -> executionThreads.add(
                        Thread.currentThread().getName()))
                    .block();
            } catch (Throwable error) {
                failure.set(error);
            }
        }, "capacity-subscriber-probe");

        subscriber.start();
        subscriber.join(5_000);

        assertEquals(false, subscriber.isAlive());
        if (failure.get() != null) {
            throw new AssertionError("Capacity subscriber probe failed", failure.get());
        }
        assertEquals(6, executionThreads.size());
        assertEquals(List.of(
            "capacity-subscriber-probe",
            "capacity-subscriber-probe",
            "capacity-subscriber-probe",
            "capacity-subscriber-probe",
            "capacity-subscriber-probe",
            "capacity-subscriber-probe"), executionThreads);
    }

    @Test
    void concurrentReservationsRemainExactlyAccountedWithoutSchedulerDispatch()
            throws Exception {
        FileSystemBucketCapacityStore store = new FileSystemBucketCapacityStore(storageRoot);
        store.configureQuota("bucket", 10_000).block();
        int callers = 16;
        CountDownLatch start = new CountDownLatch(1);
        List<com.example.magrathea.storageengine.application.port.BucketCapacityPort.Reservation>
            reservations = Collections.synchronizedList(new ArrayList<>());
        List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
        List<Thread> threads = new ArrayList<>();

        for (int index = 0; index < callers; index++) {
            int caller = index;
            Thread thread = new Thread(() -> {
                try {
                    start.await();
                    reservations.add(store.reserve(
                        "bucket", "key-" + caller, 25, 0).block());
                } catch (Throwable failure) {
                    failures.add(failure);
                }
            }, "capacity-concurrent-probe-" + index);
            threads.add(thread);
            thread.start();
        }
        start.countDown();
        for (Thread thread : threads) {
            thread.join(5_000);
        }

        assertEquals(List.of(), failures);
        assertEquals(callers, reservations.size());
        assertEquals(callers * 25L,
            store.capacity("bucket").block().reservedBytes());
        for (var reservation : reservations) {
            store.release(reservation).block();
        }
        assertEquals(0, store.capacity("bucket").block().reservedBytes());
    }

    @Test
    void lockFreeMaintenanceSnapshotTracksForegroundCapacityTransitions() {
        FileSystemBucketCapacityStore store =
            new FileSystemBucketCapacityStore(storageRoot);
        assertEquals(java.util.Optional.empty(),
            store.maintenanceSnapshot("bucket"));

        store.configureQuota("bucket", 1_000).block();
        assertEquals(0,
            store.maintenanceSnapshot("bucket").orElseThrow().reservedBytes());

        var reservation = store.reserve("bucket", "key", 100, 0).block();
        assertEquals(100,
            store.maintenanceSnapshot("bucket").orElseThrow().reservedBytes());
        var resized = store.resize(reservation, 120).block();
        assertEquals(120,
            store.maintenanceSnapshot("bucket").orElseThrow().reservedBytes());
        store.commit(resized, 120).block();
        var committed = store.maintenanceSnapshot("bucket").orElseThrow();
        assertEquals(120, committed.usedBytes());
        assertEquals(0, committed.reservedBytes());
        assertEquals(1_000, committed.quotaBytes());

        assertThrows(BucketQuotaExceededException.class,
            () -> store.reserve("bucket", "rejected", 900, 0).block());
        var rejected = store.maintenanceSnapshot("bucket").orElseThrow();
        assertEquals(1, rejected.rejectedReservations());
        assertEquals(900, rejected.lastRejectedBytes());
    }

    @Test
    void rejectionCountersRemainDurableWithoutPersistingOtherReservations() {
        FileSystemBucketCapacityStore store = new FileSystemBucketCapacityStore(storageRoot);
        store.configureQuota("bucket", 100).block();
        store.reserve("bucket", "first", 80, 0).block();

        assertThrows(BucketQuotaExceededException.class,
            () -> store.reserve("bucket", "rejected", 30, 0).block());

        var restarted = new FileSystemBucketCapacityStore(storageRoot).capacity("bucket").block();
        assertEquals(0, restarted.reservedBytes());
        assertEquals(1, restarted.rejectedReservations());
        assertEquals(30, restarted.lastRejectedBytes());
    }

    private void writeReference(String bucket, String key, long size) throws Exception {
        Path reference = storageRoot.resolve("metadata/s3-object-references")
            .resolve(bucket).resolve(key + ".properties");
        Files.createDirectories(reference.getParent());
        Files.writeString(reference, "bucket=" + bucket + "\nsize=" + size + "\n");
    }

    private void overwriteLedgerUsedBytes(String bucket, long usedBytes) throws Exception {
        Path ledger = storageRoot.resolve("metadata/bucket-capacity.properties");
        Properties properties = new Properties();
        try (var input = Files.newInputStream(ledger)) {
            properties.load(input);
        }
        properties.setProperty(bucket + ".usedBytes", Long.toString(usedBytes));
        try (var output = Files.newOutputStream(ledger)) {
            properties.store(output, "stale capacity snapshot simulating a crash boundary");
        }
    }
}
