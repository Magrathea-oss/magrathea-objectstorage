package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.application.port.BucketQuotaExceededException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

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
    void processRestartDropsAnInFlightReservationButRetainsCommittedUsage() {
        FileSystemBucketCapacityStore store = new FileSystemBucketCapacityStore(storageRoot);
        store.configureQuota("bucket", 1_000).block();
        var abandoned = store.reserve("bucket", "abandoned", 100, 0).block();
        assertEquals(100, store.capacity("bucket").block().reservedBytes());

        FileSystemBucketCapacityStore afterAbandonedRestart =
            new FileSystemBucketCapacityStore(storageRoot);
        assertEquals(0, afterAbandonedRestart.capacity("bucket").block().reservedBytes());
        assertEquals(0, afterAbandonedRestart.capacity("bucket").block().usedBytes());

        store.release(abandoned).block();
        var committed = store.reserve("bucket", "committed", 120, 0).block();
        store.commit(committed, 120).block();
        FileSystemBucketCapacityStore afterCommit = new FileSystemBucketCapacityStore(storageRoot);
        assertEquals(0, afterCommit.capacity("bucket").block().reservedBytes());
        assertEquals(120, afterCommit.capacity("bucket").block().usedBytes());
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
}
