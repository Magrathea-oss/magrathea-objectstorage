package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.application.port.BucketQuotaExceededException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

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
