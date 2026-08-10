package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DurableFileCommitTest {

    @TempDir
    Path temporaryRoot;

    @Test
    void durableJsonPublishesAndDeletesThroughTheStrictCommitBoundary() {
        Path record = temporaryRoot.resolve("metadata/nested/record.json");
        DurableJson.writeAtomic(record, new SampleRecord("value", 7));

        assertEquals(new SampleRecord("value", 7),
            DurableJson.read(record, SampleRecord.class).orElseThrow());
        assertTrue(Files.isRegularFile(record));
        DurableJson.delete(record);
        assertFalse(Files.exists(record));
    }

    @Test
    void oneDescriptorWriteTruncatesTheOwnedTemporaryFileAndPersistsEveryByte() throws Exception {
        Path temporary = Files.writeString(
            temporaryRoot.resolve("metadata.tmp"), "stale-content-that-is-longer");

        DurableFileCommit.writeAndForce(
            temporary, "complete".getBytes(StandardCharsets.UTF_8));

        assertEquals("complete", Files.readString(temporary));
    }

    @Test
    void rejectsCrossDirectoryMetadataPublicationWithoutMovingTheSource() throws Exception {
        Path sourceDirectory = temporaryRoot.resolve("source");
        Path targetDirectory = temporaryRoot.resolve("target");
        DurableFileCommit.createDirectories(sourceDirectory);
        DurableFileCommit.createDirectories(targetDirectory);
        Path temporary = Files.writeString(sourceDirectory.resolve("record.tmp"), "record");

        assertThrows(IOException.class, () -> DurableFileCommit.atomicReplaceAndForceParent(
            temporary, targetDirectory.resolve("record.json")));
        assertTrue(Files.isRegularFile(temporary));
    }

    private record SampleRecord(String value, int count) {
    }
}
