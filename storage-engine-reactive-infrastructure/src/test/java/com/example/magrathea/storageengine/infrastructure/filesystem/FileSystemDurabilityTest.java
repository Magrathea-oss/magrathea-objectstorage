package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.domain.valueobject.ChunkId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FileSystemDurabilityTest {

    @TempDir
    Path temporaryRoot;

    @Test
    void createsPublishesAndDeletesWithStrictDirectoryDurability() throws Exception {
        Path directory = temporaryRoot.resolve("nested/publication");
        FileSystemDurability.createDirectoriesDurably(directory);
        assertTrue(Files.isDirectory(directory));

        Path temporary = directory.resolve("object.tmp");
        Path target = directory.resolve("object.bin");
        FileSystemDurability.writeAndForceNew(
            temporary, "durable-content".getBytes(StandardCharsets.UTF_8));
        FileSystemDurability.atomicReplaceAndForceParent(temporary, target);

        assertFalse(Files.exists(temporary));
        assertEquals("durable-content", Files.readString(target));
        assertTrue(FileSystemDurability.deleteAndForceParent(target));
        assertFalse(Files.exists(target));
        assertFalse(FileSystemDurability.deleteAndForceParent(target));
    }

    @Test
    void oneDescriptorWriteRequiresANewPathAndPersistsEveryByte() throws Exception {
        Path temporary = temporaryRoot.resolve("one-descriptor.tmp");
        byte[] content = "complete-forced-content".getBytes(StandardCharsets.UTF_8);

        FileSystemDurability.writeAndForceNew(temporary, content);

        assertEquals("complete-forced-content", Files.readString(temporary));
        assertThrows(IOException.class,
            () -> FileSystemDurability.writeAndForceNew(temporary, content));
    }

    @Test
    void rejectsCrossDirectoryAtomicPublicationBeforeMovingTheTemporaryFile() throws Exception {
        Path sourceDirectory = temporaryRoot.resolve("source");
        Path targetDirectory = temporaryRoot.resolve("target");
        FileSystemDurability.createDirectoriesDurably(sourceDirectory);
        FileSystemDurability.createDirectoriesDurably(targetDirectory);
        Path temporary = Files.writeString(sourceDirectory.resolve("record.tmp"), "record");

        assertThrows(IOException.class, () -> FileSystemDurability.atomicReplaceAndForceParent(
            temporary, targetDirectory.resolve("record.properties")));
        assertTrue(Files.isRegularFile(temporary));
    }

    @Test
    void chunkCommitPublishesForcedChecksumAndDataAsOneDirectoryCommit() throws Exception {
        Path chunks = temporaryRoot.resolve("chunks");
        FileSystemDurability.createDirectoriesDurably(chunks);
        ChunkId chunkId = ChunkId.generate();
        AtomicChunkWriteProtocol.PendingWrite pending =
            AtomicChunkWriteProtocol.prepare(chunks, chunkId);
        Files.writeString(pending.tempData(), "payload", StandardOpenOption.CREATE_NEW);
        AtomicChunkWriteProtocol.force(pending.tempData());

        AtomicChunkWriteProtocol.commit(pending, "expected-sha256");

        assertEquals("payload", Files.readString(pending.finalData()));
        assertEquals("expected-sha256", Files.readString(pending.finalChecksum()));
        assertFalse(Files.exists(pending.tempData()));
        assertFalse(Files.exists(pending.tempChecksum()));
    }
}
