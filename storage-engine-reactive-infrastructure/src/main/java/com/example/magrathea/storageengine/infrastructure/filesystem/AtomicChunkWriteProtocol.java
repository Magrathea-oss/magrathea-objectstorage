package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.domain.valueobject.ChunkId;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

/**
 * Shared filesystem protocol for publishing a chunk and its checksum sidecar atomically.
 *
 * <p>Spring completes the temporary data write before this protocol writes its checksum.
 * The checksum is atomically renamed first and the data is atomically renamed last, making
 * the data rename the visibility point. This baseline does not force either file or the
 * parent directory and therefore makes no power-loss durability claim. A recovery scan can
 * distinguish visible chunks from interrupted temp files and a sidecar left in the narrow
 * interval before the data rename.</p>
 */
public final class AtomicChunkWriteProtocol {

    private static final String SHA256_EXTENSION = ".sha256";
    private static final String TEMP_MARKER = ".tmp.";

    private AtomicChunkWriteProtocol() {
    }

    public static PendingWrite prepare(Path chunksDir, ChunkId chunkId) {
        String fileName = chunkId.value().toString();
        String tempId = UUID.randomUUID().toString();
        return new PendingWrite(
                chunksDir.resolve(fileName + TEMP_MARKER + tempId),
                chunksDir.resolve(fileName + SHA256_EXTENSION + TEMP_MARKER + tempId),
                chunksDir.resolve(fileName),
                chunksDir.resolve(fileName + SHA256_EXTENSION),
                chunkId);
    }

    public static void commit(PendingWrite pending, String checksumHex) throws IOException {
        try {
            Files.write(pending.tempChecksum(), checksumHex.getBytes(StandardCharsets.US_ASCII),
                    java.nio.file.StandardOpenOption.CREATE_NEW,
                    java.nio.file.StandardOpenOption.WRITE);
            publishCompleted(pending);
        } catch (IOException | RuntimeException failure) {
            cleanupUncommitted(pending, false);
            throw failure;
        }
    }

    /** Publishes temporary data and checksum files whose writes have already completed. */
    public static void publishCompleted(PendingWrite pending) throws IOException {
        try {
            FileSystemDurability.atomicReplace(pending.tempChecksum(), pending.finalChecksum());
            FileSystemDurability.atomicReplace(pending.tempData(), pending.finalData());
        } catch (IOException | RuntimeException failure) {
            cleanupUncommitted(pending, false);
            throw failure;
        }
    }

    /**
     * Best-effort cleanup after error or cancellation.
     *
     * @param preserveTempData whether an intentionally interrupted data temp file remains
     *                         available to the recovery scanner
     */
    public static void cleanupUncommitted(PendingWrite pending, boolean preserveTempData) {
        if (!preserveTempData) {
            deleteIfExists(pending.tempData());
        }
        deleteIfExists(pending.tempChecksum());
        if (!Files.exists(pending.finalData())) {
            deleteIfExists(pending.finalChecksum());
        }
    }

    private static void deleteIfExists(Path path) {
        try {
            Files.deleteIfExists(path);
        } catch (IOException ignored) {
            // Best effort: recovery scanning handles artifacts that survive cleanup.
        }
    }

    public record PendingWrite(
            Path tempData,
            Path tempChecksum,
            Path finalData,
            Path finalChecksum,
            ChunkId chunkId) {
    }
}
