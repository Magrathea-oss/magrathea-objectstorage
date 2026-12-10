package spec.com.example.magrathea.bootstrap;

import com.example.magrathea.bootstrap.FileMultipartArtifactCleanupCheckpointStore;
import com.example.magrathea.bootstrap.FileMultipartArtifactCleanupCheckpointStore.Checkpoint;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.UUID;

public class FileMultipartArtifactCleanupCheckpointStoreSpec extends FileMultipartArtifactCleanupCheckpointStoreSpecSupport {
    public void it_restores_the_same_cursor_after_store_reconstruction() throws IOException {
        Files.createDirectories(Path.of("target"));
        Path root = Files.createTempDirectory(Path.of("target"), "multipart-cleanup-cursor-");
        Path checkpointPath = root.resolve("multipart-artifact-cleanup-v1.cursor");
        UUID nodeId = UUID.fromString("00000000-0000-0000-0000-000000000057");
        Checkpoint expected = new Checkpoint("upload-before", "upload-in-progress", 4);
        try {
            new FileMultipartArtifactCleanupCheckpointStore(checkpointPath, nodeId)
                    .save(expected);

            Optional<Checkpoint> restored = new FileMultipartArtifactCleanupCheckpointStore(
                    checkpointPath, nodeId).load();
            match(restored).shouldReturn(Optional.of(expected));
        } finally {
            Files.deleteIfExists(checkpointPath);
            Files.deleteIfExists(root);
        }
    }

    public void it_restores_a_retry_cursor_before_the_first_part() throws IOException {
        Files.createDirectories(Path.of("target"));
        Path root = Files.createTempDirectory(Path.of("target"), "multipart-cleanup-retry-");
        Path checkpointPath = root.resolve("multipart-artifact-cleanup-v1.cursor");
        UUID nodeId = UUID.fromString("00000000-0000-0000-0000-000000000057");
        boolean restoredBeforeFirstPart;
        try {
            Checkpoint expected;
            try {
                expected = new Checkpoint(null, "upload-in-progress", 0);
            } catch (IllegalArgumentException rejected) {
                expected = null;
            }
            if (expected == null) {
                restoredBeforeFirstPart = false;
            } else {
                new FileMultipartArtifactCleanupCheckpointStore(checkpointPath, nodeId)
                        .save(expected);
                Optional<Checkpoint> restored = new FileMultipartArtifactCleanupCheckpointStore(
                        checkpointPath, nodeId).load();
                restoredBeforeFirstPart = restored.equals(Optional.of(expected));
            }
        } finally {
            Files.deleteIfExists(checkpointPath);
            Files.deleteIfExists(root);
        }
        match(restoredBeforeFirstPart).shouldReturn(true);
    }
}
