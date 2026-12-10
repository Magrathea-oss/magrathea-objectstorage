package com.example.magrathea.cluster.data.grpc;

import com.example.magrathea.storageengine.cluster.application.NodeIdentity;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/** Test-only control for a deterministic post-unlink directory-fsync failure. */
public final class FileLocalArtifactStoreFsyncHarness {
    private final AtomicBoolean failNextDirectorySync = new AtomicBoolean();
    private final AtomicLong directorySyncAttempts = new AtomicLong();
    private final FileLocalArtifactStore store;

    public FileLocalArtifactStoreFsyncHarness(
            Path publishedRoot, Path temporaryRoot, NodeIdentity node) throws IOException {
        store = new FileLocalArtifactStore(
                publishedRoot, temporaryRoot, node, this::forceDirectory);
    }

    public FileLocalArtifactStore store() {
        return store;
    }

    public void failNextDirectorySync() {
        failNextDirectorySync.set(true);
    }

    public long directorySyncAttempts() {
        return directorySyncAttempts.get();
    }

    private void forceDirectory(Path directory) throws IOException {
        directorySyncAttempts.incrementAndGet();
        if (failNextDirectorySync.compareAndSet(true, false)) {
            throw new IOException("injected containing-directory fsync failure");
        }
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }
}
