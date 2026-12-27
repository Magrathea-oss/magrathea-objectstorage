package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Strict local metadata publication primitives; weaker crash semantics never return success. */
final class DurableFileCommit {

    private static final int VERIFIED_DIRECTORY_CACHE_LIMIT = 256;
    private static final DirectoryForceBatcher DIRECTORY_FORCE_BATCHER =
        new DirectoryForceBatcher();
    private static final Map<Path, Boolean> DIRECTORY_FORCE_VERIFIED =
        Collections.synchronizedMap(new LinkedHashMap<>(32, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<Path, Boolean> eldest) {
                return size() > VERIFIED_DIRECTORY_CACHE_LIMIT;
            }
        });

    private DurableFileCommit() {
    }

    static void createDirectories(Path directory) throws IOException {
        Path absolute = directory.toAbsolutePath().normalize();
        if (Files.isDirectory(absolute)) {
            return;
        }
        Path parent = absolute.getParent();
        if (parent == null) {
            throw new IOException("Filesystem directory has no parent: " + directory);
        }
        createDirectories(parent);
        try {
            Files.createDirectory(absolute);
        } catch (FileAlreadyExistsException concurrentCreation) {
            if (!Files.isDirectory(absolute)) {
                throw concurrentCreation;
            }
            return;
        }
        forceDirectory(absolute);
        forceDirectory(parent);
    }

    static void forceFile(Path file) throws IOException {
        forceFile(file, true);
    }

    static void forceFile(Path file, boolean metaData) throws IOException {
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.force(metaData);
        }
    }

    /** Writes a complete existing temporary file and forces it on the same descriptor. */
    static void writeAndForce(Path file, byte[] content) throws IOException {
        try (FileChannel channel = FileChannel.open(
                file, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer remaining = ByteBuffer.wrap(content);
            while (remaining.hasRemaining()) {
                channel.write(remaining);
            }
            channel.force(true);
        }
    }

    static void atomicReplaceAndForceParent(Path temporary, Path target) throws IOException {
        Path temporaryParent = temporary.toAbsolutePath().normalize().getParent();
        Path targetParent = target.toAbsolutePath().normalize().getParent();
        if (temporaryParent == null || !temporaryParent.equals(targetParent)) {
            throw new IOException("Atomic publication requires a same-directory temporary file: " + temporary);
        }
        ensureDirectoryForceSupported(targetParent);
        Files.move(temporary, target,
            StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        try {
            forceDirectoryAfterChange(targetParent);
        } catch (Exception directoryFailure) {
            throw new DurableCommitUncertainException(target, directoryFailure);
        }
    }

    static boolean deleteAndForceParent(Path path) throws IOException {
        if (!Files.exists(path)) {
            return false;
        }
        Path parent = path.toAbsolutePath().normalize().getParent();
        ensureDirectoryForceSupported(parent);
        if (!Files.deleteIfExists(path)) {
            return false;
        }
        try {
            forceDirectoryAfterChange(parent);
        } catch (Exception directoryFailure) {
            throw new DurableCommitUncertainException(path, directoryFailure);
        }
        return true;
    }

    static void forceDirectoryAfterChange(Path directory) throws IOException {
        DIRECTORY_FORCE_BATCHER.force(directory, DurableFileCommit::forceDirectory);
    }

    static void forceDirectory(Path directory) throws IOException {
        Path absolute = directory.toAbsolutePath().normalize();
        try (FileChannel channel = FileChannel.open(absolute, StandardOpenOption.READ)) {
            channel.force(true);
            DIRECTORY_FORCE_VERIFIED.put(absolute, Boolean.TRUE);
        } catch (UnsupportedOperationException unsupported) {
            throw new IOException("Filesystem provider cannot force directory metadata: " + absolute,
                unsupported);
        }
    }

    static void verifyDirectoryForceSupported(Path directory) throws IOException {
        Path absolute = directory.toAbsolutePath().normalize();
        if (!DIRECTORY_FORCE_VERIFIED.containsKey(absolute)) {
            forceDirectory(absolute);
        }
    }

    private static void ensureDirectoryForceSupported(Path directory) throws IOException {
        verifyDirectoryForceSupported(directory);
    }
}
