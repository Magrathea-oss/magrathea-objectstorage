package com.example.magrathea.storageengine.infrastructure.filesystem;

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

/**
 * Strict Linux filesystem durability primitives for acknowledged local publication.
 *
 * <p>There is deliberately no non-atomic move or best-effort directory-force fallback.
 * A provider that cannot implement the required commit boundary fails the operation rather
 * than returning success with weaker crash semantics.</p>
 */
public final class FileSystemDurability {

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

    private FileSystemDurability() {
    }

    public static void createDirectoriesDurably(Path directory) throws IOException {
        Path absolute = directory.toAbsolutePath().normalize();
        if (Files.isDirectory(absolute)) {
            return;
        }
        Path parent = absolute.getParent();
        if (parent == null) {
            throw new IOException("Filesystem directory has no parent: " + directory);
        }
        createDirectoriesDurably(parent);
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

    public static void forceFile(Path file) throws IOException {
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.force(true);
        }
    }

    /** Writes a new complete temporary file and forces it before releasing its descriptor. */
    public static void writeAndForceNew(Path file, byte[] content) throws IOException {
        try (FileChannel channel = FileChannel.open(
                file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            ByteBuffer remaining = ByteBuffer.wrap(content);
            while (remaining.hasRemaining()) {
                channel.write(remaining);
            }
            channel.force(true);
        }
    }

    public static void atomicReplace(Path temporary, Path target) throws IOException {
        Path temporaryParent = temporary.toAbsolutePath().normalize().getParent();
        Path targetParent = target.toAbsolutePath().normalize().getParent();
        if (temporaryParent == null || !temporaryParent.equals(targetParent)) {
            throw new IOException("Atomic publication requires a same-directory temporary file: " + temporary);
        }
        Files.move(temporary, target,
            StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    public static void atomicReplaceAndForceParent(Path temporary, Path target) throws IOException {
        Path parent = target.toAbsolutePath().normalize().getParent();
        ensureDirectoryForceSupported(parent);
        atomicReplace(temporary, target);
        try {
            forceDirectoryAfterChange(parent);
        } catch (Exception directoryFailure) {
            throw new FileSystemCommitUncertainException(target, directoryFailure);
        }
    }

    public static boolean deleteAndForceParent(Path path) throws IOException {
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
            throw new FileSystemCommitUncertainException(path, directoryFailure);
        }
        return true;
    }

    static void forceDirectoryAfterChange(Path directory) throws IOException {
        DIRECTORY_FORCE_BATCHER.force(directory, FileSystemDurability::forceDirectory);
    }

    public static void forceDirectory(Path directory) throws IOException {
        Path absolute = directory.toAbsolutePath().normalize();
        try (FileChannel channel = FileChannel.open(absolute, StandardOpenOption.READ)) {
            channel.force(true);
            DIRECTORY_FORCE_VERIFIED.put(absolute, Boolean.TRUE);
        } catch (UnsupportedOperationException unsupported) {
            throw new IOException("Filesystem provider cannot force directory metadata: " + absolute,
                unsupported);
        }
    }

    public static void verifyDirectoryForceSupported(Path directory) throws IOException {
        Path absolute = directory.toAbsolutePath().normalize();
        if (!DIRECTORY_FORCE_VERIFIED.containsKey(absolute)) {
            forceDirectory(absolute);
        }
    }

    private static void ensureDirectoryForceSupported(Path directory) throws IOException {
        verifyDirectoryForceSupported(directory);
    }
}
