package com.example.magrathea.storageengine.infrastructure.filesystem;

import java.nio.file.Path;

/** Atomic filesystem mutation is visible, but forcing its directory entry failed. */
public final class FileSystemCommitUncertainException extends RuntimeException {

    private final Path target;

    FileSystemCommitUncertainException(Path target, Exception cause) {
        super("Filesystem publication completed but directory durability could not be confirmed", cause);
        this.target = target;
    }

    public Path target() {
        return target;
    }
}
