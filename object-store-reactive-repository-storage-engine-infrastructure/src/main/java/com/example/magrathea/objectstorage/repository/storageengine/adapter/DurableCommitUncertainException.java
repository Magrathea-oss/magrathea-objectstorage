package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import java.nio.file.Path;

/**
 * Atomic namespace mutation completed, but forcing its directory entry failed.
 * The target may be visible and must be reconciled; callers must not delete either
 * the preceding or replacement payload as ordinary pre-commit cleanup.
 */
final class DurableCommitUncertainException extends RuntimeException {

    private final Path target;
    private final boolean replacementVisible;

    DurableCommitUncertainException(Path target, Exception cause) {
        this(target, cause, false);
    }

    private DurableCommitUncertainException(
            Path target, Throwable cause, boolean replacementVisible) {
        super("Filesystem publication completed but directory durability could not be confirmed", cause);
        this.target = target;
        this.replacementVisible = replacementVisible;
    }

    DurableCommitUncertainException withReplacementVisible(boolean visible) {
        return new DurableCommitUncertainException(target, this, visible);
    }

    Path target() {
        return target;
    }

    boolean replacementVisible() {
        return replacementVisible;
    }
}
