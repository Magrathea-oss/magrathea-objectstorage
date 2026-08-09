package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.storageengine.domain.valueobject.ManifestId;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Process-local read/retirement fence for immutable manifest generations.
 *
 * <p>A reader either acquires a generation before retirement begins or observes the retiring
 * state and retries latest-reference resolution. Retirement becomes exclusive only when the
 * generation has no prepared or active readers. After process restart no reader survives, so
 * durable latest-reference liveness remains authoritative.</p>
 */
final class ManifestAccessFence {

    private final ReentrantLock lock = new ReentrantLock(true);
    private final Map<UUID, Integer> readers = new HashMap<>();
    private final Set<UUID> retiring = new HashSet<>();

    Optional<ReadLease> tryAcquire(ManifestId manifestId) {
        UUID id = manifestId.value();
        lock.lock();
        try {
            if (retiring.contains(id)) {
                return Optional.empty();
            }
            readers.merge(id, 1, Integer::sum);
            return Optional.of(new ReadLease(manifestId, () -> release(id)));
        } finally {
            lock.unlock();
        }
    }

    boolean beginRetirement(UUID manifestId) {
        lock.lock();
        try {
            if (retiring.contains(manifestId) || readers.containsKey(manifestId)) {
                return false;
            }
            retiring.add(manifestId);
            return true;
        } finally {
            lock.unlock();
        }
    }

    void finishRetirement(UUID manifestId) {
        lock.lock();
        try {
            retiring.remove(manifestId);
        } finally {
            lock.unlock();
        }
    }

    int activeReaders(UUID manifestId) {
        lock.lock();
        try {
            return readers.getOrDefault(manifestId, 0);
        } finally {
            lock.unlock();
        }
    }

    private void release(UUID manifestId) {
        lock.lock();
        try {
            readers.computeIfPresent(manifestId,
                (ignored, count) -> count > 1 ? count - 1 : null);
        } finally {
            lock.unlock();
        }
    }

    static final class ReadLease implements AutoCloseable {
        private final ManifestId manifestId;
        private final Runnable release;
        private final AtomicBoolean closed = new AtomicBoolean();

        private ReadLease(ManifestId manifestId, Runnable release) {
            this.manifestId = manifestId;
            this.release = release;
        }

        ManifestId manifestId() {
            return manifestId;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                release.run();
            }
        }
    }
}
