package com.example.magrathea.storageengine.application.port;

import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Lock-free concurrent pin registry protecting deduplicated artifacts that have been matched by
 * an in-flight upload whose owning manifest is not yet committed to disk (ADR 0135).
 *
 * <p>Prevents the classic dedup-vs-GC TOCTOU race:
 * <ol>
 *   <li>An upload matching a dedup entry pins the referenced artifact UUID(s) first and then
 *       verifies physical artifact existence on disk before reusing them.</li>
 *   <li>Concurrent garbage collection checks {@link #isPinned(UUID)} while holding the manifest
 *       lifecycle write lock and defers reclamation of any obsolete manifest whose artifact is
 *       pinned in-flight until the new manifest commits and releases its {@link PinHandle}.</li>
 * </ol>
 */
public final class DedupArtifactPinRegistry {

    public static final String WRITE_SCOPE_CONTEXT_KEY = "magrathea.dedup.writePinScope";

    private static final DedupArtifactPinRegistry SHARED = new DedupArtifactPinRegistry();

    private final ConcurrentHashMap<UUID, AtomicInteger> activePins = new ConcurrentHashMap<>();

    public static DedupArtifactPinRegistry shared() {
        return SHARED;
    }

    public WritePinScope openWriteScope() {
        return new WritePinScope(this);
    }

    public PinHandle pin(Collection<UUID> artifactIds) {
        Objects.requireNonNull(artifactIds, "artifactIds must not be null");
        List<UUID> distinct = artifactIds.stream().filter(Objects::nonNull).distinct().toList();
        for (UUID id : distinct) {
            activePins.compute(id, (ignored, count) -> {
                if (count == null) {
                    return new AtomicInteger(1);
                }
                count.incrementAndGet();
                return count;
            });
        }
        return new PinHandle(this, distinct);
    }

    public boolean isPinned(UUID artifactId) {
        if (artifactId == null) {
            return false;
        }
        AtomicInteger counter = activePins.get(artifactId);
        return counter != null && counter.get() > 0;
    }

    public int activePinnedArtifactCount() {
        return activePins.size();
    }

    private void unpinAll(List<UUID> ids) {
        for (UUID id : ids) {
            activePins.computeIfPresent(id, (ignored, count) ->
                count.decrementAndGet() <= 0 ? null : count);
        }
    }

    public static final class PinHandle implements AutoCloseable {
        private final DedupArtifactPinRegistry registry;
        private final List<UUID> pinnedIds;
        private final AtomicBoolean closed = new AtomicBoolean();

        private PinHandle(DedupArtifactPinRegistry registry, List<UUID> pinnedIds) {
            this.registry = registry;
            this.pinnedIds = pinnedIds;
        }

        public List<UUID> pinnedIds() {
            return pinnedIds;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true) && !pinnedIds.isEmpty()) {
                registry.unpinAll(pinnedIds);
            }
        }
    }

    public static final class WritePinScope implements AutoCloseable {
        private final DedupArtifactPinRegistry registry;
        private final CopyOnWriteArrayList<PinHandle> handles = new CopyOnWriteArrayList<>();

        private WritePinScope(DedupArtifactPinRegistry registry) {
            this.registry = registry;
        }

        public PinHandle pin(Collection<UUID> artifactIds) {
            PinHandle handle = registry.pin(artifactIds);
            handles.add(handle);
            return handle;
        }

        @Override
        public void close() {
            for (PinHandle handle : handles) {
                handle.close();
            }
            handles.clear();
        }
    }
}
