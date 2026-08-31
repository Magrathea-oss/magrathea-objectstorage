package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.storageengine.domain.valueobject.ManifestId;

import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Process-local read/retirement fence for immutable manifest generations.
 *
 * <p>A reader uses finite atomic try-acquisition: it either owns the exact generation before
 * retirement begins or observes retirement and retries latest-reference resolution. Retirement
 * becomes exclusive only when that generation has no prepared or active readers. Neither side
 * locks, waits, parks, sleeps, schedules, or performs I/O while changing fence state. After process
 * restart no reader survives, so durable latest-reference liveness remains authoritative.</p>
 */
final class ManifestAccessFence {

    private final Map<UUID, FenceState> states = new ConcurrentHashMap<>();

    Optional<ReadLease> tryAcquire(ManifestId manifestId) {
        UUID id = manifestId.value();
        for (;;) {
            FenceState state = state(id);
            FenceState.Acquisition acquisition = state.tryAcquire();
            if (acquisition == FenceState.Acquisition.RETIRING) {
                return Optional.empty();
            }
            if (acquisition == FenceState.Acquisition.DETACHED) {
                states.remove(id, state);
                continue;
            }
            return Optional.of(new ReadLease(
                    manifestId, () -> release(id, state)));
        }
    }

    boolean beginRetirement(UUID manifestId) {
        for (;;) {
            FenceState state = state(manifestId);
            FenceState.Retirement retirement = state.tryBeginRetirement();
            if (retirement == FenceState.Retirement.DETACHED) {
                states.remove(manifestId, state);
                continue;
            }
            return retirement == FenceState.Retirement.ACQUIRED;
        }
    }

    void finishRetirement(UUID manifestId) {
        FenceState state = states.get(manifestId);
        if (state == null || !state.finishRetirement()) {
            throw new IllegalStateException(
                    "manifest retirement fence is not active: " + manifestId);
        }
        states.remove(manifestId, state);
    }

    int activeReaders(UUID manifestId) {
        FenceState state = states.get(manifestId);
        return state == null ? 0 : state.activeReaders();
    }

    private FenceState state(UUID manifestId) {
        FenceState observed = states.get(manifestId);
        if (observed != null) return observed;
        FenceState fresh = new FenceState();
        FenceState raced = states.putIfAbsent(manifestId, fresh);
        return raced == null ? fresh : raced;
    }

    private void release(UUID manifestId, FenceState state) {
        if (state.release() && state.tryDetach()) {
            states.remove(manifestId, state);
        }
    }

    private static final class FenceState {
        private static final int RETIRING = -1;
        private static final int DETACHED = -2;
        private final AtomicInteger state = new AtomicInteger();

        Acquisition tryAcquire() {
            for (;;) {
                int observed = state.get();
                if (observed == RETIRING) return Acquisition.RETIRING;
                if (observed == DETACHED) return Acquisition.DETACHED;
                if (observed == Integer.MAX_VALUE) {
                    throw new IllegalStateException(
                            "manifest reader count exhausted");
                }
                if (state.compareAndSet(observed, observed + 1)) {
                    return Acquisition.ACQUIRED;
                }
            }
        }

        Retirement tryBeginRetirement() {
            for (;;) {
                int observed = state.get();
                if (observed == DETACHED) return Retirement.DETACHED;
                if (observed == RETIRING || observed > 0) {
                    return Retirement.DEFERRED;
                }
                if (state.compareAndSet(0, RETIRING)) {
                    return Retirement.ACQUIRED;
                }
            }
        }

        boolean release() {
            for (;;) {
                int observed = state.get();
                if (observed <= 0) {
                    throw new IllegalStateException(
                            "manifest read lease is not active");
                }
                int remaining = observed - 1;
                if (state.compareAndSet(observed, remaining)) {
                    return remaining == 0;
                }
            }
        }

        boolean tryDetach() {
            return state.compareAndSet(0, DETACHED);
        }

        boolean finishRetirement() {
            return state.compareAndSet(RETIRING, DETACHED);
        }

        int activeReaders() {
            return Math.max(0, state.get());
        }

        enum Acquisition { ACQUIRED, RETIRING, DETACHED }
        enum Retirement { ACQUIRED, DEFERRED, DETACHED }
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
