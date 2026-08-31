package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.valueobject.UploadId;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Process-local non-waiting fence between foreground multipart operations and expiry cleanup.
 *
 * <p>Foreground operations acquire a shared finite atomic lease before they read upload authority.
 * Cleanup acquires exclusive state only when no foreground lease exists. Neither side locks, waits,
 * parks, sleeps, schedules, or performs I/O while changing fence state. A request that races an
 * active cleanup receives no lease and can return a typed NoSuchUpload response without waiting.
 * After process restart no foreground operation survives, while durable multipart state remains
 * authoritative.</p>
 */
public final class MultipartUploadAccessFence {

    private final Map<String, FenceState> states = new ConcurrentHashMap<>();

    public Optional<ForegroundLease> tryAcquireForeground(UploadId uploadId) {
        String id = required(uploadId);
        for (;;) {
            FenceState state = state(id);
            FenceState.Foreground acquisition = state.tryAcquireForeground();
            if (acquisition == FenceState.Foreground.CLEANING) {
                return Optional.empty();
            }
            if (acquisition == FenceState.Foreground.DETACHED) {
                states.remove(id, state);
                continue;
            }
            return Optional.of(new ForegroundLease(
                    uploadId, () -> releaseForeground(id, state)));
        }
    }

    public Optional<CleanupLease> tryAcquireCleanup(UploadId uploadId) {
        String id = required(uploadId);
        for (;;) {
            FenceState state = state(id);
            FenceState.Cleanup acquisition = state.tryAcquireCleanup();
            if (acquisition == FenceState.Cleanup.DETACHED) {
                states.remove(id, state);
                continue;
            }
            if (acquisition == FenceState.Cleanup.DEFERRED) {
                return Optional.empty();
            }
            return Optional.of(new CleanupLease(
                    uploadId, () -> finishCleanup(id, state)));
        }
    }

    public int activeForegroundOperations(UploadId uploadId) {
        FenceState state = states.get(required(uploadId));
        return state == null ? 0 : state.activeForeground();
    }

    private FenceState state(String uploadId) {
        FenceState observed = states.get(uploadId);
        if (observed != null) {
            return observed;
        }
        FenceState fresh = new FenceState();
        FenceState raced = states.putIfAbsent(uploadId, fresh);
        return raced == null ? fresh : raced;
    }

    private void releaseForeground(String uploadId, FenceState state) {
        if (state.releaseForeground() && state.tryDetach()) {
            states.remove(uploadId, state);
        }
    }

    private void finishCleanup(String uploadId, FenceState state) {
        if (!state.finishCleanup()) {
            throw new IllegalStateException(
                    "multipart cleanup fence is not active: " + uploadId);
        }
        states.remove(uploadId, state);
    }

    private static String required(UploadId uploadId) {
        Objects.requireNonNull(uploadId, "uploadId must not be null");
        if (uploadId.value().isBlank()) {
            throw new IllegalArgumentException("uploadId must not be blank");
        }
        return uploadId.value();
    }

    private static final class FenceState {
        private static final int CLEANING = -1;
        private static final int DETACHED = -2;
        private final AtomicInteger state = new AtomicInteger();

        Foreground tryAcquireForeground() {
            for (;;) {
                int observed = state.get();
                if (observed == CLEANING) {
                    return Foreground.CLEANING;
                }
                if (observed == DETACHED) {
                    return Foreground.DETACHED;
                }
                if (observed == Integer.MAX_VALUE) {
                    throw new IllegalStateException(
                            "multipart foreground lease count exhausted");
                }
                if (state.compareAndSet(observed, observed + 1)) {
                    return Foreground.ACQUIRED;
                }
            }
        }

        Cleanup tryAcquireCleanup() {
            for (;;) {
                int observed = state.get();
                if (observed == DETACHED) {
                    return Cleanup.DETACHED;
                }
                if (observed == CLEANING || observed > 0) {
                    return Cleanup.DEFERRED;
                }
                if (state.compareAndSet(0, CLEANING)) {
                    return Cleanup.ACQUIRED;
                }
            }
        }

        boolean releaseForeground() {
            for (;;) {
                int observed = state.get();
                if (observed <= 0) {
                    throw new IllegalStateException(
                            "multipart foreground lease is not active");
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

        boolean finishCleanup() {
            return state.compareAndSet(CLEANING, DETACHED);
        }

        int activeForeground() {
            return Math.max(0, state.get());
        }

        enum Foreground { ACQUIRED, CLEANING, DETACHED }
        enum Cleanup { ACQUIRED, DEFERRED, DETACHED }
    }

    public static final class ForegroundLease implements AutoCloseable {
        private final UploadId uploadId;
        private final Runnable release;
        private final AtomicBoolean closed = new AtomicBoolean();

        private ForegroundLease(UploadId uploadId, Runnable release) {
            this.uploadId = uploadId;
            this.release = release;
        }

        public UploadId uploadId() {
            return uploadId;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                release.run();
            }
        }
    }

    public static final class CleanupLease implements AutoCloseable {
        private final UploadId uploadId;
        private final Runnable release;
        private final AtomicBoolean closed = new AtomicBoolean();

        private CleanupLease(UploadId uploadId, Runnable release) {
            this.uploadId = uploadId;
            this.release = release;
        }

        public UploadId uploadId() {
            return uploadId;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                release.run();
            }
        }
    }
}
