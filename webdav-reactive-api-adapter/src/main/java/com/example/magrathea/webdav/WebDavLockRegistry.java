package com.example.magrathea.webdav;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Bounded, TTL-governed advisory exclusive write lock registry shared by WebDAV (G10)
 * and the Samba VFS gRPC gateway (G11).
 *
 * <p>Provides explicit non-POSIX advisory exclusive lock semantics without introducing
 * any parallel filesystem state. Expired locks are evicted lazily and capacity is strictly
 * bounded to {@code maxLocks}.</p>
 */
public final class WebDavLockRegistry {

    private final int maxLocks;
    private final Duration defaultTtl;
    private final Duration maxTtl;
    private final Clock clock;
    private final ConcurrentHashMap<String, LockEntry> locks = new ConcurrentHashMap<>();

    public WebDavLockRegistry(int maxLocks, Duration defaultTtl, Duration maxTtl, Clock clock) {
        if (maxLocks <= 0) {
            throw new IllegalArgumentException("maxLocks must be > 0");
        }
        this.maxLocks = maxLocks;
        this.defaultTtl = Objects.requireNonNull(defaultTtl, "defaultTtl must not be null");
        this.maxTtl = Objects.requireNonNull(maxTtl, "maxTtl must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    public LockAcquireResult acquire(String bucket, String key, String owner, Duration requestedTtl) {
        String resourceKey = resourceKey(bucket, key);
        Instant now = clock.instant();
        Duration effectiveTtl = clampTtl(requestedTtl);
        Instant expiresAt = now.plus(effectiveTtl);

        synchronized (locks) {
            evictExpired(now);
            LockEntry existing = locks.get(resourceKey);
            if (existing != null && existing.expiresAt().isAfter(now)) {
                return LockAcquireResult.conflict(existing);
            }
            if (existing == null && locks.size() >= maxLocks) {
                return LockAcquireResult.capacityExceeded();
            }
            String token = "opaquelocktoken:" + UUID.randomUUID();
            LockEntry created = new LockEntry(
                    token,
                    bucket,
                    key,
                    owner == null || owner.isBlank() ? "unknown" : owner,
                    now,
                    expiresAt);
            locks.put(resourceKey, created);
            return LockAcquireResult.acquired(created);
        }
    }

    public boolean isWriteAllowed(String bucket, String key, String ifOrLockTokenHeader) {
        String resourceKey = resourceKey(bucket, key);
        Instant now = clock.instant();
        LockEntry existing = locks.get(resourceKey);
        if (existing == null) {
            return true;
        }
        if (!existing.expiresAt().isAfter(now)) {
            locks.remove(resourceKey, existing);
            return true;
        }
        if (ifOrLockTokenHeader == null || ifOrLockTokenHeader.isBlank()) {
            return false;
        }
        return ifOrLockTokenHeader.contains(existing.token());
    }

    public Optional<LockEntry> activeLock(String bucket, String key) {
        String resourceKey = resourceKey(bucket, key);
        Instant now = clock.instant();
        LockEntry existing = locks.get(resourceKey);
        if (existing == null) {
            return Optional.empty();
        }
        if (!existing.expiresAt().isAfter(now)) {
            locks.remove(resourceKey, existing);
            return Optional.empty();
        }
        return Optional.of(existing);
    }

    public ReleaseResult release(String bucket, String key, String rawLockTokenHeader) {
        String resourceKey = resourceKey(bucket, key);
        Instant now = clock.instant();
        String normalizedToken = normalizeToken(rawLockTokenHeader);
        if (normalizedToken.isEmpty()) {
            return ReleaseResult.TOKEN_MISMATCH;
        }
        synchronized (locks) {
            evictExpired(now);
            LockEntry existing = locks.get(resourceKey);
            if (existing == null) {
                return ReleaseResult.NOT_LOCKED;
            }
            if (!existing.token().equals(normalizedToken)) {
                return ReleaseResult.TOKEN_MISMATCH;
            }
            locks.remove(resourceKey);
            return ReleaseResult.RELEASED;
        }
    }

    public int activeLockCount() {
        evictExpired(clock.instant());
        return locks.size();
    }

    private void evictExpired(Instant now) {
        Iterator<Map.Entry<String, LockEntry>> it = locks.entrySet().iterator();
        while (it.hasNext()) {
            if (!it.next().getValue().expiresAt().isAfter(now)) {
                it.remove();
            }
        }
    }

    private Duration clampTtl(Duration requested) {
        if (requested == null || requested.isZero() || requested.isNegative()) {
            return defaultTtl;
        }
        return requested.compareTo(maxTtl) > 0 ? maxTtl : requested;
    }

    private static String resourceKey(String bucket, String key) {
        return Objects.requireNonNull(bucket, "bucket must not be null")
                + "/"
                + (key == null ? "" : key);
    }

    private static String normalizeToken(String raw) {
        if (raw == null) {
            return "";
        }
        String trimmed = raw.trim();
        if (trimmed.startsWith("<") && trimmed.endsWith(">") && trimmed.length() > 2) {
            trimmed = trimmed.substring(1, trimmed.length() - 1).trim();
        }
        return trimmed;
    }

    public record LockEntry(
            String token,
            String bucket,
            String key,
            String owner,
            Instant acquiredAt,
            Instant expiresAt) {
    }

    public enum AcquireStatus {
        ACQUIRED,
        CONFLICT,
        CAPACITY_EXCEEDED
    }

    public record LockAcquireResult(
            AcquireStatus status,
            LockEntry entry) {

        static LockAcquireResult acquired(LockEntry entry) {
            return new LockAcquireResult(AcquireStatus.ACQUIRED, entry);
        }

        static LockAcquireResult conflict(LockEntry existing) {
            return new LockAcquireResult(AcquireStatus.CONFLICT, existing);
        }

        static LockAcquireResult capacityExceeded() {
            return new LockAcquireResult(AcquireStatus.CAPACITY_EXCEEDED, null);
        }
    }

    public enum ReleaseResult {
        RELEASED,
        NOT_LOCKED,
        TOKEN_MISMATCH
    }
}
