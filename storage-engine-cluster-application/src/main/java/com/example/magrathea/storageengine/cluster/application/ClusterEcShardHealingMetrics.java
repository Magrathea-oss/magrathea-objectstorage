package com.example.magrathea.storageengine.cluster.application;

import java.util.concurrent.atomic.AtomicLong;

/** Payload-free bounded activity counters for geometry-bound EC shard monitoring and healing. */
public final class ClusterEcShardHealingMetrics {
    private final AtomicLong scans = new AtomicLong();
    private final AtomicLong healthy = new AtomicLong();
    private final AtomicLong unavailable = new AtomicLong();
    private final AtomicLong corrupt = new AtomicLong();
    private final AtomicLong ensures = new AtomicLong();
    private final AtomicLong deduplications = new AtomicLong();
    private final AtomicLong claims = new AtomicLong();
    private final AtomicLong survivorReads = new AtomicLong();
    private final AtomicLong reconstructions = new AtomicLong();
    private final AtomicLong replacements = new AtomicLong();
    private final AtomicLong retries = new AtomicLong();
    private final AtomicLong blocked = new AtomicLong();
    private final AtomicLong obsolete = new AtomicLong();
    private final AtomicLong succeeded = new AtomicLong();

    void scan() { scans.incrementAndGet(); }
    void healthy() { healthy.incrementAndGet(); }
    void unavailable() { unavailable.incrementAndGet(); }
    void corrupt() { corrupt.incrementAndGet(); }
    void ensure() { ensures.incrementAndGet(); }
    void deduplicated() { deduplications.incrementAndGet(); }
    void claim() { claims.incrementAndGet(); }
    void survivorRead() { survivorReads.incrementAndGet(); }
    void reconstruction() { reconstructions.incrementAndGet(); }
    void replacement() { replacements.incrementAndGet(); }
    void retry() { retries.incrementAndGet(); }
    void blocked() { blocked.incrementAndGet(); }
    void obsolete() { obsolete.incrementAndGet(); }
    void succeeded() { succeeded.incrementAndGet(); }

    public Status status() {
        return new Status(scans.get(), healthy.get(), unavailable.get(), corrupt.get(),
                ensures.get(), deduplications.get(), claims.get(), survivorReads.get(),
                reconstructions.get(), replacements.get(), retries.get(), blocked.get(),
                obsolete.get(), succeeded.get());
    }

    public record Status(
            long scans,
            long healthy,
            long unavailable,
            long corrupt,
            long ensures,
            long deduplications,
            long claims,
            long survivorReads,
            long reconstructions,
            long replacements,
            long retries,
            long blocked,
            long obsolete,
            long succeeded) { }
}
