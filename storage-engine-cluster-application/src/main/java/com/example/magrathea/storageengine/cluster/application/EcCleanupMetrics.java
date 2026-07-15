package com.example.magrathea.storageengine.cluster.application;

import java.util.concurrent.atomic.AtomicLong;

/** Payload-free counters for exact retired EC artifact cleanup. */
public final class EcCleanupMetrics {
    private final AtomicLong retirements = new AtomicLong();
    private final AtomicLong claims = new AtomicLong();
    private final AtomicLong authorizations = new AtomicLong();
    private final AtomicLong deletes = new AtomicLong();
    private final AtomicLong alreadyMissing = new AtomicLong();
    private final AtomicLong completions = new AtomicLong();
    private final AtomicLong blocked = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();

    void retirement() { retirements.incrementAndGet(); }
    void claim() { claims.incrementAndGet(); }
    void authorization() { authorizations.incrementAndGet(); }
    void delete() { deletes.incrementAndGet(); }
    void missing() { alreadyMissing.incrementAndGet(); }
    void completion() { completions.incrementAndGet(); }
    void blocked() { blocked.incrementAndGet(); }
    void failure() { failures.incrementAndGet(); }

    public Status status() {
        return new Status(retirements.get(), claims.get(), authorizations.get(),
                deletes.get(), alreadyMissing.get(), completions.get(), blocked.get(),
                failures.get());
    }

    public record Status(long retirements, long claims, long authorizations,
                         long deletes, long alreadyMissing, long completions,
                         long blocked, long failures) { }
}
