package com.example.magrathea.storageengine.cluster.application;

import java.util.concurrent.atomic.AtomicLong;

/** Payload-free activity counters for bounded one-stripe clustered EC reads. */
public final class ClusterEcReadMetrics {
    private final AtomicLong reads = new AtomicLong();
    private final AtomicLong localSurvivors = new AtomicLong();
    private final AtomicLong remoteSurvivors = new AtomicLong();
    private final AtomicLong reconstructions = new AtomicLong();
    private final AtomicLong insufficient = new AtomicLong();
    private final AtomicLong changedReferences = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();

    void read() { reads.incrementAndGet(); }
    void localSurvivor() { localSurvivors.incrementAndGet(); }
    void remoteSurvivor() { remoteSurvivors.incrementAndGet(); }
    void reconstruction() { reconstructions.incrementAndGet(); }
    void insufficient() { insufficient.incrementAndGet(); }
    void changedReference() { changedReferences.incrementAndGet(); }
    void failure() { failures.incrementAndGet(); }

    public Status status() {
        return new Status(reads.get(), localSurvivors.get(), remoteSurvivors.get(),
                reconstructions.get(), insufficient.get(), changedReferences.get(),
                failures.get());
    }

    public record Status(long reads, long localSurvivors, long remoteSurvivors,
                         long reconstructions, long insufficientSurvivors,
                         long changedReferences, long failures) { }
}
