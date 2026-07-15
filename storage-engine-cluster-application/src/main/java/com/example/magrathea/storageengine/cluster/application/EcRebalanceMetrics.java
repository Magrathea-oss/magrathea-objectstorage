package com.example.magrathea.storageengine.cluster.application;

import java.util.concurrent.atomic.AtomicLong;

/** Payload-free counters for bounded fixed-EC placement transitions. */
public final class EcRebalanceMetrics {
    private final AtomicLong validations = new AtomicLong();
    private final AtomicLong unchangedObligations = new AtomicLong();
    private final AtomicLong movedCopies = new AtomicLong();
    private final AtomicLong publications = new AtomicLong();
    private final AtomicLong replays = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();
    private final AtomicLong fenced = new AtomicLong();

    void validation() { validations.incrementAndGet(); }
    void unchanged() { unchangedObligations.incrementAndGet(); }
    void movedCopy() { movedCopies.incrementAndGet(); }
    void publication() { publications.incrementAndGet(); }
    void replay() { replays.incrementAndGet(); }
    void failure() { failures.incrementAndGet(); }
    void fenced() { fenced.incrementAndGet(); }

    public Status status() {
        return new Status(validations.get(), unchangedObligations.get(), movedCopies.get(),
                publications.get(), replays.get(), failures.get(), fenced.get());
    }

    public record Status(long validations, long unchangedObligations, long movedCopies,
                         long publications, long replays, long failures, long fenced) { }
}
