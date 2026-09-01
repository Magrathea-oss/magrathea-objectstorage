package com.example.magrathea.storageengine.cluster.application;

import java.time.Clock;
import java.time.Instant;

/** Process-local clock source sampled only to produce signed fixed-voter attestations. */
@FunctionalInterface
public interface MaintenanceTimeSource {
    Instant now();

    static MaintenanceTimeSource systemUtc() {
        Clock clock = Clock.systemUTC();
        return clock::instant;
    }
}
