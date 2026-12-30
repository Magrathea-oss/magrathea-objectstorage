package com.example.magrathea.objectstore.reactive.repository.application;

import reactor.core.publisher.Mono;

/**
 * Maintenance port for zero-jitter background compaction of on-disk LSM reference and secondary
 * metadata indexes via {@code SystemHealthMaintenanceCoordinator}.
 */
public interface S3ReferenceIndexCompactionPort {

    record CompactionReport(
            int primarySstablesBefore,
            int primarySstablesAfter,
            int secondarySstablesBefore,
            int secondarySstablesAfter,
            long durationMillis) {
    }

    Mono<CompactionReport> compactReferenceIndexes();
}
