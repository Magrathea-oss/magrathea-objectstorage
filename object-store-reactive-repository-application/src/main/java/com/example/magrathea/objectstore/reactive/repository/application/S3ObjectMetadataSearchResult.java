package com.example.magrathea.objectstore.reactive.repository.application;

import com.example.magrathea.objectstore.domain.aggregate.S3Object;

import java.util.List;
import java.util.Objects;

/**
 * Bounded result of a secondary metadata search query, including execution telemetry.
 */
public record S3ObjectMetadataSearchResult(
        List<S3Object> objects,
        int indexEntriesExamined,
        long durationMicros,
        boolean truncated,
        String drivingIndex) {

    public S3ObjectMetadataSearchResult {
        objects = List.copyOf(Objects.requireNonNull(objects, "objects must not be null"));
        if (indexEntriesExamined < 0) {
            throw new IllegalArgumentException("indexEntriesExamined must not be negative");
        }
        if (durationMicros < 0) {
            durationMicros = 0;
        }
        drivingIndex = drivingIndex == null ? "SCAN_FALLBACK" : drivingIndex;
    }
}
