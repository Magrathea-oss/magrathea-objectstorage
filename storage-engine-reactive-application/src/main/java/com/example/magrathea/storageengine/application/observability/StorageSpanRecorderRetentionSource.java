package com.example.magrathea.storageengine.application.observability;

import java.util.Objects;

/**
 * Count-only view of one process-local storage span recorder's finite retention.
 *
 * <p>The view exposes no recorded span, payload, recorder operation, exporter, or
 * deletion authority.</p>
 */
@FunctionalInterface
public interface StorageSpanRecorderRetentionSource {

    RetentionObservation retentionObservation();

    record RetentionObservation(
            String sourceId,
            long retainedSpanRecords,
            long maximumRetainedSpanRecords,
            long blockedSpanRecordOffers,
            long generation) {

        public RetentionObservation {
            Objects.requireNonNull(sourceId, "sourceId must not be null");
            if (sourceId.isBlank()) {
                throw new IllegalArgumentException("sourceId must not be blank");
            }
            if (retainedSpanRecords < 0
                    || maximumRetainedSpanRecords < 0
                    || blockedSpanRecordOffers < 0
                    || generation < 0) {
                throw new IllegalArgumentException(
                        "span recorder retention counts must not be negative");
            }
            if (retainedSpanRecords > maximumRetainedSpanRecords) {
                throw new IllegalArgumentException(
                        "retained span records exceed maximum retention");
            }
        }
    }
}
