package com.example.magrathea.storageengine.application.port;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Bounded read-only inventory of capacity entries already committed to durable configuration.
 *
 * <p>The lifecycle-owned health provider receives this projection instead of
 * {@link BucketCapacityPort}, so it has no API for bucket creation, quota configuration,
 * reservation, commit, release, correction, or deletion. Implementations publish immutable
 * lock-free observations in canonical bucket order and identify the exact process-local inventory
 * generation used by each page.</p>
 */
public interface ConfiguredBucketCapacityAuditSource {

    /** Emits at most {@code maximumRecords} durable entries after the exclusive bucket cursor. */
    ConfiguredCapacityPage configuredCapacityAuditPageAfter(
            Optional<String> afterExclusive, long maximumRecords);

    /** Revalidates the inventory identity after observation and before findings publication. */
    ConfiguredCapacityState currentConfiguredCapacityAuditState();

    record ConfiguredCapacityIdentity(String processEpoch, long generation) {
        public ConfiguredCapacityIdentity {
            processEpoch = requireText(processEpoch, "processEpoch");
            if (generation < 0) {
                throw new IllegalArgumentException(
                        "configured capacity generation must be non-negative");
            }
        }
    }

    record ConfiguredCapacityObservation(
            String bucket,
            long usedBytes,
            long reservedBytes,
            long quotaBytes,
            long rejectedReservations,
            long lastRejectedBytes) {
        public ConfiguredCapacityObservation {
            bucket = requireText(bucket, "bucket");
            if (usedBytes < 0 || reservedBytes < 0 || quotaBytes < -1
                    || rejectedReservations < 0 || lastRejectedBytes < 0) {
                throw new IllegalArgumentException(
                        "configured capacity observation counters are inconsistent");
            }
        }
    }

    record ConfiguredCapacityPage(
            ConfiguredCapacityIdentity identity,
            List<ConfiguredCapacityObservation> records,
            boolean stable) {
        public ConfiguredCapacityPage {
            Objects.requireNonNull(identity, "identity must not be null");
            records = List.copyOf(records);
        }
    }

    record ConfiguredCapacityState(
            ConfiguredCapacityIdentity identity,
            boolean stable) {
        public ConfiguredCapacityState {
            Objects.requireNonNull(identity, "identity must not be null");
        }
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }
}
