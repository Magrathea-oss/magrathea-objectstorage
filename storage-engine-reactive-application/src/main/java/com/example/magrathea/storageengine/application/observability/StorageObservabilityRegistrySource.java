package com.example.magrathea.storageengine.application.observability;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Constant-time, aggregate evidence about one process-local observability registry.
 *
 * <p>Snapshots contain counts and hard capacities only. Implementations must not expose
 * meter names, tags, correlation identifiers, resource identities, exporter details, or
 * retained telemetry payloads. Reading a snapshot must not enumerate or mutate a registry.</p>
 */
@FunctionalInterface
public interface StorageObservabilityRegistrySource {

    RegistryObservation registryObservation();

    record RegistryObservation(
            String sourceId,
            int retainedTimerIdentities,
            int maximumTimerIdentities,
            int retainedCounterIdentities,
            int maximumCounterIdentities,
            boolean overflowTimerPresent,
            boolean overflowCounterPresent,
            long blockedIdentityOffers,
            long generation) {

        private static final Pattern SAFE_SOURCE_ID =
                Pattern.compile("[a-z0-9][a-z0-9-]{0,63}");

        public RegistryObservation {
            sourceId = Objects.requireNonNull(sourceId, "sourceId must not be null");
            if (!SAFE_SOURCE_ID.matcher(sourceId).matches()) {
                throw new IllegalArgumentException(
                        "observability registry sourceId is invalid");
            }
            requireBounded(retainedTimerIdentities, maximumTimerIdentities,
                    "timer identities");
            requireBounded(retainedCounterIdentities, maximumCounterIdentities,
                    "counter identities");
            if (blockedIdentityOffers < 0 || generation < 0) {
                throw new IllegalArgumentException(
                        "observability registry counters must be non-negative");
            }
            if (overflowTimerPresent
                    && retainedTimerIdentities < maximumTimerIdentities) {
                throw new IllegalArgumentException(
                        "overflow timer requires a full timer identity registry");
            }
            if (overflowCounterPresent
                    && retainedCounterIdentities < maximumCounterIdentities) {
                throw new IllegalArgumentException(
                        "overflow counter requires a full counter identity registry");
            }
            if (blockedIdentityOffers > 0
                    && !overflowTimerPresent && !overflowCounterPresent) {
                throw new IllegalArgumentException(
                        "blocked identity offers require an overflow instrument");
            }
        }

        public int overflowMeterCount() {
            return (overflowTimerPresent ? 1 : 0)
                    + (overflowCounterPresent ? 1 : 0);
        }

        public int retainedManagedMeters() {
            return retainedTimerIdentities + retainedCounterIdentities
                    + overflowMeterCount();
        }

        public int maximumManagedMeters() {
            return maximumTimerIdentities + maximumCounterIdentities + 2;
        }

        private static void requireBounded(
                int retained,
                int maximum,
                String name) {
            if (maximum <= 0 || retained < 0 || retained > maximum) {
                throw new IllegalArgumentException(
                        "observability " + name + " exceed the configured hard bound");
            }
        }
    }
}
