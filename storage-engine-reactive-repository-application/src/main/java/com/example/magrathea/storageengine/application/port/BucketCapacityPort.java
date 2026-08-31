package com.example.magrathea.storageengine.application.port;

import reactor.core.publisher.Mono;

import java.util.Optional;

/**
 * Durable logical-byte quota accounting for storage-engine buckets.
 * Reservations are atomic and remain private until an object reference commits.
 */
public interface BucketCapacityPort {

    Mono<Reservation> reserve(String bucket, String objectKey, long requestedBytes, long replacedBytes);

    Mono<BucketCapacity> configureQuota(String bucket, long quotaBytes);

    Mono<BucketCapacity> capacity(String bucket);

    /**
     * Constant-time lock-free evidence for lifecycle-owned health observation.
     *
     * <p>Implementations that cannot publish atomic observations return empty rather than making
     * maintenance wait for foreground admission state or fabricating a healthy value.</p>
     */
    default Optional<BucketCapacity> maintenanceSnapshot(String bucket) {
        return Optional.empty();
    }

    /** Adjusts an active reservation to the measured streaming byte count before publication. */
    Mono<Reservation> resize(Reservation reservation, long requestedBytes);

    record Reservation(
            String id,
            String bucket,
            String objectKey,
            long requestedBytes,
            long replacedBytes) {
    }

    record BucketCapacity(
            String bucket,
            long usedBytes,
            long reservedBytes,
            long quotaBytes,
            long rejectedReservations,
            long lastRejectedBytes) {
        public boolean limited() {
            return quotaBytes >= 0;
        }
    }

    Mono<BucketCapacity> commit(Reservation reservation, long committedBytes);

    Mono<Void> release(Reservation reservation);
}
