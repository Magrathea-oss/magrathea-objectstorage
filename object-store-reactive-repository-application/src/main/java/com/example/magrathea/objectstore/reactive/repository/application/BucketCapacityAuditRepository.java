package com.example.magrathea.objectstore.reactive.repository.application;

import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Bounded read-only access to committed logical lengths and capacity observations.
 *
 * <p>The lifecycle-owned health provider uses this port only for buckets that appear in durable
 * latest-object references. A page is valid only while its process-local epoch and logical-reference
 * generation remain stable. Reconstruction or a concurrent logical reference mutation invalidates a
 * partial accumulator before it can produce a finding. Capacity observations are atomic snapshots;
 * this port never reserves, commits, releases, or configures quota authority.</p>
 */
public interface BucketCapacityAuditRepository {

    /** Emits at most {@code limit} committed references in canonical bucket/key order. */
    Mono<ReferencePage> findCapacityAuditPageAfter(
            Optional<ReferenceCoordinate> afterExclusive, long limit);

    /** Revalidates the reference identity after page processing and before publishing a finding. */
    SnapshotState currentCapacityAuditSnapshot();

    /**
     * Performs one constant-time canonical-map lookup for committed reference membership.
     * The returned identity lets a caller reject a lookup that raced a logical mutation.
     */
    BucketReferencePresence capacityAuditBucketPresence(String bucket);

    /** Returns lock-free process-local admission evidence, if the capacity provider supports it. */
    Optional<CapacityObservation> capacityObservation(String bucket);

    record CapacityObservation(
            String bucket,
            long usedBytes,
            long reservedBytes,
            long quotaBytes,
            long rejectedReservations,
            long lastRejectedBytes) {
        public CapacityObservation {
            bucket = requireText(bucket, "bucket");
            if (usedBytes < 0 || reservedBytes < 0 || quotaBytes < -1
                    || rejectedReservations < 0 || lastRejectedBytes < 0) {
                throw new IllegalArgumentException(
                        "capacity observation counters are inconsistent");
            }
        }
    }

    record ReferenceCoordinate(String bucket, String objectKey) {
        public ReferenceCoordinate {
            bucket = requireText(bucket, "bucket");
            objectKey = requireText(objectKey, "objectKey");
        }
    }

    record CommittedLength(ReferenceCoordinate coordinate, long length) {
        public CommittedLength {
            Objects.requireNonNull(coordinate, "coordinate must not be null");
            if (length < 0) {
                throw new IllegalArgumentException(
                        "committed logical length must be non-negative");
            }
        }
    }

    record SnapshotIdentity(String processEpoch, long generation) {
        public SnapshotIdentity {
            processEpoch = requireText(processEpoch, "processEpoch");
            if (generation < 0) {
                throw new IllegalArgumentException(
                        "reference generation must be non-negative");
            }
        }
    }

    record SnapshotState(SnapshotIdentity identity, boolean stable) {
        public SnapshotState {
            Objects.requireNonNull(identity, "identity must not be null");
        }
    }

    record BucketReferencePresence(
            SnapshotIdentity identity,
            boolean referenced,
            boolean stable) {
        public BucketReferencePresence {
            Objects.requireNonNull(identity, "identity must not be null");
        }
    }

    record ReferencePage(
            SnapshotIdentity identity,
            List<CommittedLength> records,
            boolean stable) {
        public ReferencePage {
            Objects.requireNonNull(identity, "identity must not be null");
            records = List.copyOf(records);
        }
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }
}
