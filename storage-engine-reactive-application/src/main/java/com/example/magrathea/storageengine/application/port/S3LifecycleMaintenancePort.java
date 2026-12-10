package com.example.magrathea.storageengine.application.port;

import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import com.example.magrathea.storageengine.domain.valueobject.VersionId;
import reactor.core.publisher.Mono;

import java.time.ZonedDateTime;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Internal bounded reference access used by calendar-owned S3 lifecycle maintenance. */
public interface S3LifecycleMaintenancePort {

    Mono<Page> findPageAfter(Optional<Coordinate> afterExclusive, int limit);

    /** Removes only the exact committed generation represented by {@code candidate}. */
    Mono<DeleteOutcome> deleteIfCurrent(Candidate candidate);

    record Coordinate(String bucket, String key) {
        public Coordinate {
            requireText(bucket, "bucket");
            requireText(key, "key");
        }
    }

    record Candidate(
            Coordinate coordinate,
            ZonedDateTime lastModified,
            ManifestId manifestId,
            VersionId versionId,
            long size) {
        public Candidate {
            Objects.requireNonNull(coordinate, "coordinate must not be null");
            Objects.requireNonNull(lastModified, "lastModified must not be null");
            Objects.requireNonNull(manifestId, "manifestId must not be null");
            Objects.requireNonNull(versionId, "versionId must not be null");
            if (size < 0) {
                throw new IllegalArgumentException("size must be non-negative");
            }
        }
    }

    record Page(List<Candidate> candidates, boolean hasMore) {
        public Page {
            candidates = List.copyOf(Objects.requireNonNull(
                    candidates, "candidates must not be null"));
        }
    }

    enum DeleteOutcome {
        DELETED,
        STALE_GENERATION,
        RETAINED
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }
}
