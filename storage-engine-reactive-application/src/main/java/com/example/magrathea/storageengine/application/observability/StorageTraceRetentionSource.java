package com.example.magrathea.storageengine.application.observability;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Constant-time aggregate evidence for request-parent spans retained by one process.
 *
 * <p>The source exposes counts and a hard capacity only. It must not expose correlation,
 * request, trace, span, resource, attribute, sampler, processor, or exporter identity.
 * Reading the source must not end, remove, flush, sample, or export a span.</p>
 */
@FunctionalInterface
public interface StorageTraceRetentionSource {

    RetentionObservation retentionObservation();

    record RetentionObservation(
            String sourceId,
            int activeRequestParents,
            int maximumActiveRequestParents,
            long blockedRequestParentAdmissions,
            long completedRequestParents,
            long generation) {

        private static final Pattern SAFE_SOURCE_ID =
                Pattern.compile("[a-z0-9][a-z0-9-]{0,63}");

        public RetentionObservation {
            sourceId = Objects.requireNonNull(sourceId, "sourceId must not be null");
            if (!SAFE_SOURCE_ID.matcher(sourceId).matches()) {
                throw new IllegalArgumentException(
                        "trace retention sourceId is invalid");
            }
            if (maximumActiveRequestParents <= 0
                    || activeRequestParents < 0
                    || activeRequestParents > maximumActiveRequestParents) {
                throw new IllegalArgumentException(
                        "active request parents exceed the hard retention bound");
            }
            if (blockedRequestParentAdmissions < 0
                    || completedRequestParents < 0
                    || generation < 0) {
                throw new IllegalArgumentException(
                        "trace retention counters must be non-negative");
            }
        }
    }
}
