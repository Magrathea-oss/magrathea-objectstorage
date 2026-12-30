package com.example.magrathea.objectstore.domain.valueobject;

import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * AWS S3 bucket lifecycle configuration — value object.
 * Pure domain — NO framework dependencies.
 */
public record BucketLifecycleConfiguration(
    String bucketName,
    List<LifecycleRule> rules
) {
    public BucketLifecycleConfiguration {
        Objects.requireNonNull(bucketName);
        if (rules != null) {
            rules = List.copyOf(rules);
        }
    }

    public record LifecycleRule(
        String id,
        String status,
        String prefix,
        Expiration expiration,
        NoncurrentVersionExpiration noncurrentVersionExpiration,
        AbortIncompleteMultipartUpload abortIncompleteMultipartUpload,
        List<Transition> transitions
    ) {
        public LifecycleRule(
                String id,
                String status,
                String prefix,
                Expiration expiration,
                NoncurrentVersionExpiration noncurrentVersionExpiration,
                AbortIncompleteMultipartUpload abortIncompleteMultipartUpload) {
            this(id, status, prefix, expiration, noncurrentVersionExpiration, abortIncompleteMultipartUpload, List.of());
        }

        public LifecycleRule {
            Objects.requireNonNull(status);
            transitions = transitions == null ? List.of() : List.copyOf(transitions);
        }
    }

    public record Transition(
        String days,
        String date,
        String storageClass
    ) {}

    public record Expiration(
        String days,
        String date,
        Boolean expiredObjectDeleteMarker
    ) {
        public Expiration(String days, String date) {
            this(days, date, null);
        }
    }

    public record NoncurrentVersionExpiration(
        String noncurrentDays
    ) {}

    public record AbortIncompleteMultipartUpload(
        String daysAfterInitiation
    ) {}

    public boolean hasRules() {
        return rules != null && !rules.isEmpty();
    }
}
