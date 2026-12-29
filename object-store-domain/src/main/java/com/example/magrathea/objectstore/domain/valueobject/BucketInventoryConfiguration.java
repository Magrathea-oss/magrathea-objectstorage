package com.example.magrathea.objectstore.domain.valueobject;

import java.util.Objects;

/**
 * AWS S3 bucket inventory configuration — value object.
 * Pure domain — NO framework dependencies.
 */
public record BucketInventoryConfiguration(
    String bucketName,
    String inventoryId,
    String format,
    String frequency,
    boolean enabled,
    String destinationBucket,
    String destinationPrefix
) {
    public BucketInventoryConfiguration {
        Objects.requireNonNull(bucketName);
        // inventoryId, format, frequency, destinationBucket, destinationPrefix are nullable
    }

    public BucketInventoryConfiguration(
            String bucketName,
            String inventoryId,
            String format,
            String frequency,
            boolean enabled) {
        this(bucketName, inventoryId, format, frequency, enabled, null, null);
    }

    public String resolvedDestinationBucket() {
        if (destinationBucket == null || destinationBucket.isBlank()) {
            return null;
        }
        String trimmed = destinationBucket.trim();
        return trimmed.startsWith("arn:aws:s3:::")
            ? trimmed.substring("arn:aws:s3:::".length())
            : trimmed;
    }
}
