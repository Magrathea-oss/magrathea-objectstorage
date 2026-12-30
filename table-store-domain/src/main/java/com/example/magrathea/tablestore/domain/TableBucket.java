package com.example.magrathea.tablestore.domain;

import java.time.Instant;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Pure domain aggregate representing an AWS S3 Tables Table Bucket and Apache Iceberg REST
 * warehouse root.
 */
public record TableBucket(
        String name,
        String arn,
        String warehouseS3Bucket,
        Instant createdAt,
        TableMaintenancePolicy maintenancePolicy) {

    private static final Pattern VALID_BUCKET_NAME =
        Pattern.compile("^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$");
    public static final String ARN_PREFIX = "arn:aws:s3tables:local:000000000000:bucket/";

    public TableBucket {
        Objects.requireNonNull(name, "name must not be null");
        String trimmed = name.trim();
        if (!VALID_BUCKET_NAME.matcher(trimmed).matches()) {
            throw new IllegalArgumentException(
                "Invalid table bucket name '" + name + "': must be 3..63 lowercase alphanumeric or hyphen chars");
        }
        name = trimmed;
        arn = (arn == null || arn.isBlank()) ? ARN_PREFIX + trimmed : arn.trim();
        warehouseS3Bucket = (warehouseS3Bucket == null || warehouseS3Bucket.isBlank())
            ? defaultWarehouseBucketName(trimmed)
            : warehouseS3Bucket.trim();
        createdAt = Objects.requireNonNullElseGet(createdAt, Instant::now);
        maintenancePolicy = Objects.requireNonNullElseGet(
            maintenancePolicy, TableMaintenancePolicy::defaults);
    }

    public static TableBucket create(String name, Instant createdAt) {
        String clean = Objects.requireNonNull(name, "name").trim();
        return new TableBucket(
            clean,
            ARN_PREFIX + clean,
            defaultWarehouseBucketName(clean),
            createdAt,
            TableMaintenancePolicy.defaults());
    }

    public static String extractBucketNameFromIdentifier(String nameOrArn) {
        if (nameOrArn == null || nameOrArn.isBlank()) {
            throw new IllegalArgumentException("tableBucket identifier is required");
        }
        String decoded = nameOrArn.trim();
        int bucketIdx = decoded.indexOf(":bucket/");
        if (bucketIdx >= 0) {
            String rest = decoded.substring(bucketIdx + ":bucket/".length());
            int slash = rest.indexOf('/');
            return slash >= 0 ? rest.substring(0, slash) : rest;
        }
        return decoded;
    }

    public static String defaultWarehouseBucketName(String tableBucketName) {
        String candidate = "tbl-" + tableBucketName;
        return candidate.length() <= 63 ? candidate : candidate.substring(0, 63);
    }

    public TableBucket withMaintenancePolicy(TableMaintenancePolicy nextPolicy) {
        return new TableBucket(
            name, arn, warehouseS3Bucket, createdAt, Objects.requireNonNull(nextPolicy));
    }
}
