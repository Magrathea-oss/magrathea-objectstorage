package com.example.magrathea.objectstore.domain.service;

import com.example.magrathea.objectstore.domain.valueobject.BucketLifecycleConfiguration.LifecycleRule;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Objects;

/** Pure S3 policy for date- or age-based expiration of an object's current version. */
public final class LifecycleExpirationPolicy {

    /**
     * Returns whether an enabled prefix rule with an Expiration Days or Date value is due.
     * S3 rounds the age threshold up to midnight UTC after the configured number of
     * complete 24-hour periods from Last-Modified; an absolute Date is due at its UTC instant.
     */
    public boolean isExpired(
            LifecycleRule rule,
            String objectKey,
            ZonedDateTime lastModified,
            Instant now) {
        Objects.requireNonNull(rule, "rule must not be null");
        Objects.requireNonNull(objectKey, "objectKey must not be null");
        Objects.requireNonNull(lastModified, "lastModified must not be null");
        Objects.requireNonNull(now, "now must not be null");

        if (!"Enabled".equals(rule.status()) || rule.expiration() == null) {
            return false;
        }
        String prefix = rule.prefix() == null ? "" : rule.prefix();
        if (!objectKey.startsWith(prefix)) {
            return false;
        }

        try {
            String date = rule.expiration().date();
            String daysText = rule.expiration().days();
            if (date != null) {
                if (daysText != null) {
                    return false;
                }
                return !now.isBefore(expirationInstant(date));
            }
            if (daysText == null) {
                return false;
            }
            long days = Long.parseLong(daysText);
            if (days < 0) {
                return false;
            }
            Instant eligibleAt = lastModified.toInstant()
                    .atZone(ZoneOffset.UTC)
                    .toLocalDate()
                    .plusDays(Math.addExact(days, 1))
                    .atStartOfDay(ZoneOffset.UTC)
                    .toInstant();
            return !now.isBefore(eligibleAt);
        } catch (NumberFormatException | ArithmeticException | DateTimeException invalidRule) {
            return false;
        }
    }

    /**
     * Returns whether an enabled prefix rule with NoncurrentVersionExpiration is due
     * for a noncurrent version that became noncurrent at {@code becameNoncurrentAt}.
     */
    public boolean isNoncurrentVersionExpired(
            LifecycleRule rule,
            String objectKey,
            ZonedDateTime becameNoncurrentAt,
            Instant now) {
        Objects.requireNonNull(rule, "rule must not be null");
        Objects.requireNonNull(objectKey, "objectKey must not be null");
        Objects.requireNonNull(becameNoncurrentAt, "becameNoncurrentAt must not be null");
        Objects.requireNonNull(now, "now must not be null");

        if (!"Enabled".equals(rule.status()) || rule.noncurrentVersionExpiration() == null) {
            return false;
        }
        String prefix = rule.prefix() == null ? "" : rule.prefix();
        if (!objectKey.startsWith(prefix)) {
            return false;
        }
        String daysText = rule.noncurrentVersionExpiration().noncurrentDays();
        if (daysText == null) {
            return false;
        }
        try {
            long days = Long.parseLong(daysText);
            if (days < 0) {
                return false;
            }
            Instant eligibleAt = becameNoncurrentAt.toInstant()
                .atZone(ZoneOffset.UTC)
                .toLocalDate()
                .plusDays(Math.addExact(days, 1))
                .atStartOfDay(ZoneOffset.UTC)
                .toInstant();
            return !now.isBefore(eligibleAt);
        } catch (NumberFormatException | ArithmeticException | DateTimeException invalidRule) {
            return false;
        }
    }

    /**
     * Returns whether an enabled prefix rule requests cleanup of expired object delete markers
     * (delete markers that are the sole remaining version for a key).
     */
    public boolean isExpiredObjectDeleteMarkerRule(LifecycleRule rule, String objectKey) {
        Objects.requireNonNull(rule, "rule must not be null");
        Objects.requireNonNull(objectKey, "objectKey must not be null");

        if (!"Enabled".equals(rule.status()) || rule.expiration() == null) {
            return false;
        }
        if (!Boolean.TRUE.equals(rule.expiration().expiredObjectDeleteMarker())) {
            return false;
        }
        String prefix = rule.prefix() == null ? "" : rule.prefix();
        return objectKey.startsWith(prefix);
    }

    /**
     * Returns whether an enabled prefix rule with AbortIncompleteMultipartUpload is due
     * for an active upload initiated at {@code initiatedAt}.
     */
    public boolean isIncompleteMultipartUploadExpired(
            LifecycleRule rule,
            String objectKey,
            Instant initiatedAt,
            Instant now) {
        Objects.requireNonNull(rule, "rule must not be null");
        Objects.requireNonNull(objectKey, "objectKey must not be null");
        Objects.requireNonNull(initiatedAt, "initiatedAt must not be null");
        Objects.requireNonNull(now, "now must not be null");

        if (!"Enabled".equals(rule.status()) || rule.abortIncompleteMultipartUpload() == null) {
            return false;
        }
        String prefix = rule.prefix() == null ? "" : rule.prefix();
        if (!objectKey.startsWith(prefix)) {
            return false;
        }
        String daysText = rule.abortIncompleteMultipartUpload().daysAfterInitiation();
        if (daysText == null) {
            return false;
        }
        try {
            long days = Long.parseLong(daysText);
            if (days < 0) {
                return false;
            }
            Instant eligibleAt = initiatedAt
                .atZone(ZoneOffset.UTC)
                .toLocalDate()
                .plusDays(Math.addExact(days, 1))
                .atStartOfDay(ZoneOffset.UTC)
                .toInstant();
            return !now.isBefore(eligibleAt);
        } catch (NumberFormatException | ArithmeticException | DateTimeException invalidRule) {
            return false;
        }
    }

    private static Instant expirationInstant(String date) {
        try {
            return Instant.parse(date);
        } catch (DateTimeException notInstant) {
            return LocalDate.parse(date).atStartOfDay(ZoneOffset.UTC).toInstant();
        }
    }
}
