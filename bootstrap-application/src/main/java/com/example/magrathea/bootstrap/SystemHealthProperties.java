package com.example.magrathea.bootstrap;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.time.ZoneId;

/** Finite calendar and per-cycle bounds for request-independent system health work. */
@ConfigurationProperties(prefix = "storage.health")
public class SystemHealthProperties {
    private boolean enabled = true;
    private String cron = "0 */5 * * * *";
    private String zone = "UTC";
    private Duration jitter = Duration.ofSeconds(30);
    private Duration maximumCycleDuration = Duration.ofSeconds(30);
    private Duration overdueTolerance = Duration.ofMinutes(5);
    private Duration multipartExpiryAge = Duration.ofDays(7);
    private Duration certificateExpiryWarning = Duration.ofDays(30);
    private boolean readinessRequired = true;
    private int maximumRecords = 64;
    private int maximumRepairs = 16;
    private int maximumDeletions = 64;
    private long maximumInspectedBytes = 268_435_456L;
    private int activeS3RequestPressureThreshold = 1;
    private int filesystemAioActivePressureThreshold = 16;
    private int filesystemAioQueuePressureThreshold = 1;

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }
    public String getCron() { return cron; }
    public void setCron(String cron) { this.cron = cron; }
    public String getZone() { return zone; }
    public void setZone(String zone) { this.zone = zone; }
    public Duration getJitter() { return jitter; }
    public void setJitter(Duration jitter) { this.jitter = jitter; }
    public Duration getMaximumCycleDuration() { return maximumCycleDuration; }
    public void setMaximumCycleDuration(Duration maximumCycleDuration) {
        this.maximumCycleDuration = maximumCycleDuration;
    }
    public Duration getOverdueTolerance() { return overdueTolerance; }
    public void setOverdueTolerance(Duration overdueTolerance) {
        this.overdueTolerance = overdueTolerance;
    }
    public Duration getMultipartExpiryAge() { return multipartExpiryAge; }
    public void setMultipartExpiryAge(Duration multipartExpiryAge) {
        this.multipartExpiryAge = multipartExpiryAge;
    }
    public Duration getCertificateExpiryWarning() {
        return certificateExpiryWarning;
    }
    public void setCertificateExpiryWarning(Duration certificateExpiryWarning) {
        this.certificateExpiryWarning = certificateExpiryWarning;
    }
    public boolean isReadinessRequired() { return readinessRequired; }
    public void setReadinessRequired(boolean readinessRequired) {
        this.readinessRequired = readinessRequired;
    }
    public int getMaximumRecords() { return maximumRecords; }
    public void setMaximumRecords(int maximumRecords) { this.maximumRecords = maximumRecords; }
    public int getMaximumRepairs() { return maximumRepairs; }
    public void setMaximumRepairs(int maximumRepairs) { this.maximumRepairs = maximumRepairs; }
    public int getMaximumDeletions() { return maximumDeletions; }
    public void setMaximumDeletions(int maximumDeletions) {
        this.maximumDeletions = maximumDeletions;
    }
    public long getMaximumInspectedBytes() { return maximumInspectedBytes; }
    public void setMaximumInspectedBytes(long maximumInspectedBytes) {
        this.maximumInspectedBytes = maximumInspectedBytes;
    }
    public int getActiveS3RequestPressureThreshold() {
        return activeS3RequestPressureThreshold;
    }
    public void setActiveS3RequestPressureThreshold(int threshold) {
        this.activeS3RequestPressureThreshold = threshold;
    }
    public int getFilesystemAioActivePressureThreshold() {
        return filesystemAioActivePressureThreshold;
    }
    public void setFilesystemAioActivePressureThreshold(int threshold) {
        this.filesystemAioActivePressureThreshold = threshold;
    }
    public int getFilesystemAioQueuePressureThreshold() {
        return filesystemAioQueuePressureThreshold;
    }
    public void setFilesystemAioQueuePressureThreshold(int threshold) {
        this.filesystemAioQueuePressureThreshold = threshold;
    }

    ZoneId zoneId() {
        return ZoneId.of(requireText(zone, "storage.health.zone"));
    }

    void validate() {
        requireText(cron, "storage.health.cron");
        zoneId();
        positiveOrZero(jitter, "storage.health.jitter");
        positive(maximumCycleDuration, "storage.health.maximum-cycle-duration");
        positiveOrZero(overdueTolerance, "storage.health.overdue-tolerance");
        positive(multipartExpiryAge, "storage.health.multipart-expiry-age");
        positiveOrZero(certificateExpiryWarning,
                "storage.health.certificate-expiry-warning");
        positive(maximumRecords, "storage.health.maximum-records");
        positive(maximumRepairs, "storage.health.maximum-repairs");
        positive(maximumDeletions, "storage.health.maximum-deletions");
        if (maximumInspectedBytes <= 0) {
            throw new IllegalArgumentException(
                    "storage.health.maximum-inspected-bytes must be positive");
        }
        positive(activeS3RequestPressureThreshold,
                "storage.health.active-s3-request-pressure-threshold");
        positive(filesystemAioActivePressureThreshold,
                "storage.health.filesystem-aio-active-pressure-threshold");
        positive(filesystemAioQueuePressureThreshold,
                "storage.health.filesystem-aio-queue-pressure-threshold");
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value.trim();
    }

    private static void positive(Duration value, String name) {
        if (value == null || value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
    }

    private static void positiveOrZero(Duration value, String name) {
        if (value == null || value.isNegative()) {
            throw new IllegalArgumentException(name + " must not be negative");
        }
    }

    private static void positive(int value, String name) {
        if (value <= 0) {
            throw new IllegalArgumentException(name + " must be positive");
        }
    }
}
