package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.infrastructure.filesystem.config.StorageEngineIntegrityScrubEnabledCondition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Conditional;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Timer-free integrity scrub use case invoked only by the system-health coordinator or an explicit
 * operator mechanism test. It persists only the opaque next-candidate cursor and publishes a
 * sanitized in-memory summary after cursor state has reached its corresponding durable outcome.
 */
@Component
@Conditional(StorageEngineIntegrityScrubEnabledCondition.class)
public class FileSystemIntegrityScrubTask {

    private static final String CURSOR_VERSION = "1";
    private static final String CURSOR_FILE_NAME = "integrity-scrub.cursor";

    private final Path storageRoot;
    private final Path cursorPath;
    private final FileSystemIntegrityScrubber scrubber;
    private final FileSystemIntegrityScrubber.RepairPolicy repairPolicy;
    private final AtomicReference<FileSystemIntegrityScrubber.ScrubReport> lastReport =
            new AtomicReference<>();
    private final AtomicReference<ScrubSummary> lastSummary = new AtomicReference<>();
    private final AtomicBoolean persistedCursor;
    private final AtomicLong invocationCount = new AtomicLong();

    public FileSystemIntegrityScrubTask(
            FileSystemStorageCluster storageCluster,
            FileSystemIntegrityScrubber scrubber,
            @Value("${storage.engine.integrity.scrub.repair-policy:REPORT_ONLY}")
            String repairPolicy) {
        FileSystemStorageCluster requiredCluster = java.util.Objects.requireNonNull(
                storageCluster, "storageCluster must not be null");
        this.storageRoot = requiredCluster.clusterRoot();
        this.cursorPath = storageRoot.resolve("metadata")
                .resolve("system-health").resolve(CURSOR_FILE_NAME);
        this.scrubber = java.util.Objects.requireNonNull(
                scrubber, "scrubber must not be null");
        this.persistedCursor = new AtomicBoolean(Files.isRegularFile(cursorPath));
        this.repairPolicy = FileSystemIntegrityScrubber.RepairPolicy.valueOf(
                repairPolicy.trim().toUpperCase());
    }

    /** Compatibility mechanism entry point. It creates no scheduler, thread, or subscription. */
    public synchronized FileSystemIntegrityScrubber.ScrubReport runOnce() {
        FileSystemIntegrityScrubber.ScrubReport report =
                scrubber.scrub(storageRoot, repairPolicy);
        lastReport.set(report);
        invocationCount.incrementAndGet();
        return report;
    }

    /** Runs one finite page and durably publishes its next cursor before exposing the summary. */
    public synchronized FileSystemIntegrityScrubber.ScrubPage runPage(
            FileSystemIntegrityScrubber.ScrubBudget budget) {
        Optional<FileSystemIntegrityScrubber.ScrubCursor> before = currentCursor();
        FileSystemIntegrityScrubber.ScrubPage page = scrubber.scrubPage(
                storageRoot, repairPolicy, before, budget);
        publishCursor(before, page);
        long invocation = invocationCount.incrementAndGet();
        lastSummary.set(ScrubSummary.from(page, repairPolicy, invocation, cursorPresent()));
        return page;
    }

    public Optional<FileSystemIntegrityScrubber.ScrubReport> lastReport() {
        return Optional.ofNullable(lastReport.get());
    }

    public Optional<ScrubSummary> lastSummary() {
        return Optional.ofNullable(lastSummary.get());
    }

    public long invocationCount() {
        return invocationCount.get();
    }

    public FileSystemIntegrityScrubber.RepairPolicy repairPolicy() {
        return repairPolicy;
    }

    public boolean cursorPresent() {
        return persistedCursor.get();
    }

    /** Internal restart evidence; Admin responses expose only cursor presence. */
    public Optional<FileSystemIntegrityScrubber.ScrubCursor> currentCursor() {
        if (!Files.isRegularFile(cursorPath)) {
            persistedCursor.set(false);
            return Optional.empty();
        }
        try {
            Properties properties = new Properties();
            properties.load(new StringReader(Files.readString(cursorPath)));
            if (!CURSOR_VERSION.equals(properties.getProperty("version"))) {
                throw new IllegalStateException("Unsupported integrity scrub cursor version");
            }
            return Optional.of(new FileSystemIntegrityScrubber.ScrubCursor(
                    required(properties, "manifest"),
                    Integer.parseInt(required(properties, "artifactOrdinal")),
                    Integer.parseInt(required(properties, "locationOrdinal"))));
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to read integrity scrub cursor", error);
        }
    }

    private void publishCursor(
            Optional<FileSystemIntegrityScrubber.ScrubCursor> before,
            FileSystemIntegrityScrubber.ScrubPage page) {
        if (!page.incomplete()) {
            deleteCursor();
            return;
        }
        Optional<FileSystemIntegrityScrubber.ScrubCursor> after = page.nextCursor();
        if (after.isEmpty() || after.equals(before)) {
            return;
        }
        writeCursor(after.orElseThrow());
    }

    private void writeCursor(FileSystemIntegrityScrubber.ScrubCursor cursor) {
        Path parent = cursorPath.getParent();
        Path temporary = parent.resolve(CURSOR_FILE_NAME + ".tmp." + UUID.randomUUID());
        String body = "version=" + CURSOR_VERSION + "\n"
                + "manifest=" + cursor.manifestFileName() + "\n"
                + "artifactOrdinal=" + cursor.artifactOrdinal() + "\n"
                + "locationOrdinal=" + cursor.locationOrdinal() + "\n";
        try {
            FileSystemDurability.createDirectoriesDurably(parent);
            FileSystemDurability.writeAndForceNew(
                    temporary, body.getBytes(StandardCharsets.UTF_8));
            FileSystemDurability.atomicReplaceAndForceParent(temporary, cursorPath);
            persistedCursor.set(true);
        } catch (IOException error) {
            try {
                Files.deleteIfExists(temporary);
            } catch (IOException ignored) {
                // A later recovery sweep may remove an unpublished cursor temporary.
            }
            throw new UncheckedIOException("Failed to publish integrity scrub cursor", error);
        }
    }

    private void deleteCursor() {
        if (!Files.exists(cursorPath)) {
            persistedCursor.set(false);
            return;
        }
        try {
            FileSystemDurability.deleteAndForceParent(cursorPath);
            persistedCursor.set(false);
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to remove completed integrity scrub cursor", error);
        }
    }

    private static String required(Properties properties, String name) {
        String value = properties.getProperty(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Integrity scrub cursor field is missing: " + name);
        }
        return value;
    }

    /** Sanitized page summary: no client namespace, artifact identity, or filesystem path. */
    public record ScrubSummary(
            Instant startedAt,
            Instant completedAt,
            String repairPolicy,
            String outcome,
            long inspectedRecords,
            long inspectedBytes,
            long findings,
            long quarantined,
            long skipped,
            long blocked,
            long failed,
            boolean incomplete,
            boolean cursorPresent,
            String stopReason,
            Map<String, Long> failureCategories,
            long invocationCount) {
        public ScrubSummary {
            failureCategories = Map.copyOf(failureCategories);
        }

        private static ScrubSummary from(
                FileSystemIntegrityScrubber.ScrubPage page,
                FileSystemIntegrityScrubber.RepairPolicy repairPolicy,
                long invocationCount,
                boolean cursorPresent) {
            return new ScrubSummary(
                    page.startedAt(),
                    page.completedAt(),
                    repairPolicy.name(),
                    outcome(page),
                    page.inspectedRecords(),
                    page.inspectedBytes(),
                    page.findingCount(),
                    page.quarantinedArtifacts(),
                    page.skipped(),
                    page.blocked(),
                    page.failed(),
                    page.incomplete(),
                    cursorPresent,
                    page.stopReason(),
                    sanitizedCategories(page.failureCategories()),
                    invocationCount);
        }

        private static String outcome(FileSystemIntegrityScrubber.ScrubPage page) {
            if (page.failed() > 0) return "COMPLETED_WITH_FAILURES";
            if (page.findingCount() > 0) return "COMPLETED_WITH_FINDINGS";
            if ("FOREGROUND_PRESSURE".equals(page.stopReason())) return "PAUSED_FOR_FOREGROUND";
            return page.incomplete() ? "INCOMPLETE" : "COMPLETED";
        }

        private static Map<String, Long> sanitizedCategories(Map<String, Long> categories) {
            Map<String, Long> sanitized = new LinkedHashMap<>();
            categories.forEach((category, count) -> {
                if (category == null || !category.matches("[A-Z0-9_]+")) {
                    throw new IllegalArgumentException("scrub failure category is not sanitized");
                }
                sanitized.put(category, count);
            });
            return Map.copyOf(sanitized);
        }
    }
}
