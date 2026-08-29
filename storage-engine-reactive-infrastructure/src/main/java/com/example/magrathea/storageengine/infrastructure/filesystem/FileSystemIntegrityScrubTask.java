package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.infrastructure.filesystem.config.StorageEngineIntegrityScrubEnabledCondition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Conditional;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Timer-free integrity scrub use case. The system-health coordinator will own cadence after
 * the scrubber supports bounded pages; until then no production component invokes it automatically.
 */
@Component
@Conditional(StorageEngineIntegrityScrubEnabledCondition.class)
public class FileSystemIntegrityScrubTask {

    private final FileSystemStorageCluster storageCluster;
    private final FileSystemIntegrityScrubber scrubber;
    private final FileSystemIntegrityScrubber.RepairPolicy repairPolicy;
    private final AtomicReference<FileSystemIntegrityScrubber.ScrubReport> lastReport =
            new AtomicReference<>();

    public FileSystemIntegrityScrubTask(
            FileSystemStorageCluster storageCluster,
            FileSystemIntegrityScrubber scrubber,
            @Value("${storage.engine.integrity.scrub.repair-policy:REPORT_ONLY}")
            String repairPolicy) {
        this.storageCluster = java.util.Objects.requireNonNull(
                storageCluster, "storageCluster must not be null");
        this.scrubber = java.util.Objects.requireNonNull(
                scrubber, "scrubber must not be null");
        this.repairPolicy = FileSystemIntegrityScrubber.RepairPolicy.valueOf(
                repairPolicy.trim().toUpperCase());
    }

    /** Explicit mechanism entry point; it creates no scheduler, thread, or subscription. */
    public FileSystemIntegrityScrubber.ScrubReport runOnce() {
        FileSystemIntegrityScrubber.ScrubReport report =
                scrubber.scrub(storageCluster.clusterRoot(), repairPolicy);
        lastReport.set(report);
        return report;
    }

    public Optional<FileSystemIntegrityScrubber.ScrubReport> lastReport() {
        return Optional.ofNullable(lastReport.get());
    }
}
