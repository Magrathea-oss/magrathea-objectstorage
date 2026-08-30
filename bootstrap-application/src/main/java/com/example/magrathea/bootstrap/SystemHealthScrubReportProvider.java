package com.example.magrathea.bootstrap;

import com.example.magrathea.admin.application.port.AdminOperationalReportProvider;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemIntegrityScrubTask;
import com.example.magrathea.storageengine.infrastructure.filesystem.config.StorageEngineIntegrityScrubEnabledCondition;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.LinkedHashMap;
import java.util.Map;

/** Read-only sanitized view of the latest coordinator-owned local integrity-scrub page. */
@Component
@Profile("storage-engine & !cluster")
@Conditional(StorageEngineIntegrityScrubEnabledCondition.class)
public final class SystemHealthScrubReportProvider
        implements AdminOperationalReportProvider {

    private final FileSystemIntegrityScrubTask scrubTask;

    public SystemHealthScrubReportProvider(FileSystemIntegrityScrubTask scrubTask) {
        this.scrubTask = java.util.Objects.requireNonNull(
                scrubTask, "scrubTask must not be null");
    }

    @Override
    public String reportType() {
        return "scrub";
    }

    /** Reading this provider never invokes, queues, signals, or advances scrub work. */
    @Override
    public Mono<Map<String, Object>> report() {
        return Mono.fromSupplier(() -> scrubTask.lastSummary()
                .map(this::availableReport)
                .orElseGet(this::pendingReport));
    }

    private Map<String, Object> availableReport(
            FileSystemIntegrityScrubTask.ScrubSummary summary) {
        Map<String, Object> response = common("available");
        response.put("outcome", summary.outcome());
        response.put("startedAt", summary.startedAt().toString());
        response.put("completedAt", summary.completedAt().toString());
        response.put("inspectedRecords", summary.inspectedRecords());
        response.put("inspectedBytes", summary.inspectedBytes());
        response.put("findings", summary.findings());
        response.put("quarantined", summary.quarantined());
        response.put("skipped", summary.skipped());
        response.put("blocked", summary.blocked());
        response.put("failed", summary.failed());
        response.put("incomplete", summary.incomplete());
        response.put("cursorPresent", summary.cursorPresent());
        response.put("stopReason", summary.stopReason());
        response.put("failureCategories", summary.failureCategories());
        response.put("invocationCount", summary.invocationCount());
        return Map.copyOf(response);
    }

    private Map<String, Object> pendingReport() {
        Map<String, Object> response = common("pending-first-run");
        response.put("outcome", "NOT_YET_RUN");
        response.put("inspectedRecords", 0L);
        response.put("inspectedBytes", 0L);
        response.put("findings", 0L);
        response.put("quarantined", 0L);
        response.put("skipped", 0L);
        response.put("blocked", 0L);
        response.put("failed", 0L);
        response.put("incomplete", true);
        response.put("cursorPresent", scrubTask.cursorPresent());
        response.put("failureCategories", Map.of());
        response.put("invocationCount", scrubTask.invocationCount());
        return Map.copyOf(response);
    }

    private Map<String, Object> common(String availability) {
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("reportType", reportType());
        response.put("availability", availability);
        response.put("repairPolicy", scrubTask.repairPolicy().name());
        response.put("executionOwner", "system-health-calendar");
        response.put("requestTriggered", false);
        return response;
    }
}
