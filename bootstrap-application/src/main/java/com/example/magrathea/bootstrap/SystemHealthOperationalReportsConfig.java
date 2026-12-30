package com.example.magrathea.bootstrap;

import com.example.magrathea.admin.application.port.AdminOperationalReportProvider;
import com.example.magrathea.s3api.security.S3SecurityAuditCommitSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import reactor.core.publisher.Mono;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Exposes read-only, request-isolated, sanitized operational reports backed by the
 * {@link SystemHealthMaintenanceCoordinator} calendar tasks.
 *
 * <p>Per ADR 0098, reading any operational report never invokes, schedules, or wakes
 * background maintenance tasks, and never leaks bucket names, object keys, paths, or secrets.</p>
 */
@Configuration(proxyBeanMethods = false)
@Profile("storage-engine & !cluster")
@ConditionalOnBean(SystemHealthMaintenanceCoordinator.class)
public class SystemHealthOperationalReportsConfig {

    @Bean
    public AdminOperationalReportProvider systemHealthGarbageCollectionReportProvider(
            SystemHealthMaintenanceCoordinator coordinator) {
        return taskBackedProvider(
            "garbage-collection",
            "local-artifact-garbage-collection",
            coordinator,
            Map.of());
    }

    @Bean
    public AdminOperationalReportProvider systemHealthRecoveryReportProvider(
            SystemHealthMaintenanceCoordinator coordinator) {
        return new AdminOperationalReportProvider() {
            @Override
            public String reportType() {
                return "recovery";
            }

            @Override
            @SuppressWarnings("unchecked")
            public Mono<Map<String, Object>> report() {
                return Mono.fromSupplier(() -> {
                    Map<String, Object> status = coordinator.status();
                    Map<String, Object> tasks = (Map<String, Object>) status.getOrDefault("tasks", Map.of());
                    Map<String, Object> orphanTask = (Map<String, Object>) tasks.getOrDefault(
                        MultipartOrphanCleanupSystemTask.TASK_ID, Map.of());
                    Map<String, Object> uploadTask = (Map<String, Object>) tasks.getOrDefault(
                        MultipartUploadCleanupSystemTask.TASK_ID, Map.of());
                    Map<String, Object> report = new LinkedHashMap<>();
                    report.put("reportType", "recovery");
                    report.put("availability", orphanTask.isEmpty() && uploadTask.isEmpty()
                        ? "pending-first-run" : "available");
                    report.put("executionOwner", "system-health-calendar");
                    report.put("requestTriggered", false);
                    report.put("multipartOrphanReconciliation", orphanTask);
                    report.put("expiredMultipartCleanup", uploadTask);
                    return Collections.unmodifiableMap(report);
                });
            }
        };
    }

    @Bean
    public AdminOperationalReportProvider systemHealthAuditReportProvider(
            SystemHealthMaintenanceCoordinator coordinator,
            ObjectProvider<SystemHealthTask> healthTasks,
            ObjectProvider<S3SecurityAuditCommitSource> commitSourceProvider) {
        return new AdminOperationalReportProvider() {
            @Override
            public String reportType() {
                return "audit";
            }

            @Override
            @SuppressWarnings("unchecked")
            public Mono<Map<String, Object>> report() {
                return Mono.fromSupplier(() -> {
                    Map<String, Object> status = coordinator.status();
                    Map<String, Object> tasks = (Map<String, Object>) status.getOrDefault("tasks", Map.of());
                    Map<String, Object> taskStatus = (Map<String, Object>) tasks.getOrDefault(
                        AuditIntegritySystemTask.TASK_ID, Map.of());
                    Map<String, Object> report = new LinkedHashMap<>();
                    report.put("reportType", "audit");
                    report.put("executionOwner", "system-health-calendar");
                    report.put("requestTriggered", false);
                    report.put("hashChainPolicy", "SHA-256 append-only verification");
                    if (!taskStatus.isEmpty()) {
                        boolean observed = "observed".equals(taskStatus.get("executionState"));
                        report.put("availability", observed ? "available" : "pending-first-run");
                        report.putAll(taskStatus);
                    } else {
                        var source = commitSourceProvider.getIfAvailable();
                        report.put("availability", source != null ? "available" : "in-memory-sink");
                        if (source != null) {
                            var snap = source.committedSnapshot();
                            report.put("contentGeneration", snap.contentGeneration());
                            report.put("committedBytes", snap.committedBytes());
                        }
                    }
                    return Collections.unmodifiableMap(report);
                });
            }
        };
    }

    @Bean
    public AdminOperationalReportProvider systemHealthMetricsReportProvider(
            SystemHealthMaintenanceCoordinator coordinator,
            ObjectProvider<SystemHealthTask> healthTasks) {
        return new AdminOperationalReportProvider() {
            @Override
            public String reportType() {
                return "metrics";
            }

            @Override
            @SuppressWarnings("unchecked")
            public Mono<Map<String, Object>> report() {
                return Mono.fromSupplier(() -> {
                    Map<String, Object> status = coordinator.status();
                    Map<String, Object> tasks = (Map<String, Object>) status.getOrDefault("tasks", Map.of());
                    Map<String, Object> taskMap = (Map<String, Object>) tasks.getOrDefault(
                        MetricsRegistryHealthSystemTask.TASK_ID, Map.of());
                    Map<String, Object> report = new LinkedHashMap<>();
                    report.put("reportType", "metrics");
                    report.put("availability", "available");
                    report.put("registryHealthState", String.valueOf(
                        taskMap.getOrDefault("executionState", "pending-first-run")));
                    report.put("executionOwner", "system-health-calendar");
                    report.put("requestTriggered", false);
                    report.put("jvmMemoryAndThreads", JvmRuntimeTelemetrySnapshot.capture());
                    report.put("taskStatus", taskMap);
                    report.put("foregroundPressure", status.getOrDefault("foregroundPressure", Map.of()));
                    healthTasks.orderedStream()
                        .filter(MetricsRegistryHealthSystemTask.class::isInstance)
                        .map(MetricsRegistryHealthSystemTask.class::cast)
                        .findFirst()
                        .ifPresent(metricsTask -> {
                            report.put("invocations", metricsTask.invocations());
                            metricsTask.lastObservation().ifPresent(obs -> report.put("registryObservation", Map.of(
                                "retainedManagedMeters", obs.retainedManagedMeters(),
                                "maximumManagedMeters", obs.maximumManagedMeters(),
                                "retainedTimerIdentities", obs.retainedTimerIdentities(),
                                "retainedCounterIdentities", obs.retainedCounterIdentities(),
                                "blockedIdentityOffers", obs.blockedIdentityOffers(),
                                "generation", obs.generation())));
                        });
                    return Collections.unmodifiableMap(report);
                });
            }
        };
    }

    @Bean
    public AdminOperationalReportProvider systemHealthTracesReportProvider(
            SystemHealthMaintenanceCoordinator coordinator,
            ObjectProvider<SystemHealthTask> healthTasks) {
        return new AdminOperationalReportProvider() {
            @Override
            public String reportType() {
                return "traces";
            }

            @Override
            @SuppressWarnings("unchecked")
            public Mono<Map<String, Object>> report() {
                return Mono.fromSupplier(() -> {
                    Map<String, Object> status = coordinator.status();
                    Map<String, Object> tasks = (Map<String, Object>) status.getOrDefault("tasks", Map.of());
                    Map<String, Object> spanTaskMap = (Map<String, Object>) tasks.getOrDefault(
                        SpanRecorderHealthSystemTask.TASK_ID, Map.of());
                    Map<String, Object> traceTaskMap = (Map<String, Object>) tasks.getOrDefault(
                        TraceRetentionHealthSystemTask.TASK_ID, Map.of());
                    Map<String, Object> taskMap = !spanTaskMap.isEmpty() ? spanTaskMap : traceTaskMap;
                    Map<String, Object> report = new LinkedHashMap<>();
                    report.put("reportType", "traces");
                    report.put("availability", String.valueOf(
                        taskMap.getOrDefault("executionState", "pending-first-run")).equals("observed")
                            ? "available" : "pending-first-run");
                    report.put("executionOwner", "system-health-calendar");
                    report.put("requestTriggered", false);
                    report.put("taskStatus", taskMap);
                    healthTasks.orderedStream()
                        .filter(SpanRecorderHealthSystemTask.class::isInstance)
                        .map(SpanRecorderHealthSystemTask.class::cast)
                        .findFirst()
                        .ifPresent(task -> {
                            report.put("invocations", task.invocations());
                            task.lastObservation().ifPresent(obs -> report.put("retentionObservation", Map.of(
                                "retainedSpanRecords", obs.retainedSpanRecords(),
                                "maximumRetainedSpanRecords", obs.maximumRetainedSpanRecords(),
                                "blockedSpanRecordOffers", obs.blockedSpanRecordOffers(),
                                "generation", obs.generation())));
                        });
                    return Collections.unmodifiableMap(report);
                });
            }
        };
    }

    @SuppressWarnings("unchecked")
    private static AdminOperationalReportProvider taskBackedProvider(
            String reportType,
            String taskId,
            SystemHealthMaintenanceCoordinator coordinator,
            Map<String, Object> extraFields) {
        return new AdminOperationalReportProvider() {
            @Override
            public String reportType() {
                return reportType;
            }

            @Override
            public Mono<Map<String, Object>> report() {
                return Mono.fromSupplier(() -> {
                    Map<String, Object> status = coordinator.status();
                    Map<String, Object> tasks = (Map<String, Object>) status.getOrDefault("tasks", Map.of());
                    Map<String, Object> taskStatus = (Map<String, Object>) tasks.getOrDefault(taskId, Map.of());
                    Map<String, Object> report = new LinkedHashMap<>();
                    report.put("reportType", reportType);
                    boolean observed = "observed".equals(taskStatus.get("executionState"));
                    report.put("availability", observed ? "available" : "pending-first-run");
                    report.put("executionOwner", "system-health-calendar");
                    report.put("requestTriggered", false);
                    report.putAll(extraFields);
                    report.putAll(taskStatus);
                    return Collections.unmodifiableMap(report);
                });
            }
        };
    }
}
