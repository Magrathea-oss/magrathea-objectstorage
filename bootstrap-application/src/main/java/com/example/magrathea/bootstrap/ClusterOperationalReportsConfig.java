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
 * Exposes read-only, request-isolated, sanitized operational reports in {@code storage-engine,cluster}
 * mode ({@code SB-27}), backed by {@link SystemHealthMaintenanceCoordinator},
 * {@link ClusterNodeRuntime}, and {@link JvmRuntimeTelemetrySnapshot}.
 *
 * <p>Per ADR 0098, reading any operational report never invokes, schedules, or wakes background
 * maintenance tasks or consensus RPCs, and never leaks bucket names, object keys, artifact IDs,
 * filesystem paths, or secrets.</p>
 */
@Configuration(proxyBeanMethods = false)
@Profile("storage-engine & cluster")
@ConditionalOnBean({SystemHealthMaintenanceCoordinator.class, ClusterNodeRuntime.class})
public class ClusterOperationalReportsConfig {

    @Bean
    public AdminOperationalReportProvider clusterRecoveryReportProvider(
            SystemHealthMaintenanceCoordinator coordinator,
            ClusterNodeRuntime runtime) {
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
                    Map<String, Object> tasks =
                            (Map<String, Object>) status.getOrDefault("tasks", Map.of());
                    var antiEntropy = runtime.antiEntropyStatus();
                    var repairs = runtime.repairMetrics().snapshot();
                    var repairDispatch = runtime.repairDispatchStatus();
                    var ecHealing = runtime.ecShardHealingStatus();

                    Map<String, Object> report = new LinkedHashMap<>();
                    report.put("reportType", "recovery");
                    report.put("availability", "available");
                    report.put("mode", "fixed-ha3");
                    report.put("executionOwner", "system-health-calendar");
                    report.put("requestTriggered", false);
                    report.put("wholeReplicaDiscovery", Map.of(
                            "completedCycles", antiEntropy.completedCycles(),
                            "targetsInspected", antiEntropy.records(),
                            "exactTargetsObserved", antiEntropy.exactTargets(),
                            "missingTargetsObserved", antiEntropy.missingTargets(),
                            "corruptTargetsObserved", antiEntropy.corruptTargets(),
                            "repairObligationsEnsured", antiEntropy.ensures(),
                            "probeFailures", antiEntropy.probeFailures(),
                            "active", antiEntropy.activePage() || antiEntropy.activeTarget()));
                    report.put("wholeReplicaRepair", Map.of(
                            "ensured", repairs.ensures(),
                            "claims", repairs.claims(),
                            "publications", repairs.publications(),
                            "alreadyValid", repairs.alreadyValid(),
                            "obsolete", repairs.obsolete(),
                            "integrityFailures", repairs.integrityFailures(),
                            "scanFailures", repairDispatch.scanFailures(),
                            "active", repairDispatch.active()));
                    report.put("ecShardHealing", Map.of(
                            "scans", ecHealing.scans(),
                            "succeeded", ecHealing.succeeded(),
                            "retries", ecHealing.retries(),
                            "blocked", ecHealing.blocked(),
                            "deduplications", ecHealing.deduplications()));
                    report.put("calendarTasks", Map.of(
                            "discovery", tasks.getOrDefault("cluster-whole-replica-discovery", Map.of()),
                            "repair", tasks.getOrDefault("cluster-whole-replica-repair", Map.of()),
                            "ecShardHealing", tasks.getOrDefault("cluster-ec-shard-healing", Map.of()),
                            "multipartExpiry", tasks.getOrDefault("cluster-multipart-expiry", Map.of())));
                    return Collections.unmodifiableMap(report);
                });
            }
        };
    }

    @Bean
    public AdminOperationalReportProvider clusterGarbageCollectionReportProvider(
            SystemHealthMaintenanceCoordinator coordinator,
            ClusterNodeRuntime runtime) {
        return new AdminOperationalReportProvider() {
            @Override
            public String reportType() {
                return "garbage-collection";
            }

            @Override
            @SuppressWarnings("unchecked")
            public Mono<Map<String, Object>> report() {
                return Mono.fromSupplier(() -> {
                    Map<String, Object> status = coordinator.status();
                    Map<String, Object> tasks =
                            (Map<String, Object>) status.getOrDefault("tasks", Map.of());
                    var ecCleanup = runtime.ecCleanupStatus();

                    Map<String, Object> report = new LinkedHashMap<>();
                    report.put("reportType", "garbage-collection");
                    report.put("availability", "available");
                    report.put("mode", "fixed-ha3");
                    report.put("executionOwner", "system-health-calendar");
                    report.put("requestTriggered", false);
                    report.put("ecArtifactCleanup", Map.of(
                            "claims", ecCleanup.claims(),
                            "deletes", ecCleanup.deletes(),
                            "alreadyMissing", ecCleanup.alreadyMissing(),
                            "blocked", ecCleanup.blocked(),
                            "failures", ecCleanup.failures()));
                    report.put("calendarTasks", Map.of(
                            "ecCleanup", tasks.getOrDefault("cluster-ec-cleanup", Map.of()),
                            "multipartArtifactCleanup", tasks.getOrDefault(
                                    "cluster-multipart-artifact-cleanup", Map.of())));
                    return Collections.unmodifiableMap(report);
                });
            }
        };
    }

    @Bean
    public AdminOperationalReportProvider clusterScrubReportProvider(
            ClusterNodeRuntime runtime) {
        return new AdminOperationalReportProvider() {
            @Override
            public String reportType() {
                return "scrub";
            }

            @Override
            public Mono<Map<String, Object>> report() {
                return Mono.fromSupplier(() -> {
                    var convergence = runtime.antiEntropyStatus();
                    boolean observed = convergence.completedCycles() > 0;
                    Map<String, Object> report = new LinkedHashMap<>();
                    report.put("reportType", "scrub");
                    report.put("availability", observed ? "available" : "pending-first-run");
                    report.put("mode", "fixed-ha3");
                    report.put("repairPolicy", "CLUSTER_ANTI_ENTROPY_PROBE");
                    report.put("executionOwner", "system-health-calendar");
                    report.put("requestTriggered", false);
                    report.put("outcome", !observed
                            ? "NOT_YET_RUN"
                            : (convergence.corruptTargets() > 0
                                    ? "COMPLETED_WITH_FINDINGS" : "COMPLETED"));
                    report.put("completedCycles", convergence.completedCycles());
                    report.put("inspectedRecords", convergence.records());
                    report.put("exactTargetsObserved", convergence.exactTargets());
                    report.put("findings", convergence.corruptTargets());
                    report.put("missingTargetsObserved", convergence.missingTargets());
                    report.put("failed", convergence.queryFailures()
                            + convergence.probeFailures()
                            + convergence.ensureFailures()
                            + convergence.repairFailures());
                    report.put("incomplete", convergence.activePage() || convergence.activeTarget());
                    return Collections.unmodifiableMap(report);
                });
            }
        };
    }

    @Bean
    public AdminOperationalReportProvider clusterAuditReportProvider(
            SystemHealthMaintenanceCoordinator coordinator,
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
                    Map<String, Object> tasks =
                            (Map<String, Object>) status.getOrDefault("tasks", Map.of());
                    Map<String, Object> taskStatus = (Map<String, Object>) tasks.getOrDefault(
                            AuditIntegritySystemTask.TASK_ID, Map.of());
                    Map<String, Object> report = new LinkedHashMap<>();
                    report.put("reportType", "audit");
                    report.put("mode", "fixed-ha3");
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
    public AdminOperationalReportProvider clusterMetricsReportProvider(
            SystemHealthMaintenanceCoordinator coordinator,
            ClusterNodeRuntime runtime,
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
                    Map<String, Object> tasks =
                            (Map<String, Object>) status.getOrDefault("tasks", Map.of());
                    Map<String, Object> taskMap = (Map<String, Object>) tasks.getOrDefault(
                            MetricsRegistryHealthSystemTask.TASK_ID, Map.of());
                    var ecReads = runtime.ecReadStatus();
                    var ecRebalance = runtime.ecRebalanceStatus();

                    Map<String, Object> report = new LinkedHashMap<>();
                    report.put("reportType", "metrics");
                    report.put("availability", "available");
                    report.put("mode", "fixed-ha3");
                    report.put("executionOwner", "system-health-calendar");
                    report.put("requestTriggered", false);
                    report.put("jvmMemoryAndThreads", JvmRuntimeTelemetrySnapshot.capture());
                    report.put("foregroundPressure",
                            status.getOrDefault("foregroundPressure", Map.of()));
                    report.put("clusterDataPlane", Map.of(
                            "ecReadRequests", ecReads.reads(),
                            "ecReadDirectFastPath", ecReads.localSurvivors() + ecReads.remoteSurvivors(),
                            "ecReadReconstructed", ecReads.reconstructions(),
                            "ecReadFailures", ecReads.failures(),
                            "ecRebalanceProposals", ecRebalance.validations(),
                            "ecRebalanceCommitted", ecRebalance.publications(),
                            "ecRebalanceMovedCopies", ecRebalance.movedCopies(),
                            "ecRebalanceFailures", ecRebalance.failures()));
                    report.put("taskStatus", taskMap);
                    healthTasks.orderedStream()
                            .filter(MetricsRegistryHealthSystemTask.class::isInstance)
                            .map(MetricsRegistryHealthSystemTask.class::cast)
                            .findFirst()
                            .ifPresent(metricsTask -> {
                                report.put("invocations", metricsTask.invocations());
                                metricsTask.lastObservation().ifPresent(obs ->
                                        report.put("registryObservation", Map.of(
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
    public AdminOperationalReportProvider clusterTracesReportProvider(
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
                    Map<String, Object> tasks =
                            (Map<String, Object>) status.getOrDefault("tasks", Map.of());
                    Map<String, Object> spanTaskMap = (Map<String, Object>) tasks.getOrDefault(
                            SpanRecorderHealthSystemTask.TASK_ID, Map.of());
                    Map<String, Object> traceTaskMap = (Map<String, Object>) tasks.getOrDefault(
                            TraceRetentionHealthSystemTask.TASK_ID, Map.of());
                    Map<String, Object> taskMap =
                            !spanTaskMap.isEmpty() ? spanTaskMap : traceTaskMap;
                    Map<String, Object> report = new LinkedHashMap<>();
                    report.put("reportType", "traces");
                    report.put("mode", "fixed-ha3");
                    report.put("availability", String.valueOf(
                            taskMap.getOrDefault("executionState", "pending-first-run"))
                            .equals("observed") ? "available" : "pending-first-run");
                    report.put("executionOwner", "system-health-calendar");
                    report.put("requestTriggered", false);
                    report.put("taskStatus", taskMap);
                    healthTasks.orderedStream()
                            .filter(SpanRecorderHealthSystemTask.class::isInstance)
                            .map(SpanRecorderHealthSystemTask.class::cast)
                            .findFirst()
                            .ifPresent(task -> {
                                report.put("invocations", task.invocations());
                                task.lastObservation().ifPresent(obs ->
                                        report.put("retentionObservation", Map.of(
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
}
