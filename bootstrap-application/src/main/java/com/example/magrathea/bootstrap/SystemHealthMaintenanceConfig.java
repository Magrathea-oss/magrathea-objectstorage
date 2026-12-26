package com.example.magrathea.bootstrap;

import com.example.magrathea.objectstorage.repository.storageengine.adapter.LocalBucketCapacityAuditTask;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.LocalConfiguredEmptyBucketCapacityAuditTask;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveS3ObjectRepository;
import com.example.magrathea.objectstore.domain.service.LifecycleExpirationPolicy;
import com.example.magrathea.objectstore.reactive.repository.application.BucketQueryRepository;
import com.example.magrathea.objectstore.reactive.repository.application.MultipartUploadMaintenanceRepository;
import com.example.magrathea.reactive.application.service.ReactiveMultipartUploadService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.adapter.web.MultipartUploadAccessFence;
import com.example.magrathea.s3api.adapter.web.S3MultipartPartStore;
import com.example.magrathea.s3api.capacity.S3CapacityMetrics;
import com.example.magrathea.s3api.maintenance.LocalMultipartOrphanCleanupTask;
import com.example.magrathea.s3api.maintenance.LocalMultipartUploadCleanupTask;
import com.example.magrathea.s3api.security.FileS3SecurityAuditIntegrityTask;
import com.example.magrathea.s3api.security.S3SecurityAuditCommitSource;
import com.example.magrathea.s3api.security.S3SecurityAuditSink;
import com.example.magrathea.storageengine.application.observability.StorageObservabilityRegistrySource;
import com.example.magrathea.storageengine.application.observability.StorageTraceRetentionSource;
import com.example.magrathea.storageengine.application.pipeline.StorageEventListener;
import com.example.magrathea.storageengine.application.port.ConfiguredBucketCapacityAuditSource;
import com.example.magrathea.storageengine.application.port.S3LifecycleMaintenancePort;
import com.example.magrathea.storageengine.application.port.StorageDeviceCatalog;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemCertificateHealthTask;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemIntegrityScrubTask;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemIntegrityScrubber;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemStorageCluster;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemStorageDeviceHealthTask;
import com.example.magrathea.storageengine.infrastructure.filesystem.config.StorageEngineIntegrityScrubEnabledCondition;
import io.micrometer.core.instrument.MeterRegistry;
import io.opentelemetry.api.trace.Tracer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;
import org.springframework.beans.factory.annotation.Qualifier;

import java.nio.file.Path;
import java.time.Clock;
import java.util.List;
import java.util.concurrent.ExecutorService;

/** Composes the one system-health calendar without exposing it to request adapters. */
@Configuration(proxyBeanMethods = false)
@Profile("storage-engine")
@EnableConfigurationProperties(SystemHealthProperties.class)
public class SystemHealthMaintenanceConfig {

    @Bean
    @org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean(Clock.class)
    Clock objectStoreClock() {
        return Clock.systemUTC();
    }

    @Bean
    @Profile("!cluster")
    @ConditionalOnProperty(name = "s3.api.enabled", havingValue = "true", matchIfMissing = true)
    LocalS3LifecycleExpirationTask localS3LifecycleExpirationTask(
            S3LifecycleMaintenancePort references,
            BucketQueryRepository buckets,
            Clock clock,
            @Value("${storage.engine.filesystem.root:${java.io.tmpdir}/magrathea-objectstorage/storage-engine}")
            String storageRoot) {
        return new LocalS3LifecycleExpirationTask(
                references, buckets::findByName, new LifecycleExpirationPolicy(), clock,
                Path.of(storageRoot));
    }

    @Bean
    @Profile("!cluster")
    @ConditionalOnProperty(name = "s3.api.enabled", havingValue = "true", matchIfMissing = true)
    LocalS3VersionedLifecycleTask localS3VersionedLifecycleTask(
            BucketQueryRepository buckets,
            ReactiveObjectService objectService,
            ReactiveMultipartUploadService multipartUploadService,
            S3MultipartPartStore partStore,
            Clock clock) {
        return new LocalS3VersionedLifecycleTask(
                buckets, objectService, multipartUploadService, partStore,
                new LifecycleExpirationPolicy(), clock);
    }

    @Bean
    @Profile("!cluster")
    SystemHealthTask localArtifactGarbageCollectionTask(
            StorageEngineReactiveS3ObjectRepository repository) {
        return new SystemHealthTask() {
            @Override public String id() { return "local-artifact-garbage-collection"; }
            @Override public int order() { return 50; }

            @Override
            public reactor.core.publisher.Mono<Result> run(Context context) {
                return repository.runArtifactMaintenance(
                                context.maximumRecords(),
                                context.maximumDeletions(),
                                context::foregroundBusy)
                        .map(report -> new Result(
                                id(),
                                report.failures() == 0 ? "COMPLETED" : "COMPLETED_WITH_FAILURES",
                                report.scanned(),
                                0,
                                report.deletedArtifacts(),
                                report.deferred(),
                                0,
                                report.failures(),
                                report.incomplete(),
                                report.failures() == 0 ? "NONE" : "ArtifactReclamationFailure",
                                report.exhaustedBudget()));
            }
        };
    }

    @Bean
    @Profile("!cluster")
    @ConditionalOnProperty(name = "s3.api.enabled", havingValue = "true", matchIfMissing = true)
    LocalMultipartUploadCleanupTask localMultipartUploadCleanupProvider(
            MultipartUploadMaintenanceRepository repository,
            S3MultipartPartStore partStore,
            MultipartUploadAccessFence fence,
            SystemHealthProperties properties,
            @Value("${storage.engine.filesystem.root:${java.io.tmpdir}/magrathea-objectstorage/storage-engine}")
            String storageRoot) {
        return new LocalMultipartUploadCleanupTask(
                repository, partStore, fence, Path.of(storageRoot),
                properties.getMultipartExpiryAge(), Clock.systemUTC());
    }

    @Bean
    @Profile("!cluster")
    @ConditionalOnProperty(name = "s3.api.enabled", havingValue = "true", matchIfMissing = true)
    SystemHealthTask localMultipartUploadCleanupTask(
            LocalMultipartUploadCleanupTask provider) {
        return new MultipartUploadCleanupSystemTask(provider);
    }

    @Bean
    @Profile("!cluster")
    @ConditionalOnProperty(name = "s3.api.enabled", havingValue = "true", matchIfMissing = true)
    LocalMultipartOrphanCleanupTask localMultipartOrphanCleanupProvider(
            MultipartUploadMaintenanceRepository repository,
            S3MultipartPartStore partStore,
            MultipartUploadAccessFence fence,
            SystemHealthProperties properties,
            @Value("${storage.engine.filesystem.root:${java.io.tmpdir}/magrathea-objectstorage/storage-engine}")
            String storageRoot) {
        return new LocalMultipartOrphanCleanupTask(
                repository, partStore, fence, Path.of(storageRoot),
                properties.getMultipartExpiryAge(), Clock.systemUTC());
    }

    @Bean
    @Profile("!cluster")
    @ConditionalOnProperty(name = "s3.api.enabled", havingValue = "true", matchIfMissing = true)
    SystemHealthTask localMultipartOrphanCleanupTask(
            LocalMultipartOrphanCleanupTask provider) {
        return new MultipartOrphanCleanupSystemTask(provider);
    }

    @Bean
    @Profile("!cluster")
    LocalBucketCapacityAuditTask localBucketCapacityAuditProvider(
            StorageEngineReactiveS3ObjectRepository repository,
            @Value("${storage.engine.filesystem.root:${java.io.tmpdir}/magrathea-objectstorage/storage-engine}")
            String storageRoot) {
        return new LocalBucketCapacityAuditTask(
                repository, Path.of(storageRoot));
    }

    @Bean
    @Profile("!cluster")
    SystemHealthTask localBucketCapacityAuditTask(
            LocalBucketCapacityAuditTask provider) {
        return new BucketCapacityAuditSystemTask(provider);
    }

    @Bean
    @Profile("!cluster")
    LocalConfiguredEmptyBucketCapacityAuditTask
            localConfiguredEmptyBucketCapacityAuditProvider(
                    StorageEngineReactiveS3ObjectRepository repository,
                    ConfiguredBucketCapacityAuditSource capacities,
                    @Value("${storage.engine.filesystem.root:${java.io.tmpdir}/magrathea-objectstorage/storage-engine}")
                    String storageRoot) {
        return new LocalConfiguredEmptyBucketCapacityAuditTask(
                repository, capacities, Path.of(storageRoot));
    }

    @Bean
    @Profile("!cluster")
    SystemHealthTask localConfiguredEmptyBucketCapacityAuditTask(
            LocalConfiguredEmptyBucketCapacityAuditTask provider) {
        return new ConfiguredEmptyBucketCapacityAuditSystemTask(provider);
    }

    @Bean
    @Profile("!cluster")
    FileSystemStorageDeviceHealthTask fileSystemStorageDeviceHealthTask(
            StorageDeviceCatalog deviceCatalog,
            FileSystemStorageCluster storageCluster) {
        return new FileSystemStorageDeviceHealthTask(
                deviceCatalog, storageCluster.clusterRoot());
    }

    @Bean
    @Profile("!cluster")
    SystemHealthTask localStorageDeviceHealthTask(
            FileSystemStorageDeviceHealthTask provider) {
        return new StorageDeviceHealthSystemTask(provider);
    }

    @Bean
    @Profile("cluster")
    FileSystemCertificateHealthTask fileSystemCertificateHealthTask(
            ClusterProfileProperties clusterProperties,
            SystemHealthProperties healthProperties) {
        return new FileSystemCertificateHealthTask(
                ClusterCertificateHealthCatalog.bindings(clusterProperties),
                clusterProperties.getRoots().getRuntime(),
                healthProperties.getCertificateExpiryWarning(),
                Clock.systemUTC());
    }

    @Bean
    @Profile("cluster")
    SystemHealthTask localClusterCertificateHealthTask(
            FileSystemCertificateHealthTask provider) {
        return new CertificateHealthSystemTask(provider);
    }

    @Bean
    @ConditionalOnExpression("${s3.security.enabled:false} and '${s3.security.audit-file:}' != ''")
    FileS3SecurityAuditIntegrityTask fileS3SecurityAuditIntegrityTask(
            S3SecurityAuditSink auditSink) {
        if (!(auditSink instanceof S3SecurityAuditCommitSource source)) {
            throw new IllegalStateException(
                    "Configured file audit sink does not expose committed-prefix evidence");
        }
        Path auditParent = source.committedSnapshot().file().getParent();
        if (auditParent == null) {
            throw new IllegalStateException(
                    "Configured security audit file has no parent directory");
        }
        return new FileS3SecurityAuditIntegrityTask(source, auditParent);
    }

    @Bean
    @ConditionalOnBean(FileS3SecurityAuditIntegrityTask.class)
    SystemHealthTask localSecurityAuditIntegrityTask(
            FileS3SecurityAuditIntegrityTask provider) {
        return new AuditIntegritySystemTask(provider);
    }

    @Bean
    @ConditionalOnBean(MeterRegistry.class)
    SystemHealthTask localStorageMetricsRegistryHealthTask(
            @Qualifier("micrometerStorageEventListener")
            StorageEventListener listener) {
        if (!(listener instanceof StorageObservabilityRegistrySource source)) {
            throw new IllegalStateException(
                    "Configured storage metrics listener does not expose bounded registry evidence");
        }
        return new MetricsRegistryHealthSystemTask(source);
    }

    @Bean
    @ConditionalOnBean(Tracer.class)
    SystemHealthTask localStorageTraceRetentionHealthTask(
            @Qualifier("openTelemetryStorageEventListener")
            StorageEventListener listener) {
        if (!(listener instanceof StorageTraceRetentionSource source)) {
            throw new IllegalStateException(
                    "Configured storage tracing listener does not expose bounded retention evidence");
        }
        return new TraceRetentionHealthSystemTask(source);
    }

    @Bean
    @Profile("!cluster")
    @Conditional(StorageEngineIntegrityScrubEnabledCondition.class)
    SystemHealthTask localIntegrityScrubTask(FileSystemIntegrityScrubTask scrubTask) {
        return new SystemHealthTask() {
            @Override public String id() { return "local-integrity-scrub"; }
            @Override public int order() { return 70; }

            @Override
            public ProviderSnapshot providerSnapshot() {
                return ProviderSnapshot.available(
                        true, scrubTask.cursorPresent());
            }

            @Override
            public reactor.core.publisher.Mono<Result> run(Context context) {
                FileSystemIntegrityScrubber.ScrubBudget budget =
                        new FileSystemIntegrityScrubber.ScrubBudget(
                                context.maximumRecords(),
                                context.maximumInspectedBytes(),
                                context.maximumRepairs(),
                                context.cycleDeadline(),
                                context.foregroundPressure());
                return reactor.core.publisher.Mono.fromCallable(
                                () -> scrubTask.runPage(budget))
                        .map(page -> new Result(
                                id(),
                                outcome(page),
                                page.inspectedRecords(),
                                page.quarantinedArtifacts(),
                                0,
                                page.skipped(),
                                page.blocked(),
                                page.failed(),
                                page.inspectedBytes(),
                                page.incomplete(),
                                page.failed() == 0 ? "NONE" : "IntegrityScrubFailure",
                                page.incomplete() ? page.stopReason() : "NONE"));
            }

            private String outcome(FileSystemIntegrityScrubber.ScrubPage page) {
                if (page.failed() > 0) return "COMPLETED_WITH_FAILURES";
                if (page.findingCount() > 0) return "COMPLETED_WITH_FINDINGS";
                if ("FOREGROUND_PRESSURE".equals(page.stopReason())) {
                    return "PAUSED_FOR_FOREGROUND";
                }
                return page.incomplete() ? "INCOMPLETE" : "COMPLETED";
            }
        };
    }

    @Bean
    @Profile("cluster")
    SystemHealthTask clusterWholeReplicaDiscoveryTask(ClusterNodeRuntime runtime) {
        return new SystemHealthTask() {
            @Override public String id() { return "cluster-whole-replica-discovery"; }
            @Override public int order() { return 20; }

            @Override
            public reactor.core.publisher.Mono<Result> run(Context context) {
                if (!runtime.localVoterLeaderReady()) {
                    return reactor.core.publisher.Mono.just(new Result(
                            id(), "SKIPPED_NOT_LEADER",
                            0, 0, 0, 0, 0, 0, false,
                            "NONE", "NONE"));
                }
                long leaderTerm = runtime.localVoterTerm();
                var before = runtime.antiEntropyStatus();
                return runtime.discoveryLeaseCoordinator()
                        .acquire(id(), context.cycleDueAt(),
                                context.cycleDeadline(), leaderTerm)
                        .flatMap(handle -> runtime.antiEntropyTask()
                                .runCycle(context.maintenanceScheduler(),
                                        handle.fence())
                                .then(runtime.discoveryLeaseCoordinator()
                                        .complete(handle)))
                        .thenReturn(runtime.antiEntropyStatus())
                        .map(after -> {
                            long failures = Math.max(0,
                                    after.queryFailures() + after.probeFailures()
                                            + after.ensureFailures()
                                            - before.queryFailures() - before.probeFailures()
                                            - before.ensureFailures());
                            boolean incomplete = after.activePage() || after.activeTarget();
                            return new Result(
                                    id(), failures == 0
                                            ? "COMPLETED" : "COMPLETED_WITH_FAILURES",
                                    Math.max(0, after.records() - before.records()),
                                    0, 0,
                                    Math.max(0, after.overlaps() - before.overlaps()),
                                    0, failures, incomplete,
                                    failures == 0 ? "NONE" : "ClusterDiscoveryFailure",
                                    incomplete ? "TASK_CONTINUATION" : "NONE");
                        });
            }
        };
    }

    @Bean
    @Profile("cluster")
    SystemHealthTask clusterWholeReplicaRepairTask(ClusterNodeRuntime runtime) {
        return new SystemHealthTask() {
            @Override public String id() { return "cluster-whole-replica-repair"; }
            @Override public int order() { return 30; }

            @Override
            public reactor.core.publisher.Mono<Result> run(Context context) {
                var before = runtime.repairMetrics().snapshot();
                return runtime.repairDispatchTask()
                        .runCycle(context.maintenanceScheduler())
                        .thenReturn(runtime.repairMetrics().snapshot())
                        .map(after -> {
                            long failures = Math.max(0,
                                    after.integrityFailures()
                                            - before.integrityFailures());
                            long skipped = Math.max(0,
                                    after.alreadyValid() + after.obsolete()
                                            - before.alreadyValid() - before.obsolete());
                            return new Result(
                                    id(), failures == 0
                                            ? "COMPLETED" : "COMPLETED_WITH_FAILURES",
                                    Math.max(0, after.claims() - before.claims()),
                                    Math.max(0, after.publications()
                                            - before.publications()),
                                    0, skipped, 0, failures, false,
                                    failures == 0 ? "NONE" : "RepairIntegrityFailure");
                        });
            }
        };
    }

    @Bean
    @Profile("cluster")
    SystemHealthTask clusterEcShardHealingTask(ClusterNodeRuntime runtime) {
        return new SystemHealthTask() {
            @Override public String id() { return "cluster-ec-shard-healing"; }
            @Override public int order() { return 40; }

            @Override
            public reactor.core.publisher.Mono<Result> run(Context context) {
                var before = runtime.ecShardHealingStatus();
                return runtime.ecShardHealingTask()
                        .runCycle(context.maintenanceScheduler())
                        .thenReturn(runtime.ecShardHealingStatus())
                        .map(after -> {
                            long failures = Math.max(0,
                                    after.retries() - before.retries());
                            return new Result(
                                    id(), failures == 0
                                            ? "COMPLETED" : "COMPLETED_WITH_FAILURES",
                                    Math.max(0, after.scans() - before.scans()),
                                    Math.max(0, after.succeeded() - before.succeeded()),
                                    0,
                                    Math.max(0, after.deduplications()
                                            - before.deduplications()),
                                    Math.max(0, after.blocked() - before.blocked()),
                                    failures, false,
                                    failures == 0 ? "NONE" : "EcShardHealingFailure");
                        });
            }
        };
    }

    @Bean
    @Profile("cluster")
    SystemHealthTask clusterEcCleanupTask(ClusterNodeRuntime runtime) {
        return new SystemHealthTask() {
            @Override public String id() { return "cluster-ec-cleanup"; }
            @Override public int order() { return 60; }

            @Override
            public reactor.core.publisher.Mono<Result> run(Context context) {
                var before = runtime.ecCleanupStatus();
                return runtime.ecCleanupTask()
                        .runCycle(context.maintenanceScheduler())
                        .thenReturn(runtime.ecCleanupStatus())
                        .map(after -> {
                            long failures = Math.max(0,
                                    after.failures() - before.failures());
                            return new Result(
                                    id(), failures == 0
                                            ? "COMPLETED" : "COMPLETED_WITH_FAILURES",
                                    Math.max(0, after.claims() - before.claims()),
                                    0,
                                    Math.max(0, after.deletes() - before.deletes()),
                                    Math.max(0, after.alreadyMissing()
                                            - before.alreadyMissing()),
                                    Math.max(0, after.blocked() - before.blocked()),
                                    failures, false,
                                    failures == 0 ? "NONE" : "EcCleanupFailure");
                        });
            }
        };
    }

    @Bean(name = {"clusterMultipartPartReclaimStore", "clusterS3MultipartPartStore"})
    @Profile("cluster")
    ClusterMultipartPartReclaimStore clusterMultipartPartReclaimStore(
            ReactiveObjectService objectService,
            com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort controlPlane) {
        return new ClusterMultipartPartReclaimStore(objectService, controlPlane);
    }

    @Bean
    @Profile("cluster")
    ClusterMultipartArtifactCleanupTask clusterMultipartArtifactCleanupProvider(
            ClusterNodeRuntime runtime) {
        FileMultipartArtifactCleanupCheckpointStore checkpointStore =
                new FileMultipartArtifactCleanupCheckpointStore(
                        runtime.runtimeRoot().resolve("multipart-artifact-cleanup-v1.cursor"),
                        runtime.localIdentity().value());
        return new ClusterMultipartArtifactCleanupTask(
                runtime.controlPlane(), runtime.artifacts(), checkpointStore);
    }

    @Bean
    @Profile("cluster")
    ClusterMultipartExpiryTask clusterMultipartExpiryProvider(
            ClusterNodeRuntime runtime,
            MultipartUploadAccessFence fence,
            ClusterMultipartPartReclaimStore partStore) {
        return new ClusterMultipartExpiryTask(
                runtime.localIdentity(), runtime.processSession(),
                "cluster-multipart-expiry", runtime.controlPlane(),
                runtime.timeProofSource(), Clock.systemUTC(), fence, partStore);
    }

    @Bean
    @Profile("cluster")
    SystemHealthTask clusterMultipartExpiryTask(
            ClusterNodeRuntime runtime,
            ClusterMultipartExpiryTask provider) {
        return new SystemHealthTask() {
            @Override public String id() { return "cluster-multipart-expiry"; }
            @Override public int order() { return 65; }

            @Override
            public reactor.core.publisher.Mono<Result> run(Context context) {
                if (!runtime.localVoterLeaderReady()) {
                    return reactor.core.publisher.Mono.just(new Result(
                            id(), "SKIPPED_NOT_LEADER",
                            0, 0, 0, 0, 0, 0, false,
                            "NONE", "NONE"));
                }
                long leaderTerm = runtime.localVoterTerm();
                var before = provider.status();
                return provider.runCycle(
                                leaderTerm, context.cycleDueAt(),
                                context.cycleDeadline(),
                                context.maximumRecords(),
                                context::foregroundBusy)
                        .then(reactor.core.publisher.Mono.fromSupplier(provider::status))
                        .map(after -> {
                            long failures = Math.max(0,
                                    after.failures() - before.failures());
                            long blocked = Math.max(0,
                                    after.blocked() - before.blocked());
                            boolean incomplete = after.lastCycleIncomplete();
                            long scanned = Math.max(0,
                                    after.recordsExamined() - before.recordsExamined());
                            return new Result(
                                    id(), failures == 0
                                            ? incomplete ? "INCOMPLETE" : "COMPLETED"
                                            : "COMPLETED_WITH_FAILURES",
                                    scanned,
                                    0,
                                    0,
                                    Math.max(0, after.skipped() - before.skipped()),
                                    blocked, failures, incomplete,
                                    failures == 0 ? "NONE" : "MultipartExpiryFailure",
                                    incomplete ? after.lastStopReason() : "NONE");
                        });
            }
        };
    }

    @Bean
    @Profile("cluster")
    SystemHealthTask clusterMultipartArtifactCleanupTask(
            ClusterMultipartArtifactCleanupTask provider) {
        return new SystemHealthTask() {
            @Override public String id() { return "cluster-multipart-artifact-cleanup"; }
            @Override public int order() { return 66; }

            @Override
            public ProviderSnapshot providerSnapshot() {
                return ProviderSnapshot.available(false, false);
            }

            @Override
            public reactor.core.publisher.Mono<Result> run(Context context) {
                return provider.runPage(context.maximumRecords(),
                                context.maximumDeletions(), context.cycleDeadline(),
                                context::foregroundBusy)
                        .map(page -> new Result(
                                id(), page.failed() == 0
                                        ? page.incomplete() ? "INCOMPLETE" : "COMPLETED"
                                        : "COMPLETED_WITH_FAILURES",
                                page.examinedRecords(), 0,
                                page.deletedArtifacts(),
                                page.alreadyMissing() + page.skipped(), 0,
                                page.failed(), 0, page.incomplete(),
                                page.failureCategory(), page.stopReason()));
            }
        };
    }

    @Bean
    SystemHealthPressure systemHealthPressure(
            SystemHealthProperties properties,
            ObjectProvider<S3CapacityMetrics> capacityMetrics,
            @Qualifier("storageEngineAsyncFileExecutor")
            ExecutorService filesystemAio) {
        S3CapacityMetrics foreground = capacityMetrics.getIfAvailable();
        return new SystemHealthPressure(
                properties,
                () -> foreground == null ? 0 : foreground.activeRequests(),
                filesystemAio);
    }

    @Bean(destroyMethod = "close")
    SystemHealthMaintenanceCoordinator systemHealthMaintenanceCoordinator(
            SystemHealthProperties properties,
            ObjectProvider<SystemHealthTask> taskProvider,
            SystemHealthPressure foregroundPressure,
            Environment environment) {
        List<SystemHealthTask> tasks = taskProvider.orderedStream().toList();
        String identity = environment.getProperty(
                "magrathea.cluster.node-id", "single-node");
        return new SystemHealthMaintenanceCoordinator(
                properties, tasks, identity, foregroundPressure);
    }
}
