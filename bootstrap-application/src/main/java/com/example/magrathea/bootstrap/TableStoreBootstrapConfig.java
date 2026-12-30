package com.example.magrathea.bootstrap;

import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.adapter.web.S3LocalRuntimeSideEffects;
import com.example.magrathea.tablestore.application.port.S3MetadataTableBridgePort;
import com.example.magrathea.tablestore.application.port.TableCatalogStorePort;
import com.example.magrathea.tablestore.application.port.TableWarehouseStoragePort;
import com.example.magrathea.tablestore.application.service.ReactiveIcebergCatalogService;
import com.example.magrathea.tablestore.application.service.ReactiveTableBucketService;
import com.example.magrathea.tablestore.application.service.ReactiveTableMaintenanceService;
import com.example.magrathea.tablestore.infrastructure.bridge.S3MetadataTableBridgeService;
import com.example.magrathea.tablestore.infrastructure.catalog.ClusterObjectBackedTableCatalogStoreAdapter;
import com.example.magrathea.tablestore.infrastructure.catalog.LsmTableCatalogStoreAdapter;
import com.example.magrathea.tablestore.infrastructure.warehouse.ObjectStoreTableWarehouseStorageAdapter;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import reactor.core.publisher.Mono;

import java.nio.file.Path;
import java.time.Clock;

/**
 * Composes the Wave 3 ({@code KA-3}) {@code table-store} Bounded Context over the durable
 * pure-Java LSM catalog (single-node) or Ratis-consistent object catalog (cluster), bridges S3
 * {@code MetadataTableConfiguration} ({@code journal} & {@code inventory}) into real Apache Iceberg
 * v2 + Parquet tables, and schedules Iceberg snapshot expiration & orphan cleanup on
 * {@link SystemHealthMaintenanceCoordinator}.
 */
@Configuration(proxyBeanMethods = false)
public class TableStoreBootstrapConfig {

    public static final String SNAPSHOT_EXPIRATION_TASK_ID = "table-store-snapshot-expiration";
    public static final String ORPHAN_CLEANUP_TASK_ID = "table-store-orphan-cleanup";

    @Bean(destroyMethod = "close")
    @Profile("!cluster")
    @ConditionalOnMissingBean(TableCatalogStorePort.class)
    public LsmTableCatalogStoreAdapter lsmTableCatalogStoreAdapter(
            @Value("${storage.engine.filesystem.root:${java.io.tmpdir}/magrathea-objectstorage/storage-engine}")
            String storageRoot) {
        return new LsmTableCatalogStoreAdapter(Path.of(storageRoot).resolve("table-store-lsm"));
    }

    @Bean
    @Profile("cluster")
    @ConditionalOnMissingBean(TableCatalogStorePort.class)
    public ClusterObjectBackedTableCatalogStoreAdapter clusterTableCatalogStoreAdapter(
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService) {
        return new ClusterObjectBackedTableCatalogStoreAdapter(bucketService, objectService);
    }

    @Bean
    @ConditionalOnMissingBean(TableWarehouseStoragePort.class)
    public TableWarehouseStoragePort tableWarehouseStoragePort(
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService) {
        return new ObjectStoreTableWarehouseStorageAdapter(bucketService, objectService);
    }

    @Bean
    @ConditionalOnMissingBean(ReactiveTableBucketService.class)
    public ReactiveTableBucketService reactiveTableBucketService(
            TableCatalogStorePort catalogStore,
            TableWarehouseStoragePort warehouseStorage,
            ObjectProvider<Clock> clocks) {
        return new ReactiveTableBucketService(
            catalogStore, warehouseStorage, clocks.getIfAvailable(Clock::systemUTC));
    }

    @Bean
    @ConditionalOnMissingBean(ReactiveIcebergCatalogService.class)
    public ReactiveIcebergCatalogService reactiveIcebergCatalogService(
            ReactiveTableBucketService tableBucketService,
            TableCatalogStorePort catalogStore,
            TableWarehouseStoragePort warehouseStorage,
            ObjectProvider<Clock> clocks) {
        return new ReactiveIcebergCatalogService(
            tableBucketService, catalogStore, warehouseStorage, clocks.getIfAvailable(Clock::systemUTC));
    }

    @Bean
    @ConditionalOnMissingBean(ReactiveTableMaintenanceService.class)
    public ReactiveTableMaintenanceService reactiveTableMaintenanceService(
            TableCatalogStorePort catalogStore,
            ReactiveIcebergCatalogService catalogService,
            TableWarehouseStoragePort warehouseStorage,
            ObjectProvider<Clock> clocks) {
        return new ReactiveTableMaintenanceService(
            catalogStore, catalogService, warehouseStorage, clocks.getIfAvailable(Clock::systemUTC));
    }

    @Bean
    @ConditionalOnMissingBean(S3MetadataTableBridgePort.class)
    public S3MetadataTableBridgePort s3MetadataTableBridgePort(
            ReactiveTableBucketService tableBucketService,
            ReactiveIcebergCatalogService catalogService,
            TableWarehouseStoragePort warehouseStorage) {
        return new S3MetadataTableBridgeService(
            tableBucketService, catalogService, warehouseStorage);
    }

    @Bean
    public InitializingBean registerS3MetadataTableBridgeSink(S3MetadataTableBridgePort bridgePort) {
        return () -> S3LocalRuntimeSideEffects.registerMetadataTableCatalogSink(
            new S3LocalRuntimeSideEffects.MetadataTableCatalogSink() {
                @Override
                public Mono<Void> onJournalRecord(
                        String targetTableBucketOrDatabase,
                        String tableName,
                        JournalEvent event) {
                    return bridgePort.appendJournalRecord(
                        targetTableBucketOrDatabase,
                        tableName,
                        new S3MetadataTableBridgePort.JournalMutationRecord(
                            event.sourceBucket(),
                            event.eventName(),
                            event.operation(),
                            event.objectKey(),
                            event.versionId(),
                            event.sizeBytes(),
                            event.etag(),
                            event.storageClass(),
                            event.timestamp()));
                }

                @Override
                public Mono<Void> onInventorySnapshot(
                        String targetTableBucketOrDatabase,
                        String tableName,
                        java.util.List<InventoryRow> rows,
                        java.time.Instant snapshotTime) {
                    var mapped = rows.stream()
                        .map(r -> new S3MetadataTableBridgePort.InventoryObjectRecord(
                            r.sourceBucket(),
                            r.objectKey(),
                            r.versionId(),
                            r.isLatest(),
                            r.sizeBytes(),
                            r.etag(),
                            r.storageClass(),
                            r.lastModified()))
                        .toList();
                    return bridgePort.publishInventorySnapshot(
                        targetTableBucketOrDatabase, tableName, mapped, snapshotTime);
                }
            });
    }

    @Bean
    public DisposableBean unregisterS3MetadataTableBridgeSinkOnClose() {
        return () -> S3LocalRuntimeSideEffects.registerMetadataTableCatalogSink(null);
    }

    @Bean
    public SystemHealthTask tableStoreSnapshotExpirationTask(
            ReactiveTableMaintenanceService maintenanceService) {
        return new SystemHealthTask() {
            @Override
            public String id() {
                return SNAPSHOT_EXPIRATION_TASK_ID;
            }

            @Override
            public int order() {
                return 70;
            }

            @Override
            public Mono<Result> run(Context context) {
                if (context.foregroundBusy()) {
                    return Mono.just(new Result(
                        SNAPSHOT_EXPIRATION_TASK_ID, "COMPLETED", 0, 0, 0, 1, 0, 0, false, "NONE", "NONE"));
                }
                int maxTables = Math.max(1, Math.min(context.maximumRecords(), 64));
                return maintenanceService.runSnapshotExpiration(maxTables)
                    .map(report -> new Result(
                        SNAPSHOT_EXPIRATION_TASK_ID,
                        "COMPLETED",
                        Math.min(context.maximumRecords(), Math.max(0L, report.tablesScanned())),
                        0,
                        Math.min(context.maximumDeletions(), Math.max(0L, report.snapshotsExpired())),
                        0,
                        0,
                        0,
                        false,
                        "NONE",
                        "NONE"));
            }
        };
    }

    @Bean
    public SystemHealthTask tableStoreOrphanCleanupTask(
            ReactiveTableMaintenanceService maintenanceService) {
        return new SystemHealthTask() {
            @Override
            public String id() {
                return ORPHAN_CLEANUP_TASK_ID;
            }

            @Override
            public int order() {
                return 72;
            }

            @Override
            public Mono<Result> run(Context context) {
                if (context.foregroundBusy()) {
                    return Mono.just(new Result(
                        ORPHAN_CLEANUP_TASK_ID, "COMPLETED", 0, 0, 0, 1, 0, 0, false, "NONE", "NONE"));
                }
                int maxInspect = Math.max(1, Math.min(context.maximumRecords(), 128));
                int maxDelete = Math.max(1, Math.min(context.maximumDeletions(), 64));
                return maintenanceService.runOrphanFileCleanup(maxInspect, maxDelete)
                    .map(report -> new Result(
                        ORPHAN_CLEANUP_TASK_ID,
                        "COMPLETED",
                        Math.min(context.maximumRecords(), Math.max(0L, report.filesInspected())),
                        0,
                        Math.min(context.maximumDeletions(), Math.max(0L, report.orphanFilesDeleted())),
                        Math.max(0L, report.fencedFilesSkipped()),
                        0,
                        0,
                        false,
                        "NONE",
                        "NONE"));
            }
        };
    }
}
