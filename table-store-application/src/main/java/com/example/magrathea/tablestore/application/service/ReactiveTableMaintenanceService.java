package com.example.magrathea.tablestore.application.service;

import com.example.magrathea.tablestore.application.port.TableCatalogStorePort;
import com.example.magrathea.tablestore.application.port.TableWarehouseStoragePort;
import com.example.magrathea.tablestore.domain.IcebergTable;
import com.example.magrathea.tablestore.domain.TableBucket;
import com.example.magrathea.tablestore.domain.TableMaintenancePolicy;
import com.example.magrathea.tablestore.domain.TableRequirement;
import com.example.magrathea.tablestore.domain.TableSnapshot;
import com.example.magrathea.tablestore.domain.TableUpdate;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Clock;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Background calendar maintenance service performing Apache Iceberg Snapshot Expiration and Orphan
 * Data/Manifest File Cleanup with an active-commit grace fence.
 */
public class ReactiveTableMaintenanceService {

    public record SnapshotExpirationReport(int tablesScanned, int snapshotsExpired) {}

    public record OrphanCleanupReport(int filesInspected, int orphanFilesDeleted, int fencedFilesSkipped) {}

    private final TableCatalogStorePort catalogStore;
    private final ReactiveIcebergCatalogService catalogService;
    private final TableWarehouseStoragePort warehouseStorage;
    private final Clock clock;

    public ReactiveTableMaintenanceService(
            TableCatalogStorePort catalogStore,
            ReactiveIcebergCatalogService catalogService,
            TableWarehouseStoragePort warehouseStorage,
            Clock clock) {
        this.catalogStore = Objects.requireNonNull(catalogStore, "catalogStore");
        this.catalogService = Objects.requireNonNull(catalogService, "catalogService");
        this.warehouseStorage = Objects.requireNonNull(warehouseStorage, "warehouseStorage");
        this.clock = Objects.requireNonNullElseGet(clock, Clock::systemUTC);
    }

    public Mono<SnapshotExpirationReport> runSnapshotExpiration(int maxTables) {
        long nowMillis = clock.millis();
        int bound = Math.max(1, maxTables);
        int[] stats = new int[2]; // [tablesScanned, snapshotsExpired]
        return catalogStore.listBuckets()
            .filter(b -> b.maintenancePolicy().snapshotExpirationEnabled())
            .concatMap(bucket -> catalogStore.listAllTablesInBucket(bucket.name())
                .map(t -> new BucketAndTable(bucket, t)))
            .take(bound)
            .concatMap(bt -> expireTableSnapshots(bt.bucket(), bt.table(), nowMillis, stats))
            .then(Mono.fromSupplier(() -> new SnapshotExpirationReport(stats[0], stats[1])));
    }

    public Mono<OrphanCleanupReport> runOrphanFileCleanup(int maxFilesToInspect, int maxDeletions) {
        long nowMillis = clock.millis();
        int inspectBound = Math.max(1, maxFilesToInspect);
        int deleteBound = Math.max(1, maxDeletions);
        int[] stats = new int[3]; // [inspected, deleted, fencedSkipped]
        return catalogStore.listBuckets()
            .filter(b -> b.maintenancePolicy().orphanFileCleanupEnabled())
            .concatMap(bucket -> catalogStore.listAllTablesInBucket(bucket.name())
                .map(t -> new BucketAndTable(bucket, t)))
            .concatMap(bt -> {
                if (stats[0] >= inspectBound || stats[1] >= deleteBound) {
                    return Mono.empty();
                }
                return cleanTableOrphans(
                    bt.bucket().maintenancePolicy(),
                    bt.table(),
                    nowMillis,
                    inspectBound,
                    deleteBound,
                    stats);
            })
            .then(Mono.fromSupplier(() -> new OrphanCleanupReport(stats[0], stats[1], stats[2])));
    }

    private Mono<Void> expireTableSnapshots(
            TableBucket bucket, IcebergTable table, long nowMillis, int[] stats) {
        stats[0]++;
        List<Long> expiredIds = table.selectExpiredSnapshotIds(bucket.maintenancePolicy(), nowMillis);
        if (expiredIds.isEmpty()) {
            return Mono.empty();
        }
        return catalogService.commitTable(
                bucket.name(),
                table.namespace(),
                table.name(),
                List.of(new TableRequirement.AssertTableUuid(table.tableUuid())),
                List.of(new TableUpdate.RemoveSnapshots(expiredIds)))
            .doOnNext(ignored -> stats[1] += expiredIds.size())
            .onErrorResume(ignored -> Mono.empty())
            .then();
    }

    private Mono<Void> cleanTableOrphans(
            TableMaintenancePolicy policy,
            IcebergTable table,
            long nowMillis,
            int inspectBound,
            int deleteBound,
            int[] stats) {
        long minOrphanAgeMillis = policy.orphanMinAgeHours() * 3_600_000L;
        long activeCommitFenceCutoff = Math.min(
            nowMillis - minOrphanAgeMillis,
            table.lastUpdatedMillis() - 5_000L);

        return collectReferencedUris(table)
            .flatMap(referenced -> warehouseStorage.listWarehousePrefix(table.location() + "/")
                .concatMap(entry -> {
                    if (stats[0] >= inspectBound || stats[1] >= deleteBound) {
                        return Mono.empty();
                    }
                    stats[0]++;
                    if (referenced.contains(entry.s3Uri())) {
                        return Mono.empty();
                    }
                    // Fence active/recent uncommitted data or manifest files
                    if (entry.lastModifiedMillis() >= activeCommitFenceCutoff) {
                        stats[2]++;
                        return Mono.empty();
                    }
                    return warehouseStorage.deleteWarehouseObject(entry.s3Uri())
                        .doOnSuccess(ignored -> stats[1]++)
                        .onErrorResume(ignored -> Mono.empty());
                })
                .then());
    }

    private Mono<Set<String>> collectReferencedUris(IcebergTable table) {
        Set<String> referenced = new HashSet<>();
        referenced.add(table.metadataLocation());
        if (table.previousMetadataLocation() != null) {
            referenced.add(table.previousMetadataLocation());
        }
        for (TableSnapshot.MetadataLogEntry mle : table.metadataLog()) {
            referenced.add(mle.metadataFile());
        }
        return Flux.fromIterable(table.snapshots())
            .concatMap(snap -> {
                referenced.add(snap.manifestList());
                return warehouseStorage.readWarehouseUtf8Object(snap.manifestList())
                    .doOnNext(manifestJson -> extractEmbeddedS3Uris(manifestJson, referenced))
                    .onErrorResume(ignored -> Mono.empty());
            })
            .then(Mono.just(referenced));
    }

    private static void extractEmbeddedS3Uris(String content, Set<String> out) {
        if (content == null || content.isEmpty()) {
            return;
        }
        int idx = 0;
        while ((idx = content.indexOf("s3://", idx)) >= 0) {
            int end = idx + 5;
            while (end < content.length()) {
                char c = content.charAt(end);
                if (c == '"' || c == '\'' || Character.isWhitespace(c) || c == ',' || c == '}') {
                    break;
                }
                end++;
            }
            out.add(content.substring(idx, end));
            idx = end;
        }
    }

    private record BucketAndTable(TableBucket bucket, IcebergTable table) {}
}
