package com.example.magrathea.tablestore.application.service;

import com.example.magrathea.tablestore.application.port.TableCatalogStorePort;
import com.example.magrathea.tablestore.application.port.TableWarehouseStoragePort;
import com.example.magrathea.tablestore.application.port.TableWarehouseStoragePort.TablePreviewResult;
import com.example.magrathea.tablestore.domain.IcebergTable;
import com.example.magrathea.tablestore.domain.PartitionSpec;
import com.example.magrathea.tablestore.domain.TableBucket;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableAlreadyExistsException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableCommitConflictException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableNamespaceNotEmptyException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableNamespaceNotFoundException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableNotFoundException;
import com.example.magrathea.tablestore.domain.TableNamespace;
import com.example.magrathea.tablestore.domain.TableRequirement;
import com.example.magrathea.tablestore.domain.TableSchema;
import com.example.magrathea.tablestore.domain.TableUpdate;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Reactive CQS service backing both the Apache Iceberg REST Catalog v1 OpenAPI surface and the AWS
 * S3 Tables namespace/table/commit operations.
 */
public class ReactiveIcebergCatalogService {

    private static final int MAX_CAS_RETRIES = 4;

    public record TableChangeSpec(
            List<String> namespace,
            String tableName,
            List<TableRequirement> requirements,
            List<TableUpdate> updates) {}

    private final ReactiveTableBucketService bucketService;
    private final TableCatalogStorePort catalogStore;
    private final TableWarehouseStoragePort warehouseStorage;
    private final Clock clock;

    public ReactiveIcebergCatalogService(
            ReactiveTableBucketService bucketService,
            TableCatalogStorePort catalogStore,
            TableWarehouseStoragePort warehouseStorage,
            Clock clock) {
        this.bucketService = Objects.requireNonNull(bucketService, "bucketService");
        this.catalogStore = Objects.requireNonNull(catalogStore, "catalogStore");
        this.warehouseStorage = Objects.requireNonNull(warehouseStorage, "warehouseStorage");
        this.clock = Objects.requireNonNullElseGet(clock, Clock::systemUTC);
    }

    // ── Namespaces ──

    public Mono<TableNamespace> createNamespace(
            String bucketNameOrArn, List<String> levels, Map<String, String> properties) {
        String bucketName = TableBucket.extractBucketNameFromIdentifier(bucketNameOrArn);
        return bucketService.getTableBucket(bucketName)
            .flatMap(bucket -> {
                TableNamespace ns = new TableNamespace(
                    bucket.name(), levels, properties, Instant.now(clock));
                return catalogStore.createNamespaceIfAbsent(ns);
            });
    }

    public Mono<TableNamespace> getNamespace(String bucketNameOrArn, List<String> levels) {
        String bucketName = TableBucket.extractBucketNameFromIdentifier(bucketNameOrArn);
        return bucketService.getTableBucket(bucketName)
            .then(catalogStore.findNamespace(bucketName, levels))
            .switchIfEmpty(Mono.error(
                new TableNamespaceNotFoundException(bucketName, String.join(".", levels))));
    }

    public Flux<TableNamespace> listNamespaces(String bucketNameOrArn, List<String> parentPrefix) {
        String bucketName = TableBucket.extractBucketNameFromIdentifier(bucketNameOrArn);
        return bucketService.getTableBucket(bucketName)
            .thenMany(catalogStore.listNamespaces(
                bucketName, parentPrefix == null ? List.of() : parentPrefix));
    }

    public Mono<TableNamespace> updateNamespaceProperties(
            String bucketNameOrArn,
            List<String> levels,
            Map<String, String> updates,
            List<String> removals) {
        return getNamespace(bucketNameOrArn, levels)
            .flatMap(existing -> catalogStore.saveNamespace(
                existing.updateProperties(updates, removals)));
    }

    public Mono<Void> deleteNamespace(String bucketNameOrArn, List<String> levels) {
        String bucketName = TableBucket.extractBucketNameFromIdentifier(bucketNameOrArn);
        return getNamespace(bucketName, levels)
            .flatMap(ns -> catalogStore.listTables(bucketName, levels)
                .hasElements()
                .flatMap(hasTables -> hasTables
                    ? Mono.error(new TableNamespaceNotEmptyException(bucketName, ns.canonicalName()))
                    : catalogStore.deleteNamespace(bucketName, levels).then()));
    }

    // ── Tables ──

    public Mono<IcebergTable> createTable(
            String bucketNameOrArn,
            List<String> namespace,
            String tableName,
            TableSchema schema,
            PartitionSpec partitionSpec,
            Map<String, String> properties,
            boolean stageCreateOnly) {
        String bucketName = TableBucket.extractBucketNameFromIdentifier(bucketNameOrArn);
        return bucketService.getTableBucket(bucketName)
            .flatMap(bucket -> getNamespace(bucket.name(), namespace)
                .flatMap(ns -> catalogStore.findTable(bucket.name(), namespace, tableName)
                    .flatMap(existing -> Mono.<IcebergTable>error(
                        new TableAlreadyExistsException(bucket.name(), ns.canonicalName(), tableName)))
                    .switchIfEmpty(Mono.defer(() -> {
                        IcebergTable initial = IcebergTable.createInitial(
                            bucket.name(),
                            namespace,
                            tableName,
                            bucket.warehouseS3Bucket(),
                            schema,
                            partitionSpec,
                            properties,
                            clock.millis());
                        if (stageCreateOnly) {
                            return Mono.just(initial);
                        }
                        return warehouseStorage.ensureWarehouseBucketExists(bucket.warehouseS3Bucket())
                            .then(warehouseStorage.writeTableMetadataJson(initial))
                            .then(catalogStore.createTableIfAbsent(initial));
                    }))));
    }

    public Mono<IcebergTable> loadTable(
            String bucketNameOrArn, List<String> namespace, String tableName) {
        String bucketName = TableBucket.extractBucketNameFromIdentifier(bucketNameOrArn);
        return bucketService.getTableBucket(bucketName)
            .then(catalogStore.findTable(bucketName, namespace, tableName))
            .switchIfEmpty(Mono.error(
                new TableNotFoundException(bucketName, String.join(".", namespace), tableName)));
    }

    public Flux<IcebergTable> listTables(String bucketNameOrArn, List<String> namespace) {
        String bucketName = TableBucket.extractBucketNameFromIdentifier(bucketNameOrArn);
        return getNamespace(bucketName, namespace)
            .thenMany(catalogStore.listTables(bucketName, namespace));
    }

    public Mono<Void> dropTable(
            String bucketNameOrArn,
            List<String> namespace,
            String tableName,
            boolean purgeRequested) {
        String bucketName = TableBucket.extractBucketNameFromIdentifier(bucketNameOrArn);
        return loadTable(bucketName, namespace, tableName)
            .flatMap(table -> catalogStore.deleteTable(bucketName, namespace, tableName)
                .then(purgeRequested ? purgeTableWarehouseFiles(table) : Mono.empty()));
    }

    public Mono<IcebergTable> renameTable(
            String bucketNameOrArn,
            List<String> sourceNamespace,
            String sourceName,
            List<String> destNamespace,
            String destName) {
        String bucketName = TableBucket.extractBucketNameFromIdentifier(bucketNameOrArn);
        return getNamespace(bucketName, destNamespace)
            .then(loadTable(bucketName, sourceNamespace, sourceName))
            .flatMap(src -> catalogStore.findTable(bucketName, destNamespace, destName)
                .flatMap(existing -> Mono.<IcebergTable>error(new TableAlreadyExistsException(
                    bucketName, String.join(".", destNamespace), destName)))
                .switchIfEmpty(Mono.defer(() -> {
                    IcebergTable moved = new IcebergTable(
                        bucketName,
                        destNamespace,
                        destName,
                        src.tableUuid(),
                        src.formatVersion(),
                        src.location(),
                        src.metadataLocation(),
                        src.previousMetadataLocation(),
                        UUID.randomUUID().toString().replace("-", ""),
                        src.metadataRevision(),
                        src.lastSequenceNumber(),
                        clock.millis(),
                        src.lastColumnId(),
                        src.currentSchemaId(),
                        src.schemas(),
                        src.defaultSpecId(),
                        src.partitionSpecs(),
                        src.lastPartitionId(),
                        src.defaultSortOrderId(),
                        src.properties(),
                        src.currentSnapshotId(),
                        src.snapshots(),
                        src.snapshotLog(),
                        src.metadataLog(),
                        src.refs());
                    return catalogStore.createTableIfAbsent(moved)
                        .then(catalogStore.deleteTable(bucketName, sourceNamespace, sourceName))
                        .thenReturn(moved);
                })));
    }

    /**
     * Atomic Iceberg REST {@code POST /v1/{prefix}/namespaces/{ns}/tables/{table}} CAS commit,
     * supporting both staged table creation ({@code assert-create}) and multi-writer CAS snapshot
     * commits.
     */
    public Mono<IcebergTable> commitTable(
            String bucketNameOrArn,
            List<String> namespace,
            String tableName,
            List<TableRequirement> requirements,
            List<TableUpdate> updates) {
        String bucketName = TableBucket.extractBucketNameFromIdentifier(bucketNameOrArn);
        return commitTableWithRetry(bucketName, namespace, tableName, requirements, updates, 0);
    }

    /**
     * Atomic multi-table Iceberg REST {@code POST /v1/{prefix}/transactions/commit}: validates all
     * table requirements upfront before committing changes sequentially.
     */
    public Mono<List<IcebergTable>> commitTransaction(
            String bucketNameOrArn, List<TableChangeSpec> changes) {
        String bucketName = TableBucket.extractBucketNameFromIdentifier(bucketNameOrArn);
        if (changes == null || changes.isEmpty()) {
            return Mono.just(List.of());
        }
        // Pre-verify requirements across all participating tables so multi-table conflicts fail closed before mutation
        return Flux.fromIterable(changes)
            .concatMap(change -> prevalidateChange(bucketName, change))
            .then(Flux.fromIterable(changes)
                .concatMap(change -> commitTable(
                    bucketName,
                    change.namespace(),
                    change.tableName(),
                    change.requirements(),
                    change.updates()))
                .collectList());
    }

    /**
     * AWS S3 Tables {@code UpdateTableMetadataLocation} atomic versionToken CAS update.
     */
    public Mono<IcebergTable> updateTableMetadataLocation(
            String bucketNameOrArn,
            List<String> namespace,
            String tableName,
            String expectedVersionToken,
            String newMetadataLocation) {
        String bucketName = TableBucket.extractBucketNameFromIdentifier(bucketNameOrArn);
        return loadTable(bucketName, namespace, tableName)
            .flatMap(current -> {
                String nextToken = UUID.randomUUID().toString().replace("-", "");
                IcebergTable updated = current.applyS3TablesMetadataLocationUpdate(
                    expectedVersionToken, newMetadataLocation, nextToken, clock.millis());
                return catalogStore.compareAndSwapTable(current.versionToken(), updated);
            });
    }

    public Mono<TablePreviewResult> previewTable(
            String bucketNameOrArn,
            List<String> namespace,
            String tableName,
            Long snapshotId,
            Long asOfTimestampMillis,
            List<String> columns,
            int limit) {
        return loadTable(bucketNameOrArn, namespace, tableName)
            .flatMap(table -> warehouseStorage.previewTableRows(
                table, snapshotId, asOfTimestampMillis, columns, Math.max(1, Math.min(limit, 500))));
    }

    private Mono<Void> prevalidateChange(String bucketName, TableChangeSpec change) {
        boolean hasAssertCreate = change.requirements() != null
            && change.requirements().stream().anyMatch(TableRequirement.AssertCreate.class::isInstance);
        return catalogStore.findTable(bucketName, change.namespace(), change.tableName())
            .map(java.util.Optional::of)
            .defaultIfEmpty(java.util.Optional.empty())
            .flatMap(opt -> {
                if (opt.isPresent()) {
                    opt.get().verifyRequirements(change.requirements());
                    return Mono.empty();
                }
                return hasAssertCreate
                    ? Mono.empty()
                    : Mono.error(new TableNotFoundException(
                        bucketName, String.join(".", change.namespace()), change.tableName()));
            });
    }

    private Mono<IcebergTable> commitTableWithRetry(
            String bucketName,
            List<String> namespace,
            String tableName,
            List<TableRequirement> requirements,
            List<TableUpdate> updates,
            int attempt) {
        boolean hasAssertCreate = requirements != null
            && requirements.stream().anyMatch(TableRequirement.AssertCreate.class::isInstance);
        return bucketService.getTableBucket(bucketName)
            .flatMap(bucket -> catalogStore.findTable(bucketName, namespace, tableName)
                .flatMap(current -> {
                    String commitUuid = UUID.randomUUID().toString();
                    String nextToken = UUID.randomUUID().toString().replace("-", "");
                    IcebergTable next = current.applyCommit(
                        requirements, updates, commitUuid, nextToken, clock.millis());
                    return warehouseStorage.writeTableMetadataJson(next)
                        .then(catalogStore.compareAndSwapTable(current.versionToken(), next));
                })
                .switchIfEmpty(Mono.defer(() -> {
                    if (!hasAssertCreate) {
                        return Mono.error(new TableNotFoundException(
                            bucketName, String.join(".", namespace), tableName));
                    }
                    return getNamespace(bucketName, namespace)
                        .flatMap(ns -> {
                            IcebergTable base = IcebergTable.createInitial(
                                bucketName,
                                namespace,
                                tableName,
                                bucket.warehouseS3Bucket(),
                                TableSchema.empty(),
                                PartitionSpec.unpartitioned(),
                                Map.of(),
                                clock.millis());
                            List<TableRequirement> nonCreateReqs = requirements.stream()
                                .filter(r -> !(r instanceof TableRequirement.AssertCreate))
                                .toList();
                            IcebergTable stagedCommitted = base.applyCommit(
                                nonCreateReqs,
                                updates,
                                UUID.randomUUID().toString(),
                                UUID.randomUUID().toString().replace("-", ""),
                                clock.millis());
                            return warehouseStorage.ensureWarehouseBucketExists(bucket.warehouseS3Bucket())
                                .then(warehouseStorage.writeTableMetadataJson(stagedCommitted))
                                .then(catalogStore.createTableIfAbsent(stagedCommitted))
                                .onErrorMap(TableAlreadyExistsException.class, e ->
                                    new TableCommitConflictException("Requirement assert-create failed: " + e.getMessage()));
                        });
                })))
            .onErrorResume(TableCommitConflictException.class, conflict -> {
                // Only retry internal storage-layer token races when requirements themselves were not violated;
                // domain requirement failures start with "Requirement " and must fail closed immediately!
                if (conflict.getMessage() != null && !conflict.getMessage().startsWith("Requirement ")
                        && attempt < MAX_CAS_RETRIES && !hasAssertCreate) {
                    return commitTableWithRetry(
                        bucketName, namespace, tableName, requirements, updates, attempt + 1);
                }
                return Mono.error(conflict);
            });
    }

    private Mono<Void> purgeTableWarehouseFiles(IcebergTable table) {
        return warehouseStorage.listWarehousePrefix(table.location() + "/")
            .concatMap(entry -> warehouseStorage.deleteWarehouseObject(entry.s3Uri())
                .onErrorResume(ignored -> Mono.empty()))
            .then();
    }
}
