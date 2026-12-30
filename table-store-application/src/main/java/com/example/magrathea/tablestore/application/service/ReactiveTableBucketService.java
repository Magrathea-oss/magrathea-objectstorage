package com.example.magrathea.tablestore.application.service;

import com.example.magrathea.tablestore.application.port.TableCatalogStorePort;
import com.example.magrathea.tablestore.application.port.TableWarehouseStoragePort;
import com.example.magrathea.tablestore.domain.TableBucket;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableBucketNotEmptyException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableBucketNotFoundException;
import com.example.magrathea.tablestore.domain.TableMaintenancePolicy;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Reactive CQS application service for AWS S3 Tables Table Bucket lifecycle and maintenance
 * policies.
 */
public class ReactiveTableBucketService {

    private final TableCatalogStorePort catalogStore;
    private final TableWarehouseStoragePort warehouseStorage;
    private final Clock clock;

    public ReactiveTableBucketService(
            TableCatalogStorePort catalogStore,
            TableWarehouseStoragePort warehouseStorage,
            Clock clock) {
        this.catalogStore = Objects.requireNonNull(catalogStore, "catalogStore");
        this.warehouseStorage = Objects.requireNonNull(warehouseStorage, "warehouseStorage");
        this.clock = Objects.requireNonNullElseGet(clock, Clock::systemUTC);
    }

    public Mono<TableBucket> createTableBucket(String name) {
        TableBucket candidate = TableBucket.create(name, Instant.now(clock));
        return warehouseStorage.ensureWarehouseBucketExists(candidate.warehouseS3Bucket())
            .then(catalogStore.createBucketIfAbsent(candidate));
    }

    public Mono<TableBucket> getOrCreateTableBucket(String nameOrArn) {
        String name = TableBucket.extractBucketNameFromIdentifier(nameOrArn);
        return catalogStore.findBucket(name)
            .switchIfEmpty(Mono.defer(() -> createTableBucket(name)));
    }

    public Mono<TableBucket> getTableBucket(String nameOrArn) {
        String name = TableBucket.extractBucketNameFromIdentifier(nameOrArn);
        return catalogStore.findBucket(name)
            .switchIfEmpty(Mono.error(new TableBucketNotFoundException(name)));
    }

    public Flux<TableBucket> listTableBuckets(String prefix) {
        String cleanPrefix = (prefix == null) ? "" : prefix.trim();
        return catalogStore.listBuckets()
            .filter(b -> cleanPrefix.isEmpty() || b.name().startsWith(cleanPrefix));
    }

    public Mono<Void> deleteTableBucket(String nameOrArn) {
        String name = TableBucket.extractBucketNameFromIdentifier(nameOrArn);
        return getTableBucket(name)
            .flatMap(bucket -> catalogStore.listNamespaces(name, List.of())
                .hasElements()
                .flatMap(hasNamespaces -> hasNamespaces
                    ? Mono.error(new TableBucketNotEmptyException(name))
                    : catalogStore.listAllTablesInBucket(name).hasElements())
                .flatMap(hasTables -> Boolean.TRUE.equals(hasTables)
                    ? Mono.error(new TableBucketNotEmptyException(name))
                    : catalogStore.deleteBucket(name).then()));
    }

    public Mono<TableBucket> updateMaintenancePolicy(
            String nameOrArn, TableMaintenancePolicy policy) {
        String name = TableBucket.extractBucketNameFromIdentifier(nameOrArn);
        return getTableBucket(name)
            .flatMap(existing -> catalogStore.saveBucket(existing.withMaintenancePolicy(policy)));
    }
}
