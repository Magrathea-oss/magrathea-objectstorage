package com.example.magrathea.tablestore.application.port;

import com.example.magrathea.tablestore.domain.IcebergTable;
import com.example.magrathea.tablestore.domain.TableBucket;
import com.example.magrathea.tablestore.domain.TableNamespace;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;

/**
 * Outbound catalog persistence port providing atomic compare-and-swap (CAS) durability over
 * {@link TableBucket}, {@link TableNamespace}, and {@link IcebergTable} pointers.
 */
public interface TableCatalogStorePort {

    Mono<TableBucket> createBucketIfAbsent(TableBucket bucket);

    Mono<TableBucket> saveBucket(TableBucket bucket);

    Mono<TableBucket> findBucket(String bucketName);

    Flux<TableBucket> listBuckets();

    Mono<Boolean> deleteBucket(String bucketName);

    Mono<TableNamespace> createNamespaceIfAbsent(TableNamespace namespace);

    Mono<TableNamespace> saveNamespace(TableNamespace namespace);

    Mono<TableNamespace> findNamespace(String bucketName, List<String> levels);

    Flux<TableNamespace> listNamespaces(String bucketName, List<String> parentPrefix);

    Mono<Boolean> deleteNamespace(String bucketName, List<String> levels);

    Mono<IcebergTable> createTableIfAbsent(IcebergTable table);

    Mono<IcebergTable> compareAndSwapTable(String expectedVersionToken, IcebergTable updated);

    Mono<IcebergTable> findTable(String bucketName, List<String> namespace, String name);

    Flux<IcebergTable> listTables(String bucketName, List<String> namespace);

    Flux<IcebergTable> listAllTablesInBucket(String bucketName);

    Mono<Boolean> deleteTable(String bucketName, List<String> namespace, String name);
}
