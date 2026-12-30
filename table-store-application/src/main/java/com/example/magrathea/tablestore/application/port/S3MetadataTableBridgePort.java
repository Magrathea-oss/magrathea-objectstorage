package com.example.magrathea.tablestore.application.port;

import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.List;

/**
 * Anti-corruption bridge port allowing S3 general-purpose bucket {@code MetadataTableConfiguration}
 * ({@code journal} and {@code inventory}) to materialize real queryable Apache Iceberg v2 tables
 * backed by Apache Parquet ({@code PAR1}) columnar files in {@code table-store}.
 */
public interface S3MetadataTableBridgePort {

    record JournalMutationRecord(
            String sourceBucket,
            String eventName,
            String operation,
            String objectKey,
            String versionId,
            long sizeBytes,
            String etag,
            String storageClass,
            Instant eventTimestamp) {}

    record InventoryObjectRecord(
            String sourceBucket,
            String objectKey,
            String versionId,
            boolean isLatest,
            long sizeBytes,
            String etag,
            String storageClass,
            Instant lastModified) {}

    Mono<Void> appendJournalRecord(
            String targetTableBucketOrDatabase,
            String tableName,
            JournalMutationRecord record);

    Mono<Void> publishInventorySnapshot(
            String targetTableBucketOrDatabase,
            String tableName,
            List<InventoryObjectRecord> liveObjects,
            Instant snapshotTime);
}
