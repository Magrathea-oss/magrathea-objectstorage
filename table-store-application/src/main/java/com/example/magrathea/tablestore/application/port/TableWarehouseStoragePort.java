package com.example.magrathea.tablestore.application.port;

import com.example.magrathea.tablestore.domain.IcebergTable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;

/**
 * Outbound warehouse object-storage port persisting Apache Iceberg v2 metadata JSON, manifest
 * files, and Apache Parquet data files in the backing Magrathea Object Storage plane.
 */
public interface TableWarehouseStoragePort {

    record WarehouseObjectEntry(String s3Uri, long sizeBytes, long lastModifiedMillis) {}

    record TablePreviewResult(
            Long resolvedSnapshotId,
            Long snapshotTimestampMillis,
            List<String> columns,
            List<Map<String, Object>> rows,
            int dataFilesScanned,
            long rangeBytesRead) {}

    Mono<Void> ensureWarehouseBucketExists(String warehouseS3Bucket);

    Mono<String> writeTableMetadataJson(IcebergTable table);

    Mono<String> readWarehouseUtf8Object(String s3Uri);

    Mono<byte[]> readWarehouseRangeBytes(String s3Uri, long startInclusive, long endInclusive);

    Mono<Void> writeWarehouseBytes(String s3Uri, String contentType, byte[] payload);

    Flux<WarehouseObjectEntry> listWarehousePrefix(String s3PrefixUri);

    Mono<Void> deleteWarehouseObject(String s3Uri);

    Mono<TablePreviewResult> previewTableRows(
            IcebergTable table,
            Long snapshotId,
            Long asOfTimestampMillis,
            List<String> projectedColumns,
            int limit);
}
