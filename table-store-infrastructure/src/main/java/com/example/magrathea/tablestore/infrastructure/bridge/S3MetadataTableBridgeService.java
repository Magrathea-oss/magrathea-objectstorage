package com.example.magrathea.tablestore.infrastructure.bridge;

import com.example.magrathea.tablestore.application.port.S3MetadataTableBridgePort;
import com.example.magrathea.tablestore.application.port.TableWarehouseStoragePort;
import com.example.magrathea.tablestore.application.service.ReactiveIcebergCatalogService;
import com.example.magrathea.tablestore.application.service.ReactiveTableBucketService;
import com.example.magrathea.tablestore.domain.IcebergTable;
import com.example.magrathea.tablestore.domain.PartitionSpec;
import com.example.magrathea.tablestore.domain.TableBucket;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableAlreadyExistsException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableNamespaceAlreadyExistsException;
import com.example.magrathea.tablestore.domain.TableRequirement;
import com.example.magrathea.tablestore.domain.TableSchema;
import com.example.magrathea.tablestore.domain.TableSchema.TableField;
import com.example.magrathea.tablestore.domain.TableSnapshot;
import com.example.magrathea.tablestore.domain.TableUpdate;
import com.example.magrathea.tablestore.infrastructure.codec.PureJavaParquetColumnarCodec;
import com.example.magrathea.tablestore.infrastructure.codec.PureJavaParquetColumnarCodec.ColumnSpec;
import com.fasterxml.jackson.databind.ObjectMapper;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Materializes S3 general-purpose bucket {@code MetadataTableConfiguration} ({@code journal} and
 * {@code inventory}) mutations directly into queryable **Apache Iceberg v2** tables backed by real
 * **Apache Parquet ({@code PAR1})** files inside {@code table-store}.
 */
public final class S3MetadataTableBridgeService implements S3MetadataTableBridgePort {

    public static final List<String> METADATA_NAMESPACE = List.of("s3_metadata");
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final TableSchema JOURNAL_SCHEMA = new TableSchema(
        0,
        List.of(
            new TableField(1, "bucket", true, "string", "Source S3 bucket"),
            new TableField(2, "object_key", true, "string", "Mutated S3 object key"),
            new TableField(3, "version_id", true, "string", "Object version ID or empty"),
            new TableField(4, "event_name", true, "string", "S3 event name"),
            new TableField(5, "operation", true, "string", "HTTP S3 operation"),
            new TableField(6, "size_bytes", true, "long", "Logical object size in bytes"),
            new TableField(7, "etag", true, "string", "Normalized object ETag"),
            new TableField(8, "storage_class", true, "string", "Storage class"),
            new TableField(9, "event_timestamp_ms", true, "long", "Event epoch milliseconds")),
        List.of());

    private static final List<ColumnSpec> JOURNAL_PARQUET_COLS = List.of(
        ColumnSpec.utf8(1, "bucket"),
        ColumnSpec.utf8(2, "object_key"),
        ColumnSpec.utf8(3, "version_id"),
        ColumnSpec.utf8(4, "event_name"),
        ColumnSpec.utf8(5, "operation"),
        ColumnSpec.int64(6, "size_bytes"),
        ColumnSpec.utf8(7, "etag"),
        ColumnSpec.utf8(8, "storage_class"),
        ColumnSpec.int64(9, "event_timestamp_ms"));

    private static final TableSchema INVENTORY_SCHEMA = new TableSchema(
        0,
        List.of(
            new TableField(1, "bucket", true, "string", "Source S3 bucket"),
            new TableField(2, "object_key", true, "string", "Live S3 object key"),
            new TableField(3, "version_id", true, "string", "Version ID"),
            new TableField(4, "is_latest", true, "boolean", "Whether version is latest"),
            new TableField(5, "size_bytes", true, "long", "Logical object size in bytes"),
            new TableField(6, "etag", true, "string", "Normalized object ETag"),
            new TableField(7, "storage_class", true, "string", "Storage class"),
            new TableField(8, "last_modified_ms", true, "long", "Last modified epoch milliseconds")),
        List.of());

    private static final List<ColumnSpec> INVENTORY_PARQUET_COLS = List.of(
        ColumnSpec.utf8(1, "bucket"),
        ColumnSpec.utf8(2, "object_key"),
        ColumnSpec.utf8(3, "version_id"),
        ColumnSpec.bool(4, "is_latest"),
        ColumnSpec.int64(5, "size_bytes"),
        ColumnSpec.utf8(6, "etag"),
        ColumnSpec.utf8(7, "storage_class"),
        ColumnSpec.int64(8, "last_modified_ms"));

    private final ReactiveTableBucketService tableBucketService;
    private final ReactiveIcebergCatalogService catalogService;
    private final TableWarehouseStoragePort warehouseStorage;

    public S3MetadataTableBridgeService(
            ReactiveTableBucketService tableBucketService,
            ReactiveIcebergCatalogService catalogService,
            TableWarehouseStoragePort warehouseStorage) {
        this.tableBucketService = Objects.requireNonNull(tableBucketService, "tableBucketService");
        this.catalogService = Objects.requireNonNull(catalogService, "catalogService");
        this.warehouseStorage = Objects.requireNonNull(warehouseStorage, "warehouseStorage");
    }

    @Override
    public Mono<Void> appendJournalRecord(
            String targetTableBucketOrDatabase,
            String tableName,
            JournalMutationRecord rec) {
        String bucketName = sanitizeTableBucketName(targetTableBucketOrDatabase);
        String icebergTableName = sanitizeTableName(tableName, "_journal");

        Map<String, Object> row = new LinkedHashMap<>();
        row.put("bucket", rec.sourceBucket());
        row.put("object_key", rec.objectKey());
        row.put("version_id", rec.versionId() == null ? "" : rec.versionId());
        row.put("event_name", rec.eventName());
        row.put("operation", rec.operation());
        row.put("size_bytes", rec.sizeBytes());
        row.put("etag", rec.etag() == null ? "" : rec.etag());
        row.put("storage_class", rec.storageClass() == null ? "STANDARD" : rec.storageClass());
        row.put("event_timestamp_ms", rec.eventTimestamp().toEpochMilli());

        return ensureTableReady(bucketName, icebergTableName, JOURNAL_SCHEMA)
            .flatMap(table -> writeParquetAndCommitSnapshot(
                table, JOURNAL_PARQUET_COLS, List.of(row), "append", rec.eventTimestamp()));
    }

    @Override
    public Mono<Void> publishInventorySnapshot(
            String targetTableBucketOrDatabase,
            String tableName,
            List<InventoryObjectRecord> liveObjects,
            Instant snapshotTime) {
        String bucketName = sanitizeTableBucketName(targetTableBucketOrDatabase);
        String icebergTableName = sanitizeTableName(tableName, "_inventory");

        List<Map<String, Object>> rows = new ArrayList<>(liveObjects.size());
        for (InventoryObjectRecord obj : liveObjects) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("bucket", obj.sourceBucket());
            row.put("object_key", obj.objectKey());
            row.put("version_id", obj.versionId() == null ? "" : obj.versionId());
            row.put("is_latest", obj.isLatest());
            row.put("size_bytes", obj.sizeBytes());
            row.put("etag", obj.etag() == null ? "" : obj.etag());
            row.put("storage_class", obj.storageClass() == null ? "STANDARD" : obj.storageClass());
            row.put("last_modified_ms", obj.lastModified() == null ? snapshotTime.toEpochMilli() : obj.lastModified().toEpochMilli());
            rows.add(row);
        }

        return ensureTableReady(bucketName, icebergTableName, INVENTORY_SCHEMA)
            .flatMap(table -> writeParquetAndCommitSnapshot(
                table, INVENTORY_PARQUET_COLS, rows, "overwrite", snapshotTime));
    }

    private Mono<IcebergTable> ensureTableReady(
            String tableBucketName, String tableName, TableSchema schema) {
        return tableBucketService.getOrCreateTableBucket(tableBucketName)
            .flatMap(tb -> catalogService.createNamespace(tb.name(), METADATA_NAMESPACE, Map.of("source", "s3-metadata-bridge"))
                .onErrorResume(TableNamespaceAlreadyExistsException.class, ignored ->
                    catalogService.getNamespace(tb.name(), METADATA_NAMESPACE))
                .then(catalogService.loadTable(tb.name(), METADATA_NAMESPACE, tableName)
                    .onErrorResume(ignored -> catalogService.createTable(
                            tb.name(),
                            METADATA_NAMESPACE,
                            tableName,
                            schema,
                            PartitionSpec.unpartitioned(),
                            Map.of("write.format.default", "parquet", "s3.metadata.managed", "true"),
                            false)
                        .onErrorResume(TableAlreadyExistsException.class, e ->
                            catalogService.loadTable(tb.name(), METADATA_NAMESPACE, tableName)))));
    }

    private Mono<Void> writeParquetAndCommitSnapshot(
            IcebergTable currentTable,
            List<ColumnSpec> parquetCols,
            List<Map<String, Object>> rows,
            String operation,
            Instant ts) {
        byte[] parquetBytes = PureJavaParquetColumnarCodec.writeParquetFile(parquetCols, rows);
        String fileUuid = UUID.randomUUID().toString();
        String parquetUri = currentTable.location() + "/data/" + ts.toEpochMilli() + "-" + fileUuid + ".parquet";
        long snapId = Math.abs(ThreadLocalRandom.current().nextLong(1_000_000L, Long.MAX_VALUE));
        String manifestUri = currentTable.location() + "/metadata/snap-" + snapId + "-" + fileUuid + ".manifest-list.json";

        return warehouseStorage.writeWarehouseBytes(parquetUri, "application/parquet", parquetBytes)
            .then(Mono.defer(() -> {
                List<String> allDataFiles = new ArrayList<>();
                if ("append".equals(operation) && currentTable.currentSnapshotId() != null) {
                    return currentTable.findSnapshot(currentTable.currentSnapshotId())
                        .map(prevSnap -> warehouseStorage.readWarehouseUtf8Object(prevSnap.manifestList())
                            .map(prevJson -> {
                                try {
                                    var node = MAPPER.readTree(prevJson);
                                    for (var df : node.path("data_files")) {
                                        allDataFiles.add(df.path("file_path").asText());
                                    }
                                } catch (Exception ignored) {}
                                return allDataFiles;
                            })
                            .onErrorReturn(allDataFiles))
                        .orElseGet(() -> Mono.just(allDataFiles));
                }
                return Mono.just(allDataFiles);
            }))
            .flatMap(existingDataFiles -> {
                List<Map<String, Object>> dfList = new ArrayList<>();
                for (String prevUri : existingDataFiles) {
                    dfList.add(Map.of("file_path", prevUri, "file_format", "PARQUET"));
                }
                dfList.add(Map.of(
                    "file_path", parquetUri,
                    "file_format", "PARQUET",
                    "record_count", rows.size(),
                    "file_size_in_bytes", parquetBytes.length));
                byte[] manifestBytes;
                try {
                    manifestBytes = MAPPER.writeValueAsBytes(Map.of(
                        "snapshot_id", snapId,
                        "operation", operation,
                        "data_files", dfList));
                } catch (Exception e) {
                    manifestBytes = ("{\"data_files\":[{\"file_path\":\"" + parquetUri + "\"}]}")
                        .getBytes(StandardCharsets.UTF_8);
                }
                return warehouseStorage.writeWarehouseBytes(manifestUri, "application/json", manifestBytes)
                    .then(Mono.defer(() -> {
                        TableSnapshot snap = new TableSnapshot(
                            snapId,
                            currentTable.currentSnapshotId(),
                            currentTable.lastSequenceNumber() + 1L,
                            ts.toEpochMilli(),
                            manifestUri,
                            Map.of(
                                "operation", operation,
                                "added-data-files", "1",
                                "added-records", String.valueOf(rows.size()),
                                "added-files-size", String.valueOf(parquetBytes.length),
                                "total-data-files", String.valueOf(dfList.size())),
                            currentTable.currentSchemaId());
                        return catalogService.commitTable(
                                currentTable.tableBucketName(),
                                currentTable.namespace(),
                                currentTable.name(),
                                List.of(new TableRequirement.AssertTableUuid(currentTable.tableUuid())),
                                List.of(
                                    new TableUpdate.AddSnapshot(snap),
                                    new TableUpdate.SetSnapshotRef("main", snapId, "branch", null, null, null)))
                            .then();
                    }));
            });
    }

    public static String sanitizeTableBucketName(String raw) {
        String extracted = TableBucket.extractBucketNameFromIdentifier(raw)
            .toLowerCase(Locale.ROOT)
            .replaceAll("[^a-z0-9-]", "-");
        while (extracted.startsWith("-")) extracted = extracted.substring(1);
        while (extracted.endsWith("-")) extracted = extracted.substring(0, extracted.length() - 1);
        if (extracted.length() < 3) {
            extracted = "meta-" + extracted + "-lake";
        }
        return extracted.length() <= 63 ? extracted : extracted.substring(0, 63);
    }

    private static String sanitizeTableName(String base, String suffix) {
        String clean = base.trim().replaceAll("[^A-Za-z0-9_-]", "_");
        if (clean.toLowerCase(Locale.ROOT).endsWith(suffix)) {
            return clean;
        }
        return clean + suffix;
    }
}
