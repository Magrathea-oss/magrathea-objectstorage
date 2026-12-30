package com.example.magrathea.tablestore.infrastructure.warehouse;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.Region;
import com.example.magrathea.objectstore.domain.valueobject.StorageClass;
import com.example.magrathea.objectstore.reactive.repository.application.BucketAlreadyExistsException;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.tablestore.application.port.TableWarehouseStoragePort;
import com.example.magrathea.tablestore.domain.IcebergTable;
import com.example.magrathea.tablestore.domain.TableSchema;
import com.example.magrathea.tablestore.domain.TableSnapshot;
import com.example.magrathea.tablestore.infrastructure.codec.IcebergMetadataJsonCodec;
import com.example.magrathea.tablestore.infrastructure.codec.PureJavaParquetColumnarCodec;
import com.example.magrathea.tablestore.infrastructure.codec.PureJavaParquetColumnarCodec.ColumnChunkDescriptor;
import com.example.magrathea.tablestore.infrastructure.codec.PureJavaParquetColumnarCodec.ParquetFooterMetadata;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Persists Apache Iceberg v2 {@code metadata.json}, manifest files, and Apache Parquet data files
 * in the backing Magrathea Object Storage plane, and executes column-projected Parquet previews via
 * stripe-targeted {@code Range GET}.
 */
public final class ObjectStoreTableWarehouseStorageAdapter implements TableWarehouseStoragePort {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final DefaultDataBufferFactory BUFFERS = new DefaultDataBufferFactory();

    private final ReactiveBucketService bucketService;
    private final ReactiveObjectService objectService;

    public ObjectStoreTableWarehouseStorageAdapter(
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService) {
        this.bucketService = Objects.requireNonNull(bucketService, "bucketService");
        this.objectService = Objects.requireNonNull(objectService, "objectService");
    }

    @Override
    public Mono<Void> ensureWarehouseBucketExists(String warehouseS3Bucket) {
        return bucketService.findByName(warehouseS3Bucket)
            .switchIfEmpty(Mono.defer(() -> bucketService.createBucket(
                    Bucket.create(
                        Bucket.Id.of(warehouseS3Bucket),
                        warehouseS3Bucket,
                        Region.US_EAST_1,
                        StorageClass.STANDARD))
                .map(r -> r.aggregate())
                .onErrorResume(BucketAlreadyExistsException.class, ignored ->
                    bucketService.findByName(warehouseS3Bucket))))
            .then();
    }

    @Override
    public Mono<String> writeTableMetadataJson(IcebergTable table) {
        String json = IcebergMetadataJsonCodec.toIcebergV2MetadataJson(table);
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        return writeWarehouseBytes(table.metadataLocation(), "application/json", bytes)
            .thenReturn(json);
    }

    @Override
    public Mono<String> readWarehouseUtf8Object(String s3Uri) {
        ObjectKey key = parseS3Uri(s3Uri);
        return DataBufferUtils.join(objectService.getContent(key))
            .map(buf -> {
                byte[] b = new byte[buf.readableByteCount()];
                buf.read(b);
                DataBufferUtils.release(buf);
                return new String(b, StandardCharsets.UTF_8);
            });
    }

    @Override
    public Mono<byte[]> readWarehouseRangeBytes(String s3Uri, long startInclusive, long endInclusive) {
        ObjectKey key = parseS3Uri(s3Uri);
        return objectService.prepareIntegrityVerifiedRangeContent(key, startInclusive, endInclusive)
            .flatMap(rangeStream -> DataBufferUtils.join(rangeStream.stream())
                .map(buf -> {
                    byte[] b = new byte[buf.readableByteCount()];
                    buf.read(b);
                    DataBufferUtils.release(buf);
                    if (rangeStream.preSliced()) {
                        return b;
                    }
                    int s = (int) Math.min(b.length, Math.max(0L, startInclusive));
                    int e = (int) Math.min(b.length, Math.max(s, endInclusive + 1L));
                    return java.util.Arrays.copyOfRange(b, s, e);
                }))
            .defaultIfEmpty(new byte[0]);
    }

    @Override
    public Mono<Void> writeWarehouseBytes(String s3Uri, String contentType, byte[] payload) {
        ObjectKey key = parseS3Uri(s3Uri);
        String ct = (contentType == null || contentType.isBlank())
            ? "application/octet-stream" : contentType;
        return ensureWarehouseBucketExists(key.bucket())
            .then(bucketService.findByName(key.bucket()))
            .flatMap(bucket -> objectService.saveVersionedObjectWithContent(
                bucket,
                key,
                "STANDARD",
                ObjectChecksum.of(java.util.Set.of()),
                null,
                ct,
                payload.length,
                Map.of("x-magrathea-internal-content-type", ct),
                Flux.just(BUFFERS.wrap(payload)),
                ConditionalWritePrecondition.unconditional()))
            .then();
    }

    @Override
    public Flux<WarehouseObjectEntry> listWarehousePrefix(String s3PrefixUri) {
        S3Prefix parsed = parseS3Prefix(s3PrefixUri);
        return objectService.findByBucket(parsed.bucket())
            .filter(obj -> obj.key().key().startsWith(parsed.prefix()))
            .map(obj -> new WarehouseObjectEntry(
                "s3://" + parsed.bucket() + "/" + obj.key().key(),
                obj.size(),
                obj.createdAt() == null ? 0L : obj.createdAt().toInstant().toEpochMilli()));
    }

    @Override
    public Mono<Void> deleteWarehouseObject(String s3Uri) {
        ObjectKey key = parseS3Uri(s3Uri);
        return objectService.findByBucketAndKey(key)
            .flatMap(existing -> objectService.deleteObject(existing).then());
    }

    @Override
    public Mono<TablePreviewResult> previewTableRows(
            IcebergTable table,
            Long snapshotId,
            Long asOfTimestampMillis,
            List<String> projectedColumns,
            int limit) {
        Optional<TableSnapshot> snapOpt =
            table.resolveTimeTravelSnapshot(snapshotId, asOfTimestampMillis);
        List<String> effectiveCols = resolveProjectedColumns(table.currentSchema(), projectedColumns);
        if (snapOpt.isEmpty()) {
            return Mono.just(new TablePreviewResult(null, null, effectiveCols, List.of(), 0, 0L));
        }
        TableSnapshot snap = snapOpt.get();
        AtomicInteger filesScanned = new AtomicInteger();
        AtomicLong rangeBytesRead = new AtomicLong();

        return extractParquetFileUrisFromManifestList(snap.manifestList())
            .flatMapMany(Flux::fromIterable)
            .concatMap(parquetUri -> readProjectedParquetRows(
                parquetUri, effectiveCols, limit, filesScanned, rangeBytesRead))
            .take(limit)
            .collectList()
            .map(rows -> new TablePreviewResult(
                snap.snapshotId(),
                snap.timestampMillis(),
                effectiveCols,
                rows,
                filesScanned.get(),
                rangeBytesRead.get()));
    }

    private Mono<List<String>> extractParquetFileUrisFromManifestList(String manifestListUri) {
        return readWarehouseUtf8Object(manifestListUri)
            .map(raw -> {
                List<String> uris = new ArrayList<>();
                try {
                    JsonNode root = MAPPER.readTree(raw);
                    if (root.has("data_files") && root.get("data_files").isArray()) {
                        for (JsonNode df : root.get("data_files")) {
                            String fp = df.has("file_path") ? df.get("file_path").asText() : df.asText();
                            if (fp != null && fp.startsWith("s3://")) {
                                uris.add(fp);
                            }
                        }
                    }
                } catch (Exception ignored) {
                    // Fallback: scan any embedded s3://*.parquet references in Avro/JSON manifest
                    int idx = 0;
                    while ((idx = raw.indexOf("s3://", idx)) >= 0) {
                        int end = idx + 5;
                        while (end < raw.length()) {
                            char c = raw.charAt(end);
                            if (c == '"' || c == '\'' || Character.isWhitespace(c) || c == 0) break;
                            end++;
                        }
                        String candidate = raw.substring(idx, end);
                        if (candidate.endsWith(".parquet")) {
                            uris.add(candidate);
                        }
                        idx = end;
                    }
                }
                return uris;
            })
            .onErrorReturn(List.of());
    }

    private Flux<Map<String, Object>> readProjectedParquetRows(
            String parquetUri,
            List<String> projectedColumns,
            int limit,
            AtomicInteger filesScanned,
            AtomicLong rangeBytesRead) {
        ObjectKey key = parseS3Uri(parquetUri);
        return objectService.findByBucketAndKey(key)
            .flatMapMany(obj -> {
                long totalSize = obj.size();
                if (totalSize < 12) {
                    return Flux.empty();
                }
                filesScanned.incrementAndGet();
                long footerStart = Math.max(0L, totalSize - 16_384L);
                return readWarehouseRangeBytes(parquetUri, footerStart, totalSize - 1L)
                    .doOnNext(b -> rangeBytesRead.addAndGet(b.length))
                    .flatMapMany(suffixBytes -> {
                        ParquetFooterMetadata footer =
                            PureJavaParquetColumnarCodec.readFooterFromSuffixBytes(suffixBytes);
                        List<String> colsToFetch = projectedColumns.isEmpty()
                            ? footer.schema().stream().map(PureJavaParquetColumnarCodec.ColumnSpec::name).toList()
                            : projectedColumns;
                        Map<String, List<Object>> vectors = new LinkedHashMap<>();
                        return Flux.fromIterable(colsToFetch)
                            .concatMap(colName -> {
                                ColumnChunkDescriptor desc = footer.findColumn(colName);
                                if (desc == null || desc.totalByteSize() <= 0L) {
                                    return Mono.empty();
                                }
                                long start = desc.dataPageOffset();
                                long end = start + desc.totalByteSize() - 1L;
                                return readWarehouseRangeBytes(parquetUri, start, end)
                                    .doOnNext(cb -> {
                                        rangeBytesRead.addAndGet(cb.length);
                                        vectors.put(colName, PureJavaParquetColumnarCodec.decodeColumnChunkBytes(desc, cb));
                                    });
                            })
                            .thenMany(Flux.defer(() -> Flux.fromIterable(
                                PureJavaParquetColumnarCodec.zipProjectedColumns(
                                    colsToFetch, vectors, (int) footer.numRows(), limit))));
                    });
            });
    }

    private static List<String> resolveProjectedColumns(
            TableSchema schema, List<String> requested) {
        if (requested != null && !requested.isEmpty()) {
            return requested;
        }
        return schema.fields().stream().map(TableSchema.TableField::name).toList();
    }

    public static ObjectKey parseS3Uri(String s3Uri) {
        if (s3Uri == null || !s3Uri.startsWith("s3://")) {
            throw new IllegalArgumentException("Expected s3://bucket/key URI, got: " + s3Uri);
        }
        String rest = s3Uri.substring("s3://".length());
        int slash = rest.indexOf('/');
        if (slash <= 0 || slash == rest.length() - 1) {
            throw new IllegalArgumentException("Expected non-empty bucket and key in URI: " + s3Uri);
        }
        return ObjectKey.of(rest.substring(0, slash), rest.substring(slash + 1));
    }

    private record S3Prefix(String bucket, String prefix) {}

    private static S3Prefix parseS3Prefix(String s3PrefixUri) {
        if (s3PrefixUri == null || !s3PrefixUri.startsWith("s3://")) {
            throw new IllegalArgumentException("Expected s3://bucket/prefix URI, got: " + s3PrefixUri);
        }
        String rest = s3PrefixUri.substring("s3://".length());
        int slash = rest.indexOf('/');
        if (slash <= 0) {
            return new S3Prefix(rest, "");
        }
        return new S3Prefix(rest.substring(0, slash), rest.substring(slash + 1));
    }
}
