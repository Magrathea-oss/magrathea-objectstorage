package com.example.magrathea.tablestore.infrastructure.catalog;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.Region;
import com.example.magrathea.objectstore.domain.valueobject.StorageClass;
import com.example.magrathea.objectstore.reactive.repository.application.BucketAlreadyExistsException;
import com.example.magrathea.objectstore.reactive.repository.application.ObjectWritePreconditionFailedException;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.tablestore.application.port.TableCatalogStorePort;
import com.example.magrathea.tablestore.domain.IcebergTable;
import com.example.magrathea.tablestore.domain.TableBucket;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableAlreadyExistsException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableBucketAlreadyExistsException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableCommitConflictException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableNamespaceAlreadyExistsException;
import com.example.magrathea.tablestore.domain.TableNamespace;
import com.example.magrathea.tablestore.infrastructure.codec.IcebergMetadataJsonCodec;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Multi-node distributed {@link TableCatalogStorePort} active in {@code cluster} mode, persisting
 * canonical catalog state inside the Ratis-replicated system bucket
 * {@code magrathea-internal-table-catalog} via linearizable conditional writes
 * ({@code If-None-Match: *} and {@code If-Match: <etag>}).
 */
public final class ClusterObjectBackedTableCatalogStoreAdapter implements TableCatalogStorePort {

    public static final String CATALOG_BUCKET = "magrathea-internal-table-catalog";
    private static final DefaultDataBufferFactory BUFFERS = new DefaultDataBufferFactory();

    private final ReactiveBucketService bucketService;
    private final ReactiveObjectService objectService;

    public ClusterObjectBackedTableCatalogStoreAdapter(
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService) {
        this.bucketService = Objects.requireNonNull(bucketService, "bucketService");
        this.objectService = Objects.requireNonNull(objectService, "objectService");
    }

    private Mono<Bucket> ensureCatalogBucket() {
        return bucketService.findByName(CATALOG_BUCKET)
            .switchIfEmpty(Mono.defer(() -> bucketService.createBucket(
                    Bucket.create(
                        Bucket.Id.of(CATALOG_BUCKET),
                        CATALOG_BUCKET,
                        Region.US_EAST_1,
                        StorageClass.STANDARD))
                .map(r -> r.aggregate())
                .onErrorResume(BucketAlreadyExistsException.class, ignored ->
                    bucketService.findByName(CATALOG_BUCKET))));
    }

    @Override
    public Mono<TableBucket> createBucketIfAbsent(TableBucket bucket) {
        return writeConditionalCreate(
                bucketObjKey(bucket.name()),
                LsmTableCatalogStoreAdapter.encodeBucket(bucket))
            .thenReturn(bucket)
            .onErrorMap(ObjectWritePreconditionFailedException.class, ignored ->
                new TableBucketAlreadyExistsException(bucket.name()));
    }

    @Override
    public Mono<TableBucket> saveBucket(TableBucket bucket) {
        return writeUnconditional(
                bucketObjKey(bucket.name()),
                LsmTableCatalogStoreAdapter.encodeBucket(bucket))
            .thenReturn(bucket);
    }

    @Override
    public Mono<TableBucket> findBucket(String bucketName) {
        return readBytesIfPresent(bucketObjKey(bucketName))
            .map(LsmTableCatalogStoreAdapter::decodeBucket);
    }

    @Override
    public Flux<TableBucket> listBuckets() {
        return listByPrefix("buckets/")
            .concatMap(this::readBytesIfPresent)
            .map(LsmTableCatalogStoreAdapter::decodeBucket);
    }

    @Override
    public Mono<Boolean> deleteBucket(String bucketName) {
        return deleteIfPresent(bucketObjKey(bucketName));
    }

    @Override
    public Mono<TableNamespace> createNamespaceIfAbsent(TableNamespace namespace) {
        return writeConditionalCreate(
                namespaceObjKey(namespace.tableBucketName(), namespace.levels()),
                LsmTableCatalogStoreAdapter.encodeNamespace(namespace))
            .thenReturn(namespace)
            .onErrorMap(ObjectWritePreconditionFailedException.class, ignored ->
                new TableNamespaceAlreadyExistsException(
                    namespace.tableBucketName(), namespace.canonicalName()));
    }

    @Override
    public Mono<TableNamespace> saveNamespace(TableNamespace namespace) {
        return writeUnconditional(
                namespaceObjKey(namespace.tableBucketName(), namespace.levels()),
                LsmTableCatalogStoreAdapter.encodeNamespace(namespace))
            .thenReturn(namespace);
    }

    @Override
    public Mono<TableNamespace> findNamespace(String bucketName, List<String> levels) {
        return readBytesIfPresent(namespaceObjKey(bucketName, levels))
            .map(LsmTableCatalogStoreAdapter::decodeNamespace);
    }

    @Override
    public Flux<TableNamespace> listNamespaces(String bucketName, List<String> parentPrefix) {
        return listByPrefix("namespaces/" + bucketName + "/")
            .concatMap(this::readBytesIfPresent)
            .map(LsmTableCatalogStoreAdapter::decodeNamespace)
            .filter(ns -> LsmTableCatalogStoreAdapter.matchesNamespaceParent(ns.levels(), parentPrefix));
    }

    @Override
    public Mono<Boolean> deleteNamespace(String bucketName, List<String> levels) {
        return deleteIfPresent(namespaceObjKey(bucketName, levels));
    }

    @Override
    public Mono<IcebergTable> createTableIfAbsent(IcebergTable table) {
        return writeConditionalCreate(
                tableObjKey(table.tableBucketName(), table.namespace(), table.name()),
                IcebergMetadataJsonCodec.encodeCatalogTableRecord(table))
            .thenReturn(table)
            .onErrorMap(ObjectWritePreconditionFailedException.class, ignored ->
                new TableAlreadyExistsException(
                    table.tableBucketName(), table.namespaceCanonical(), table.name()));
    }

    @Override
    public Mono<IcebergTable> compareAndSwapTable(String expectedVersionToken, IcebergTable updated) {
        ObjectKey key = tableObjKey(updated.tableBucketName(), updated.namespace(), updated.name());
        return ensureCatalogBucket()
            .flatMap(catalogBucket -> objectService.findByBucketAndKey(key)
                .switchIfEmpty(Mono.error(new TableCommitConflictException(
                    "Table was concurrently deleted during commit")))
                .flatMap(existingS3Obj -> readBytesIfPresent(key)
                    .flatMap(rawBytes -> {
                        IcebergTable current = IcebergMetadataJsonCodec.decodeCatalogTableRecord(rawBytes);
                        if (!Objects.equals(current.versionToken(), expectedVersionToken)) {
                            return Mono.error(new TableCommitConflictException(
                                "Concurrent cluster commit conflict: expected token "
                                    + expectedVersionToken + " but found " + current.versionToken()));
                        }
                        byte[] nextPayload = IcebergMetadataJsonCodec.encodeCatalogTableRecord(updated);
                        ConditionalWritePrecondition casEtag =
                            new ConditionalWritePrecondition(existingS3Obj.etag(), null);
                        return objectService.saveVersionedObjectWithContent(
                                catalogBucket,
                                key,
                                "STANDARD",
                                ObjectChecksum.of(java.util.Set.of()),
                                null,
                                "application/json",
                                nextPayload.length,
                                Map.of(),
                                Flux.just(BUFFERS.wrap(nextPayload)),
                                casEtag)
                            .thenReturn(updated)
                            .onErrorMap(ObjectWritePreconditionFailedException.class, ignored ->
                                new TableCommitConflictException(
                                    "Concurrent Ratis CAS precondition failed on " + key.key()));
                    })));
    }

    @Override
    public Mono<IcebergTable> findTable(String bucketName, List<String> namespace, String name) {
        return readBytesIfPresent(tableObjKey(bucketName, namespace, name))
            .map(IcebergMetadataJsonCodec::decodeCatalogTableRecord);
    }

    @Override
    public Flux<IcebergTable> listTables(String bucketName, List<String> namespace) {
        String prefix = "tables/" + bucketName + "/" + String.join(".", namespace) + "/";
        return listByPrefix(prefix)
            .concatMap(this::readBytesIfPresent)
            .map(IcebergMetadataJsonCodec::decodeCatalogTableRecord);
    }

    @Override
    public Flux<IcebergTable> listAllTablesInBucket(String bucketName) {
        String prefix = "tables/" + bucketName + "/";
        return listByPrefix(prefix)
            .concatMap(this::readBytesIfPresent)
            .map(IcebergMetadataJsonCodec::decodeCatalogTableRecord);
    }

    @Override
    public Mono<Boolean> deleteTable(String bucketName, List<String> namespace, String name) {
        return deleteIfPresent(tableObjKey(bucketName, namespace, name));
    }

    private Mono<Void> writeConditionalCreate(ObjectKey key, byte[] payload) {
        return ensureCatalogBucket()
            .flatMap(catalogBucket -> objectService.saveVersionedObjectWithContent(
                catalogBucket,
                key,
                "STANDARD",
                ObjectChecksum.of(java.util.Set.of()),
                null,
                "application/json",
                payload.length,
                Map.of(),
                Flux.just(BUFFERS.wrap(payload)),
                new ConditionalWritePrecondition(null, "*")))
            .then();
    }

    private Mono<Void> writeUnconditional(ObjectKey key, byte[] payload) {
        return ensureCatalogBucket()
            .flatMap(catalogBucket -> objectService.saveVersionedObjectWithContent(
                catalogBucket,
                key,
                "STANDARD",
                ObjectChecksum.of(java.util.Set.of()),
                null,
                "application/json",
                payload.length,
                Map.of(),
                Flux.just(BUFFERS.wrap(payload)),
                ConditionalWritePrecondition.unconditional()))
            .then();
    }

    private Mono<byte[]> readBytesIfPresent(ObjectKey key) {
        return ensureCatalogBucket()
            .then(objectService.findByBucketAndKey(key))
            .flatMap(found -> DataBufferUtils.join(objectService.getContent(key))
                .map(buf -> {
                    byte[] b = new byte[buf.readableByteCount()];
                    buf.read(b);
                    DataBufferUtils.release(buf);
                    return b;
                }));
    }

    private Flux<ObjectKey> listByPrefix(String prefix) {
        return ensureCatalogBucket()
            .thenMany(objectService.findByBucket(CATALOG_BUCKET))
            .filter(obj -> obj.key().key().startsWith(prefix))
            .map(obj -> obj.key());
    }

    private Mono<Boolean> deleteIfPresent(ObjectKey key) {
        return ensureCatalogBucket()
            .then(objectService.findByBucketAndKey(key))
            .flatMap(existing -> objectService.deleteObject(existing).thenReturn(true))
            .defaultIfEmpty(false);
    }

    private static ObjectKey bucketObjKey(String bucketName) {
        return ObjectKey.of(CATALOG_BUCKET, "buckets/" + bucketName + ".json");
    }

    private static ObjectKey namespaceObjKey(String bucketName, List<String> levels) {
        return ObjectKey.of(CATALOG_BUCKET, "namespaces/" + bucketName + "/" + String.join(".", levels) + ".json");
    }

    private static ObjectKey tableObjKey(String bucketName, List<String> namespace, String name) {
        return ObjectKey.of(
            CATALOG_BUCKET,
            "tables/" + bucketName + "/" + String.join(".", namespace) + "/" + name + ".json");
    }
}
