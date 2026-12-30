package com.example.magrathea.tablestore.infrastructure.catalog;

import com.example.magrathea.objectstorage.repository.storageengine.adapter.lsm.OrderedDiskReferenceIndex;
import com.example.magrathea.tablestore.application.port.TableCatalogStorePort;
import com.example.magrathea.tablestore.domain.IcebergTable;
import com.example.magrathea.tablestore.domain.TableBucket;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableAlreadyExistsException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableBucketAlreadyExistsException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableCommitConflictException;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableNamespaceAlreadyExistsException;
import com.example.magrathea.tablestore.domain.TableMaintenancePolicy;
import com.example.magrathea.tablestore.domain.TableNamespace;
import com.example.magrathea.tablestore.infrastructure.codec.IcebergMetadataJsonCodec;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Pure-Java 21 NIO LSM/SSTable-backed {@link TableCatalogStorePort} for single-node / homelab
 * deployments (zero PostgreSQL, zero Hive Metastore, zero JNI, {@code O(1)} RAM, full crash/restart
 * WAL + SSTable durability and atomic compare-and-swap table commits).
 */
public final class LsmTableCatalogStoreAdapter implements TableCatalogStorePort, AutoCloseable {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final OrderedDiskReferenceIndex index;
    private final Object casMonitor = new Object();

    public LsmTableCatalogStoreAdapter(Path rootDir) {
        this(rootDir, OrderedDiskReferenceIndex.Config.defaults());
    }

    public LsmTableCatalogStoreAdapter(Path rootDir, OrderedDiskReferenceIndex.Config config) {
        this.index = new OrderedDiskReferenceIndex(Objects.requireNonNull(rootDir, "rootDir"), config);
    }

    public int[] compactNow() {
        return index.compactAll();
    }

    @Override
    public Mono<TableBucket> createBucketIfAbsent(TableBucket bucket) {
        return Mono.fromCallable(() -> {
            byte[] key = bucketKey(bucket.name());
            synchronized (casMonitor) {
                if (index.get(key) != null) {
                    throw new TableBucketAlreadyExistsException(bucket.name());
                }
                index.put(key, encodeBucket(bucket));
                return bucket;
            }
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<TableBucket> saveBucket(TableBucket bucket) {
        return Mono.fromCallable(() -> {
            synchronized (casMonitor) {
                index.put(bucketKey(bucket.name()), encodeBucket(bucket));
                return bucket;
            }
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<TableBucket> findBucket(String bucketName) {
        return Mono.fromCallable(() -> {
            byte[] raw = index.get(bucketKey(bucketName));
            return raw == null ? null : decodeBucket(raw);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Flux<TableBucket> listBuckets() {
        return Mono.fromCallable(() -> {
            List<TableBucket> out = new ArrayList<>();
            byte[] prefix = "B\u0000".getBytes(StandardCharsets.UTF_8);
            try (OrderedDiskReferenceIndex.Cursor c = index.seek(prefix, true)) {
                while (c.hasNext()) {
                    OrderedDiskReferenceIndex.Entry e = c.next();
                    if (!startsWith(e.key(), prefix)) break;
                    out.add(decodeBucket(e.value()));
                }
            }
            return out;
        }).subscribeOn(Schedulers.boundedElastic()).flatMapMany(Flux::fromIterable);
    }

    @Override
    public Mono<Boolean> deleteBucket(String bucketName) {
        return Mono.fromCallable(() -> {
            byte[] key = bucketKey(bucketName);
            synchronized (casMonitor) {
                boolean existed = index.get(key) != null;
                if (existed) {
                    index.delete(key);
                }
                return existed;
            }
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<TableNamespace> createNamespaceIfAbsent(TableNamespace namespace) {
        return Mono.fromCallable(() -> {
            byte[] key = namespaceKey(namespace.tableBucketName(), namespace.levels());
            synchronized (casMonitor) {
                if (index.get(key) != null) {
                    throw new TableNamespaceAlreadyExistsException(
                        namespace.tableBucketName(), namespace.canonicalName());
                }
                index.put(key, encodeNamespace(namespace));
                return namespace;
            }
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<TableNamespace> saveNamespace(TableNamespace namespace) {
        return Mono.fromCallable(() -> {
            synchronized (casMonitor) {
                index.put(
                    namespaceKey(namespace.tableBucketName(), namespace.levels()),
                    encodeNamespace(namespace));
                return namespace;
            }
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<TableNamespace> findNamespace(String bucketName, List<String> levels) {
        return Mono.fromCallable(() -> {
            byte[] raw = index.get(namespaceKey(bucketName, levels));
            return raw == null ? null : decodeNamespace(raw);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Flux<TableNamespace> listNamespaces(String bucketName, List<String> parentPrefix) {
        return Mono.fromCallable(() -> {
            List<TableNamespace> out = new ArrayList<>();
            byte[] prefix = ("N\u0000" + bucketName + "\u0000").getBytes(StandardCharsets.UTF_8);
            try (OrderedDiskReferenceIndex.Cursor c = index.seek(prefix, true)) {
                while (c.hasNext()) {
                    OrderedDiskReferenceIndex.Entry e = c.next();
                    if (!startsWith(e.key(), prefix)) break;
                    TableNamespace ns = decodeNamespace(e.value());
                    if (matchesNamespaceParent(ns.levels(), parentPrefix)) {
                        out.add(ns);
                    }
                }
            }
            return out;
        }).subscribeOn(Schedulers.boundedElastic()).flatMapMany(Flux::fromIterable);
    }

    @Override
    public Mono<Boolean> deleteNamespace(String bucketName, List<String> levels) {
        return Mono.fromCallable(() -> {
            byte[] key = namespaceKey(bucketName, levels);
            synchronized (casMonitor) {
                boolean existed = index.get(key) != null;
                if (existed) {
                    index.delete(key);
                }
                return existed;
            }
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<IcebergTable> createTableIfAbsent(IcebergTable table) {
        return Mono.fromCallable(() -> {
            byte[] key = tableKey(table.tableBucketName(), table.namespace(), table.name());
            synchronized (casMonitor) {
                if (index.get(key) != null) {
                    throw new TableAlreadyExistsException(
                        table.tableBucketName(), table.namespaceCanonical(), table.name());
                }
                index.put(key, IcebergMetadataJsonCodec.encodeCatalogTableRecord(table));
                return table;
            }
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<IcebergTable> compareAndSwapTable(String expectedVersionToken, IcebergTable updated) {
        return Mono.fromCallable(() -> {
            byte[] key = tableKey(updated.tableBucketName(), updated.namespace(), updated.name());
            synchronized (casMonitor) {
                byte[] existingBytes = index.get(key);
                if (existingBytes == null) {
                    throw new TableCommitConflictException("Table was concurrently deleted during commit");
                }
                IcebergTable current = IcebergMetadataJsonCodec.decodeCatalogTableRecord(existingBytes);
                if (!Objects.equals(current.versionToken(), expectedVersionToken)) {
                    throw new TableCommitConflictException(
                        "Concurrent commit conflict on '" + updated.namespaceCanonical() + "." + updated.name()
                            + "': expected token " + expectedVersionToken + " but found " + current.versionToken());
                }
                index.put(key, IcebergMetadataJsonCodec.encodeCatalogTableRecord(updated));
                return updated;
            }
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<IcebergTable> findTable(String bucketName, List<String> namespace, String name) {
        return Mono.fromCallable(() -> {
            byte[] raw = index.get(tableKey(bucketName, namespace, name));
            return raw == null ? null : IcebergMetadataJsonCodec.decodeCatalogTableRecord(raw);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Flux<IcebergTable> listTables(String bucketName, List<String> namespace) {
        return Mono.fromCallable(() -> {
            List<IcebergTable> out = new ArrayList<>();
            byte[] prefix = ("T\u0000" + bucketName + "\u0000" + String.join(".", namespace) + "\u0000")
                .getBytes(StandardCharsets.UTF_8);
            try (OrderedDiskReferenceIndex.Cursor c = index.seek(prefix, true)) {
                while (c.hasNext()) {
                    OrderedDiskReferenceIndex.Entry e = c.next();
                    if (!startsWith(e.key(), prefix)) break;
                    out.add(IcebergMetadataJsonCodec.decodeCatalogTableRecord(e.value()));
                }
            }
            return out;
        }).subscribeOn(Schedulers.boundedElastic()).flatMapMany(Flux::fromIterable);
    }

    @Override
    public Flux<IcebergTable> listAllTablesInBucket(String bucketName) {
        return Mono.fromCallable(() -> {
            List<IcebergTable> out = new ArrayList<>();
            byte[] prefix = ("T\u0000" + bucketName + "\u0000").getBytes(StandardCharsets.UTF_8);
            try (OrderedDiskReferenceIndex.Cursor c = index.seek(prefix, true)) {
                while (c.hasNext()) {
                    OrderedDiskReferenceIndex.Entry e = c.next();
                    if (!startsWith(e.key(), prefix)) break;
                    out.add(IcebergMetadataJsonCodec.decodeCatalogTableRecord(e.value()));
                }
            }
            return out;
        }).subscribeOn(Schedulers.boundedElastic()).flatMapMany(Flux::fromIterable);
    }

    @Override
    public Mono<Boolean> deleteTable(String bucketName, List<String> namespace, String name) {
        return Mono.fromCallable(() -> {
            byte[] key = tableKey(bucketName, namespace, name);
            synchronized (casMonitor) {
                boolean existed = index.get(key) != null;
                if (existed) {
                    index.delete(key);
                }
                return existed;
            }
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public void close() {
        index.close();
    }

    static boolean matchesNamespaceParent(List<String> candidate, List<String> parentPrefix) {
        if (parentPrefix == null || parentPrefix.isEmpty()) {
            return true;
        }
        if (candidate.size() <= parentPrefix.size()) {
            return false;
        }
        for (int i = 0; i < parentPrefix.size(); i++) {
            if (!candidate.get(i).equals(parentPrefix.get(i))) {
                return false;
            }
        }
        return true;
    }

    private static byte[] bucketKey(String bucketName) {
        return ("B\u0000" + bucketName).getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] namespaceKey(String bucketName, List<String> levels) {
        return ("N\u0000" + bucketName + "\u0000" + String.join(".", levels))
            .getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] tableKey(String bucketName, List<String> namespace, String tableName) {
        return ("T\u0000" + bucketName + "\u0000" + String.join(".", namespace) + "\u0000" + tableName)
            .getBytes(StandardCharsets.UTF_8);
    }

    private static boolean startsWith(byte[] key, byte[] prefix) {
        if (key.length < prefix.length) return false;
        for (int i = 0; i < prefix.length; i++) {
            if (key[i] != prefix[i]) return false;
        }
        return true;
    }

    public static byte[] encodeBucket(TableBucket b) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("name", b.name());
        m.put("arn", b.arn());
        m.put("warehouseS3Bucket", b.warehouseS3Bucket());
        m.put("createdAtEpochMillis", b.createdAt().toEpochMilli());
        TableMaintenancePolicy p = b.maintenancePolicy();
        m.put("snapshotExpirationEnabled", p.snapshotExpirationEnabled());
        m.put("maxSnapshotAgeHours", p.maxSnapshotAgeHours());
        m.put("minSnapshotsToKeep", p.minSnapshotsToKeep());
        m.put("orphanFileCleanupEnabled", p.orphanFileCleanupEnabled());
        m.put("orphanMinAgeHours", p.orphanMinAgeHours());
        try {
            return MAPPER.writeValueAsBytes(m);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static TableBucket decodeBucket(byte[] bytes) {
        try {
            JsonNode n = MAPPER.readTree(bytes);
            TableMaintenancePolicy p = new TableMaintenancePolicy(
                n.path("snapshotExpirationEnabled").asBoolean(true),
                n.path("maxSnapshotAgeHours").asInt(120),
                n.path("minSnapshotsToKeep").asInt(3),
                n.path("orphanFileCleanupEnabled").asBoolean(true),
                n.path("orphanMinAgeHours").asInt(24));
            return new TableBucket(
                n.path("name").asText(),
                n.path("arn").asText(),
                n.path("warehouseS3Bucket").asText(),
                Instant.ofEpochMilli(n.path("createdAtEpochMillis").asLong()),
                p);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static byte[] encodeNamespace(TableNamespace ns) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("tableBucketName", ns.tableBucketName());
        m.put("levels", ns.levels());
        m.put("properties", ns.properties());
        m.put("createdAtEpochMillis", ns.createdAt().toEpochMilli());
        try {
            return MAPPER.writeValueAsBytes(m);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static TableNamespace decodeNamespace(byte[] bytes) {
        try {
            JsonNode n = MAPPER.readTree(bytes);
            List<String> levels = new ArrayList<>();
            for (JsonNode l : n.path("levels")) {
                levels.add(l.asText());
            }
            return new TableNamespace(
                n.path("tableBucketName").asText(),
                levels,
                IcebergMetadataJsonCodec.parseStringMap(n.path("properties")),
                Instant.ofEpochMilli(n.path("createdAtEpochMillis").asLong()));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
