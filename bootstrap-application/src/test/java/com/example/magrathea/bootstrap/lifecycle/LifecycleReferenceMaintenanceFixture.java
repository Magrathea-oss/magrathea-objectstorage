package com.example.magrathea.bootstrap.lifecycle;

import com.example.magrathea.bootstrap.LocalS3LifecycleExpirationTask;
import com.example.magrathea.bootstrap.SystemHealthTask;
import com.example.magrathea.objectstorage.repository.storageengine.acl.ObjectStoreToStorageEngineTranslator;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveS3ObjectRepository;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.BucketConfig;
import com.example.magrathea.objectstore.domain.valueobject.BucketLifecycleConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.objectstore.domain.valueobject.ChecksumValue;
import com.example.magrathea.objectstore.domain.valueobject.LegalHold;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.ObjectLockConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.Region;
import com.example.magrathea.objectstore.domain.valueobject.StorageClass;
import com.example.magrathea.objectstore.reactive.repository.application.BucketQueryRepository;
import com.example.magrathea.storageengine.application.port.BucketCapacityPort;
import com.example.magrathea.storageengine.application.port.S3LifecycleMaintenancePort;
import com.example.magrathea.storageengine.application.port.PolicyIdentity;
import com.example.magrathea.storageengine.application.port.StoragePolicyCatalog;
import com.example.magrathea.storageengine.application.service.ReactiveStorageOrchestrator;
import com.example.magrathea.storageengine.domain.service.CompleteUploadService;
import com.example.magrathea.storageengine.domain.service.EffectivePolicyResolver;
import com.example.magrathea.storageengine.domain.service.PersistencePlanner;
import com.example.magrathea.storageengine.domain.service.VirtualDeviceResolver;
import com.example.magrathea.storageengine.domain.valueobject.ReplicationConfig;
import com.example.magrathea.storageengine.domain.valueobject.StorageClassId;
import com.example.magrathea.storageengine.domain.valueobject.StoragePolicy;
import com.example.magrathea.storageengine.domain.valueobject.VirtualDevice;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemBucketCapacityStore;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemChunkStorePort;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemStorageCluster;
import com.example.magrathea.storageengine.infrastructure.pipeline.DataProcessingPipelineFactory;
import com.example.magrathea.storageengine.infrastructure.pipeline.FileSystemStorePort;
import com.example.magrathea.storageengine.infrastructure.pipeline.NoOpCompressionStep;
import com.example.magrathea.storageengine.infrastructure.pipeline.NoOpDeduplicationStep;
import com.example.magrathea.storageengine.infrastructure.pipeline.NoOpEncryptionStep;
import com.example.magrathea.storageengine.infrastructure.pipeline.NoOpErasureCodingStep;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;

/** Real filesystem repository fixture shared by lifecycle Ability runners and mechanism tests. */
final class LifecycleReferenceMaintenanceFixture implements AutoCloseable {

    static final String BUCKET = "lifecycle-expiration-archive";
    private static final String ROOT_MARKER = ".lifecycle-reference-maintenance-owned";
    private static final DefaultDataBufferFactory BUFFERS = new DefaultDataBufferFactory();
    private static final Instant OLD_OBJECT_TIME = Instant.parse("2026-10-20T12:00:00Z");
    private static final Instant MAINTENANCE_TIME = Instant.parse("2026-10-24T12:00:00Z");

    private Path root;
    private FileSystemBucketCapacityStore capacity;
    private StorageEngineReactiveS3ObjectRepository repository;
    private LocalS3LifecycleExpirationTask task;
    private Bucket bucket;
    private final java.util.ArrayList<String> visited = new java.util.ArrayList<>();
    private final java.util.ArrayList<String> taskProcessed = new java.util.ArrayList<>();

    void open(String configuredRoot) throws Exception {
        close();
        root = Path.of(configuredRoot).toAbsolutePath().normalize();
        prepareOwnedRoot(root);
        capacity = new FileSystemBucketCapacityStore(root);
        repository = createRepository(root, capacity);
        bucket = createLifecycleBucket();
        task = createTask();
        visited.clear();
    }

    Path root() {
        return root;
    }

    StorageEngineReactiveS3ObjectRepository repository() {
        return repository;
    }

    FileSystemBucketCapacityStore capacity() {
        return capacity;
    }

    LocalS3LifecycleExpirationTask task() {
        return task;
    }

    List<String> visited() {
        return List.copyOf(visited);
    }

    Bucket bucket() {
        return bucket;
    }

    void seed(String key, String content) {
        ObjectKey objectKey = ObjectKey.of(BUCKET, key);
        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
        S3Object object = S3Object.create(
                objectKey,
                "STANDARD",
                Map.of(),
                null,
                ObjectChecksum.of(Set.of(new ChecksumValue(
                        ChecksumAlgorithm.SHA256, "lifecycle-maintenance-fixture"))),
                bytes.length,
                ZonedDateTime.ofInstant(OLD_OBJECT_TIME, ZoneOffset.UTC));
        repository.saveWithContent(object, Flux.just(BUFFERS.wrap(bytes)), "STANDARD").block();
    }

    S3LifecycleMaintenancePort.Page referencePage(int limit) {
        return repository.findPageAfter(Optional.empty(), limit).block();
    }

    SystemHealthTask.Result runPage(int maximumRecords, int maximumDeletions) {
        taskProcessed.clear();
        Instant started = Instant.now();
        SystemHealthTask.Context context = new SystemHealthTask.Context(
                started.minusSeconds(1), started, started.plusSeconds(30),
                Schedulers.immediate(), maximumRecords, 1, maximumDeletions,
                1024 * 1024, () -> false);
        SystemHealthTask.Result result = task.run(context).block();
        visited.addAll(taskProcessed);
        return result;
    }

    S3LifecycleMaintenancePort.Coordinate persistedCursor() throws IOException {
        Path cursor = root.resolve("metadata/system-health/s3-lifecycle-expiration.cursor");
        Properties properties = new Properties();
        try (var input = Files.newInputStream(cursor)) {
            properties.load(input);
        }
        Base64.Decoder decoder = Base64.getUrlDecoder();
        String bucket = new String(decoder.decode(properties.getProperty("bucket")),
                StandardCharsets.UTF_8);
        String key = new String(decoder.decode(properties.getProperty("key")),
                StandardCharsets.UTF_8);
        return new S3LifecycleMaintenancePort.Coordinate(bucket, key);
    }

    void reconstruct() throws Exception {
        closeRepository();
        capacity = new FileSystemBucketCapacityStore(root);
        repository = createRepository(root, capacity);
        task = createTask();
    }

    long usedBytes() {
        return capacity.capacity(BUCKET).block().usedBytes();
    }

    byte[] content(String key) {
        return repository.getContent(ObjectKey.of(BUCKET, key))
                .reduce(new byte[0], (accumulated, buffer) -> {
                    byte[] next = new byte[buffer.readableByteCount()];
                    buffer.read(next);
                    DataBufferUtils.release(buffer);
                    byte[] combined = java.util.Arrays.copyOf(
                            accumulated, accumulated.length + next.length);
                    System.arraycopy(next, 0, combined, accumulated.length, next.length);
                    return combined;
                }).block();
    }

    S3LifecycleMaintenancePort.Candidate candidate(String key) {
        return referencePage(64).candidates().stream()
                .filter(candidate -> candidate.coordinate().key().equals(key))
                .findFirst().orElseThrow();
    }

    void applyActiveLegalHold(String key) {
        repository.saveLegalHold(BUCKET, ObjectKey.of(BUCKET, key),
                LegalHold.restore(true, MAINTENANCE_TIME)).block();
    }

    void applyInactiveLegalHold(String key) {
        repository.saveLegalHold(BUCKET, ObjectKey.of(BUCKET, key),
                LegalHold.restore(false, MAINTENANCE_TIME)).block();
    }

    void applyRetention(String key) {
        repository.saveRetention(BUCKET, ObjectKey.of(BUCKET, key),
                ObjectLockConfiguration.RetentionPeriod.of(
                        Duration.ofDays(30), MAINTENANCE_TIME)).block();
    }

    void removeRetention(String key) {
        repository.saveRetention(BUCKET, ObjectKey.of(BUCKET, key), null).block();
    }

    Optional<LegalHold> legalHold(String key) {
        return repository.findLegalHold(BUCKET, ObjectKey.of(BUCKET, key)).blockOptional();
    }

    boolean retentionPresent(String key) {
        return repository.findRetention(BUCKET, ObjectKey.of(BUCKET, key)).blockOptional().isPresent();
    }

    boolean referencePresent(String key) {
        return repository.findPageAfter(Optional.empty(), 64).block().candidates().stream()
                .anyMatch(candidate -> candidate.coordinate().key().equals(key));
    }

    @Override
    public void close() {
        closeRepository();
    }

    private void closeRepository() {
        if (repository != null) {
            repository.close();
            repository = null;
        }
    }

    private LocalS3LifecycleExpirationTask createTask() {
        BucketQueryRepository buckets = new BucketQueryRepository() {
            @Override public Mono<Bucket> findById(Bucket.Id id) {
                return bucket.id().equals(id) ? Mono.just(bucket) : Mono.empty();
            }
            @Override public Mono<Bucket> findByName(String name) {
                return BUCKET.equals(name) ? Mono.just(bucket) : Mono.empty();
            }
            @Override public Flux<Bucket> findAll() { return Flux.just(bucket); }
            @Override public Mono<com.example.magrathea.objectstore.domain.valueobject.AbacConfiguration>
                    findAbacConfiguration(String name) { return Mono.empty(); }
            @Override public Mono<com.example.magrathea.objectstore.domain.valueobject.BucketMetadataConfiguration>
                    findMetadataConfiguration(String name) { return Mono.empty(); }
            @Override public Mono<com.example.magrathea.objectstore.domain.valueobject.BucketMetadataTableConfiguration>
                    findMetadataTableConfiguration(String name) { return Mono.empty(); }
        };
        S3LifecycleMaintenancePort trackingPort = new S3LifecycleMaintenancePort() {
            @Override
            public Mono<Page> findPageAfter(Optional<Coordinate> afterExclusive, int limit) {
                return repository.findPageAfter(afterExclusive, limit);
            }

            @Override
            public Mono<DeleteOutcome> deleteIfCurrent(Candidate candidate) {
                return repository.deleteIfCurrent(candidate)
                        .doOnNext(ignored -> taskProcessed.add(candidate.coordinate().key()));
            }
        };
        return new LocalS3LifecycleExpirationTask(
                trackingPort, buckets::findByName,
                new com.example.magrathea.objectstore.domain.service.LifecycleExpirationPolicy(),
                Clock.fixed(MAINTENANCE_TIME, ZoneOffset.UTC), root);
    }

    private static Bucket createLifecycleBucket() {
        var lifecycle = new BucketLifecycleConfiguration(BUCKET, List.of(
                new BucketLifecycleConfiguration.LifecycleRule(
                        "expire-staging", "Enabled", "tmp/",
                        new BucketLifecycleConfiguration.Expiration("1", null), null, null)));
        return Bucket.restore(Bucket.Id.generate(), BUCKET, Region.US_EAST_1,
                StorageClass.STANDARD, false, false, false,
                BucketConfig.EMPTY.withLifecycleConfiguration(lifecycle));
    }

    private static StorageEngineReactiveS3ObjectRepository createRepository(
            Path storageRoot, BucketCapacityPort capacity) {
        FileSystemStorageCluster cluster = new FileSystemStorageCluster(storageRoot, 1);
        Path nodeRoot = storageRoot.resolve("nodes/node-001");
        FileSystemStorePort storePort = new FileSystemStorePort(
                nodeRoot.resolve("whole-objects"), nodeRoot.resolve("chunks"));
        DataProcessingPipelineFactory pipelineFactory = new DataProcessingPipelineFactory(
                new NoOpDeduplicationStep(), new NoOpCompressionStep(),
                new NoOpEncryptionStep(), new NoOpErasureCodingStep(), storePort);
        ReactiveStorageOrchestrator orchestrator = new ReactiveStorageOrchestrator(
                new CompleteUploadService(), new FixtureStoragePolicyCatalog(),
                new EffectivePolicyResolver(), new VirtualDeviceResolver(),
                new PersistencePlanner(), cluster.addressIndex(),
                new FileSystemChunkStorePort(cluster), cluster.storedObjectRepository(),
                cluster.manifestRepository(), 7,
                com.example.magrathea.storageengine.application.pipeline.StorageEventPublisher.noop(),
                pipelineFactory);
        DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();
        beanFactory.registerSingleton("lifecycleDataBufferFactory", BUFFERS);
        ObjectProvider<org.springframework.core.io.buffer.DataBufferFactory> buffers =
                beanFactory.getBeanProvider(org.springframework.core.io.buffer.DataBufferFactory.class);
        return new StorageEngineReactiveS3ObjectRepository(
                new ObjectStoreToStorageEngineTranslator(), orchestrator,
                storageRoot.toString(), capacity, null, buffers);
    }

    private static void prepareOwnedRoot(Path path) throws IOException {
        Path marker = path.resolve(ROOT_MARKER);
        if (!Files.exists(path)) {
            Files.createDirectories(path);
            Files.writeString(marker, "owned by lifecycle reference-maintenance tests\n");
            return;
        }
        if (!Files.isRegularFile(marker)) {
            try (var entries = Files.list(path)) {
                if (entries.findAny().isPresent()) {
                    throw new IOException("Refusing to clear unmarked lifecycle test root: " + path);
                }
            }
            Files.writeString(marker, "owned by lifecycle reference-maintenance tests\n");
            return;
        }
        try (var paths = Files.walk(path)) {
            for (Path candidate : paths.filter(entry -> !entry.equals(path) && !entry.equals(marker))
                    .sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(candidate);
            }
        }
    }

    private static final class FixtureStoragePolicyCatalog implements StoragePolicyCatalog {
        private static final StoragePolicy POLICY = StoragePolicy.of(
                StorageClassId.of("STANDARD"), Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), ReplicationConfig.of(1));

        @Override public Mono<StoragePolicy> findById(String id) {
            return "STANDARD".equals(id) ? Mono.just(POLICY) : Mono.empty();
        }
        @Override public Mono<StoragePolicy> findBy(StorageClassId id) {
            return findById(id.value());
        }
        @Override public Mono<PolicyIdentity> findIdentityBy(StorageClassId id) {
            return "STANDARD".equals(id.value())
                    ? Mono.just(PolicyIdentity.of("STANDARD", "1")) : Mono.empty();
        }
        @Override public Flux<StoragePolicy> findAll() { return Flux.just(POLICY); }
    }
}
