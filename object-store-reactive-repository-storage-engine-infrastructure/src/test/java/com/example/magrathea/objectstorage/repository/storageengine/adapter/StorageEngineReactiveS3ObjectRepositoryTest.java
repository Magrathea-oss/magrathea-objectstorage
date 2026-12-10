package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.objectstore.domain.valueobject.ChecksumValue;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstorage.repository.storageengine.acl.ObjectStoreToStorageEngineTranslator;
import com.example.magrathea.storageengine.application.pipeline.StorageEventPublisher;
import com.example.magrathea.storageengine.application.port.PolicyIdentity;
import com.example.magrathea.storageengine.application.port.StoragePolicyCatalog;
import com.example.magrathea.storageengine.application.service.ReactiveStorageOrchestrator;
import com.example.magrathea.storageengine.infrastructure.pipeline.DataProcessingPipelineFactory;
import com.example.magrathea.storageengine.infrastructure.pipeline.FileSystemStorePort;
import com.example.magrathea.storageengine.infrastructure.pipeline.NoOpCompressionStep;
import com.example.magrathea.storageengine.infrastructure.pipeline.NoOpDeduplicationStep;
import com.example.magrathea.storageengine.infrastructure.pipeline.NoOpEncryptionStep;
import com.example.magrathea.storageengine.infrastructure.pipeline.NoOpErasureCodingStep;
import com.example.magrathea.storageengine.domain.aggregate.StoredObject;
import com.example.magrathea.storageengine.domain.service.CompleteUploadService;
import com.example.magrathea.storageengine.domain.service.EffectivePolicyResolver;
import com.example.magrathea.storageengine.domain.service.PersistencePlanner;
import com.example.magrathea.storageengine.domain.service.VirtualDeviceResolver;
import com.example.magrathea.storageengine.domain.valueobject.CompleteUploadCommand;
import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import com.example.magrathea.storageengine.domain.valueobject.ObjectId;
import com.example.magrathea.storageengine.domain.valueobject.ReplicationConfig;
import com.example.magrathea.storageengine.domain.valueobject.StorageClassId;
import com.example.magrathea.storageengine.domain.valueobject.StoragePolicy;
import com.example.magrathea.storageengine.domain.valueobject.VersionId;
import com.example.magrathea.storageengine.infrastructure.filesystem.AesGcmEncryptionAdapter;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemChunkStorePort;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemDataTransformPort;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemStorageCluster;
import com.example.magrathea.storageengine.infrastructure.filesystem.NoOpAlterationPort;
import com.example.magrathea.storageengine.infrastructure.filesystem.ReedSolomonECAdapter;
import com.example.magrathea.storageengine.infrastructure.filesystem.SimpleReplicationAdapter;
import com.example.magrathea.storageengine.infrastructure.filesystem.ZstdCompressionAdapter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StorageEngineReactiveS3ObjectRepositoryTest {

    private static final DefaultDataBufferFactory BUFFER_FACTORY = new DefaultDataBufferFactory();

    @TempDir
    Path tempDir;

    @Test
    void saveWithContentDefaultsMissingStorageClassToStandard() {
        FakeOrchestrator orchestrator = new FakeOrchestrator();
        StorageEngineReactiveS3ObjectRepository repository = new StorageEngineReactiveS3ObjectRepository(
                new ObjectStoreToStorageEngineTranslator(), orchestrator);
        ObjectKey key = ObjectKey.of("bucket", "missing-storage-class");
        byte[] content = "default storage class".getBytes(StandardCharsets.UTF_8);
        S3Object object = S3Object.createPending(key, null, Map.of(), null);

        StepVerifier.create(repository.saveWithContent(object, Flux.just(BUFFER_FACTORY.wrap(content)), null))
                .assertNext(result -> assertEquals("STANDARD", result.aggregate().storageClass()))
                .verifyComplete();

        assertEquals("STANDARD", orchestrator.lastStorageClassId);
    }

    @Test
    void saveWithContentDefaultsBlankStorageClassToStandard() {
        FakeOrchestrator orchestrator = new FakeOrchestrator();
        StorageEngineReactiveS3ObjectRepository repository = new StorageEngineReactiveS3ObjectRepository(
                new ObjectStoreToStorageEngineTranslator(), orchestrator);
        ObjectKey key = ObjectKey.of("bucket", "blank-storage-class");
        byte[] content = "blank storage class".getBytes(StandardCharsets.UTF_8);
        S3Object object = S3Object.createPending(key, "   ", Map.of(), null);

        StepVerifier.create(repository.saveWithContent(object, Flux.just(BUFFER_FACTORY.wrap(content)), "  "))
                .assertNext(result -> assertEquals("STANDARD", result.aggregate().storageClass()))
                .verifyComplete();

        assertEquals("STANDARD", orchestrator.lastStorageClassId);
    }

    @Test
    void saveWithContentPreservesExplicitStorageClass() {
        FakeOrchestrator orchestrator = new FakeOrchestrator();
        StorageEngineReactiveS3ObjectRepository repository = new StorageEngineReactiveS3ObjectRepository(
                new ObjectStoreToStorageEngineTranslator(), orchestrator);
        ObjectKey key = ObjectKey.of("bucket", "explicit-storage-class");
        byte[] content = "explicit storage class".getBytes(StandardCharsets.UTF_8);
        S3Object object = S3Object.createPending(key, null, Map.of(), null);

        StepVerifier.create(repository.saveWithContent(object, Flux.just(BUFFER_FACTORY.wrap(content)), "STANDARD_IA"))
                .assertNext(result -> assertEquals("STANDARD_IA", result.aggregate().storageClass()))
                .verifyComplete();

        assertEquals("STANDARD_IA", orchestrator.lastStorageClassId);
    }

    @Test
    void storageEngineRepositoryReadAfterWriteSurvivesNewRepositoryAndPreservesSlashContainingKey() {
        Path storageRoot = tempDir.resolve("storage-engine");
        StorageEngineReactiveS3ObjectRepository writer = realFilesystemRepository(storageRoot);
        ObjectKey key = ObjectKey.of("bucket", "reports/2026/06/summary.txt");
        byte[] content = "storage-engine adapter read-through across repository restart"
                .getBytes(StandardCharsets.UTF_8);
        S3Object object = S3Object.create(
                key,
                "TEST",
                Map.of("purpose", "read-after-write"),
                null,
                ObjectChecksum.of(Set.of(new ChecksumValue(ChecksumAlgorithm.SHA256, "declared-test-checksum"))),
                content.length);

        StepVerifier.create(writer.saveWithContent(object, Flux.just(BUFFER_FACTORY.wrap(content)), "TEST"))
                .assertNext(result -> {
                    assertEquals(content.length, result.aggregate().size());
                    assertEquals("reports/2026/06/summary.txt", result.aggregate().key().key());
                    assertEquals("read-after-write", result.aggregate().userMetadata().get("purpose"));
                })
                .verifyComplete();

        StorageEngineReactiveS3ObjectRepository reader = realFilesystemRepository(storageRoot);

        StepVerifier.create(reader.findByBucketAndKey(key))
                .assertNext(restored -> {
                    assertEquals(content.length, restored.size());
                    assertEquals("reports/2026/06/summary.txt", restored.key().key());
                    assertEquals("read-after-write", restored.userMetadata().get("purpose"));
                })
                .verifyComplete();

        StepVerifier.create(reader.getContent(key).reduce(new byte[0], this::append))
                .assertNext(actual -> assertArrayEquals(content, actual))
                .verifyComplete();
    }

    @Test
    void calendarMaintenanceReclaimsOverwriteAndDeleteWithoutRequestSubmission() throws Exception {
        Path storageRoot = tempDir.resolve("gc-storage-engine");
        StorageEngineReactiveS3ObjectRepository repository = realFilesystemRepository(storageRoot);
        ObjectKey key = ObjectKey.of("bucket", "gc/replace-me.txt");
        S3Object object = S3Object.createPending(key, "TEST", Map.of(), null);

        StepVerifier.create(repository.saveWithContent(
                object, Flux.just(BUFFER_FACTORY.wrap("first".getBytes(StandardCharsets.UTF_8))), "TEST"))
            .expectNextCount(1)
            .verifyComplete();
        Path firstManifest = onlyRegularFile(storageRoot.resolve("metadata/manifests"));
        Path firstWholeObject = onlyRegularFileWithoutSidecar(storageRoot.resolve("nodes/node-001/whole-objects"));

        StepVerifier.create(repository.saveWithContent(
                object, Flux.just(BUFFER_FACTORY.wrap("second".getBytes(StandardCharsets.UTF_8))), "TEST"))
            .expectNextCount(1)
            .verifyComplete();
        assertTrue(Files.exists(firstManifest));
        var overwriteMaintenance = repository.runArtifactMaintenance(64).block();
        assertNotNull(overwriteMaintenance);
        assertEquals(1, overwriteMaintenance.reclaimedManifests());
        assertFalse(Files.exists(firstManifest));
        assertFalse(Files.exists(firstWholeObject));
        assertEquals(1, regularFileCount(storageRoot.resolve("metadata/manifests")));
        assertEquals(1, regularFileCountWithoutSidecars(storageRoot.resolve("nodes/node-001/whole-objects")));

        StepVerifier.create(repository.findByBucketAndKey(key).flatMap(repository::delete))
            .expectNextCount(1)
            .verifyComplete();
        assertEquals(1, regularFileCount(storageRoot.resolve("metadata/manifests")));
        var deleteMaintenance = repository.runArtifactMaintenance(64).block();
        assertNotNull(deleteMaintenance);
        assertEquals(1, deleteMaintenance.reclaimedManifests());
        assertEquals(0, regularFileCount(storageRoot.resolve("metadata/manifests")));
        assertEquals(0, regularFileCountWithoutSidecars(storageRoot.resolve("nodes/node-001/whole-objects")));
        assertTrue(Files.exists(storageRoot.resolve("metadata/gc/pending")));
    }

    @Test
    void calendarMaintenanceRejectsNonPositivePhysicalDeletionLimit() {
        StorageEngineReactiveS3ObjectRepository repository =
                new StorageEngineReactiveS3ObjectRepository(
                        null, null, tempDir.resolve("invalid-deletion-budget").toString());
        try {
            StepVerifier.create(repository.runArtifactMaintenance(64, 0, () -> false))
                    .expectErrorMatches(error -> error instanceof IllegalArgumentException
                            && error.getMessage().equals(
                                    "maximum deletions must be positive"))
                    .verify();
        } finally {
            repository.close();
        }
    }

    @Test
    void calendarMaintenanceChargesEachPhysicalEntryAndResumesAfterReconstruction()
            throws Exception {
        Path storageRoot = tempDir.resolve("deletion-budget-storage-engine");
        StorageEngineReactiveS3ObjectRepository writer = realFilesystemRepository(storageRoot);
        ObjectKey key = ObjectKey.of("bucket", "gc/deletion-budget.txt");
        S3Object object = S3Object.createPending(key, "TEST", Map.of(), null);

        StepVerifier.create(writer.saveWithContent(
                object,
                Flux.just(BUFFER_FACTORY.wrap(
                        "deletion-budget".getBytes(StandardCharsets.UTF_8))),
                "TEST"))
            .expectNextCount(1)
            .verifyComplete();
        Path manifest = onlyRegularFile(storageRoot.resolve("metadata/manifests"));
        Path artifact = onlyRegularFileWithoutSidecar(
                storageRoot.resolve("nodes/node-001/whole-objects"));
        Path checksum = Path.of(artifact + ".sha256");
        StepVerifier.create(writer.findByBucketAndKey(key).flatMap(writer::delete))
            .expectNextCount(1)
            .verifyComplete();

        var first = writer.runArtifactMaintenance(64, 1, () -> false).block();
        assertNotNull(first);
        assertEquals(1, first.scanned());
        assertEquals(1, first.deletedArtifacts());
        assertEquals(0, first.reclaimedManifests());
        assertTrue(first.incomplete());
        assertEquals("DELETION_LIMIT", first.exhaustedBudget());
        assertFalse(Files.exists(artifact));
        assertTrue(Files.isRegularFile(checksum));
        assertTrue(Files.isRegularFile(manifest));
        writer.close();

        StorageEngineReactiveS3ObjectRepository restarted =
                realFilesystemRepository(storageRoot);
        try {
            var second = restarted.runArtifactMaintenance(64, 1, () -> false).block();
            assertNotNull(second);
            assertEquals(1, second.deletedArtifacts());
            assertEquals(0, second.reclaimedManifests());
            assertEquals("DELETION_LIMIT", second.exhaustedBudget());
            assertFalse(Files.exists(checksum));
            assertTrue(Files.isRegularFile(manifest));

            var third = restarted.runArtifactMaintenance(64, 1, () -> false).block();
            assertNotNull(third);
            assertEquals(1, third.deletedArtifacts());
            assertEquals(1, third.reclaimedManifests());
            assertEquals("DELETION_LIMIT", third.exhaustedBudget());
            assertFalse(Files.exists(manifest));

            var empty = restarted.runArtifactMaintenance(64, 1, () -> false).block();
            assertNotNull(empty);
            assertEquals(0, empty.scanned());
            assertEquals(0, empty.deletedArtifacts());
            assertEquals(0, empty.failures());
            assertFalse(empty.incomplete());
            assertEquals("NONE", empty.exhaustedBudget());
        } finally {
            restarted.close();
        }
    }

    @Test
    void calendarMaintenanceResumesPendingReclamationAfterRestart() throws Exception {
        Path storageRoot = tempDir.resolve("startup-gc-storage-engine");
        StorageEngineReactiveS3ObjectRepository writer = realFilesystemRepository(storageRoot);
        ObjectKey key = ObjectKey.of("bucket", "gc/pending-restart.txt");
        S3Object object = S3Object.createPending(key, "TEST", Map.of(), null);

        StepVerifier.create(writer.saveWithContent(
                object, Flux.just(BUFFER_FACTORY.wrap("retired".getBytes(StandardCharsets.UTF_8))), "TEST"))
            .expectNextCount(1)
            .verifyComplete();
        Path manifest = onlyRegularFile(storageRoot.resolve("metadata/manifests"));
        Path artifact = onlyRegularFileWithoutSidecar(
            storageRoot.resolve("nodes/node-001/whole-objects"));
        UUID manifestId = UUID.fromString(manifest.getFileName().toString()
            .replace(".properties", ""));
        new FileSystemArtifactGarbageCollector(storageRoot).prepare(manifestId);
        try (var references = Files.walk(storageRoot.resolve("metadata/s3-object-references"))) {
            references.filter(Files::isRegularFile).forEach(path -> {
                try {
                    Files.delete(path);
                } catch (IOException error) {
                    throw new UncheckedIOException(error);
                }
            });
        }

        writer.close();
        StorageEngineReactiveS3ObjectRepository restarted =
            realFilesystemRepository(storageRoot);
        try {
            assertTrue(Files.exists(manifest));
            var maintenance = restarted.runArtifactMaintenance(64).block();
            assertNotNull(maintenance);
            assertEquals(1, maintenance.reclaimedManifests());

            assertFalse(Files.exists(manifest));
            assertFalse(Files.exists(artifact));
            assertFalse(Files.exists(storageRoot.resolve(
                "metadata/gc/pending/" + manifestId + ".pending")));
        } finally {
            restarted.close();
        }
    }

    @Test
    void calendarMaintenanceReconcilesUnmarkedOrphanAfterRestart() throws Exception {
        Path storageRoot = tempDir.resolve("startup-unmarked-gc-storage-engine");
        StorageEngineReactiveS3ObjectRepository writer = realFilesystemRepository(storageRoot);
        ObjectKey key = ObjectKey.of("bucket", "gc/unmarked-restart.txt");
        S3Object object = S3Object.createPending(key, "TEST", Map.of(), null);

        StepVerifier.create(writer.saveWithContent(
                object, Flux.just(BUFFER_FACTORY.wrap("orphan".getBytes(StandardCharsets.UTF_8))), "TEST"))
            .expectNextCount(1)
            .verifyComplete();
        Path manifest = onlyRegularFile(storageRoot.resolve("metadata/manifests"));
        Path artifact = onlyRegularFileWithoutSidecar(
            storageRoot.resolve("nodes/node-001/whole-objects"));
        try (var references = Files.walk(storageRoot.resolve("metadata/s3-object-references"))) {
            references.filter(Files::isRegularFile).forEach(path -> {
                try {
                    Files.delete(path);
                } catch (IOException error) {
                    throw new UncheckedIOException(error);
                }
            });
        }
        writer.close();

        StorageEngineReactiveS3ObjectRepository restarted = realFilesystemRepository(storageRoot);
        try {
            assertTrue(Files.exists(manifest));
            var maintenance = restarted.runArtifactMaintenance(64).block();
            assertNotNull(maintenance);
            assertEquals(1, maintenance.reclaimedManifests());
            assertFalse(Files.exists(manifest));
            assertFalse(Files.exists(artifact));
        } finally {
            restarted.close();
        }
    }

    @Test
    void preparedReadLeaseDefersCalendarCollectionUntilBodyTerminates()
            throws Exception {
        Path storageRoot = tempDir.resolve("prepared-read-retirement-fence");
        StorageEngineReactiveS3ObjectRepository repository = realFilesystemRepository(storageRoot);
        ObjectKey key = ObjectKey.of("bucket", "gc/prepared-read.txt");
        S3Object object = S3Object.createPending(key, "TEST", Map.of(), null);
        byte[] first = "first-generation".getBytes(StandardCharsets.UTF_8);

        StepVerifier.create(repository.saveWithContent(
                object, Flux.just(BUFFER_FACTORY.wrap(first)), "TEST"))
            .expectNextCount(1)
            .verifyComplete();
        Path firstManifest = onlyRegularFile(storageRoot.resolve("metadata/manifests"));
        Path firstArtifact = onlyRegularFileWithoutSidecar(
            storageRoot.resolve("nodes/node-001/whole-objects"));
        Flux<DataBuffer> prepared = repository.prepareIntegrityVerifiedContent(key).block();
        assertNotNull(prepared);

        StepVerifier.create(repository.saveWithContent(
                object, Flux.just(BUFFER_FACTORY.wrap(
                    "second-generation".getBytes(StandardCharsets.UTF_8))), "TEST"))
            .expectNextCount(1)
            .verifyComplete();

        assertTrue(Files.exists(firstManifest));
        assertTrue(Files.exists(firstArtifact));
        var deferred = repository.runArtifactMaintenance(64).block();
        assertNotNull(deferred);
        assertTrue(deferred.deferred() > 0);
        assertTrue(Files.exists(firstManifest));
        StepVerifier.create(prepared.reduce(new byte[0], this::append))
            .assertNext(actual -> assertArrayEquals(first, actual))
            .verifyComplete();
        var completed = repository.runArtifactMaintenance(64).block();
        assertNotNull(completed);
        assertEquals(1, completed.reclaimedManifests());
        assertFalse(Files.exists(firstManifest));
        assertFalse(Files.exists(firstArtifact));
        repository.close();
    }

    @Test
    void preparedContentUsesTheConfiguredResponseBufferFactory() {
        FakeOrchestrator orchestrator = new FakeOrchestrator();
        RecordingDataBufferFactory responseBuffers = new RecordingDataBufferFactory();
        StorageEngineReactiveS3ObjectRepository repository =
            new StorageEngineReactiveS3ObjectRepository(
                new ObjectStoreToStorageEngineTranslator(), orchestrator,
                tempDir.resolve("response-buffers").toString(), responseBuffers);
        ObjectKey key = ObjectKey.of("bucket", "prepared-response-buffer");
        byte[] content = "prepared native response buffer".getBytes(StandardCharsets.UTF_8);
        S3Object object = S3Object.createPending(key, "TEST", Map.of(), null);

        StepVerifier.create(repository.saveWithContent(
                object, Flux.just(BUFFER_FACTORY.wrap(content)), "TEST"))
            .expectNextCount(1)
            .verifyComplete();

        StepVerifier.create(repository.prepareIntegrityVerifiedContent(key)
                .flatMapMany(java.util.function.Function.identity()))
            .assertNext(buffer -> {
                assertEquals(1, responseBuffers.byteArrayWraps.get());
                byte[] actual = new byte[buffer.readableByteCount()];
                buffer.read(actual);
                DataBufferUtils.release(buffer);
                assertArrayEquals(content, actual);
            })
            .verifyComplete();
    }

    @Test
    void saveWithContentThenGetContentReturnsOriginalBytes() {
        FakeOrchestrator orchestrator = new FakeOrchestrator();
        StorageEngineReactiveS3ObjectRepository repository = new StorageEngineReactiveS3ObjectRepository(
                new ObjectStoreToStorageEngineTranslator(), orchestrator);
        ObjectKey key = ObjectKey.of("bucket", "key");
        byte[] content = "adapter read path".getBytes(StandardCharsets.UTF_8);
        S3Object object = S3Object.createPending(key, "TEST", Map.of(), null);

        StepVerifier.create(repository.saveWithContent(object, Flux.just(BUFFER_FACTORY.wrap(content)), "TEST"))
                .expectNextCount(1)
                .verifyComplete();

        StepVerifier.create(repository.getContent(key).reduce(new byte[0], this::append))
                .assertNext(actual -> assertArrayEquals(content, actual))
                .verifyComplete();
    }

    private static Path onlyRegularFile(Path directory) {
        try (var paths = Files.list(directory)) {
            return paths.filter(Files::isRegularFile).findFirst().orElseThrow();
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static Path onlyRegularFileWithoutSidecar(Path directory) {
        try (var paths = Files.list(directory)) {
            return paths.filter(Files::isRegularFile)
                .filter(path -> !path.getFileName().toString().endsWith(".sha256"))
                .findFirst().orElseThrow();
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static long regularFileCount(Path directory) {
        try (var paths = Files.list(directory)) {
            return paths.filter(Files::isRegularFile).count();
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static long regularFileCountWithoutSidecars(Path directory) {
        try (var paths = Files.list(directory)) {
            return paths.filter(Files::isRegularFile)
                .filter(path -> !path.getFileName().toString().endsWith(".sha256"))
                .count();
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private StorageEngineReactiveS3ObjectRepository realFilesystemRepository(Path storageRoot) {
        FileSystemStorageCluster cluster = new FileSystemStorageCluster(storageRoot, 1);
        Path nodeRoot = storageRoot.resolve("nodes/node-001");
        FileSystemStorePort storePort = new FileSystemStorePort(
                nodeRoot.resolve("whole-objects"), nodeRoot.resolve("chunks"));
        DataProcessingPipelineFactory pipelineFactory = new DataProcessingPipelineFactory(
                new NoOpDeduplicationStep(),
                new NoOpCompressionStep(),
                new NoOpEncryptionStep(),
                new NoOpErasureCodingStep(),
                storePort);
        ReactiveStorageOrchestrator orchestrator = new ReactiveStorageOrchestrator(
                new CompleteUploadService(),
                new SingleStoragePolicyCatalog("TEST"),
                new EffectivePolicyResolver(),
                new VirtualDeviceResolver(),
                new PersistencePlanner(),
                cluster.addressIndex(),
                new FileSystemChunkStorePort(cluster),
                cluster.storedObjectRepository(),
                cluster.manifestRepository(),
                7,
                StorageEventPublisher.noop(),
                pipelineFactory);
        return new StorageEngineReactiveS3ObjectRepository(
                new ObjectStoreToStorageEngineTranslator(), orchestrator, storageRoot.toString());
    }

    private byte[] append(byte[] accumulated, DataBuffer buffer) {
        byte[] next = new byte[buffer.readableByteCount()];
        buffer.read(next);
        DataBufferUtils.release(buffer);
        byte[] combined = new byte[accumulated.length + next.length];
        System.arraycopy(accumulated, 0, combined, 0, accumulated.length);
        System.arraycopy(next, 0, combined, accumulated.length, next.length);
        return combined;
    }

    private record SingleStoragePolicyCatalog(String storageClass) implements StoragePolicyCatalog {
        @Override
        public Mono<StoragePolicy> findById(String policyId) {
            return storageClass.equals(policyId) ? Mono.just(policy()) : Mono.empty();
        }

        @Override
        public Mono<StoragePolicy> findBy(StorageClassId id) {
            return storageClass.equals(id.value()) ? Mono.just(policy()) : Mono.empty();
        }

        @Override
        public Mono<PolicyIdentity> findIdentityBy(StorageClassId id) {
            // Deterministic test fallback: the fixture policy has no declared YAML identity.
            return storageClass.equals(id.value())
                    ? Mono.just(PolicyIdentity.of(storageClass, "1")) : Mono.empty();
        }

        @Override
        public Flux<StoragePolicy> findAll() {
            return Flux.just(policy());
        }

        private StoragePolicy policy() {
            return StoragePolicy.of(
                    StorageClassId.of(storageClass),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty(),
                    ReplicationConfig.of(1));
        }
    }

    private static final class FakeOrchestrator extends ReactiveStorageOrchestrator {
        private final Map<ManifestId, byte[]> contentByManifestId = new ConcurrentHashMap<>();
        private volatile String lastStorageClassId;

        private FakeOrchestrator() {
            super(null, null, null, null, null, null, null, null, null, 65536,
                    StorageEventPublisher.noop(),
                    spec -> { throw new UnsupportedOperationException("FakeOrchestrator does not use the pipeline"); });
        }

        @Override
        public Mono<StoredObject> store(CompleteUploadCommand command, Flux<DataBuffer> data) {
            lastStorageClassId = command.context().storageClassId().value();
            return data.reduce(new byte[0], (accumulated, buffer) -> {
                        byte[] next = new byte[buffer.readableByteCount()];
                        buffer.read(next);
                        DataBufferUtils.release(buffer);
                        byte[] combined = new byte[accumulated.length + next.length];
                        System.arraycopy(accumulated, 0, combined, 0, accumulated.length);
                        System.arraycopy(next, 0, combined, accumulated.length, next.length);
                        return combined;
                    })
                    .map(bytes -> {
                        ManifestId manifestId = ManifestId.generate();
                        contentByManifestId.put(manifestId, bytes);
                        StoredObject storedObject = StoredObject.create(
                                ObjectId.of(command.context().objectKey().bucket() + "/" + command.context().objectKey().key()),
                                VersionId.of("version-1"),
                                command.context().bucket(),
                                command.context().storageClassId(),
                                new com.example.magrathea.storageengine.domain.valueobject.VirtualDevice.BucketDevice(
                                        command.context().bucket(),
                                        com.example.magrathea.storageengine.domain.valueobject.EffectiveStoragePolicy.of(
                                                command.context().storageClassId(),
                                                command.context().bucket(),
                                                java.util.Optional.empty(),
                                                java.util.Optional.empty(),
                                                java.util.Optional.empty(),
                                                java.util.Optional.empty(),
                                                com.example.magrathea.storageengine.domain.valueobject.ReplicationConfig.of(1))));
                        storedObject.attachManifest(manifestId);
                        return storedObject;
                    });
        }

        @Override
        public Flux<byte[]> read(ManifestId manifestId) {
            return Flux.just(contentByManifestId.get(manifestId));
        }

        @Override
        public Mono<Flux<byte[]>> prepareRead(ManifestId manifestId) {
            return Mono.just(read(manifestId));
        }

        @Override
        public Mono<Flux<DataBuffer>> prepareReadBuffers(
                ManifestId manifestId, DataBufferFactory responseBufferFactory) {
            return Mono.just(read(manifestId).map(responseBufferFactory::wrap));
        }

        @Override
        public Mono<Flux<DataBuffer>> prepareReadBuffers(
                ManifestId manifestId,
                String bucketName,
                String objectKey,
                DataBufferFactory responseBufferFactory) {
            return prepareReadBuffers(manifestId, responseBufferFactory);
        }

        @Override
        public Flux<DataBuffer> readBuffers(
                ManifestId manifestId,
                String bucketName,
                String objectKey,
                DataBufferFactory responseBufferFactory) {
            return prepareReadBuffers(manifestId, responseBufferFactory)
                    .flatMapMany(java.util.function.Function.identity());
        }
    }

    private static final class RecordingDataBufferFactory implements DataBufferFactory {
        private final DefaultDataBufferFactory delegate = new DefaultDataBufferFactory();
        private final AtomicInteger byteArrayWraps = new AtomicInteger();

        @Override
        public DataBuffer allocateBuffer() {
            return delegate.allocateBuffer();
        }

        @Override
        public DataBuffer allocateBuffer(int initialCapacity) {
            return delegate.allocateBuffer(initialCapacity);
        }

        @Override
        public DataBuffer wrap(ByteBuffer byteBuffer) {
            return delegate.wrap(byteBuffer);
        }

        @Override
        public DataBuffer wrap(byte[] bytes) {
            byteArrayWraps.incrementAndGet();
            return delegate.wrap(bytes);
        }

        @Override
        public DataBuffer join(List<? extends DataBuffer> dataBuffers) {
            return delegate.join(dataBuffers);
        }

        @Override
        public boolean isDirect() {
            return delegate.isDirect();
        }
    }
}
