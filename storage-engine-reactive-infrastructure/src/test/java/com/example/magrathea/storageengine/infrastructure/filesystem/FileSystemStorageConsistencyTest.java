package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.domain.valueobject.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class FileSystemStorageConsistencyTest {

    @TempDir
    Path tempDir;

    @Test
    void chunkStoreWritesAndReadsExactBytesByChunkId() {
        FileSystemStorageCluster cluster = new FileSystemStorageCluster(tempDir.resolve("cluster"), 2);
        FileSystemChunkStorePort chunkStore = new FileSystemChunkStorePort(cluster);
        ChunkId chunkId = ChunkId.generate();
        byte[] content = "stored bytes".getBytes(StandardCharsets.UTF_8);

        StepVerifier.create(chunkStore.store(chunkId, content, plan()))
                .assertNext(nodes -> assertThat(nodes).extracting(NodeId::value).containsExactly("node-001"))
                .verifyComplete();

        StepVerifier.create(chunkStore.read(chunkId))
                .assertNext(bytes -> assertThat(bytes).isEqualTo(content))
                .verifyComplete();
    }

    @Test
    void preparedReadSelectsMetadataOnceAndDefersPayloadOpenUntilSubscription()
            throws Exception {
        FileSystemStorageCluster cluster = new FileSystemStorageCluster(
            tempDir.resolve("prepared-cluster"), 1);
        FileSystemChunkStorePort chunkStore = new FileSystemChunkStorePort(cluster);
        ChunkId chunkId = ChunkId.generate();
        byte[] content = "prepared stored bytes".getBytes(StandardCharsets.UTF_8);
        chunkStore.store(chunkId, content, plan()).block();
        StorageArtifactReferenceDescriptor descriptor = chunk(
            chunkId.value().toString(), content.length, "node-001");

        var prepared = chunkStore.prepareReadStream(descriptor).block();
        Path chunkRoot = cluster.nodes().getFirst().nodePath().resolve("chunks");
        Files.delete(chunkRoot.resolve(chunkId.value() + ".sha256"));

        StepVerifier.create(prepared)
            .assertNext(bytes -> assertThat(bytes).isEqualTo(content))
            .verifyComplete();

        ChunkId deferredId = ChunkId.generate();
        chunkStore.store(deferredId, content, plan()).block();
        var deferred = chunkStore.prepareReadStream(chunk(
            deferredId.value().toString(), content.length, "node-001")).block();
        Files.delete(chunkRoot.resolve(deferredId.value().toString()));
        StepVerifier.create(deferred)
            .expectErrorMatches(error -> error instanceof java.nio.file.NoSuchFileException)
            .verify();
    }

    @Test
    void responseNativeReadIsDemandDrivenAndCancellationSafe() throws Exception {
        FileSystemStorageCluster cluster = new FileSystemStorageCluster(
            tempDir.resolve("native-read-cluster"), 1);
        FileSystemChunkStorePort chunkStore = new FileSystemChunkStorePort(cluster);
        ChunkId chunkId = ChunkId.generate();
        byte[] content = new byte[3 * 64 * 1024];
        for (int index = 0; index < content.length; index++) {
            content[index] = (byte) (index % 251);
        }
        chunkStore.store(chunkId, content, plan()).block();
        StorageArtifactReferenceDescriptor descriptor = chunk(
            chunkId.value().toString(), content.length, "node-001");

        var prepared = chunkStore.prepareReadBufferStream(
            descriptor, new DefaultDataBufferFactory()).block();
        StepVerifier.create(prepared, 0)
            .expectSubscription()
            .expectNoEvent(Duration.ofMillis(25))
            .thenRequest(1)
            .assertNext(buffer -> {
                byte[] firstBlock = new byte[buffer.readableByteCount()];
                buffer.read(firstBlock);
                DataBufferUtils.release(buffer);
                assertThat(firstBlock).isEqualTo(Arrays.copyOf(content, 64 * 1024));
            })
            .thenCancel()
            .verify(Duration.ofSeconds(2));

        Path payload = cluster.nodes().getFirst().nodePath().resolve("chunks")
            .resolve(chunkId.value().toString());
        Files.delete(payload);
        assertThat(payload).doesNotExist();
    }

    @Test
    void manifestRepositoryRoundTripsChunkReferencesAndMetadata() {
        FileSystemManifestRepository repository = new FileSystemManifestRepository(tempDir.resolve("manifests"));
        ObjectManifest manifest = manifest(List.of(
                chunk("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", 4, "node-001"),
                chunk("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", 2, "node-002")));

        StepVerifier.create(repository.save(manifest)).verifyComplete();

        StepVerifier.create(repository.findBy(manifest.manifestId()))
                .assertNext(restored -> {
                    assertThat(restored.manifestId()).isEqualTo(manifest.manifestId());
                    assertThat(restored.objectId()).isEqualTo(manifest.objectId());
                    assertThat(restored.versionId()).isEqualTo(manifest.versionId());
                    assertThat(restored.storageClassId()).isEqualTo(manifest.storageClassId());
                    assertThat(restored.deviceHash()).isEqualTo(manifest.deviceHash());
                    assertThat(restored.totalOriginalSize()).isEqualTo(6L);
                    assertThat(restored.totalStoredSize()).isEqualTo(6L);
                    assertThat(restored.policyDecisions()).hasSize(6);
                    assertThat(restored.chunks()).hasSize(2);
                    assertThat(restored.chunks()).extracting(StorageArtifactReferenceDescriptor::chunkId)
                            .containsExactly(manifest.chunks().get(0).chunkId(), manifest.chunks().get(1).chunkId());
                    assertThat(restored.chunks().get(0).locations()).extracting(NodeId::value).containsExactly("node-001");
                    assertThat(restored.chunks().get(1).locations()).extracting(NodeId::value).containsExactly("node-002");
                })
                .verifyComplete();
    }

    @Test
    void manifestRepositoryRoundTripsUploadTraceDeclaredChecksumAndMultipartPartResults() {
        FileSystemManifestRepository repository = new FileSystemManifestRepository(tempDir.resolve("manifests"));
        UploadCompletionTrace uploadTrace = new UploadCompletionTrace(
                UploadMode.MULTIPART,
                Optional.of(DeclaredChecksum.of(ChecksumAlgorithm.SHA256, "declared-total")),
                ContentHash.of(ChecksumAlgorithm.SHA256, "calculated-total"),
                false,
                6,
                true,
                Optional.of(List.of(
                        PartChecksumResult.of(1, 4,
                                Optional.of(DeclaredChecksum.of(ChecksumAlgorithm.SHA256, "declared-part-1")),
                                ContentHash.of(ChecksumAlgorithm.SHA256, "calculated-part-1"),
                                true),
                        PartChecksumResult.of(2, 2,
                                Optional.empty(),
                                ContentHash.of(ChecksumAlgorithm.SHA256, "calculated-part-2"),
                                true))));
        ObjectManifest manifest = manifest(List.of(
                chunk("cccccccc-cccc-cccc-cccc-cccccccccccc", 4, "node-001"),
                chunk("dddddddd-dddd-dddd-dddd-dddddddddddd", 2, "node-001")), uploadTrace);

        StepVerifier.create(repository.save(manifest)).verifyComplete();

        StepVerifier.create(repository.findBy(manifest.manifestId()))
                .assertNext(restored -> {
                    UploadCompletionTrace restoredTrace = restored.uploadTrace();
                    assertThat(restoredTrace.uploadMode()).isEqualTo(UploadMode.MULTIPART);
                    assertThat(restoredTrace.declaredChecksum()).contains(DeclaredChecksum.of(ChecksumAlgorithm.SHA256, "declared-total"));
                    assertThat(restoredTrace.consolidatedChecksum()).isEqualTo(ContentHash.of(ChecksumAlgorithm.SHA256, "calculated-total"));
                    assertThat(restoredTrace.verificationPassed()).isFalse();
                    assertThat(restoredTrace.totalObjectSize()).isEqualTo(6L);
                    assertThat(restoredTrace.metadataValidated()).isTrue();
                    assertThat(restoredTrace.partChecksumResults()).isPresent();
                    assertThat(restoredTrace.partChecksumResults().orElseThrow()).hasSize(2);
                    assertThat(restoredTrace.partChecksumResults().orElseThrow().get(0).declaredChecksum())
                            .contains(DeclaredChecksum.of(ChecksumAlgorithm.SHA256, "declared-part-1"));
                    assertThat(restoredTrace.partChecksumResults().orElseThrow().get(1).declaredChecksum())
                            .isEmpty();
                })
                .verifyComplete();
    }

    @Test
    void contentAddressIndexFindRunsBlockingLookupOnBoundedElastic() {
        FileSystemContentAddressIndex index = new FileSystemContentAddressIndex(tempDir.resolve("index-scheduler"));
        var callerScheduler = Schedulers.newSingle("event-loop-probe");
        try {
            StepVerifier.create(index.find(
                            DeviceConfigurationHash.of("device-hash"),
                            Fingerprint.of(FingerprintAlgorithm.SHA256, "fingerprint-value"))
                    .map(ignored -> Thread.currentThread().getName())
                    .subscribeOn(callerScheduler))
                    .assertNext(threadName -> assertThat(threadName).contains("boundedElastic"))
                    .verifyComplete();
        } finally {
            callerScheduler.dispose();
        }
    }

    @Test
    void contentAddressIndexFindsRecordedDuplicateMapping() {
        FileSystemContentAddressIndex index = new FileSystemContentAddressIndex(tempDir.resolve("index"));
        DeviceConfigurationHash deviceHash = DeviceConfigurationHash.of("device-hash");
        Fingerprint fingerprint = Fingerprint.of(FingerprintAlgorithm.SHA256, "fingerprint-value");
        ChunkId chunkId = ChunkId.generate();

        StepVerifier.create(index.find(deviceHash, fingerprint))
                .assertNext(optional -> assertThat(optional).isEmpty())
                .verifyComplete();

        StepVerifier.create(index.record(deviceHash, fingerprint, chunkId)).verifyComplete();

        StepVerifier.create(index.find(deviceHash, fingerprint))
                .assertNext(optional -> {
                    assertThat(optional).isPresent();
                    assertThat(optional.get().chunkId()).isEqualTo(chunkId);
                    assertThat(optional.get().fingerprint()).isEqualTo(fingerprint);
                })
                .verifyComplete();
    }

    private PersistencePlan plan() {
        BucketRef bucket = BucketRef.of(BucketId.of("bucket"), "bucket");
        StorageClassId storageClass = StorageClassId.of("TEST");
        EffectiveStoragePolicy policy = EffectiveStoragePolicy.of(
                storageClass,
                bucket,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                ReplicationConfig.of(1));
        return PersistencePlan.create(policy, new VirtualDevice.BucketDevice(bucket, policy));
    }

    private ObjectManifest manifest(List<StorageArtifactReferenceDescriptor> chunks) {
        PersistencePlan plan = plan();
        UploadCompletionTrace uploadTrace = new UploadCompletionTrace(
                UploadMode.SINGLE_OBJECT,
                Optional.empty(),
                ContentHash.of(ChecksumAlgorithm.SHA256, "consolidated"),
                true,
                6,
                true,
                Optional.empty());
        return manifest(chunks, uploadTrace);
    }

    private ObjectManifest manifest(List<StorageArtifactReferenceDescriptor> chunks, UploadCompletionTrace uploadTrace) {
        PersistencePlan plan = plan();
        return new ObjectManifest(
                ManifestId.generate(),
                ObjectId.of("bucket/key"),
                VersionId.of("version-1"),
                plan.effectivePolicy().storageClassId(),
                plan.targetDevice(),
                plan.deviceHash(),
                uploadTrace,
                policyDecisions(),
                chunks.size(),
                chunks.stream().mapToLong(StorageArtifactReferenceDescriptor::originalSize).sum(),
                chunks.stream().mapToLong(StorageArtifactReferenceDescriptor::storedSize).sum(),
                chunks);
    }

    private StorageArtifactReferenceDescriptor chunk(String uuid, long size, String nodeId) {
        ContentHash hash = ContentHash.of(ChecksumAlgorithm.SHA256, "hash-" + uuid.substring(0, 8));
        return new StorageArtifactReferenceDescriptor(
                ChunkId.of(java.util.UUID.fromString(uuid)),
                Fingerprint.of(FingerprintAlgorithm.SHA256, "fp-" + uuid.substring(0, 8)),
                size,
                size,
                List.of(StepChecksumDescriptor.of(StepId.STORE, hash, hash)),
                hash,
                List.of(NodeId.of(nodeId)));
    }

    private List<PolicyDecision> policyDecisions() {
        return List.of(
                decision(StepId.DEDUP, PolicyDecisionStatus.DISABLED),
                decision(StepId.COMPRESS, PolicyDecisionStatus.DISABLED),
                decision(StepId.CRYPT, PolicyDecisionStatus.DISABLED),
                decision(StepId.ERASURE_CODING, PolicyDecisionStatus.DISABLED),
                decision(StepId.REPLICATION, PolicyDecisionStatus.ENABLED),
                decision(StepId.STORE, PolicyDecisionStatus.ENABLED));
    }

    private PolicyDecision decision(StepId stepId, PolicyDecisionStatus status) {
        return PolicyDecision.of(stepId, status, PolicyDecisionReason.of(status.name(), status.name()));
    }
}
