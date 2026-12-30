package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.storageengine.application.pipeline.BoundedEcReconstructionPort;
import com.example.magrathea.storageengine.application.pipeline.CompressionDecoderPort;
import com.example.magrathea.storageengine.application.pipeline.DataProcessingPipeline;
import com.example.magrathea.storageengine.application.pipeline.DataProcessingStep;
import com.example.magrathea.storageengine.application.pipeline.EncryptionDecoderPort;
import com.example.magrathea.storageengine.application.pipeline.ReadPipelineObserver;
import com.example.magrathea.storageengine.application.pipeline.StorageEventPublisher;
import com.example.magrathea.storageengine.application.pipeline.StorageTrace;
import com.example.magrathea.storageengine.application.pipeline.StorageUnit;
import com.example.magrathea.storageengine.application.pipeline.StorePort;
import com.example.magrathea.storageengine.application.pipeline.TransformBoundaryEvidence;
import com.example.magrathea.storageengine.application.port.CommittedManifestSnapshot;
import com.example.magrathea.storageengine.application.port.DedupArtifactPinRegistry;
import com.example.magrathea.storageengine.application.port.EncryptionDescriptor;
import com.example.magrathea.storageengine.application.port.FramedCompressionDescriptor;
import com.example.magrathea.storageengine.application.port.KeyProvider;
import com.example.magrathea.storageengine.application.port.PolicyIdentity;
import com.example.magrathea.storageengine.application.port.StoragePolicyCatalog;
import com.example.magrathea.storageengine.application.service.ManifestTransformPlanValidator;
import com.example.magrathea.storageengine.application.service.ReactiveStorageOrchestrator;
import com.example.magrathea.storageengine.domain.aggregate.StoredObject;
import com.example.magrathea.storageengine.domain.service.CompleteUploadService;
import com.example.magrathea.storageengine.domain.service.EffectivePolicyResolver;
import com.example.magrathea.storageengine.domain.service.PersistencePlanner;
import com.example.magrathea.storageengine.domain.service.VirtualDeviceResolver;
import com.example.magrathea.storageengine.domain.valueobject.BucketId;
import com.example.magrathea.storageengine.domain.valueobject.BucketRef;
import com.example.magrathea.storageengine.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.ChunkAlignment;
import com.example.magrathea.storageengine.domain.valueobject.ChunkId;
import com.example.magrathea.storageengine.domain.valueobject.CompleteUploadCommand;
import com.example.magrathea.storageengine.domain.valueobject.CompressionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.CompressionConfig;
import com.example.magrathea.storageengine.domain.valueobject.ContentHash;
import com.example.magrathea.storageengine.domain.valueobject.DedupConfig;
import com.example.magrathea.storageengine.domain.valueobject.DedupScope;
import com.example.magrathea.storageengine.domain.valueobject.DeviceConfigurationHash;
import com.example.magrathea.storageengine.domain.valueobject.EcShardLayout;
import com.example.magrathea.storageengine.domain.valueobject.EffectiveStoragePolicy;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionPolicy;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionRequest;
import com.example.magrathea.storageengine.domain.valueobject.ErasureCodingConfig;
import com.example.magrathea.storageengine.domain.valueobject.Fingerprint;
import com.example.magrathea.storageengine.domain.valueobject.FingerprintAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.KeyReference;
import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import com.example.magrathea.storageengine.domain.valueobject.NodeId;
import com.example.magrathea.storageengine.domain.valueobject.ObjectContentDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.ObjectId;
import com.example.magrathea.storageengine.domain.valueobject.ObjectKey;
import com.example.magrathea.storageengine.domain.valueobject.ObjectManifest;
import com.example.magrathea.storageengine.domain.valueobject.ObjectMetadataDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.PolicyDecision;
import com.example.magrathea.storageengine.domain.valueobject.PolicyDecisionReason;
import com.example.magrathea.storageengine.domain.valueobject.PolicyDecisionStatus;
import com.example.magrathea.storageengine.domain.valueobject.ReplicationConfig;
import com.example.magrathea.storageengine.domain.valueobject.StepId;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactKind;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactReferenceDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.StorageClassId;
import com.example.magrathea.storageengine.domain.valueobject.StoragePolicy;
import com.example.magrathea.storageengine.domain.valueobject.StorageUnitInfo;
import com.example.magrathea.storageengine.domain.valueobject.UploadCompletionTrace;
import com.example.magrathea.storageengine.domain.valueobject.UploadMode;
import com.example.magrathea.storageengine.domain.valueobject.UploadRequestContext;
import com.example.magrathea.storageengine.domain.valueobject.VersionId;
import com.example.magrathea.storageengine.domain.valueobject.VirtualDevice;
import com.example.magrathea.storageengine.infrastructure.filesystem.AesGcmKeyProvider;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemChunkStorePort;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemStorageCluster;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemWriteFaultInjector;
import com.example.magrathea.storageengine.infrastructure.pipeline.AesGcmEncryptionDecoder;
import com.example.magrathea.storageengine.infrastructure.pipeline.BoundedEcReconstructionAdapter;
import com.example.magrathea.storageengine.infrastructure.pipeline.CompositeCompressionDecoder;
import com.example.magrathea.storageengine.infrastructure.pipeline.DataProcessingPipelineFactory;
import com.example.magrathea.storageengine.infrastructure.pipeline.FileSystemStorePort;
import com.example.magrathea.storageengine.infrastructure.pipeline.FixedStripeErasureCodingStep;
import com.example.magrathea.storageengine.infrastructure.pipeline.GzipCompressionStep;
import com.example.magrathea.storageengine.infrastructure.pipeline.NoOpEncryptionStep;
import com.example.magrathea.storageengine.infrastructure.pipeline.NoOpErasureCodingStep;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Mechanism verification suite for ADR 0135 Part A:
 * <ul>
 *   <li>4-step {@code PARANOID_MODE} v2 ({@code DEDUP,COMPRESS,CRYPT,ERASURE_CODING}) round-trip
 *       with intra-object and cross-object window deduplication and Schema-4 manifests.</li>
 *   <li>Workflow compatibility key isolation across CRYPT key-generation rotation
 *       ({@code REQ-TRANSFORM-008}).</li>
 *   <li>{@code paranoid-mode-v1} (Schema-3) to {@code paranoid-mode-v2} (Schema-4) catalog upgrade
 *       backward read compatibility ({@code REQ-TRANSFORM-002}).</li>
 *   <li>Fail-closed pre-read manifest contradiction validator ({@code REQ-TRANSFORM-004/005}).</li>
 *   <li>Mid-pipeline partial shard rollback via {@link StorePort#deleteUncommitted}.</li>
 *   <li>Concurrent {@link DedupArtifactPinRegistry} upload vs {@link FileSystemArtifactGarbageCollector}
 *       TOCTOU race fence.</li>
 * </ul>
 */
class ParanoidModeV2DedupGcAndRollbackTest {

    private static final DefaultDataBufferFactory BUFFERS = new DefaultDataBufferFactory();
    private static final StorageClassId PARANOID_CLASS = StorageClassId.of("PARANOID_MODE");
    private static final String KEY_ID = "crypt-key-wave3";
    private static final int WINDOW_BYTES = 65_536;

    @TempDir
    Path tempRoot;

    private Scheduler ecScheduler;

    @BeforeEach
    void setUp() {
        ecScheduler = Schedulers.newBoundedElastic(2, 16, "test-ec-wave3");
    }

    @AfterEach
    void tearDown() {
        if (ecScheduler != null) {
            ecScheduler.dispose();
        }
    }

    @Test
    void paranoidModeV2DeduplicatesRepeatedWindowsAndReadsBackAcrossKeyRotationAndV1Upgrade() throws Exception {
        byte[] keyGen1 = deterministicKey(0x11);
        byte[] keyGen2 = deterministicKey(0x22);

        AtomicReference<StoragePolicy> activePolicy = new AtomicReference<>(paranoidV1Policy());
        AtomicReference<PolicyIdentity> activeIdentity =
                new AtomicReference<>(new PolicyIdentity("paranoid-mode-v1", "1"));
        MutableKeyProvider keyProvider = new MutableKeyProvider();
        keyProvider.put(KEY_ID, 1, keyGen1);

        Harness harness = buildHarness(tempRoot, activePolicy, activeIdentity, keyProvider);

        // 1. Store an object under paranoid-mode-v1 (COMPRESS,CRYPT,ERASURE_CODING -> Schema-3)
        byte[] v1Payload = patternedWindow(90_000, 7);
        StoredObject storedV1 = harness.orchestrator.store(
                uploadCommand("paranoid-bucket", "legacy-v1.bin", v1Payload.length),
                chunkedStream(v1Payload, 16_384)).block();

        CommittedManifestSnapshot v1Snapshot = harness.cluster.manifestRepository()
                .findCommittedSnapshot(storedV1.manifestId()).block();
        assertTrue(v1Snapshot.dedupWindows().isEmpty(), "v1 manifest must remain Schema-3");
        assertEquals(6, v1Snapshot.manifest().artifacts().size());

        // 2. Upgrade catalog to paranoid-mode-v2 (DEDUP,COMPRESS,CRYPT,ERASURE_CODING -> Schema-4)
        activePolicy.set(paranoidV2Policy(WINDOW_BYTES));
        activeIdentity.set(new PolicyIdentity("paranoid-mode-v2", "2"));

        byte[] winA = patternedWindow(WINDOW_BYTES, 41);
        byte[] winB = patternedWindow(WINDOW_BYTES, 97);
        // obj1 = [winA, winA] (intra-object dedup!)
        byte[] obj1Payload = concat(winA, winA);
        StoredObject storedV2First = harness.orchestrator.store(
                uploadCommand("paranoid-bucket", "v2-first.bin", obj1Payload.length),
                chunkedStream(obj1Payload, 12_000)).block();

        // v1 had 6 shards; obj1 has 2 windows [winA, winA] -> only 1 unique window = +6 shards (12 total)
        assertEquals(12L, countCommittedChunkFiles(tempRoot),
                "Intra-object dedup must persist only 6 EC shards for [winA, winA]");
        CommittedManifestSnapshot firstV2Snap = harness.cluster.manifestRepository()
                .findCommittedSnapshot(storedV2First.manifestId()).block();
        assertEquals(2, firstV2Snap.dedupWindows().size());
        assertEquals(12, firstV2Snap.manifest().artifacts().size());

        // 3. Cross-object dedup: obj2 = [winA, winB] -> winA reused from committed index, only winB written (+6 shards = 18 total)
        byte[] obj2Payload = concat(winA, winB);
        StoredObject storedV2Second = harness.orchestrator.store(
                uploadCommand("paranoid-bucket", "v2-second.bin", obj2Payload.length),
                chunkedStream(obj2Payload, 15_000)).block();
        assertEquals(18L, countCommittedChunkFiles(tempRoot),
                "Cross-object dedup must reuse winA shards and write only 6 shards for winB");

        // 4. Rotate CRYPT key to generation 2 (REQ-TRANSFORM-008 workflow isolation):
        // Uploading winA under generation 2 must NOT reuse generation-1 shards (+6 shards = 24 total)
        keyProvider.put(KEY_ID, 2, keyGen2);
        StoredObject storedGen2 = harness.orchestrator.store(
                uploadCommand("paranoid-bucket", "v2-gen2.bin", winA.length),
                chunkedStream(winA, 8_192)).block();
        assertEquals(24L, countCommittedChunkFiles(tempRoot),
                "CRYPT key generation rotation must change workflowCompatibilityKey and isolate shards");

        // 5. Verify byte-exact readback for ALL objects: v1 (Schema-3), v2 gen1 intra/cross dedup, and v2 gen2!
        assertArrayEquals(v1Payload, readAll(harness.orchestrator, storedV1.manifestId()));
        assertArrayEquals(obj1Payload, readAll(harness.orchestrator, storedV2First.manifestId()));
        assertArrayEquals(obj2Payload, readAll(harness.orchestrator, storedV2Second.manifestId()));
        assertArrayEquals(winA, readAll(harness.orchestrator, storedGen2.manifestId()));
    }

    @Test
    void manifestTransformPlanValidatorCompilesSubsetsAndFailsClosedOnAllSevenContradictions() {
        EffectiveStoragePolicy fullPolicy = new EffectivePolicyResolver().resolve(
                paranoidV2Policy(WINDOW_BYTES),
                uploadCommand("b", "k", WINDOW_BYTES * 2L).context());
        ManifestTransformPlanValidator.TransformChainPlan chain =
                ManifestTransformPlanValidator.planFor(fullPolicy);
        assertEquals(List.of("DEDUP", "COMPRESS", "CRYPT", "ERASURE_CODING"), chain.forwardSteps());
        assertEquals(
                List.of("EC_REASSEMBLY", "DECRYPT", "DECOMPRESS", "DEDUP_REASSEMBLY"),
                chain.inverseSteps());

        ContentHash h1 = ContentHash.of(ChecksumAlgorithm.SHA256, "a".repeat(64));
        ContentHash h2 = ContentHash.of(ChecksumAlgorithm.SHA256, "b".repeat(64));
        ContentHash h3 = ContentHash.of(ChecksumAlgorithm.SHA256, "c".repeat(64));

        FramedCompressionDescriptor validComp = new FramedCompressionDescriptor(
                CompressionAlgorithm.ZSTD, 3, 65536L, 4_194_304L, 1000L, 600L, h1, h2, 1);
        EncryptionDescriptor validEnc = new EncryptionDescriptor(
                KEY_ID, 1, "AES_GCM", 1, 128, "MAGCRYP1", "bind", 65536,
                600L, 632L, h2, h3, 1);

        List<StorageArtifactReferenceDescriptor> validEcArtifacts = buildSyntheticEcStripe(4, 2, 632L);
        ObjectManifest baseManifest = buildSyntheticManifest(
                List.of(
                        enabled(StepId.DEDUP),
                        enabled(StepId.COMPRESS),
                        enabled(StepId.CRYPT),
                        enabled(StepId.ERASURE_CODING),
                        disabled(StepId.REPLICATION),
                        enabled(StepId.STORE)),
                1000L,
                validEcArtifacts);

        CommittedManifestSnapshot validSnap = new CommittedManifestSnapshot(
                baseManifest, Optional.of(validComp), Optional.of(validEnc), List.of());
        ManifestTransformPlanValidator.validateSnapshot(validSnap, chain.inverseSteps());

        // 1. TRANSFORM_ORDER_INVALID
        var err1 = assertThrows(
                ManifestTransformPlanValidator.TransformPlanContradictionException.class,
                () -> ManifestTransformPlanValidator.validateSnapshot(
                        validSnap, List.of("DECRYPT", "EC_REASSEMBLY", "DECOMPRESS", "DEDUP_REASSEMBLY")));
        assertEquals("TRANSFORM_ORDER_INVALID", err1.reasonCode());

        // 2. COMPRESSION_DESCRIPTOR_INCOMPLETE
        var err2 = assertThrows(
                ManifestTransformPlanValidator.TransformPlanContradictionException.class,
                () -> ManifestTransformPlanValidator.validateSnapshot(
                        new CommittedManifestSnapshot(baseManifest, Optional.empty(), Optional.of(validEnc)),
                        null));
        assertEquals("COMPRESSION_DESCRIPTOR_INCOMPLETE", err2.reasonCode());

        // 3. ENCRYPTION_DESCRIPTOR_INCOMPLETE
        var err3 = assertThrows(
                ManifestTransformPlanValidator.TransformPlanContradictionException.class,
                () -> ManifestTransformPlanValidator.validateSnapshot(
                        new CommittedManifestSnapshot(baseManifest, Optional.of(validComp), Optional.empty()),
                        null));
        assertEquals("ENCRYPTION_DESCRIPTOR_INCOMPLETE", err3.reasonCode());

        // 4. ENCRYPTION_FRAME_LAYOUT_INVALID (encodedLength <= decodedLength)
        EncryptionDescriptor badFrameEnc = new EncryptionDescriptor(
                KEY_ID, 1, "AES_GCM", 1, 128, "MAGCRYP1", "bind", 65536,
                600L, 600L, h2, h3, 1);
        var err4 = assertThrows(
                ManifestTransformPlanValidator.TransformPlanContradictionException.class,
                () -> ManifestTransformPlanValidator.validateSnapshot(
                        new CommittedManifestSnapshot(baseManifest, Optional.of(validComp), Optional.of(badFrameEnc)),
                        null));
        assertEquals("ENCRYPTION_FRAME_LAYOUT_INVALID", err4.reasonCode());

        // 5. TRANSFORM_LENGTH_INVALID (decodedLength > committedObjectSize)
        FramedCompressionDescriptor oversizedComp = new FramedCompressionDescriptor(
                CompressionAlgorithm.ZSTD, 3, 65536L, 4_194_304L, 5000L, 600L, h1, h2, 1);
        var err5 = assertThrows(
                ManifestTransformPlanValidator.TransformPlanContradictionException.class,
                () -> ManifestTransformPlanValidator.validateSnapshot(
                        new CommittedManifestSnapshot(baseManifest, Optional.of(oversizedComp), Optional.of(validEnc)),
                        null));
        assertEquals("TRANSFORM_LENGTH_INVALID", err5.reasonCode());

        // 6. TRANSFORM_CHECKSUM_CHAIN_BROKEN (comp.encodedChecksum != enc.decodedChecksum)
        EncryptionDescriptor brokenChainEnc = new EncryptionDescriptor(
                KEY_ID, 1, "AES_GCM", 1, 128, "MAGCRYP1", "bind", 65536,
                600L, 632L, h1, h3, 1);
        var err6 = assertThrows(
                ManifestTransformPlanValidator.TransformPlanContradictionException.class,
                () -> ManifestTransformPlanValidator.validateSnapshot(
                        new CommittedManifestSnapshot(baseManifest, Optional.of(validComp), Optional.of(brokenChainEnc)),
                        null));
        assertEquals("TRANSFORM_CHECKSUM_CHAIN_BROKEN", err6.reasonCode());

        // 7. EC_LAYOUT_CONTRADICTORY (mismatched stripe geometry inside stripe)
        List<StorageArtifactReferenceDescriptor> badEc = new ArrayList<>(validEcArtifacts);
        StorageArtifactReferenceDescriptor last = badEc.get(5);
        badEc.set(5, new StorageArtifactReferenceDescriptor(
                StorageArtifactKind.EC_PARITY_SHARD,
                last.chunkId(),
                last.fingerprint(),
                0L,
                EcShardLayout.SHARD_SIZE_BYTES,
                List.of(),
                last.finalChecksum(),
                last.locations(),
                Optional.of(new EcShardLayout(0L, 5, 3, 3, true, 632L))));
        ObjectManifest badEcManifest = buildSyntheticManifest(
                baseManifest.policyDecisions(), 1000L, badEc);
        var err7 = assertThrows(
                ManifestTransformPlanValidator.TransformPlanContradictionException.class,
                () -> ManifestTransformPlanValidator.validateSnapshot(
                        new CommittedManifestSnapshot(badEcManifest, Optional.of(validComp), Optional.of(validEnc)),
                        null));
        assertEquals("EC_LAYOUT_CONTRADICTORY", err7.reasonCode());
    }

    @Test
    void midPipelineShardFailureRollsBackAllUncommittedShardsLeavingZeroOrphans() throws Exception {
        Path wholeDir = tempRoot.resolve("rollback/whole");
        Path chunksDir = tempRoot.resolve("rollback/chunks");
        FileSystemStorePort realStore = new FileSystemStorePort(
                wholeDir, chunksDir, FileSystemWriteFaultInjector.disabled(), NodeId.of("node-001"));

        AtomicInteger writeCalls = new AtomicInteger();
        StorePort failingOnFourthShard = new StorePort() {
            @Override
            public Mono<StorageTrace> write(StorageUnit unit) {
                return write(unit, new TransformBoundaryEvidence());
            }

            @Override
            public Mono<StorageTrace> write(StorageUnit unit, TransformBoundaryEvidence evidence) {
                int call = writeCalls.incrementAndGet();
                if (call == 4) {
                    return Mono.error(new IOException("Simulated disk fault on 4th EC shard"));
                }
                return realStore.write(unit, evidence);
            }

            @Override
            public Mono<Void> deleteUncommitted(StorageTrace trace) {
                return realStore.deleteUncommitted(trace);
            }
        };

        List<DataProcessingStep> steps = List.of(
                new GzipCompressionStep(CompressionConfig.of(CompressionAlgorithm.GZIP, 6)),
                new FixedStripeErasureCodingStep(ErasureCodingConfig.of(4, 2)));
        DataProcessingPipeline pipeline = new DataProcessingPipeline(steps, failingOnFourthShard);

        byte[] payload = patternedWindow(80_000, 19);
        StorageUnitInfo info = StorageUnitInfo.of(
                uploadCommand("rollback-b", "rollback-k", payload.length).context(),
                payload.length,
                DeviceConfigurationHash.of("d".repeat(64)));
        StorageUnit.FileUnit initial = new StorageUnit.FileUnit(
                chunkedStream(payload, 16_384), info);

        assertThrows(RuntimeException.class, () -> pipeline.execute(initial).collectList().block());
        assertEquals(4, writeCalls.get(), "3 shards succeeded before 4th shard threw");

        try (Stream<Path> leftInChunks = Files.list(chunksDir);
             Stream<Path> leftInWhole = Files.list(wholeDir)) {
            assertEquals(0L, leftInChunks.count(),
                    "Mid-pipeline rollback must delete all 3 earlier uncommitted shard files and sidecars");
            assertEquals(0L, leftInWhole.count(),
                    "No orphan whole-object artifacts may remain");
        }
    }

    @Test
    void concurrentDedupArtifactPinRegistryFencesGarbageCollectorUntilUploadCompletes() throws Exception {
        byte[] keyGen1 = deterministicKey(0x55);
        AtomicReference<StoragePolicy> activePolicy =
                new AtomicReference<>(paranoidV2Policy(WINDOW_BYTES));
        AtomicReference<PolicyIdentity> activeIdentity =
                new AtomicReference<>(new PolicyIdentity("paranoid-mode-v2", "2"));
        MutableKeyProvider keyProvider = new MutableKeyProvider();
        keyProvider.put(KEY_ID, 1, keyGen1);

        Harness harness = buildHarness(tempRoot, activePolicy, activeIdentity, keyProvider);
        FileSystemArtifactGarbageCollector gc =
                new FileSystemArtifactGarbageCollector(tempRoot, DedupArtifactPinRegistry.shared());

        byte[] payload = patternedWindow(WINDOW_BYTES, 63);
        StoredObject first = harness.orchestrator.store(
                uploadCommand("gc-bucket", "first.bin", payload.length),
                chunkedStream(payload, 16_384)).block();
        UUID firstManifestUuid = first.manifestId().value();

        CommittedManifestSnapshot snap = harness.cluster.manifestRepository()
                .findCommittedSnapshot(first.manifestId()).block();
        List<UUID> shardIds = snap.manifest().artifacts().stream()
                .map(a -> a.chunkId().value())
                .toList();
        assertEquals(6, shardIds.size());

        // Pin the shared shards (simulating an in-flight deduplicating upload after first.bin was unlinked)
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            try (DedupArtifactPinRegistry.PinHandle pin =
                         DedupArtifactPinRegistry.shared().pin(shardIds)) {
                CountDownLatch startGate = new CountDownLatch(1);
                List<Future<FileSystemArtifactGarbageCollector.ReclamationReport>> futures =
                        new ArrayList<>();
                for (int i = 0; i < 4; i++) {
                    futures.add(pool.submit(() -> {
                        startGate.await(5, TimeUnit.SECONDS);
                        return gc.reclaim(firstManifestUuid, Set.of());
                    }));
                }
                startGate.countDown();
                for (Future<FileSystemArtifactGarbageCollector.ReclamationReport> f : futures) {
                    FileSystemArtifactGarbageCollector.ReclamationReport report =
                            f.get(10, TimeUnit.SECONDS);
                    assertFalse(report.complete(),
                            "GC must defer reclaiming an obsolete manifest whose artifacts are pinned");
                    assertEquals(0, report.artifactsDeleted());
                }
                assertEquals(6L, countCommittedChunkFiles(tempRoot),
                        "All 6 deduplicated shards must survive concurrent GC passes while pinned");

                // Now complete the concurrent deduplicating upload while pinned
                StoredObject second = harness.orchestrator.store(
                        uploadCommand("gc-bucket", "second.bin", payload.length),
                        chunkedStream(payload, 16_384)).block();
                UUID secondManifestUuid = second.manifestId().value();

                // Close pin (happens automatically at end of try-with-resources; close early to verify)
                pin.close();

                // Reclaim first manifest while second manifest is live: obsolete manifest 1 is removed,
                // but the 6 shared shards MUST remain intact and readable for second.bin!
                FileSystemArtifactGarbageCollector.ReclamationReport afterCommit =
                        gc.reclaim(firstManifestUuid, Set.of(secondManifestUuid));
                assertTrue(afterCommit.complete());
                assertEquals(0, afterCommit.artifactsDeleted(),
                        "Shared shards referenced by second.bin must not be deleted");
                assertArrayEquals(payload, readAll(harness.orchestrator, second.manifestId()));

                // Finally, once second.bin is also deleted, GC reclaims all 6 shards + recipe entry
                FileSystemArtifactGarbageCollector.ReclamationReport finalReclaim =
                        gc.reclaim(secondManifestUuid, Set.of());
                assertTrue(finalReclaim.complete());
                assertEquals(6, finalReclaim.artifactsDeleted());
                assertEquals(0L, countCommittedChunkFiles(tempRoot));
            }
        } finally {
            pool.shutdownNow();
        }
    }

    // ── Test Harness Helpers ──

    private record Harness(
            FileSystemStorageCluster cluster,
            ReactiveStorageOrchestrator orchestrator) {
    }

    private Harness buildHarness(
            Path root,
            AtomicReference<StoragePolicy> policyRef,
            AtomicReference<PolicyIdentity> identityRef,
            KeyProvider keyProvider) {
        FileSystemStorageCluster cluster = new FileSystemStorageCluster(
                root, 1, FileSystemWriteFaultInjector.disabled());
        FileSystemChunkStorePort chunkStore = new FileSystemChunkStorePort(cluster);
        Path nodeRoot = root.resolve("nodes/node-001");
        FileSystemStorePort storePort = new FileSystemStorePort(
                nodeRoot.resolve("whole-objects"),
                nodeRoot.resolve("chunks"),
                FileSystemWriteFaultInjector.disabled(),
                NodeId.of("node-001"));
        DataProcessingPipelineFactory factory = new DataProcessingPipelineFactory(
                cluster.addressIndex(),
                new GzipCompressionStep(CompressionConfig.of(CompressionAlgorithm.GZIP, 6)),
                new NoOpEncryptionStep(),
                new NoOpErasureCodingStep(),
                storePort,
                keyProvider)
                .withChunkValidator(chunkStore);
        CompressionDecoderPort compDecoder = new CompositeCompressionDecoder();
        EncryptionDecoderPort encDecoder = new AesGcmEncryptionDecoder(keyProvider);
        BoundedEcReconstructionPort ecDecoder = new BoundedEcReconstructionAdapter(ecScheduler);

        StoragePolicyCatalog catalog = new StoragePolicyCatalog() {
            @Override
            public Mono<StoragePolicy> findById(String policyId) {
                return Mono.just(policyRef.get());
            }

            @Override
            public Mono<StoragePolicy> findBy(StorageClassId storageClassId) {
                return Mono.just(policyRef.get());
            }

            @Override
            public Mono<PolicyIdentity> findIdentityBy(StorageClassId storageClassId) {
                return Mono.just(identityRef.get());
            }

            @Override
            public Flux<StoragePolicy> findAll() {
                return Flux.just(policyRef.get());
            }
        };

        ReactiveStorageOrchestrator orchestrator = new ReactiveStorageOrchestrator(
                new CompleteUploadService(),
                catalog,
                new EffectivePolicyResolver(),
                new VirtualDeviceResolver(),
                new PersistencePlanner(),
                cluster.addressIndex(),
                chunkStore,
                cluster.storedObjectRepository(),
                cluster.manifestRepository(),
                WINDOW_BYTES,
                event -> Mono.empty(),
                factory,
                compDecoder,
                encDecoder,
                ecDecoder,
                ReadPipelineObserver.NO_OP)
                .withCryptKeyProvider(keyProvider);
        return new Harness(cluster, orchestrator);
    }

    private static StoragePolicy paranoidV1Policy() {
        return StoragePolicy.of(
                PARANOID_CLASS,
                Optional.empty(),
                Optional.of(CompressionConfig.of(CompressionAlgorithm.ZSTD, 3)),
                Optional.of(EncryptionPolicy.of(
                        EncryptionAlgorithm.ML_KEM_1024_AES_256_GCM,
                        Optional.of(KeyReference.of(KEY_ID)))),
                Optional.of(ErasureCodingConfig.of(4, 2)),
                ReplicationConfig.of(1));
    }

    private static StoragePolicy paranoidV2Policy(int windowSize) {
        return StoragePolicy.of(
                PARANOID_CLASS,
                Optional.of(DedupConfig.of(
                        DedupScope.GLOBAL_LEVEL,
                        FingerprintAlgorithm.SHA256,
                        windowSize,
                        ChunkAlignment.NONE)),
                Optional.of(CompressionConfig.of(CompressionAlgorithm.ZSTD, 3)),
                Optional.of(EncryptionPolicy.of(
                        EncryptionAlgorithm.ML_KEM_1024_AES_256_GCM,
                        Optional.of(KeyReference.of(KEY_ID)))),
                Optional.of(ErasureCodingConfig.of(4, 2)),
                ReplicationConfig.of(1));
    }

    private static CompleteUploadCommand uploadCommand(String bucket, String key, long size) {
        BucketRef bucketRef = BucketRef.of(BucketId.of(bucket), bucket);
        UploadRequestContext ctx = UploadRequestContext.of(
                ObjectKey.of(bucket, key),
                bucketRef,
                PARANOID_CLASS,
                ObjectContentDescriptor.of("application/octet-stream", size),
                ObjectMetadataDescriptor.empty(),
                EncryptionRequest.none(),
                Optional.empty());
        return new CompleteUploadCommand(ctx, UploadMode.SINGLE_OBJECT, Optional.empty());
    }

    private static Flux<DataBuffer> chunkedStream(byte[] payload, int sliceSize) {
        List<byte[]> slices = new ArrayList<>();
        for (int offset = 0; offset < payload.length; offset += sliceSize) {
            int end = Math.min(payload.length, offset + sliceSize);
            slices.add(Arrays.copyOfRange(payload, offset, end));
        }
        return Flux.fromIterable(slices).map( slice -> BUFFERS.wrap(slice.clone()));
    }

    private static byte[] readAll(ReactiveStorageOrchestrator orchestrator, ManifestId manifestId) {
        List<byte[]> chunks = orchestrator.read(manifestId).collectList().block();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] chunk : chunks) {
            out.writeBytes(chunk);
        }
        return out.toByteArray();
    }

    private static long countCommittedChunkFiles(Path root) throws IOException {
        Path chunksDir = root.resolve("nodes/node-001/chunks");
        if (!Files.isDirectory(chunksDir)) {
            return 0L;
        }
        try (Stream<Path> files = Files.list(chunksDir)) {
            return files
                    .filter(Files::isRegularFile)
                    .filter(p -> !p.getFileName().toString().endsWith(".sha256"))
                    .filter(p -> !p.getFileName().toString().endsWith(".tmp"))
                    .count();
        }
    }

    private static byte[] patternedWindow(int length, int seed) {
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++) {
            bytes[i] = (byte) ((i * 31 + seed + (i >>> 7)) & 0xFF);
        }
        return bytes;
    }

    private static byte[] deterministicKey(int fill) {
        byte[] key = new byte[32];
        for (int i = 0; i < key.length; i++) {
            key[i] = (byte) ((fill + i * 13) & 0xFF);
        }
        return key;
    }

    private static byte[] concat(byte[] a, byte[] b) {
        byte[] res = Arrays.copyOf(a, a.length + b.length);
        System.arraycopy(b, 0, res, a.length, b.length);
        return res;
    }

    private static PolicyDecision enabled(StepId step) {
        return PolicyDecision.of(
                step,
                PolicyDecisionStatus.ENABLED,
                PolicyDecisionReason.of("ENABLED", "enabled"));
    }

    private static PolicyDecision disabled(StepId step) {
        return PolicyDecision.of(
                step,
                PolicyDecisionStatus.DISABLED,
                PolicyDecisionReason.of("DISABLED", "disabled"));
    }

    private static List<StorageArtifactReferenceDescriptor> buildSyntheticEcStripe(
            int k, int m, long stripeLogicalLength) {
        List<StorageArtifactReferenceDescriptor> list = new ArrayList<>(k + m);
        ContentHash checksum = ContentHash.of(ChecksumAlgorithm.SHA256, "e".repeat(64));
        Fingerprint fp = Fingerprint.of(FingerprintAlgorithm.SHA256, "e".repeat(64));
        for (int shard = 0; shard < k + m; shard++) {
            boolean parity = shard >= k;
            long orig = parity
                    ? 0L
                    : Math.max(0L, Math.min(
                            EcShardLayout.SHARD_SIZE_BYTES,
                            stripeLogicalLength - (long) shard * EcShardLayout.SHARD_SIZE_BYTES));
            list.add(new StorageArtifactReferenceDescriptor(
                    parity ? StorageArtifactKind.EC_PARITY_SHARD : StorageArtifactKind.EC_DATA_SHARD,
                    ChunkId.generate(),
                    fp,
                    orig,
                    EcShardLayout.SHARD_SIZE_BYTES,
                    List.of(),
                    checksum,
                    List.of(NodeId.of("node-001")),
                    Optional.of(new EcShardLayout(0L, shard, k, m, parity, stripeLogicalLength))));
        }
        return list;
    }

    private static ObjectManifest buildSyntheticManifest(
            List<PolicyDecision> decisions,
            long objectLogicalSize,
            List<StorageArtifactReferenceDescriptor> artifacts) {
        BucketRef bucketRef = BucketRef.of(BucketId.of("b"), "b");
        EffectiveStoragePolicy eff = new EffectivePolicyResolver().resolve(
                paranoidV1Policy(), uploadCommand("b", "k", objectLogicalSize).context());
        VirtualDevice device = new VirtualDevice.BucketDevice(bucketRef, eff);
        UploadCompletionTrace uploadTrace = new UploadCompletionTrace(
                UploadMode.SINGLE_OBJECT,
                Optional.empty(),
                ContentHash.of(ChecksumAlgorithm.SHA256, "0".repeat(64)),
                true,
                objectLogicalSize,
                true,
                Optional.empty());
        return new ObjectManifest(
                ManifestId.generate(),
                ObjectId.of("b/k"),
                VersionId.of(UUID.randomUUID().toString()),
                PARANOID_CLASS,
                device,
                device.configurationHash(),
                uploadTrace,
                decisions,
                artifacts.size(),
                objectLogicalSize,
                artifacts.stream().mapToLong(StorageArtifactReferenceDescriptor::storedSize).sum(),
                artifacts);
    }

    private static final class MutableKeyProvider implements KeyProvider {
        private final Map<String, Map<Integer, byte[]>> store = new HashMap<>();

        synchronized void put(String keyId, int generation, byte[] keyBytes) {
            Map<Integer, byte[]> existing = new HashMap<>(store.getOrDefault(keyId, Map.of()));
            existing.put(generation, keyBytes.clone());
            store.put(keyId, Map.copyOf(existing));
        }

        @Override
        public synchronized com.example.magrathea.storageengine.application.port.ResolvedKey resolveCurrent(
                String keyId) {
            return new AesGcmKeyProvider(Map.copyOf(store)).resolveCurrent(keyId);
        }

        @Override
        public synchronized Optional<com.example.magrathea.storageengine.application.port.ResolvedKey> resolve(
                String keyId, int generation) {
            return new AesGcmKeyProvider(Map.copyOf(store)).resolve(keyId, generation);
        }
    }
}
