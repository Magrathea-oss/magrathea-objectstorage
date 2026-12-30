package com.example.magrathea.s3api.cucumber.transformpreflight;

import com.example.magrathea.storageengine.application.pipeline.DataProcessingPipeline;
import com.example.magrathea.storageengine.application.pipeline.DataProcessingPipelinePort;
import com.example.magrathea.storageengine.application.pipeline.DataProcessingStep;
import com.example.magrathea.storageengine.application.pipeline.ReadPipelineObserver;
import com.example.magrathea.storageengine.application.pipeline.TransformBoundaryEvidence;
import com.example.magrathea.storageengine.application.port.CommittedManifestSnapshot;
import com.example.magrathea.storageengine.application.port.EncryptionDescriptor;
import com.example.magrathea.storageengine.application.port.FramedCompressionDescriptor;
import com.example.magrathea.storageengine.application.port.KeyProvider;
import com.example.magrathea.storageengine.application.port.PolicyIdentity;
import com.example.magrathea.storageengine.application.port.StoragePolicyCatalog;
import com.example.magrathea.storageengine.application.service.ManifestTransformPlanValidator;
import com.example.magrathea.storageengine.application.service.ManifestTransformPlanValidator.TransformPlanContradictionException;
import com.example.magrathea.storageengine.application.service.ReactiveStorageOrchestrator;
import com.example.magrathea.storageengine.domain.aggregate.StoredObject;
import com.example.magrathea.storageengine.domain.pipeline.StepSpec;
import com.example.magrathea.storageengine.domain.service.CompleteUploadService;
import com.example.magrathea.storageengine.domain.service.EffectivePolicyResolver;
import com.example.magrathea.storageengine.domain.service.PersistencePlanner;
import com.example.magrathea.storageengine.domain.service.VirtualDeviceResolver;
import com.example.magrathea.storageengine.domain.valueobject.BucketId;
import com.example.magrathea.storageengine.domain.valueobject.BucketRef;
import com.example.magrathea.storageengine.domain.valueobject.CompleteUploadCommand;
import com.example.magrathea.storageengine.domain.valueobject.CompressionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.CompressionConfig;
import com.example.magrathea.storageengine.domain.valueobject.EffectiveStoragePolicy;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionPolicy;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionRequest;
import com.example.magrathea.storageengine.domain.valueobject.ErasureCodingConfig;
import com.example.magrathea.storageengine.domain.valueobject.KeyReference;
import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import com.example.magrathea.storageengine.domain.valueobject.ObjectContentDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.ObjectKey;
import com.example.magrathea.storageengine.domain.valueobject.ObjectMetadataDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.ReplicationConfig;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactKind;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactReferenceDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.StorageClassId;
import com.example.magrathea.storageengine.domain.valueobject.StoragePolicy;
import com.example.magrathea.storageengine.domain.valueobject.UploadMode;
import com.example.magrathea.storageengine.domain.valueobject.UploadRequestContext;
import com.example.magrathea.storageengine.infrastructure.filesystem.AesGcmKeyProvider;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemChunkStorePort;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemStorageCluster;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemWriteFaultInjector;
import com.example.magrathea.storageengine.infrastructure.pipeline.AesGcmEncryptionDecoder;
import com.example.magrathea.storageengine.infrastructure.pipeline.BoundedEcReconstructionAdapter;
import com.example.magrathea.storageengine.infrastructure.pipeline.CompositeCompressionDecoder;
import com.example.magrathea.storageengine.infrastructure.pipeline.DataProcessingPipelineFactory;
import com.example.magrathea.storageengine.infrastructure.pipeline.FileSystemStorePort;
import com.example.magrathea.storageengine.infrastructure.pipeline.GzipCompressionStep;
import com.example.magrathea.storageengine.infrastructure.pipeline.NoOpCompressionStep;
import com.example.magrathea.storageengine.infrastructure.pipeline.NoOpEncryptionStep;
import com.example.magrathea.storageengine.infrastructure.pipeline.NoOpErasureCodingStep;
import io.cucumber.java.After;
import io.cucumber.java.en.And;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Component-spec glue for {@code REQ-PERF-041} preflight admission across all 8 storage-policy
 * transform modes ({@code PLAIN}..{@code PARANOID_MODE}).
 */
public final class TransformPerformancePreflightSteps {

    private static final String KEY_ID = "crypt-key-001";
    private static final byte[] KEY_BYTES =
        Base64.getDecoder().decode("pr/JDVrarIbAEz6R1w6n7cM17IuL0J8C5VQaFFIF0LI=");
    private static final DefaultDataBufferFactory BUFFER_FACTORY = new DefaultDataBufferFactory();
    private static final String PLAINTEXT_MARKER = "MAGRATHEA-PERF-041-PREFLIGHT-PLAINTEXT-MARKER";

    private Path tempRoot;
    private Scheduler ecScheduler;

    private String modeName;
    private String declaredForwardChain;
    private StoragePolicy modePolicy;
    private byte[] fixtureBytes;
    private String expectedEtag;
    private ManifestId committedManifestId;
    private byte[] immediateReadBytes;
    private byte[] restartReadBytes;
    private CommittedManifestSnapshot committedSnapshot;

    @After
    public void cleanup() throws IOException {
        if (ecScheduler != null) {
            ecScheduler.dispose();
            ecScheduler = null;
        }
        deleteRecursively(tempRoot);
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void selectValidationMode(String validationMode, String requirementId) {
        assertEquals("component-spec", validationMode);
        assertEquals("REQ-PERF-041", requirementId);
    }

    @And("candidate mode {string} declares forward chain {string}")
    public void candidateModeDeclaresForwardChain(String mode, String forwardChain) throws IOException {
        this.modeName = mode;
        this.declaredForwardChain = forwardChain;
        this.tempRoot = Files.createTempDirectory("magrathea-perf-041-preflight-" + mode + "-");
        this.modePolicy = buildPolicyForChain(mode, forwardChain);

        BucketRef bucketRef = BucketRef.of(BucketId.of("preflight-bucket"), "preflight-bucket");
        EffectiveStoragePolicy effective = new EffectivePolicyResolver().resolve(
            modePolicy,
            UploadRequestContext.of(
                ObjectKey.of("preflight-bucket", "fixture.bin"),
                bucketRef,
                modePolicy.id(),
                ObjectContentDescriptor.of("application/octet-stream", 131_072L),
                ObjectMetadataDescriptor.empty(),
                EncryptionRequest.none(),
                Optional.empty()));
        assertEquals(
            forwardChain,
            ManifestTransformPlanValidator.planFor(effective).forwardChainCsv(),
            "Mode " + mode + " effective forward chain must equal declared " + forwardChain);
    }

    @When("the preflight writes and reads deterministic transform fixtures through production composition")
    public void preflightWritesAndReadsThroughProductionComposition() {
        fixtureBytes = deterministicCompressibleFixture(131_072);
        expectedEtag = md5Hex(fixtureBytes);

        ReactiveStorageOrchestrator writer = buildOrchestrator(tempRoot, modePolicy, null);
        StoredObject stored = writer.store(
            command("preflight-bucket", "preflight/" + modeName + ".bin", fixtureBytes.length, modePolicy.id()),
            Flux.just(BUFFER_FACTORY.wrap(fixtureBytes))).block(Duration.ofSeconds(30));
        assertNotNull(stored);
        committedManifestId = stored.manifestId();
        immediateReadBytes = joinBytes(writer.read(committedManifestId)
            .collectList().block(Duration.ofSeconds(20)));

        // Simulated restart against the same filesystem root with an empty policy catalog
        // proves the committed manifest inverse plan is self-sufficient.
        FileSystemStorageCluster restartedCluster = new FileSystemStorageCluster(
            tempRoot, 1, FileSystemWriteFaultInjector.disabled());
        committedSnapshot = restartedCluster.manifestRepository()
            .findCommittedSnapshot(committedManifestId).block(Duration.ofSeconds(10));
        assertNotNull(committedSnapshot);
        ManifestTransformPlanValidator.validateSnapshot(committedSnapshot, null);

        ReactiveStorageOrchestrator restartedReader = buildOrchestrator(
            tempRoot, StoragePolicy.minimal(StorageClassId.STANDARD), null);
        restartReadBytes = joinBytes(restartedReader.read(committedManifestId)
            .collectList().block(Duration.ofSeconds(20)));
    }

    @Then("exact logical bytes, plaintext length, ETag, manifest plan, final checksums, and restart readback agree")
    public void verifyLogicalBytesPlaintextLengthEtagManifestAndRestartReadback() throws IOException {
        assertEquals(fixtureBytes.length, immediateReadBytes.length);
        assertArrayEquals(fixtureBytes, immediateReadBytes);
        assertArrayEquals(fixtureBytes, restartReadBytes);
        assertEquals(expectedEtag, md5Hex(restartReadBytes));
        assertEquals(fixtureBytes.length, committedSnapshot.manifest().uploadTrace().totalObjectSize());

        for (StorageArtifactReferenceDescriptor art : committedSnapshot.manifest().artifacts()) {
            Path artifactFile = artifactPath(tempRoot, art);
            Path sidecarFile = artifactFile.resolveSibling(artifactFile.getFileName() + ".sha256");
            assertTrue(Files.isRegularFile(artifactFile), "Missing artifact file " + artifactFile);
            assertTrue(Files.isRegularFile(sidecarFile), "Missing sidecar " + sidecarFile);
            String diskSha256 = sha256Hex(Files.readAllBytes(artifactFile));
            assertEquals(diskSha256, art.finalChecksum().value());
            assertEquals(diskSha256, Files.readString(sidecarFile, StandardCharsets.UTF_8).trim());
        }
    }

    @And("physical evidence {string} exists before the mode receives a timed phase")
    public void verifyPhysicalEvidenceForMode(String requiredEvidence) throws IOException {
        assertNotNull(requiredEvidence);
        List<StorageArtifactReferenceDescriptor> arts = committedSnapshot.manifest().artifacts();
        boolean hasCompress = declaredForwardChain.contains("COMPRESS");
        boolean hasCrypt = declaredForwardChain.contains("CRYPT");
        boolean hasEc = declaredForwardChain.contains("ERASURE_CODING");

        if ("NONE".equals(declaredForwardChain)) {
            assertEquals(1, arts.size());
            assertEquals(StorageArtifactKind.WHOLE_OBJECT, arts.getFirst().artifactKind());
            assertTrue(committedSnapshot.compressionDescriptor().isEmpty());
            assertTrue(committedSnapshot.encryptionDescriptor().isEmpty());
            return;
        }
        if (hasCompress) {
            FramedCompressionDescriptor comp = committedSnapshot.compressionDescriptor().orElseThrow();
            assertEquals(CompressionAlgorithm.GZIP, comp.algorithm());
            assertEquals(fixtureBytes.length, comp.decodedLength());
            assertTrue(comp.encodedLength() < comp.decodedLength(),
                "Compressible fixture must exhibit measured compression ratio < 1.0");
        }
        if (hasCrypt) {
            EncryptionDescriptor enc = committedSnapshot.encryptionDescriptor().orElseThrow();
            String expectedAlg = "PARANOID_MODE".equalsIgnoreCase(modeName)
                ? "ML_KEM_1024_AES_256_GCM"
                : "AES_GCM";
            assertEquals(expectedAlg, enc.algorithm());
            assertEquals(KEY_ID, enc.keyId());
            assertTrue(enc.encodedLength() > enc.decodedLength());
            byte[] markerBytes = PLAINTEXT_MARKER.getBytes(StandardCharsets.UTF_8);
            for (StorageArtifactReferenceDescriptor art : arts) {
                byte[] diskBytes = Files.readAllBytes(artifactPath(tempRoot, art));
                assertFalse(containsSubsequence(diskBytes, markerBytes),
                    "Stored encrypted artifact must never contain plaintext marker bytes");
            }
        }
        if (hasEc) {
            assertEquals(6, arts.size());
            assertEquals(4L, arts.stream().filter(a -> a.artifactKind() == StorageArtifactKind.EC_DATA_SHARD).count());
            assertEquals(2L, arts.stream().filter(a -> a.artifactKind() == StorageArtifactKind.EC_PARITY_SHARD).count());
        }
    }

    @And("an enabled COMPRESS or CRYPT step with unchanged pass-through evidence aborts the run rather than publishing performance numbers")
    public void verifyPassThroughCompressOrCryptAbortsPreflight() throws IOException {
        boolean hasCompress = declaredForwardChain.contains("COMPRESS");
        boolean hasCrypt = declaredForwardChain.contains("CRYPT");
        StoragePolicy probePolicy = (hasCompress || hasCrypt)
            ? modePolicy
            : StoragePolicy.of(StorageClassId.of("PROBE_COMP"), Optional.empty(),
                Optional.of(CompressionConfig.of(CompressionAlgorithm.GZIP, 6)),
                Optional.empty(), Optional.empty(), ReplicationConfig.of(1));

        Path probeRoot = Files.createTempDirectory(tempRoot, "abort-passthrough-");
        FileSystemStorageCluster probeCluster = new FileSystemStorageCluster(
            probeRoot, 1, FileSystemWriteFaultInjector.disabled());
        Path nodeRoot = probeRoot.resolve("nodes/node-001");
        FileSystemStorePort storePort = new FileSystemStorePort(
            nodeRoot.resolve("whole-objects"), nodeRoot.resolve("chunks"), probeCluster.faultInjector());

        DataProcessingPipelinePort sabotagedPort = spec -> {
            List<DataProcessingStep> steps = new ArrayList<>();
            for (StepSpec s : spec.steps()) {
                if (s instanceof StepSpec.Compress) {
                    steps.add(new NoOpCompressionStep());
                } else if (s instanceof StepSpec.Encrypt) {
                    steps.add(new NoOpEncryptionStep());
                } else if (s instanceof StepSpec.EC) {
                    steps.add(new NoOpErasureCodingStep());
                }
            }
            return new DataProcessingPipeline(steps, storePort, TransformBoundaryEvidence::new);
        };
        ReactiveStorageOrchestrator sabotaged = buildOrchestrator(probeRoot, probePolicy, sabotagedPort);
        RuntimeException thrown = assertThrows(RuntimeException.class, () ->
            sabotaged.store(
                command("probe-bucket", "probe.bin", fixtureBytes.length, probePolicy.id()),
                Flux.just(BUFFER_FACTORY.wrap(fixtureBytes))).block(Duration.ofSeconds(15)));
        Throwable root = Exceptions.unwrap(thrown);
        assertInstanceOf(TransformPlanContradictionException.class, root);
        assertEquals("ENABLED_TRANSFORM_NOT_APPLIED",
            ((TransformPlanContradictionException) root).reasonCode());
    }

    @And("an enabled EC step without policy-derived data and parity shard files aborts the run rather than publishing performance numbers")
    public void verifyMissingEcShardsAbortsPreflight() throws IOException {
        StoragePolicy ecProbePolicy = declaredForwardChain.contains("ERASURE_CODING")
            ? StoragePolicy.of(StorageClassId.of("PROBE_EC"), Optional.empty(),
                Optional.empty(), Optional.empty(),
                Optional.of(ErasureCodingConfig.of(4, 2)), ReplicationConfig.of(1))
            : StoragePolicy.of(StorageClassId.of("PROBE_EC"), Optional.empty(),
                Optional.empty(), Optional.empty(),
                Optional.of(ErasureCodingConfig.of(4, 2)), ReplicationConfig.of(1));

        Path probeRoot = Files.createTempDirectory(tempRoot, "abort-ec-");
        FileSystemStorageCluster probeCluster = new FileSystemStorageCluster(
            probeRoot, 1, FileSystemWriteFaultInjector.disabled());
        Path nodeRoot = probeRoot.resolve("nodes/node-001");
        FileSystemStorePort storePort = new FileSystemStorePort(
            nodeRoot.resolve("whole-objects"), nodeRoot.resolve("chunks"), probeCluster.faultInjector());

        DataProcessingPipelinePort noOpEcPort = spec -> new DataProcessingPipeline(
            List.of(new NoOpErasureCodingStep()), storePort, TransformBoundaryEvidence::new);
        ReactiveStorageOrchestrator sabotagedEc = buildOrchestrator(probeRoot, ecProbePolicy, noOpEcPort);
        RuntimeException thrown = assertThrows(RuntimeException.class, () ->
            sabotagedEc.store(
                command("probe-ec", "ec.bin", fixtureBytes.length, ecProbePolicy.id()),
                Flux.just(BUFFER_FACTORY.wrap(fixtureBytes))).block(Duration.ofSeconds(15)));
        Throwable root = Exceptions.unwrap(thrown);
        assertInstanceOf(TransformPlanContradictionException.class, root);
        assertEquals("ENABLED_TRANSFORM_NOT_APPLIED",
            ((TransformPlanContradictionException) root).reasonCode());
    }

    // ── Helpers ─────────────────────────────────────────────────────────────────

    private static StoragePolicy buildPolicyForChain(String mode, String forwardChain) {
        Optional<CompressionConfig> comp = forwardChain.contains("COMPRESS")
            ? Optional.of(CompressionConfig.of(CompressionAlgorithm.GZIP, 6))
            : Optional.empty();
        Optional<EncryptionPolicy> crypt = forwardChain.contains("CRYPT")
            ? Optional.of(EncryptionPolicy.of(
                "PARANOID_MODE".equalsIgnoreCase(mode)
                    ? EncryptionAlgorithm.ML_KEM_1024_AES_256_GCM
                    : EncryptionAlgorithm.AES_GCM,
                Optional.of(KeyReference.of(KEY_ID))))
            : Optional.empty();
        Optional<ErasureCodingConfig> ec = forwardChain.contains("ERASURE_CODING")
            ? Optional.of(ErasureCodingConfig.of(4, 2))
            : Optional.empty();
        return StoragePolicy.of(
            StorageClassId.of(mode), Optional.empty(), comp, crypt, ec, ReplicationConfig.of(1));
    }

    private ReactiveStorageOrchestrator buildOrchestrator(
            Path root, StoragePolicy policy, DataProcessingPipelinePort customPort) {
        if (ecScheduler == null || ecScheduler.isDisposed()) {
            ecScheduler = Schedulers.newBoundedElastic(2, 16, "perf-041-preflight-ec");
        }
        KeyProvider kp = new AesGcmKeyProvider(Map.of(KEY_ID, Map.of(1, KEY_BYTES)));
        FileSystemStorageCluster cluster = new FileSystemStorageCluster(
            root, 1, FileSystemWriteFaultInjector.disabled());
        Path nodeRoot = root.resolve("nodes/node-001");
        FileSystemStorePort storePort = new FileSystemStorePort(
            nodeRoot.resolve("whole-objects"), nodeRoot.resolve("chunks"), cluster.faultInjector());
        FileSystemChunkStorePort chunkStore = new FileSystemChunkStorePort(cluster);
        DataProcessingPipelinePort pipelinePort = customPort != null
            ? customPort
            : new DataProcessingPipelineFactory(
                cluster.addressIndex(),
                new GzipCompressionStep(CompressionConfig.of(CompressionAlgorithm.GZIP, 6)),
                new NoOpEncryptionStep(),
                new NoOpErasureCodingStep(),
                storePort,
                kp).withChunkValidator(chunkStore);
        StoragePolicyCatalog catalog = new StoragePolicyCatalog() {
            @Override
            public Mono<StoragePolicy> findById(String id) { return Mono.just(policy); }
            @Override
            public Mono<StoragePolicy> findBy(StorageClassId id) { return Mono.just(policy); }
            @Override
            public Mono<PolicyIdentity> findIdentityBy(StorageClassId id) {
                return Mono.just(PolicyIdentity.of(policy.id().value().toLowerCase() + "-v1", "1"));
            }
            @Override
            public Flux<StoragePolicy> findAll() { return Flux.just(policy); }
        };
        return new ReactiveStorageOrchestrator(
            new CompleteUploadService(),
            catalog,
            new EffectivePolicyResolver(),
            new VirtualDeviceResolver(),
            new PersistencePlanner(),
            cluster.addressIndex(),
            chunkStore,
            cluster.storedObjectRepository(),
            cluster.manifestRepository(),
            65_536,
            event -> Mono.empty(),
            pipelinePort,
            new CompositeCompressionDecoder(),
            new AesGcmEncryptionDecoder(kp),
            new BoundedEcReconstructionAdapter(ecScheduler),
            ReadPipelineObserver.NO_OP).withCryptKeyProvider(kp);
    }

    private static Path artifactPath(Path root, StorageArtifactReferenceDescriptor art) {
        String subdir = art.artifactKind() == StorageArtifactKind.WHOLE_OBJECT ? "whole-objects" : "chunks";
        return root.resolve("nodes/node-001").resolve(subdir).resolve(art.chunkId().value().toString());
    }

    private static CompleteUploadCommand command(
            String bucket, String key, long size, StorageClassId sc) {
        BucketRef ref = BucketRef.of(BucketId.of(bucket), bucket);
        UploadRequestContext ctx = UploadRequestContext.of(
            ObjectKey.of(bucket, key), ref, sc,
            ObjectContentDescriptor.of("application/octet-stream", size),
            ObjectMetadataDescriptor.empty(), EncryptionRequest.none(), Optional.empty());
        return new CompleteUploadCommand(ctx, UploadMode.SINGLE_OBJECT, Optional.empty());
    }

    private static byte[] deterministicCompressibleFixture(int length) {
        byte[] marker = PLAINTEXT_MARKER.getBytes(StandardCharsets.UTF_8);
        byte[] out = new byte[length];
        for (int i = 0; i < length; i++) {
            out[i] = marker[i % marker.length];
        }
        return out;
    }

    private static boolean containsSubsequence(byte[] haystack, byte[] needle) {
        outer:
        for (int i = 0; i <= haystack.length - needle.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return true;
        }
        return false;
    }

    private static byte[] joinBytes(List<byte[]> parts) {
        assertNotNull(parts);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] p : parts) {
            out.writeBytes(p);
        }
        return out.toByteArray();
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String md5Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (root == null || !Files.exists(root)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(root)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        }
    }
}
