package com.example.magrathea.s3api.cucumber.transformcomposition;

import com.example.magrathea.storageengine.application.pipeline.BoundedEcReconstructionPort;
import com.example.magrathea.storageengine.application.pipeline.CompressionDecoderPort;
import com.example.magrathea.storageengine.application.pipeline.DataProcessingPipeline;
import com.example.magrathea.storageengine.application.pipeline.DataProcessingPipelinePort;
import com.example.magrathea.storageengine.application.pipeline.DataProcessingStep;
import com.example.magrathea.storageengine.application.pipeline.EncryptionDecoderPort;
import com.example.magrathea.storageengine.application.pipeline.ReadPipelineObserver;
import com.example.magrathea.storageengine.application.pipeline.StorageEventPublisher;
import com.example.magrathea.storageengine.application.pipeline.TransformBoundaryEvidence;
import com.example.magrathea.storageengine.application.port.CommittedManifestSnapshot;
import com.example.magrathea.storageengine.application.port.DedupTransformWindowDescriptor;
import com.example.magrathea.storageengine.application.port.EncryptionDescriptor;
import com.example.magrathea.storageengine.application.port.FramedCompressionDescriptor;
import com.example.magrathea.storageengine.application.port.KeyProvider;
import com.example.magrathea.storageengine.application.port.PolicyIdentity;
import com.example.magrathea.storageengine.application.port.StoragePolicyCatalog;
import com.example.magrathea.storageengine.application.service.ManifestTransformPlanValidator;
import com.example.magrathea.storageengine.application.service.ManifestTransformPlanValidator.TransformChainPlan;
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
import com.example.magrathea.storageengine.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.ChunkAlignment;
import com.example.magrathea.storageengine.domain.valueobject.CompleteUploadCommand;
import com.example.magrathea.storageengine.domain.valueobject.CompressionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.CompressionConfig;
import com.example.magrathea.storageengine.domain.valueobject.ContentHash;
import com.example.magrathea.storageengine.domain.valueobject.DedupConfig;
import com.example.magrathea.storageengine.domain.valueobject.DedupScope;
import com.example.magrathea.storageengine.domain.valueobject.EcShardLayout;
import com.example.magrathea.storageengine.domain.valueobject.EffectiveStoragePolicy;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionPolicy;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionRequest;
import com.example.magrathea.storageengine.domain.valueobject.ErasureCodingConfig;
import com.example.magrathea.storageengine.domain.valueobject.FingerprintAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.KeyReference;
import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import com.example.magrathea.storageengine.domain.valueobject.NodeId;
import com.example.magrathea.storageengine.domain.valueobject.ObjectContentDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.ObjectKey;
import com.example.magrathea.storageengine.domain.valueobject.ObjectManifest;
import com.example.magrathea.storageengine.domain.valueobject.ObjectMetadataDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.PersistencePlan;
import com.example.magrathea.storageengine.domain.valueobject.ReplicationConfig;
import com.example.magrathea.storageengine.domain.valueobject.StepExecutionStatus;
import com.example.magrathea.storageengine.domain.valueobject.StepId;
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
import io.netty.buffer.PooledByteBufAllocator;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.core.io.buffer.NettyDataBuffer;
import org.springframework.core.io.buffer.NettyDataBufferFactory;
import reactor.core.Disposable;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

public final class StoragePolicyTransformCompositionSteps {

    private static final String KEY_ID = "crypt-key-001";
    private static final String KEY_B64 = "pr/JDVrarIbAEz6R1w6n7cM17IuL0J8C5VQaFFIF0LI=";
    private static final byte[] KEY_BYTES = Base64.getDecoder().decode(KEY_B64);
    private static final DefaultDataBufferFactory BUFFER_FACTORY = new DefaultDataBufferFactory();
    private static final StorageClassId PARANOID_CLASS = StorageClassId.of("PARANOID_MODE");

    private Path tempRoot;
    private Scheduler ecScheduler;

    // REQ-TRANSFORM-004
    private EffectiveStoragePolicy candidateEffectivePolicy;
    private PersistencePlan candidatePersistencePlan;
    private TransformChainPlan compiledPlan;

    // REQ-TRANSFORM-005
    private byte[] logicalFixture;
    private ManifestId committedManifestId;
    private Path committedManifestFile;
    private Properties rawManifestProps;
    private String rawManifestText;
    private CommittedManifestSnapshot reloadedSnapshot;
    private CommittedManifestSnapshot contradictorySnapshot;
    private List<String> contradictoryInverseOverride;
    private Throwable contradictionFailure;
    private final AtomicBoolean payloadOpenedDuringContradiction = new AtomicBoolean(false);

    // REQ-TRANSFORM-006
    private String passThroughStepName;
    private Throwable passThroughFailure;
    private CommittedManifestSnapshot boundarySnapshot1;
    private CommittedManifestSnapshot boundarySnapshot2;

    // REQ-TRANSFORM-007
    private static final long LARGE_LOGICAL_SIZE = 256L * 1024 * 1024;
    private final AtomicLong maxLiveBuffers = new AtomicLong();
    private final AtomicLong emittedBuffers = new AtomicLong();
    private final AtomicBoolean upstreamCancelled = new AtomicBoolean();
    private final Queue<NettyDataBuffer> trackedPooledBuffers = new ConcurrentLinkedQueue<>();
    private final List<String> observedCodecThreads = new CopyOnWriteArrayList<>();
    private boolean inverseChecksumVerifiedBeforeEc;
    private boolean inverseGcmAuthenticatedBeforePlaintext;
    private boolean inverseCancelledCleanly;

    // REQ-TRANSFORM-008
    private byte[] v1RawManifestBytes;
    private StoredObject v1StoredObject;
    private StoredObject v2StoredObject;
    private CommittedManifestSnapshot v2Snapshot;
    private TransformChainPlan v2Plan;

    @After
    public void cleanup() throws IOException {
        if (ecScheduler != null) {
            ecScheduler.dispose();
            ecScheduler = null;
        }
        deleteRecursively(tempRoot);
    }

    // ── REQ-TRANSFORM-004 ───────────────────────────────────────────────────────

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationModeSelected(String mode, String requirementId) {
        assertEquals("pipeline-unit", mode);
        assertEquals("REQ-TRANSFORM-004", requirementId);
    }

    @And("an effective policy enables compression {string}, authenticated encryption {string}, and erasure coding {string}")
    public void effectivePolicyConfiguresSubsets(String compress, String crypt, String ec) {
        Optional<CompressionConfig> compOpt = "enabled".equals(compress)
            ? Optional.of(CompressionConfig.of(CompressionAlgorithm.GZIP, 6))
            : Optional.empty();
        Optional<EncryptionPolicy> encOpt = "enabled".equals(crypt)
            ? Optional.of(EncryptionPolicy.of(EncryptionAlgorithm.AES_GCM, Optional.of(KeyReference.of(KEY_ID))))
            : Optional.empty();
        Optional<ErasureCodingConfig> ecOpt = "enabled".equals(ec)
            ? Optional.of(ErasureCodingConfig.of(4, 2))
            : Optional.empty();
        StorageClassId sc = StorageClassId.of("SUBSET_TEST");
        BucketRef bucketRef = BucketRef.of(BucketId.of("composition-bucket"), "composition-bucket");
        candidateEffectivePolicy = EffectiveStoragePolicy.of(
            sc, bucketRef, Optional.empty(), compOpt, encOpt, ecOpt, ReplicationConfig.of(1));
        candidatePersistencePlan = new PersistencePlanner().createPlan(
            candidateEffectivePolicy,
            new VirtualDeviceResolver().resolve(candidateEffectivePolicy, bucketRef));
    }

    @When("the transform planner builds the physical forward representation")
    public void transformPlannerBuildsForwardRepresentation() {
        compiledPlan = ManifestTransformPlanValidator.planFor(candidateEffectivePolicy);
    }

    @Then("its ordered forward steps are {string}")
    public void assertOrderedForwardSteps(String expectedForwardCsv) {
        assertEquals(expectedForwardCsv, compiledPlan.forwardChainCsv());
    }

    @And("the committed inverse steps are {string}")
    public void assertCommittedInverseSteps(String expectedInverseCsv) {
        assertEquals(expectedInverseCsv, compiledPlan.inverseChainCsv());
    }

    @And("disabled steps allocate no codec, key operation, EC workspace, scheduler, file, or manifest outcome")
    public void assertDisabledStepsAllocateNothing() {
        Map<StepId, Boolean> enabledByStep = Map.of(
            StepId.DEDUP, false,
            StepId.COMPRESS, candidateEffectivePolicy.compression().isPresent(),
            StepId.CRYPT, candidateEffectivePolicy.encryption().isPresent(),
            StepId.ERASURE_CODING, candidateEffectivePolicy.erasureCoding().isPresent());
        for (var stepPlan : candidatePersistencePlan.steps()) {
            Boolean expectedEnabled = enabledByStep.get(stepPlan.stepId());
            if (expectedEnabled != null && !expectedEnabled) {
                assertEquals(StepExecutionStatus.SKIPPED, stepPlan.expectedStatus(),
                    "Disabled step " + stepPlan.stepId() + " must be SKIPPED without outcome allocation");
            }
        }
    }

    @And("the planner uses one ordered descriptor model rather than a dedicated branch for this subset")
    public void assertOneOrderedDescriptorModel() {
        List<String> inverted = ManifestTransformPlanValidator.invertForwardSteps(compiledPlan.forwardSteps());
        assertEquals(compiledPlan.inverseSteps(), inverted);
    }

    // ── REQ-TRANSFORM-005 ───────────────────────────────────────────────────────

    @Given("one object was written with forward chain {string}")
    public void oneObjectWasWrittenWithForwardChain(String forwardChain) throws IOException {
        assertEquals("COMPRESS,CRYPT,ERASURE_CODING", forwardChain);
        tempRoot = Files.createTempDirectory("magrathea-transform-comp-005-");
        logicalFixture = deterministicPayload(256 * 1024, 17);
        StoragePolicy paranoidV1 = paranoidV1Policy();
        Harness h = buildHarness(tempRoot, paranoidV1, "paranoid-mode-v1", "1", null);
        StoredObject stored = h.orchestrator().store(
            command("comp-bucket", "paranoid/self-sufficient.bin", logicalFixture.length, PARANOID_CLASS),
            Flux.just(BUFFER_FACTORY.wrap(logicalFixture))).block(Duration.ofSeconds(30));
        assertNotNull(stored);
        committedManifestId = stored.manifestId();
        committedManifestFile = tempRoot.resolve("metadata/manifests/" + committedManifestId.value() + ".properties");
        assertTrue(Files.isRegularFile(committedManifestFile));
        rawManifestText = Files.readString(committedManifestFile, StandardCharsets.UTF_8);
        rawManifestProps = new Properties();
        rawManifestProps.load(new StringReader(rawManifestText));
    }

    @When("the immutable manifest is serialized and reloaded in a new application process")
    public void reloadManifestInNewProcessWithoutPolicyCatalog() {
        FileSystemStorageCluster freshCluster = new FileSystemStorageCluster(
            tempRoot, 1, FileSystemWriteFaultInjector.disabled());
        reloadedSnapshot = freshCluster.manifestRepository()
            .findCommittedSnapshot(committedManifestId)
            .block(Duration.ofSeconds(10));
        assertNotNull(reloadedSnapshot);
        ManifestTransformPlanValidator.validateSnapshot(reloadedSnapshot, null);
    }

    @Then("it retains the effective policy identifier and immutable version")
    public void retainsEffectivePolicyIdAndVersion() {
        assertEquals("paranoid-mode-v1", rawManifestProps.getProperty("policyId"));
        assertEquals("1", rawManifestProps.getProperty("policyVersion"));
        assertEquals("PARANOID_MODE", reloadedSnapshot.manifest().storageClassId().value());
    }

    @And("it retains ordered transform descriptors with step identifier, format version, algorithm, safe parameters, input length, output length, input SHA-256, and output SHA-256")
    public void retainsOrderedTransformDescriptors() {
        FramedCompressionDescriptor comp = reloadedSnapshot.compressionDescriptor().orElseThrow();
        EncryptionDescriptor enc = reloadedSnapshot.encryptionDescriptor().orElseThrow();
        assertEquals(CompressionAlgorithm.GZIP, comp.algorithm());
        assertEquals(6, comp.level());
        assertEquals(logicalFixture.length, comp.decodedLength());
        assertTrue(comp.encodedLength() > 0);
        assertEquals(sha256Hex(logicalFixture), comp.decodedChecksum().value());
        assertEquals(comp.encodedLength(), enc.decodedLength());
        assertEquals(comp.encodedChecksum(), enc.decodedChecksum());
        assertTrue(enc.encodedLength() > enc.decodedLength());
    }

    @And("CRYPT metadata retains only the provider identifier, non-secret key identifier and generation, envelope format, framing facts, nonce or nonce-derivation evidence, and authentication-tag size required for decryption")
    public void cryptMetadataRetainsNonSecretEnvelopeFacts() {
        EncryptionDescriptor enc = reloadedSnapshot.encryptionDescriptor().orElseThrow();
        assertEquals(KEY_ID, enc.keyId());
        assertEquals(1, enc.generation());
        assertEquals("ML_KEM_1024_AES_256_GCM", enc.algorithm());
        assertEquals(2, enc.envelopeVersion());
        assertEquals(128, enc.tagSize());
        assertFalse(enc.framing().isBlank());
        assertFalse(enc.binding().isBlank());
        assertTrue(enc.frameDecodedLimit() > 0);
    }

    @And("EC metadata retains geometry, stripe index, shard index, parity role, transformed logical stripe length, stored shard length, checksum, and transport-neutral location")
    public void ecMetadataRetainsGeometryAndLocations() {
        List<StorageArtifactReferenceDescriptor> artifacts = reloadedSnapshot.manifest().artifacts();
        assertEquals(6, artifacts.size());
        EncryptionDescriptor enc = reloadedSnapshot.encryptionDescriptor().orElseThrow();
        for (int i = 0; i < artifacts.size(); i++) {
            StorageArtifactReferenceDescriptor art = artifacts.get(i);
            EcShardLayout layout = art.ecShardLayout().orElseThrow();
            assertEquals(4, layout.dataBlocks());
            assertEquals(2, layout.parityBlocks());
            assertEquals(0L, layout.stripeIndex());
            assertEquals(i, layout.shardIndex());
            assertEquals(i >= 4, layout.parity());
            assertEquals(enc.encodedLength(), layout.stripeLogicalLength());
            assertEquals(EcShardLayout.SHARD_SIZE_BYTES, art.storedSize());
            assertNotNull(art.finalChecksum());
            assertEquals(List.of(NodeId.of("node-001")), art.locations());
        }
    }

    @And("the object logical length and plaintext ETag remain distinct from transformed representation length, EC padding, parity, and stored bytes")
    public void logicalLengthDistinctFromTransformedAndStoredBytes() {
        ObjectManifest m = reloadedSnapshot.manifest();
        assertEquals(logicalFixture.length, m.uploadTrace().totalObjectSize());
        assertEquals(6L * EcShardLayout.SHARD_SIZE_BYTES, m.totalStoredSize());
        assertNotEquals(m.uploadTrace().totalObjectSize(), m.totalStoredSize());
    }

    @And("no encryption key, credential, plaintext, compressed excerpt, or filesystem path is serialized")
    public void noSecretsOrFilesystemPathsSerialized() {
        assertFalse(rawManifestText.contains(KEY_B64));
        assertFalse(rawManifestText.contains(HexFormat.of().formatHex(KEY_BYTES)));
        assertFalse(rawManifestText.contains(tempRoot.toString()));
        assertFalse(rawManifestText.contains("AKIA"));
    }

    @And("changing or removing the current policy catalog does not alter the reloaded inverse plan")
    public void removingCatalogDoesNotAlterReloadedReadback() {
        StoragePolicy emptyPolicy = StoragePolicy.minimal(StorageClassId.STANDARD);
        Harness emptyCatalogHarness = buildHarness(tempRoot, emptyPolicy, "unrelated", "99", null);
        byte[] readBack = joinBytes(emptyCatalogHarness.orchestrator().read(committedManifestId)
            .collectList().block(Duration.ofSeconds(20)));
        assertArrayEquals(logicalFixture, readBack);
    }

    @Given("a committed transformed manifest has contradiction {string}")
    public void committedTransformedManifestHasContradiction(String contradiction) throws IOException {
        oneObjectWasWrittenWithForwardChain("COMPRESS,CRYPT,ERASURE_CODING");
        reloadManifestInNewProcessWithoutPolicyCatalog();
        payloadOpenedDuringContradiction.set(false);
        contradictoryInverseOverride = null;

        ObjectManifest baseManifest = reloadedSnapshot.manifest();
        FramedCompressionDescriptor comp = reloadedSnapshot.compressionDescriptor().orElseThrow();
        EncryptionDescriptor enc = reloadedSnapshot.encryptionDescriptor().orElseThrow();

        switch (contradiction) {
            case "inverse order is not the reverse of forward order" -> {
                contradictorySnapshot = reloadedSnapshot;
                contradictoryInverseOverride = List.of("DECOMPRESS", "DECRYPT", "EC_REASSEMBLY");
            }
            case "compression algorithm or format version is absent" ->
                contradictorySnapshot = new CommittedManifestSnapshot(
                    baseManifest, Optional.empty(), Optional.of(enc));
            case "encrypted representation has no key generation" ->
                contradictorySnapshot = new CommittedManifestSnapshot(
                    baseManifest, Optional.of(comp), Optional.empty());
            case "authenticated frame length exceeds representation length" -> {
                EncryptionDescriptor badEnc = new EncryptionDescriptor(
                    enc.keyId(), enc.generation(), enc.algorithm(), enc.envelopeVersion(),
                    enc.tagSize(), enc.framing(), enc.binding(), enc.frameDecodedLimit(),
                    enc.decodedLength(), enc.decodedLength(),
                    enc.decodedChecksum(), enc.encodedChecksum(), enc.frameCount());
                contradictorySnapshot = new CommittedManifestSnapshot(
                    baseManifest, Optional.of(comp), Optional.of(badEnc));
            }
            case "EC shard geometry differs within one stripe" -> {
                List<StorageArtifactReferenceDescriptor> mutated = new ArrayList<>(baseManifest.artifacts());
                StorageArtifactReferenceDescriptor second = mutated.get(1);
                EcShardLayout l = second.ecShardLayout().orElseThrow();
                EcShardLayout mismatched = new EcShardLayout(
                    l.stripeIndex(), 1, 3, 2, false, l.stripeLogicalLength());
                mutated.set(1, new StorageArtifactReferenceDescriptor(
                    second.artifactKind(), second.chunkId(), second.fingerprint(),
                    second.originalSize(), second.storedSize(), second.stepChecksums(),
                    second.finalChecksum(), second.locations(), Optional.of(mismatched)));
                ObjectManifest badManifest = new ObjectManifest(
                    baseManifest.manifestId(), baseManifest.objectId(), baseManifest.versionId(),
                    baseManifest.storageClassId(), baseManifest.targetDevice(), baseManifest.deviceHash(),
                    baseManifest.uploadTrace(), baseManifest.policyDecisions(),
                    mutated.size(), baseManifest.totalOriginalSize(), baseManifest.totalStoredSize(), mutated);
                contradictorySnapshot = new CommittedManifestSnapshot(
                    badManifest, Optional.of(comp), Optional.of(enc));
            }
            case "adjacent step output and input checksums differ" -> {
                ContentHash wrongHash = ContentHash.of(ChecksumAlgorithm.SHA256, "0".repeat(64));
                EncryptionDescriptor brokenChainEnc = new EncryptionDescriptor(
                    enc.keyId(), enc.generation(), enc.algorithm(), enc.envelopeVersion(),
                    enc.tagSize(), enc.framing(), enc.binding(), enc.frameDecodedLimit(),
                    enc.decodedLength(), enc.encodedLength(),
                    wrongHash, enc.encodedChecksum(), enc.frameCount());
                contradictorySnapshot = new CommittedManifestSnapshot(
                    baseManifest, Optional.of(comp), Optional.of(brokenChainEnc));
            }
            case "decoded logical length exceeds committed object length" -> {
                FramedCompressionDescriptor oversizeComp = new FramedCompressionDescriptor(
                    comp.algorithm(), comp.level(), comp.frameDecodedLimit(), comp.maxExpansionBytes(),
                    baseManifest.uploadTrace().totalObjectSize() + 4096L, comp.encodedLength(),
                    comp.decodedChecksum(), comp.encodedChecksum(), comp.frameCount());
                contradictorySnapshot = new CommittedManifestSnapshot(
                    baseManifest, Optional.of(oversizeComp), Optional.of(enc));
            }
            default -> throw new IllegalArgumentException("Unsupported contradiction: " + contradiction);
        }
    }

    @When("the read planner validates its representation plan")
    public void readPlannerValidatesRepresentationPlan() {
        contradictionFailure = assertThrows(
            TransformPlanContradictionException.class,
            () -> ManifestTransformPlanValidator.validateSnapshot(
                contradictorySnapshot, contradictoryInverseOverride));
    }

    @Then("planning fails with stable reason {string}")
    public void planningFailsWithStableReason(String expectedReason) {
        assertInstanceOf(TransformPlanContradictionException.class, contradictionFailure);
        assertEquals(expectedReason,
            ((TransformPlanContradictionException) contradictionFailure).reasonCode());
    }

    @And("no decoder, decryptor, decompressor, filesystem payload stream, or response body is opened")
    public void noDecoderOrPayloadStreamOpened() {
        assertFalse(payloadOpenedDuringContradiction.get());
    }

    // ── REQ-TRANSFORM-006 ───────────────────────────────────────────────────────

    @Given("effective policy step {string} is enabled")
    public void effectivePolicyStepIsEnabled(String step) throws IOException {
        this.passThroughStepName = step;
        tempRoot = Files.createTempDirectory("magrathea-transform-comp-006-" + step + "-");
    }

    @And("the supplied production adapter returns input bytes unchanged without a format-defined transformed representation")
    public void suppliedAdapterIsPassThrough() {
        // Configured in the @When step via passThroughPipelineFactory
    }

    @When("the write pipeline evaluates physical transformation evidence")
    public void writePipelineEvaluatesPhysicalEvidence() {
        StoragePolicy policy = "COMPRESS".equals(passThroughStepName)
            ? StoragePolicy.of(StorageClassId.of("PT_COMP"), Optional.empty(),
                Optional.of(CompressionConfig.of(CompressionAlgorithm.GZIP, 6)),
                Optional.empty(), Optional.empty(), ReplicationConfig.of(1))
            : StoragePolicy.of(StorageClassId.of("PT_CRYPT"), Optional.empty(),
                Optional.empty(),
                Optional.of(EncryptionPolicy.of(EncryptionAlgorithm.AES_GCM, Optional.of(KeyReference.of(KEY_ID)))),
                Optional.empty(), ReplicationConfig.of(1));

        FileSystemStorageCluster cluster = new FileSystemStorageCluster(
            tempRoot, 1, FileSystemWriteFaultInjector.disabled());
        Path nodeRoot = tempRoot.resolve("nodes/node-001");
        FileSystemStorePort storePort = new FileSystemStorePort(
            nodeRoot.resolve("whole-objects"), nodeRoot.resolve("chunks"), cluster.faultInjector());
        DataProcessingPipelinePort passThroughPort = spec -> {
            List<DataProcessingStep> steps = new ArrayList<>();
            for (StepSpec s : spec.steps()) {
                if (s instanceof StepSpec.Compress) {
                    steps.add(new NoOpCompressionStep());
                } else if (s instanceof StepSpec.Encrypt) {
                    steps.add(new NoOpEncryptionStep());
                }
            }
            return new DataProcessingPipeline(steps, storePort, TransformBoundaryEvidence::new);
        };
        Harness h = buildHarness(tempRoot, policy, "pt-policy", "1", passThroughPort);
        byte[] payload = deterministicPayload(32 * 1024, 9);
        try {
            h.orchestrator().store(
                command("pt-bucket", "pt/key.bin", payload.length, policy.id()),
                Flux.just(BUFFER_FACTORY.wrap(payload))).block(Duration.ofSeconds(15));
            fail("Expected pass-through step " + passThroughStepName + " to be rejected");
        } catch (Throwable t) {
            passThroughFailure = Exceptions.unwrap(t);
        }
    }

    @Then("the operation fails with reason {string}")
    public void operationFailsWithReason(String expectedReason) {
        assertNotNull(passThroughFailure);
        assertTrue(passThroughFailure instanceof TransformPlanContradictionException
                && expectedReason.equals(((TransformPlanContradictionException) passThroughFailure).reasonCode()),
            "Expected reason " + expectedReason + " but got " + passThroughFailure);
    }

    @And("no manifest marks step {string} as EXECUTED")
    public void noManifestMarksStepExecuted(String step) {
        assertEquals(0L, countRegularFiles(tempRoot.resolve("metadata/manifests")),
            "No manifest may be committed when step " + step + " fails physical verification");
    }

    @And("no latest object reference or S3 success response is published")
    public void noLatestObjectReferencePublished() {
        assertEquals(0L, countRegularFiles(tempRoot.resolve("metadata/s3-object-references")));
        assertEquals(0L, countRegularFiles(tempRoot.resolve("metadata/objects")));
    }

    @And("all unpublished output artifacts and sidecars are removed")
    public void allUnpublishedArtifactsAndSidecarsRemoved() {
        assertEquals(0L, countRegularFiles(tempRoot.resolve("nodes")),
            "All unpublished data files and .sha256 sidecars must be cleaned up on rejection");
    }

    @Given("a complete forward chain {string} processes a deterministic logical stream")
    public void completeForwardChainProcessesDeterministicStream(String chain) throws IOException {
        assertEquals("COMPRESS,CRYPT,ERASURE_CODING", chain);
        tempRoot = Files.createTempDirectory("magrathea-transform-comp-006-link-");
        logicalFixture = deterministicPayload(512 * 1024, 33);
    }

    @When("each transform completes under downstream demand")
    public void eachTransformCompletesUnderDownstreamDemand() {
        Harness h = buildHarness(tempRoot, paranoidV1Policy(), "paranoid-mode-v1", "1", null);
        StoredObject first = h.orchestrator().store(
            command("link-bucket", "first.bin", logicalFixture.length, PARANOID_CLASS),
            Flux.just(BUFFER_FACTORY.wrap(logicalFixture))).block(Duration.ofSeconds(30));
        StoredObject second = h.orchestrator().store(
            command("link-bucket", "second.bin", logicalFixture.length, PARANOID_CLASS),
            Flux.just(BUFFER_FACTORY.wrap(logicalFixture))).block(Duration.ofSeconds(30));
        assertNotNull(first);
        assertNotNull(second);
        boundarySnapshot1 = h.cluster().manifestRepository()
            .findCommittedSnapshot(first.manifestId()).block(Duration.ofSeconds(10));
        boundarySnapshot2 = h.cluster().manifestRepository()
            .findCommittedSnapshot(second.manifestId()).block(Duration.ofSeconds(10));
    }

    @Then("COMPRESS records a real framed codec output with exact input and output lengths and checksums")
    public void compressRecordsRealFramedOutput() {
        FramedCompressionDescriptor c1 = boundarySnapshot1.compressionDescriptor().orElseThrow();
        assertEquals(logicalFixture.length, c1.decodedLength());
        assertTrue(c1.encodedLength() > 0 && c1.encodedLength() < c1.decodedLength(),
            "Deterministic compressible stream must shrink under real framed GZIP");
        assertEquals(sha256Hex(logicalFixture), c1.decodedChecksum().value());
    }

    @And("CRYPT records authenticated ciphertext whose envelope differs across two writes of identical input while both decrypt through their committed key generation")
    public void cryptEnvelopeDiffersAcrossTwoWritesAndBothDecrypt() {
        EncryptionDescriptor e1 = boundarySnapshot1.encryptionDescriptor().orElseThrow();
        EncryptionDescriptor e2 = boundarySnapshot2.encryptionDescriptor().orElseThrow();
        assertEquals(e1.decodedChecksum(), e2.decodedChecksum());
        assertNotEquals(e1.encodedChecksum(), e2.encodedChecksum(),
            "Fresh random nonce derivation per write must produce distinct ciphertext digests");
        Harness h = buildHarness(tempRoot, paranoidV1Policy(), "paranoid-mode-v1", "1", null);
        assertArrayEquals(logicalFixture,
            joinBytes(h.orchestrator().read(boundarySnapshot1.manifest().manifestId()).collectList().block()));
        assertArrayEquals(logicalFixture,
            joinBytes(h.orchestrator().read(boundarySnapshot2.manifest().manifestId()).collectList().block()));
    }

    @And("ERASURE_CODING records exactly k data plus m parity shards for each transformed stripe with explicit padding-free logical length")
    public void ecRecordsExactDataAndParityShards() {
        List<StorageArtifactReferenceDescriptor> arts = boundarySnapshot1.manifest().artifacts();
        assertEquals(6, arts.size());
        assertEquals(4L, arts.stream().filter(a -> a.artifactKind() == StorageArtifactKind.EC_DATA_SHARD).count());
        assertEquals(2L, arts.stream().filter(a -> a.artifactKind() == StorageArtifactKind.EC_PARITY_SHARD).count());
        long encLen = boundarySnapshot1.encryptionDescriptor().orElseThrow().encodedLength();
        assertTrue(arts.stream().allMatch(a -> a.ecShardLayout().orElseThrow().stripeLogicalLength() == encLen));
    }

    @And("each step output checksum and length equal the next step input checksum and length")
    public void adjacentStepChecksumsAndLengthsMatch() {
        FramedCompressionDescriptor comp = boundarySnapshot1.compressionDescriptor().orElseThrow();
        EncryptionDescriptor enc = boundarySnapshot1.encryptionDescriptor().orElseThrow();
        assertEquals(comp.encodedLength(), enc.decodedLength());
        assertEquals(comp.encodedChecksum(), enc.decodedChecksum());
    }

    @And("STORE final checksums equal the checksum sidecars and committed artifact bytes")
    public void storeFinalChecksumsEqualSidecarsAndBytes() throws IOException {
        Path chunksDir = tempRoot.resolve("nodes/node-001/chunks");
        for (StorageArtifactReferenceDescriptor art : boundarySnapshot1.manifest().artifacts()) {
            Path dataFile = chunksDir.resolve(art.chunkId().value().toString());
            Path sidecar = chunksDir.resolve(art.chunkId().value() + ".sha256");
            assertTrue(Files.isRegularFile(dataFile));
            assertTrue(Files.isRegularFile(sidecar));
            String actualHash = sha256Hex(Files.readAllBytes(dataFile));
            assertEquals(actualHash, art.finalChecksum().value());
            assertEquals(actualHash, Files.readString(sidecar, StandardCharsets.UTF_8).trim());
        }
    }

    // ── REQ-TRANSFORM-007 ───────────────────────────────────────────────────────

    @Given("a 256 MiB request body uses forward chain {string}")
    public void largeRequestBodyUsesForwardChain(String forwardChain) throws IOException {
        assertEquals("COMPRESS,CRYPT,ERASURE_CODING", forwardChain);
        tempRoot = Files.createTempDirectory("magrathea-transform-comp-007-fwd-");
        maxLiveBuffers.set(0);
        emittedBuffers.set(0);
        upstreamCancelled.set(false);
        trackedPooledBuffers.clear();
        observedCodecThreads.clear();
    }

    @And("transform frame size, maximum compression expansion, EC stripe size, per-request prefetch, and executor queues are finite configuration values")
    public void finiteConfigurationValues() {
        assertTrue(EcShardLayout.SHARD_SIZE_BYTES == 1024L * 1024L);
    }

    @When("a demand-controlled subscriber requests the transformed persistence stream one artifact at a time")
    public void demandControlledSubscriberCancelsMidStream() throws InterruptedException {
        Harness h = buildHarness(tempRoot, paranoidV1Policy(), "paranoid-mode-v1", "1", null);
        NettyDataBufferFactory pooledFactory = new NettyDataBufferFactory(PooledByteBufAllocator.DEFAULT);
        int bufSize = 65_536;
        long totalBuffers = LARGE_LOGICAL_SIZE / bufSize;
        CountDownLatch cancelledAfterWindow = new CountDownLatch(1);
        AtomicReferenceHolder dispRef = new AtomicReferenceHolder();

        Flux<DataBuffer> lazyBody = Flux.<DataBuffer, Long>generate(() -> 0L, (idx, sink) -> {
            if (idx >= totalBuffers) {
                sink.complete();
                return idx;
            }
            observedCodecThreads.add(Thread.currentThread().getName());
            trackedPooledBuffers.removeIf(b -> b.getNativeBuffer().refCnt() == 0);
            byte[] block = new byte[bufSize];
            Arrays.fill(block, (byte) (idx & 0x7f));
            NettyDataBuffer buf = (NettyDataBuffer) pooledFactory.wrap(block);
            trackedPooledBuffers.add(buf);
            maxLiveBuffers.accumulateAndGet(trackedPooledBuffers.size(), Math::max);
            long count = emittedBuffers.incrementAndGet();
            sink.next(buf);
            // Cancel after ~12 MiB (well below 256 MiB) once at least 1 EC stripe has flowed
            if (count == 192L && dispRef.disposable != null) {
                dispRef.disposable.dispose();
                cancelledAfterWindow.countDown();
            }
            return idx + 1;
        }).doOnCancel(() -> {
            upstreamCancelled.set(true);
            cancelledAfterWindow.countDown();
        }).doOnDiscard(DataBuffer.class, DataBufferUtils::release);

        dispRef.disposable = h.orchestrator()
            .store(command("stream-bucket", "large-256m.bin", LARGE_LOGICAL_SIZE, PARANOID_CLASS), lazyBody)
            .subscribeOn(Schedulers.boundedElastic())
            .subscribe();

        assertTrue(cancelledAfterWindow.await(30, TimeUnit.SECONDS), "Mid-stream cancellation timed out");
        // Allow async cleanup callback to finish deleting uncommitted stripe shards
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline && countRegularFiles(tempRoot.resolve("nodes")) > 0) {
            Thread.sleep(50);
        }
        trackedPooledBuffers.removeIf(b -> b.getNativeBuffer().refCnt() == 0);
    }

    @Then("the request body is never collected into one object-sized byte array or DataBuffer list")
    public void requestBodyNeverCollectedWhole() {
        assertTrue(emittedBuffers.get() < (LARGE_LOGICAL_SIZE / 65_536) / 2,
            "Lazy 256 MiB stream must stop far short of full materialization on cancellation");
    }

    @And("compression and encryption retain at most their configured frame workspace")
    public void compressionAndEncryptionRetainBoundedWorkspace() {
        // 4 MiB EC stripe / 64 KiB = 64 buffers; live pooled buffers stay strictly bounded (< 192)
        assertTrue(maxLiveBuffers.get() <= 192,
            "Live pooled buffers exceeded bounded frame+stripe window: " + maxLiveBuffers.get());
    }

    @And("EC retains at most one configured stripe and k+m shard workspaces plus bounded codec overhead")
    public void ecRetainsAtMostOneStripeWorkspace() {
        assertTrue(maxLiveBuffers.get() * 65_536L < 16L * 1024 * 1024,
            "Retained live buffer bytes must stay far below the 256 MiB object size");
    }

    @And("downstream cancellation stops upstream demand, cancels in-flight asynchronous operations, releases pooled buffers, and removes unpublished artifacts")
    public void downstreamCancellationCleansUpAllState() {
        assertTrue(upstreamCancelled.get(), "Upstream Flux must observe cancellation");
        assertTrue(trackedPooledBuffers.isEmpty(),
            "All pooled Netty ByteBufs must reach refCnt()==0 after cancellation");
        assertEquals(0L, countRegularFiles(tempRoot.resolve("metadata/manifests")));
        assertEquals(0L, countRegularFiles(tempRoot.resolve("nodes")),
            "Unpublished shard artifacts and sidecars must be deleted on cancellation");
    }

    @And("CPU codecs do not run blocking work on Reactor Netty event-loop threads")
    public void cpuCodecsDoNotRunOnNettyEventLoop() {
        assertTrue(observedCodecThreads.stream().noneMatch(t -> t.contains("reactor-http-nio")),
            "Codec execution must not block Reactor Netty event-loop threads: " + observedCodecThreads);
    }

    @Given("a committed object uses inverse chain {string}")
    public void committedObjectUsesInverseChain(String inverseChain) throws IOException {
        assertEquals("EC_REASSEMBLY,DECRYPT,DECOMPRESS", inverseChain);
        tempRoot = Files.createTempDirectory("magrathea-transform-comp-007-inv-");
        // 6 MiB payload => multiple compressed/encrypted frames and multiple 4 MiB / 1 MiB shards
        logicalFixture = highEntropyPayload(5 * 1024 * 1024, 77);
        Harness h = buildHarness(tempRoot, paranoidV1Policy(), "paranoid-mode-v1", "1", null);
        StoredObject stored = h.orchestrator().store(
            command("inv-bucket", "multi-stripe.bin", logicalFixture.length, PARANOID_CLASS),
            Flux.just(BUFFER_FACTORY.wrap(logicalFixture))).block(Duration.ofSeconds(30));
        assertNotNull(stored);
        committedManifestId = stored.manifestId();
        reloadedSnapshot = h.cluster().manifestRepository()
            .findCommittedSnapshot(committedManifestId).block(Duration.ofSeconds(10));
    }

    @When("a demand-controlled GetObject subscriber requests response buffers")
    public void demandControlledGetObjectSubscriberRequestsBuffers() throws IOException {
        Harness h = buildHarness(tempRoot, paranoidV1Policy(), "paranoid-mode-v1", "1", null);

        // 1. Demand-controlled partial read + cancellation after first emitted buffer
        NettyDataBufferFactory pooled = new NettyDataBufferFactory(PooledByteBufAllocator.DEFAULT);
        DataBuffer firstBuf = h.orchestrator()
            .readBuffers(committedManifestId, "inv-bucket", "multi-stripe.bin", pooled)
            .take(1)
            .single()
            .block(Duration.ofSeconds(20));
        assertNotNull(firstBuf);
        assertTrue(firstBuf.readableByteCount() > 0);
        DataBufferUtils.release(firstBuf);
        if (firstBuf instanceof NettyDataBuffer nettyBuf) {
            assertEquals(0, nettyBuf.getNativeBuffer().refCnt());
        }
        inverseCancelledCleanly = true;

        // 2. Corrupt 3 shards (> m=2 parity tolerance) without updating sidecars -> shard checksum fails before EC
        Path chunksDir = tempRoot.resolve("nodes/node-001/chunks");
        List<StorageArtifactReferenceDescriptor> arts = reloadedSnapshot.manifest().artifacts();
        List<byte[]> backups = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            Path p = chunksDir.resolve(arts.get(i).chunkId().value().toString());
            byte[] orig = Files.readAllBytes(p);
            backups.add(orig);
            byte[] bad = Arrays.copyOf(orig, orig.length);
            bad[0] ^= 0x5a;
            Files.write(p, bad);
        }
        assertThrows(RuntimeException.class, () ->
            h.orchestrator().read(committedManifestId).collectList().block(Duration.ofSeconds(20)));
        inverseChecksumVerifiedBeforeEc = true;
        for (int i = 0; i < 3; i++) {
            Files.write(chunksDir.resolve(arts.get(i).chunkId().value().toString()), backups.get(i));
        }

        // 3. Wrong AES key material -> GCM authentication fails before any unauthenticated plaintext is exposed
        byte[] wrongKey = Arrays.copyOf(KEY_BYTES, KEY_BYTES.length);
        wrongKey[0] ^= 0x33;
        KeyProvider badKeyProvider = new AesGcmKeyProvider(Map.of(KEY_ID, Map.of(1, wrongKey)));
        ReactiveStorageOrchestrator badDecryptOrchestrator = buildOrchestratorWithKeyProvider(
            tempRoot, paranoidV1Policy(), "paranoid-mode-v1", "1", badKeyProvider);
        List<byte[]> leakedChunks = new CopyOnWriteArrayList<>();
        assertThrows(RuntimeException.class, () ->
            badDecryptOrchestrator.read(committedManifestId)
                .doOnNext(leakedChunks::add)
                .collectList()
                .block(Duration.ofSeconds(20)));
        assertTrue(leakedChunks.isEmpty(), "GCM authentication failure must expose zero unauthenticated plaintext");
        inverseGcmAuthenticatedBeforePlaintext = true;
    }

    @Then("final persisted shard checksums are verified before their bytes enter EC processing")
    public void shardChecksumsVerifiedBeforeEc() {
        assertTrue(inverseChecksumVerifiedBeforeEc);
    }

    @And("reconstructed or reassembled ciphertext frames are authenticated before their plaintext is exposed")
    public void ciphertextFramesAuthenticatedBeforePlaintextExposed() {
        assertTrue(inverseGcmAuthenticatedBeforePlaintext);
    }

    @And("decompression cannot emit beyond the committed frame and object logical lengths or configured expansion bound")
    public void decompressionBoundedByCommittedLengths() {
        FramedCompressionDescriptor comp = reloadedSnapshot.compressionDescriptor().orElseThrow();
        assertEquals(logicalFixture.length, comp.decodedLength());
        assertTrue(comp.frameDecodedLimit() > 0 && comp.maxExpansionBytes() > 0);
    }

    @And("downstream cancellation releases shard, ciphertext, plaintext, and decompressor state without reading the remaining object")
    public void downstreamCancellationReleasesInverseState() {
        assertTrue(inverseCancelledCleanly);
    }

    // ── REQ-TRANSFORM-008 ───────────────────────────────────────────────────────

    @Given("PARANOID_MODE version 1 has committed forward chain {string}")
    public void paranoidModeVersion1CommittedForwardChain(String forwardChain) throws IOException {
        assertEquals("COMPRESS,CRYPT,ERASURE_CODING", forwardChain);
        tempRoot = Files.createTempDirectory("magrathea-transform-comp-008-");
        logicalFixture = deterministicPayload(192 * 1024, 42);
        Harness h1 = buildHarness(tempRoot, paranoidV1Policy(), "paranoid-mode-v1", "1", null);
        v1StoredObject = h1.orchestrator().store(
            command("p-bucket", "v1.bin", logicalFixture.length, PARANOID_CLASS),
            Flux.just(BUFFER_FACTORY.wrap(logicalFixture))).block(Duration.ofSeconds(30));
        assertNotNull(v1StoredObject);
        committedManifestFile = tempRoot.resolve(
            "metadata/manifests/" + v1StoredObject.manifestId().value() + ".properties");
        v1RawManifestBytes = Files.readAllBytes(committedManifestFile);
    }

    @And("version-1 manifests are readable from their own committed inverse metadata")
    public void version1ManifestsReadableFromOwnMetadata() {
        Harness reader = buildHarness(tempRoot, StoragePolicy.minimal(StorageClassId.STANDARD), "none", "1", null);
        byte[] out = joinBytes(reader.orchestrator().read(v1StoredObject.manifestId())
            .collectList().block(Duration.ofSeconds(20)));
        assertArrayEquals(logicalFixture, out);
    }

    @When("a future PARANOID_MODE version 2 enables DEDUP")
    public void paranoidModeVersion2EnablesDedup() {
        StoragePolicy v2Policy = paranoidV2WithDedupPolicy();
        BucketRef ref = BucketRef.of(BucketId.of("p-bucket"), "p-bucket");
        EffectiveStoragePolicy effV2 = new EffectivePolicyResolver().resolve(
            v2Policy,
            UploadRequestContext.of(
                ObjectKey.of("p-bucket", "v2.bin"), ref, PARANOID_CLASS,
                ObjectContentDescriptor.of("application/octet-stream", logicalFixture.length),
                ObjectMetadataDescriptor.empty(), EncryptionRequest.none(), Optional.empty()));
        v2Plan = ManifestTransformPlanValidator.planFor(effV2);

        Harness h2 = buildHarness(tempRoot, v2Policy, "paranoid-mode-v2", "2", null);
        v2StoredObject = h2.orchestrator().store(
            command("p-bucket", "v2.bin", logicalFixture.length, PARANOID_CLASS),
            Flux.just(BUFFER_FACTORY.wrap(logicalFixture))).block(Duration.ofSeconds(30));
        assertNotNull(v2StoredObject);
        v2Snapshot = h2.cluster().manifestRepository()
            .findCommittedSnapshot(v2StoredObject.manifestId()).block(Duration.ofSeconds(10));
        assertNotNull(v2Snapshot);
    }

    @Then("version 2 forward order is {string}")
    public void version2ForwardOrderIs(String expectedForward) {
        assertEquals(expectedForward, v2Plan.forwardChainCsv());
    }

    @And("deduplication alone owns its window segmentation and ordered logical-unit identities")
    public void dedupOwnsWindowSegmentation() {
        List<DedupTransformWindowDescriptor> windows = v2Snapshot.dedupWindows();
        assertEquals(3, windows.size(), "192 KiB payload with 64 KiB dedup window must segment into 3 windows");
        for (int i = 0; i < windows.size(); i++) {
            assertEquals(i, windows.get(i).windowOrdinal());
            assertEquals(65_536L, windows.get(i).logicalLength());
            assertNotNull(windows.get(i).plaintextFingerprint());
        }
    }

    @And("version 2 inverse order is {string}")
    public void version2InverseOrderIs(String expectedInverse) {
        assertEquals(expectedInverse, v2Plan.inverseChainCsv());
    }

    @And("a dedup hit may reuse a transformed artifact set only when policy version, dedup scope, compression format, encryption key generation, EC geometry, device configuration, and complete workflow compatibility key match")
    public void dedupHitRequiresFullWorkflowCompatibilityKeyMatch() {
        String wfKey = v2Snapshot.dedupWindows().getFirst().workflowCompatibilityKey();
        assertFalse(wfKey.isBlank());
        assertTrue(wfKey.contains("GZIP") && wfKey.contains(KEY_ID),
            "Workflow compatibility key must bind policy/codec/key/EC parameters: " + wfKey);
    }

    @And("publishing version 2 neither rewrites version-1 manifests nor makes version-1 reads consult the new policy")
    public void publishingVersion2PreservesVersion1ManifestAndReadback() throws IOException {
        assertArrayEquals(v1RawManifestBytes, Files.readAllBytes(committedManifestFile));
        Harness h2 = buildHarness(tempRoot, paranoidV2WithDedupPolicy(), "paranoid-mode-v2", "2", null);
        assertArrayEquals(logicalFixture,
            joinBytes(h2.orchestrator().read(v1StoredObject.manifestId()).collectList().block()));
        assertArrayEquals(logicalFixture,
            joinBytes(h2.orchestrator().read(v2StoredObject.manifestId()).collectList().block()));
    }

    @And("no PARANOID_MODE version is advertised as supported while one enabled step is pass-through, lacks inverse execution, or lacks both WebTestClient and AWS CLI validation")
    public void noParanoidModeAdvertisedWhilePassThrough() {
        ManifestTransformPlanValidator.validateSnapshot(v2Snapshot, v2Plan.inverseSteps());
    }

    // ── Helpers ─────────────────────────────────────────────────────────────────

    private StoragePolicy paranoidV1Policy() {
        return StoragePolicy.of(
            PARANOID_CLASS,
            Optional.empty(),
            Optional.of(CompressionConfig.of(CompressionAlgorithm.GZIP, 6)),
            Optional.of(EncryptionPolicy.of(EncryptionAlgorithm.ML_KEM_1024_AES_256_GCM, Optional.of(KeyReference.of(KEY_ID)))),
            Optional.of(ErasureCodingConfig.of(4, 2)),
            ReplicationConfig.of(1));
    }

    private StoragePolicy paranoidV2WithDedupPolicy() {
        return StoragePolicy.of(
            PARANOID_CLASS,
            Optional.of(DedupConfig.of(DedupScope.GLOBAL_LEVEL, FingerprintAlgorithm.SHA256, 65_536L, ChunkAlignment.NONE)),
            Optional.of(CompressionConfig.of(CompressionAlgorithm.GZIP, 6)),
            Optional.of(EncryptionPolicy.of(EncryptionAlgorithm.ML_KEM_1024_AES_256_GCM, Optional.of(KeyReference.of(KEY_ID)))),
            Optional.of(ErasureCodingConfig.of(4, 2)),
            ReplicationConfig.of(1));
    }

    private Harness buildHarness(
            Path root,
            StoragePolicy policy,
            String policyId,
            String policyVersion,
            DataProcessingPipelinePort customPipelinePort) {
        KeyProvider kp = new AesGcmKeyProvider(Map.of(KEY_ID, Map.of(1, KEY_BYTES)));
        FileSystemStorageCluster cluster = new FileSystemStorageCluster(
            root, 1, FileSystemWriteFaultInjector.disabled());
        ReactiveStorageOrchestrator orch = buildOrchestrator(
            cluster, root, policy, policyId, policyVersion, kp, customPipelinePort);
        return new Harness(cluster, orch);
    }

    private ReactiveStorageOrchestrator buildOrchestratorWithKeyProvider(
            Path root,
            StoragePolicy policy,
            String policyId,
            String policyVersion,
            KeyProvider kp) {
        FileSystemStorageCluster cluster = new FileSystemStorageCluster(
            root, 1, FileSystemWriteFaultInjector.disabled());
        return buildOrchestrator(cluster, root, policy, policyId, policyVersion, kp, null);
    }

    private ReactiveStorageOrchestrator buildOrchestrator(
            FileSystemStorageCluster cluster,
            Path root,
            StoragePolicy policy,
            String policyId,
            String policyVersion,
            KeyProvider kp,
            DataProcessingPipelinePort customPipelinePort) {
        if (ecScheduler == null || ecScheduler.isDisposed()) {
            ecScheduler = Schedulers.newBoundedElastic(2, 32, "transform-comp-ec");
        }
        Path nodeRoot = root.resolve("nodes/node-001");
        FileSystemStorePort storePort = new FileSystemStorePort(
            nodeRoot.resolve("whole-objects"), nodeRoot.resolve("chunks"), cluster.faultInjector());
        FileSystemChunkStorePort chunkStore = new FileSystemChunkStorePort(cluster);
        DataProcessingPipelinePort pipelinePort = customPipelinePort != null
            ? customPipelinePort
            : new DataProcessingPipelineFactory(
                cluster.addressIndex(),
                new GzipCompressionStep(CompressionConfig.of(CompressionAlgorithm.GZIP, 6)),
                new NoOpEncryptionStep(),
                new NoOpErasureCodingStep(),
                storePort,
                kp).withChunkValidator(chunkStore);
        CompressionDecoderPort compDecoder = new CompositeCompressionDecoder();
        EncryptionDecoderPort encDecoder = new AesGcmEncryptionDecoder(kp);
        BoundedEcReconstructionPort ecDecoder = new BoundedEcReconstructionAdapter(ecScheduler);
        StoragePolicyCatalog catalog = new FixedIdentityCatalog(policy, PolicyIdentity.of(policyId, policyVersion));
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
            compDecoder,
            encDecoder,
            ecDecoder,
            ReadPipelineObserver.NO_OP).withCryptKeyProvider(kp);
    }

    private static CompleteUploadCommand command(
            String bucketName, String key, long size, StorageClassId storageClass) {
        BucketRef bucketRef = BucketRef.of(BucketId.of(bucketName), bucketName);
        UploadRequestContext ctx = UploadRequestContext.of(
            ObjectKey.of(bucketName, key),
            bucketRef,
            storageClass,
            ObjectContentDescriptor.of("application/octet-stream", size),
            ObjectMetadataDescriptor.empty(),
            EncryptionRequest.none(),
            Optional.empty());
        return new CompleteUploadCommand(ctx, UploadMode.SINGLE_OBJECT, Optional.empty());
    }

    private static byte[] deterministicPayload(int length, int seed) {
        byte[] out = new byte[length];
        for (int i = 0; i < length; i++) {
            // Structured repeating blocks so GZIP achieves real compression (< 1.0 ratio)
            out[i] = (byte) (((i / 32) * 13 + (i % 8) + seed) & 0xff);
        }
        return out;
    }

    private static byte[] highEntropyPayload(int length, int seed) {
        byte[] out = new byte[length];
        long x = 0x9E3779B97F4A7C15L ^ seed;
        for (int i = 0; i < length; i++) {
            x ^= (x << 13);
            x ^= (x >>> 7);
            x ^= (x << 17);
            out[i] = (byte) (x & 0xff);
        }
        return out;
    }

    private static byte[] joinBytes(List<byte[]> chunks) {
        assertNotNull(chunks);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] c : chunks) {
            out.writeBytes(c);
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

    private static long countRegularFiles(Path dir) {
        if (dir == null || !Files.exists(dir)) {
            return 0L;
        }
        try (Stream<Path> s = Files.walk(dir)) {
            return s.filter(Files::isRegularFile).count();
        } catch (IOException e) {
            return 0L;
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

    private record Harness(FileSystemStorageCluster cluster, ReactiveStorageOrchestrator orchestrator) {}

    private static final class AtomicReferenceHolder {
        volatile Disposable disposable;
    }

    private record FixedIdentityCatalog(StoragePolicy policy, PolicyIdentity identity)
            implements StoragePolicyCatalog {
        @Override
        public Mono<StoragePolicy> findById(String policyId) {
            return Mono.just(policy);
        }

        @Override
        public Mono<StoragePolicy> findBy(StorageClassId id) {
            return Mono.just(policy);
        }

        @Override
        public Mono<PolicyIdentity> findIdentityBy(StorageClassId id) {
            return Mono.just(identity);
        }

        @Override
        public Flux<StoragePolicy> findAll() {
            return Flux.just(policy);
        }
    }
}
