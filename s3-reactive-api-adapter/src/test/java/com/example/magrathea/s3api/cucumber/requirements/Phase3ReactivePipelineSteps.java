package com.example.magrathea.s3api.cucumber.requirements;

import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveS3ObjectRepository;
import com.example.magrathea.storageengine.application.pipeline.StorageEvent;
import com.example.magrathea.storageengine.application.pipeline.StorageEventType;
import com.example.magrathea.storageengine.application.pipeline.StorageOperation;
import com.example.magrathea.storageengine.application.service.ReactiveStorageOrchestrator;
import com.example.magrathea.storageengine.domain.valueobject.ChunkId;
import com.example.magrathea.storageengine.domain.valueobject.NodeId;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemRecoveryScanner;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemStorageNode;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.PendingException;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.ApplicationContext;
import io.netty.buffer.PooledByteBufAllocator;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.NettyDataBuffer;
import org.springframework.core.io.buffer.NettyDataBufferFactory;
import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.http.server.reactive.ReactorHttpHandlerAdapter;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Properties;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * WebTestClient step definitions for Phase 3 reactive pipeline requirements.
 *
 * <p>This class implements the {@code @webclient} Examples rows from
 * {@code phase-3-reactive-pipeline.feature}. Steps that map to externally
 * observable S3 HTTP behavior are implemented using {@link WebTestClient}.
 * The runner combines client-driven request/response streams with test-only
 * StorageEvent and filesystem inspection where the shared Ability requires
 * internal evidence. Unsupported client-cancellation steps remain explicit
 * {@link PendingException} cases rather than being inferred from HTTP status.
 *
 * <p>Shared setup steps (bucket creation, filesystem root setup, storage
 * engine profile configuration) are reused from
 * {@link Phase2FilesystemReliabilitySteps} in the same glue package.
 */
public class Phase3ReactivePipelineSteps {

    private static final Path PROJECT_ROOT = Path.of("").toAbsolutePath().normalize();

    private static final long LARGE_OBJECT_SIZE = 256L * 1024 * 1024;
    private static final long PLAIN_OBJECT_SIZE = 8L * 1024 * 1024;
    private static final int LARGE_UPLOAD_BUFFER_SIZE = 64 * 1024;

    @Autowired
    private WebTestClient webTestClient;

    @Autowired
    @Qualifier("s3Routes")
    private RouterFunction<ServerResponse> s3Routes;

    /** Shared state managed by Phase2FilesystemReliabilitySteps (same glue package). */
    @Autowired
    private Phase2FilesystemReliabilitySteps.State state;

    @Autowired
    private RequirementsTestApp.MutableFileSystemWriteFaultInjector faultInjector;

    @Autowired
    private Phase3StorageEventRecorder eventRecorder;

    @Autowired
    private ReactiveStorageOrchestrator orchestrator;

    @Autowired
    private FileSystemRecoveryScanner recoveryScanner;

    @Autowired
    private ApplicationContext applicationContext;

    /** Phase 3–specific last HTTP response from the pipeline upload or read step. */
    private Response lastPipelineResponse;
    private List<String> manifestChunkIds = List.of();
    private LargeWebClientUpload largeUpload;
    private int configuredChunkSizeBytes;
    private int configuredInFlightChunks;
    private String largeUploadStorageClass;
    private Disposable cancellationSubscription;
    private DisposableServer cancellationServer;
    private long demandAtCancellation;
    private int expectedPersistedChunks;
    private String configuredFailureReason;
    private MessageDigest streamedHttpReadDigest;
    private long streamedHttpReadLength;
    private final AtomicReference<Throwable> cancellationFailure = new AtomicReference<>();

    @Before
    public void resetPhase3State() {
        lastPipelineResponse = null;
        manifestChunkIds = List.of();
        largeUpload = null;
        configuredChunkSizeBytes = 0;
        configuredInFlightChunks = 0;
        largeUploadStorageClass = null;
        cancellationSubscription = null;
        cancellationServer = null;
        demandAtCancellation = 0;
        expectedPersistedChunks = 0;
        configuredFailureReason = null;
        streamedHttpReadDigest = null;
        streamedHttpReadLength = 0;
        cancellationFailure.set(null);
        faultInjector.disable();
    }

    @After
    public void stopPhase3EventCapture() {
        if (cancellationSubscription != null && !cancellationSubscription.isDisposed()) {
            cancellationSubscription.dispose();
        }
        if (cancellationServer != null) {
            cancellationServer.disposeNow();
        }
        eventRecorder.reset();
    }

    // ── Background ────────────────────────────────────────────────────────────────

    @Given("reactive pipeline event capture is enabled for the selected validation mode")
    public void reactivePipelineEventCaptureIsEnabled() {
        eventRecorder.reset();
    }

    // ── REQ-PIPELINE-001 ─────────────────────────────────────────────────────────

    @When("the selected validation runner submits the fixture stream to the staged PutObject pipeline")
    public void selectedRunnerSubmitsFixtureToStagedPutObject() {
        assertInstanceOf(StorageEngineReactiveS3ObjectRepository.class,
            applicationContext.getBean(com.example.magrathea.objectstore.reactive.repository.application.S3ObjectCommandRepository.class));
        assertSame(orchestrator, applicationContext.getBean(ReactiveStorageOrchestrator.class));
        eventRecorder.observe(state.storageRoot);
        byte[] bytes = state.fixtureBytes.computeIfAbsent(state.fixtureFile, this::readFixture);
        lastPipelineResponse = putObject(state.bucket, state.objectKey, bytes);
        assertEquals(200, lastPipelineResponse.status(), lastPipelineResponse.bodyAsString());
    }

    @Then("the write pipeline is assembled from StorageStage instances named in the required write pipeline stage order")
    public void writePipelineUsesRequiredStorageStages() {
        assertEquals(requiredWriteOrder(), stageNames(
            capturedWriteEvents(state.bucket, state.objectKey), StorageEventType.STAGE_STARTED));
    }

    @Then("a single StorageContext carries bucket {string}, key {string}, request metadata, chunk decisions, manifest identifier, and cleanup handles across those stages")
    public void capturedWriteUsesSingleStorageContext(String bucket, String key) {
        List<StorageEvent> events = capturedWriteEvents(bucket, key);
        assertEquals(1, events.stream().map(StorageEvent::correlationId).distinct().count());
        assertTrue(events.stream().allMatch(event -> event.bucket().filter(bucket::equals).isPresent()));
        assertTrue(events.stream().allMatch(event -> event.objectKey().filter(key::equals).isPresent()));
        assertTrue(events.stream().anyMatch(event -> event.manifestId().isPresent()));
        StorageEvent.StageSucceeded chunks = succeeded(events, "chunk-persistence");
        assertTrue(chunks.measurements().chunks() > 0, "chunk decisions must reach persistence");
        assertEquals(1, succeeded(events, "manifest-persistence").measurements().manifests());
    }

    @Then("no manifest is committed before chunk-persistence succeeds for every referenced chunk")
    public void manifestPublicationWaitsForChunks() {
        var chunksSucceeded = eventRecorder.snapshot(StorageEventType.STAGE_SUCCEEDED, "chunk-persistence");
        var manifestStarted = eventRecorder.snapshot(StorageEventType.STAGE_STARTED, "manifest-persistence");
        assertTrue(chunksSucceeded.chunkFiles() > 0);
        assertEquals(0, chunksSucceeded.manifestFiles());
        assertEquals(0, manifestStarted.manifestFiles());
    }

    @Then("no object reference is committed before manifest-persistence succeeds")
    public void objectPublicationWaitsForManifest() {
        var manifestSucceeded = eventRecorder.snapshot(StorageEventType.STAGE_SUCCEEDED, "manifest-persistence");
        var objectStarted = eventRecorder.snapshot(StorageEventType.STAGE_STARTED, "object-index-persistence");
        assertEquals(1, manifestSucceeded.manifestFiles());
        assertEquals(0, manifestSucceeded.objectFiles());
        assertEquals(1, objectStarted.manifestFiles());
        assertEquals(0, objectStarted.objectFiles());
        assertEquals(0, eventRecorder.snapshot(StorageEventType.STAGE_SUCCEEDED,
            "object-index-persistence").objectFiles());
    }

    @Then("no content-address entry is published when the selected policy produces no dedup chunks")
    public void noContentAddressEntryForPlainPolicy() {
        assertEquals(0, eventRecorder.snapshot(StorageEventType.STAGE_SUCCEEDED, "chunk-persistence")
                .contentAddressFiles());
        assertEquals(0, eventRecorder.snapshot(StorageEventType.STAGE_SUCCEEDED, "manifest-persistence")
                .contentAddressFiles());
        assertEquals(0, eventRecorder.snapshot(StorageEventType.STAGE_STARTED, "object-index-persistence")
                .contentAddressFiles());
        assertEquals(0, eventRecorder.snapshot(StorageEventType.STAGE_SUCCEEDED, "object-index-persistence")
                .contentAddressFiles());
    }

    @Then("every committed manifest artifact reference uses a canonical UUID filename with a matching SHA-256 sidecar in its type-specific filesystem namespace")
    public void committedArtifactsUseCanonicalFilesystemLayout() {
        Properties manifest = loadProperties(onlyFile(state.storageRoot.resolve("metadata/manifests"), ".properties"));
        int artifactCount = manifestArtifactCount(manifest);
        assertTrue(artifactCount > 0, "committed manifest must reference at least one artifact");
        FileSystemStorageNode node = new FileSystemStorageNode(
                state.storageRoot.resolve("nodes/node-001"), NodeId.of("node-001"));
        for (int ordinal = 0; ordinal < artifactCount; ordinal++) {
            String prefix = manifestArtifactPrefix(manifest, ordinal);
            boolean wholeObject = "WHOLE_OBJECT".equals(manifest.getProperty(prefix + "kind"));
            UUID reference = UUID.fromString(manifestArtifactId(manifest, ordinal));
            Path data = state.storageRoot.resolve("nodes/node-001")
                    .resolve(wholeObject ? "whole-objects" : "chunks")
                    .resolve(reference.toString());
            Path sidecar = data.resolveSibling(data.getFileName() + ".sha256");
            assertTrue(Files.isRegularFile(data), "missing canonical storage artifact " + data);
            assertTrue(Files.isRegularFile(sidecar), "missing checksum sidecar " + sidecar);
            assertEquals(sha256Hex(readBytes(data)), readString(sidecar).trim());
            byte[] read = wholeObject
                    ? node.readWholeObject(ChunkId.of(reference)).block()
                    : node.read(ChunkId.of(reference)).block();
            assertArrayEquals(readBytes(data), read);
        }
    }

    @Then("a recovery scan of filesystem root {string} reports no incomplete chunk artifacts after publication")
    public void recoveryScanReportsNoIncompleteChunks(String storageRoot) {
        assertEquals(state.storageRoot, PROJECT_ROOT.resolve(storageRoot).normalize());
        assertTrue(recoveryScanner.scan(state.storageRoot).findings().isEmpty());
    }

    @Then("object-index-persistence writes no reconstructible per-version StoredObject record when deduplication is disabled")
    public void noReconstructibleStoredObjectRecordForPlainPolicy() {
        assertEquals(0, countRegularFiles(state.storageRoot.resolve("metadata/objects")));
        assertEquals(0, eventRecorder.snapshot(StorageEventType.STAGE_SUCCEEDED,
            "object-index-persistence").objectFiles());
    }

    @Then("after object-index-persistence and latest-object-reference publication succeed, the selected validation runner reads the committed object through its declared production read entry point and receives the exact bytes from fixture file {string}")
    public void webTestClientReadsCommittedBytes(String fixturePath) {
        Response response = getObject(state.bucket, state.objectKey);
        assertEquals(200, response.status(), response.bodyAsString());
        assertArrayEquals(state.fixtureBytes.computeIfAbsent(fixturePath, this::readFixture), response.body());
        assertTrue(countRegularFiles(state.storageRoot.resolve("nodes")) > 0, "committed chunks must exist");
        assertEquals(1, countRegularFiles(state.storageRoot.resolve("metadata/manifests")),
            "one committed manifest artifact must exist");
        assertEquals(0, countRegularFiles(state.storageRoot.resolve("metadata/objects")),
            "the manifest/reference authority must not create a duplicate version artifact");
        assertEquals(1, countRegularFiles(state.storageRoot.resolve("metadata/s3-object-references")),
            "one committed S3-to-manifest reference must exist");
    }

    // ── REQ-PIPELINE-014 ─────────────────────────────────────────────────────────

    @Given("storage class {string} disables multipart, deduplication, and erasure coding")
    public void plainStorageClassDisablesChunkProducers(String storageClass) {
        assertEquals("PLAIN", storageClass);
        largeUploadStorageClass = storageClass;
    }

    @Given("fixture file {string} is a deterministic 8 MiB object")
    public void deterministicPlainFixture(String fixturePath) throws IOException {
        Path file = PROJECT_ROOT.resolve(fixturePath).normalize();
        Files.createDirectories(file.getParent());
        try (FileChannel channel = FileChannel.open(file,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE)) {
            channel.position(PLAIN_OBJECT_SIZE - 1);
            channel.write(ByteBuffer.wrap(new byte[] {0}));
        }
        assertEquals(PLAIN_OBJECT_SIZE, Files.size(file));
        state.fixtureFile = fixturePath;
    }

    @When("the selected validation runner uploads the plain fixture to key {string}")
    public void selectedRunnerUploadsPlainFixture(String key) {
        state.objectKey = key;
        eventRecorder.observe(state.storageRoot);
        Flux<DataBuffer> body = Flux.range(0, Math.toIntExact(PLAIN_OBJECT_SIZE / LARGE_UPLOAD_BUFFER_SIZE))
                .map(ignored -> new NettyDataBufferFactory(PooledByteBufAllocator.DEFAULT)
                        .wrap(new byte[LARGE_UPLOAD_BUFFER_SIZE]));
        var result = webTestClient.put()
                .uri(URI.create("/" + state.bucket + "/" + state.objectKey))
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .header("x-amz-storage-class", largeUploadStorageClass)
                .contentLength(PLAIN_OBJECT_SIZE)
                .body(body, DataBuffer.class)
                .exchange()
                .expectBody(byte[].class)
                .returnResult();
        lastPipelineResponse = new Response(result.getStatus().value(),
                result.getResponseBody() == null ? new byte[0] : result.getResponseBody());
        assertEquals(200, lastPipelineResponse.status(), lastPipelineResponse.bodyAsString());
    }

    @Then("the chunking stage records a whole-object pass-through decision")
    public void chunkingRecordsWholeObjectPassThrough() {
        Properties manifest = loadProperties(onlyFile(state.storageRoot.resolve("metadata/manifests"), ".properties"));
        assertEquals(1, manifestArtifactCount(manifest));
        assertEquals("WHOLE_OBJECT", manifest.getProperty("artifact.0.kind"));
    }

    @Then("the manifest references one whole-object storage unit and zero chunk artifacts")
    public void manifestReferencesOneWholeObjectStorageUnit() {
        Properties manifest = loadProperties(onlyFile(state.storageRoot.resolve("metadata/manifests"), ".properties"));
        assertEquals(1, manifestArtifactCount(manifest));
        assertEquals("WHOLE_OBJECT", manifest.getProperty("artifact.0.kind"));
        assertTrue(manifest.stringPropertyNames().stream().noneMatch(name -> name.startsWith("chunk.")));
    }

    @Then("the whole-object namespace contains one data file with its SHA-256 sidecar while the chunk namespace is empty")
    public void wholeObjectNamespaceContainsDataAndSidecar() {
        Path wholeObjects = state.storageRoot.resolve("nodes/node-001/whole-objects");
        assertEquals(1, countRegularFiles(wholeObjects));
        assertEquals(1, countFilesMatching(wholeObjects,
                path -> path.getFileName().toString().endsWith(".sha256")));
        assertEquals(0, countRegularFiles(state.storageRoot.resolve("nodes/node-001/chunks")));
    }

    @Then("no dedup content-address entry, EC shard, or multipart part is created")
    public void noSegmentedArtifactsAreCreated() {
        assertEquals(0, countRegularFiles(state.storageRoot.resolve("metadata/content-address-index")));
        assertEquals(0, countRegularFiles(state.storageRoot.resolve("multipart")));
    }

    @Then("the S3 client reads the exact 8 MiB fixture bytes through the production read path")
    public void clientReadsExactPlainFixture() {
        Response response = getObject(state.bucket, state.objectKey);
        String readFailures = eventRecorder.events().stream()
                .filter(StorageEvent.StageFailed.class::isInstance)
                .map(StorageEvent.StageFailed.class::cast)
                .map(StorageEvent.StageFailed::reason)
                .reduce((left, right) -> left + "; " + right)
                .orElse("");
        assertEquals(200, response.status(), response.bodyAsString() + " failures=" + readFailures);
        assertEquals(PLAIN_OBJECT_SIZE, response.body().length);
        assertArrayEquals(readFixture(state.fixtureFile), response.body());
    }

    // ── REQ-PIPELINE-015 ─────────────────────────────────────────────────────────

    @Given("storage class {string} selects four data shards and two parity shards")
    public void storageClassSelectsFourDataAndTwoParityShards(String storageClass) {
        assertEquals("EC_4_2", storageClass);
        largeUploadStorageClass = storageClass;
    }

    @When("the selected validation runner uploads the EC fixture to key {string}")
    public void selectedRunnerUploadsEcFixture(String key) {
        state.objectKey = key;
        eventRecorder.observe(state.storageRoot);
        Flux<DataBuffer> body = Flux.range(0, Math.toIntExact(PLAIN_OBJECT_SIZE / LARGE_UPLOAD_BUFFER_SIZE))
                .map(ignored -> new NettyDataBufferFactory(PooledByteBufAllocator.DEFAULT)
                        .wrap(new byte[LARGE_UPLOAD_BUFFER_SIZE]));
        var result = webTestClient.put()
                .uri(URI.create("/" + state.bucket + "/" + state.objectKey))
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .header("x-amz-storage-class", largeUploadStorageClass)
                .contentLength(PLAIN_OBJECT_SIZE)
                .body(body, DataBuffer.class)
                .exchange()
                .expectBody(byte[].class)
                .returnResult();
        lastPipelineResponse = new Response(result.getStatus().value(),
                result.getResponseBody() == null ? new byte[0] : result.getResponseBody());
        assertEquals(200, lastPipelineResponse.status(), lastPipelineResponse.bodyAsString());
    }

    @Then("two bounded 4 MiB stripes persist eight ordered 1 MiB data shards and four parity shards")
    public void boundedEcStripesPersistExpectedShards() {
        Properties manifest = loadProperties(onlyFile(state.storageRoot.resolve("metadata/manifests"), ".properties"));
        assertEquals(12, manifestArtifactCount(manifest));
        long dataShards = java.util.stream.IntStream.range(0, 12)
                .filter(index -> "EC_DATA_SHARD".equals(manifest.getProperty("artifact." + index + ".kind")))
                .count();
        long parityShards = java.util.stream.IntStream.range(0, 12)
                .filter(index -> "EC_PARITY_SHARD".equals(manifest.getProperty("artifact." + index + ".kind")))
                .count();
        assertEquals(8, dataShards);
        assertEquals(4, parityShards);
        assertEquals(12, countRegularFiles(state.storageRoot.resolve("nodes/node-001/chunks")));
        assertEquals(0, countRegularFiles(state.storageRoot.resolve("nodes/node-001/whole-objects")));
    }

    @Then("the manifest distinguishes EC data and parity shards from dedup chunks and whole-object units")
    public void manifestDistinguishesEcShardKinds() {
        Properties manifest = loadProperties(onlyFile(state.storageRoot.resolve("metadata/manifests"), ".properties"));
        for (int index = 0; index < manifestArtifactCount(manifest); index++) {
            String kind = manifest.getProperty("artifact." + index + ".kind");
            assertTrue("EC_DATA_SHARD".equals(kind) || "EC_PARITY_SHARD".equals(kind));
        }
    }

    @Then("every shard checksum is validated before exact S3 readback through the bounded EC reconstruction port")
    public void everyShardChecksumValidatedBeforeReadback() {
        Properties manifest = loadProperties(onlyFile(state.storageRoot.resolve("metadata/manifests"), ".properties"));
        FileSystemStorageNode node = new FileSystemStorageNode(
                state.storageRoot.resolve("nodes/node-001"), NodeId.of("node-001"));
        for (int index = 0; index < manifestArtifactCount(manifest); index++) {
            UUID id = UUID.fromString(manifestArtifactId(manifest, index));
            assertNotNull(node.read(ChunkId.of(id)).block());
        }
        Response response = getObject(state.bucket, state.objectKey);
        assertEquals(200, response.status(), response.bodyAsString());
        assertEquals(PLAIN_OBJECT_SIZE, response.body().length);
        assertArrayEquals(readFixture(state.fixtureFile), response.body());
    }

    // ── REQ-PIPELINE-002 ─────────────────────────────────────────────────────────

    @Given("fixture file {string} is a deterministic 256 MiB object")
    public void fixtureFileIsADeterministic256MiBObject(String fixturePath) throws IOException {
        Path file = PROJECT_ROOT.resolve(fixturePath).normalize();
        Files.createDirectories(file.getParent());
        try (FileChannel channel = FileChannel.open(file,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE)) {
            channel.position(LARGE_OBJECT_SIZE - 1);
            channel.write(ByteBuffer.wrap(new byte[] {0}));
        }
        assertEquals(LARGE_OBJECT_SIZE, Files.size(file));
        state.fixtureFile = fixturePath;
    }

    @Given("storage class {string} selects the bounded streaming policy for this upload")
    public void storageClassSelectsBoundedStreamingPolicy(String storageClass) {
        assertEquals("PIPELINE", storageClass);
        largeUploadStorageClass = storageClass;
    }

    @Given("the write pipeline chunk size is {string} with at most {string} in-flight chunks")
    public void writePipelineChunkSizeWithAtMostInFlightChunks(String chunkSize, String maxInFlight) {
        assertEquals("1 MiB", chunkSize);
        configuredChunkSizeBytes = 1024 * 1024;
        configuredInFlightChunks = Integer.parseInt(maxInFlight);
        assertEquals(4, configuredInFlightChunks);
    }

    @Given("the upload body is supplied as a demand-controlled stream for bucket {string} and key {string}")
    public void uploadBodyIsSuppliedAsDemandControlledStream(String bucket, String key) {
        assertEquals(state.bucket, bucket);
        state.objectKey = key;
        largeUpload = new LargeWebClientUpload();
    }

    @When("the selected validation runner uploads fixture file {string} through the staged PutObject pipeline")
    public void selectedValidationRunnerUploadsFixture(String fixturePath) {
        assertEquals(state.fixtureFile, fixturePath);
        if (largeUpload == null) {
            eventRecorder.observe(state.storageRoot);
            byte[] bytes = state.fixtureBytes.computeIfAbsent(fixturePath, this::readFixture);
            lastPipelineResponse = putObject(state.bucket, state.objectKey, bytes);
            return;
        }
        eventRecorder.observe(state.storageRoot);
        var result = webTestClient.put()
                .uri(URI.create("/" + state.bucket + "/" + state.objectKey))
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .header("x-amz-storage-class", largeUploadStorageClass)
                .contentLength(LARGE_OBJECT_SIZE)
                .body(largeUpload.flux(), DataBuffer.class)
                .exchange()
                .expectBody(byte[].class)
                .returnResult();
        lastPipelineResponse = new Response(result.getStatus().value(),
                result.getResponseBody() == null ? new byte[0] : result.getResponseBody());
        assertEquals(200, lastPipelineResponse.status(), lastPipelineResponse.bodyAsString());
    }

    @Then("chunking emits exactly 256 ordered 1 MiB policy windows independently of the 64 KiB upload buffers")
    public void chunkingEmitsOrderedChunksNoLargerThanConfiguredChunkSize() {
        Properties manifest = largeObjectManifest();
        int chunkCount = manifestArtifactCount(manifest);
        assertEquals(LARGE_OBJECT_SIZE / configuredChunkSizeBytes, chunkCount);
        for (int ordinal = 0; ordinal < chunkCount; ordinal++) {
            assertEquals(configuredChunkSizeBytes,
                    Long.parseLong(manifest.getProperty(
                            manifestArtifactPrefix(manifest, ordinal) + "originalSize")));
            UUID.fromString(manifestArtifactId(manifest, ordinal));
        }
    }

    @Then("chunk-persistence requests more chunks only as downstream capacity becomes available")
    public void chunkPersistenceRequestsMoreChunksOnlyAsCapacityBecomesAvailable() {
        assertTrue(largeUpload.maxSingleRequest() > 0);
        assertTrue(largeUpload.maxSingleRequest() <= configuredInFlightChunks,
                "maximum observed request was " + largeUpload.maxSingleRequest());
        assertEquals(LARGE_OBJECT_SIZE / LARGE_UPLOAD_BUFFER_SIZE, largeUpload.emittedBuffers());
    }

    @Then("the number of payload buffers retained in memory never exceeds the configured in-flight chunk limit")
    public void retainedPayloadChunksNeverExceedInFlightChunkLimit() {
        assertTrue(largeUpload.maxLivePayloadBuffers() <= configuredInFlightChunks,
                "maximum live payload buffers was " + largeUpload.maxLivePayloadBuffers());
        assertTrue(largeUpload.allPayloadBuffersReleased(), "all request payload buffers must be released");
    }

    @Then("the measured payload memory retained by the pipeline remains bounded by the configured chunk window plus codec overhead, not by total object size")
    public void measuredPayloadMemoryRemainsBuffered() {
        long measuredLivePayloadBytes = largeUpload.maxLivePayloadBuffers() * LARGE_UPLOAD_BUFFER_SIZE;
        long chunkWindowAndCopyBound = 2L * configuredChunkSizeBytes;
        assertTrue(measuredLivePayloadBytes + chunkWindowAndCopyBound
                <= (long) configuredInFlightChunks * configuredChunkSizeBytes);
        assertTrue(measuredLivePayloadBytes + chunkWindowAndCopyBound < LARGE_OBJECT_SIZE);
    }

    @Then("the committed manifest references all chunks in write order with the correct total object length")
    public void committedManifestReferencesAllChunksInWriteOrder() {
        Properties manifest = largeObjectManifest();
        int chunkCount = manifestArtifactCount(manifest);
        long totalLength = 0;
        List<String> orderedChunkIds = new ArrayList<>();
        for (int ordinal = 0; ordinal < chunkCount; ordinal++) {
            totalLength += Long.parseLong(manifest.getProperty(manifestArtifactPrefix(manifest, ordinal) + "originalSize"));
            orderedChunkIds.add(manifestArtifactId(manifest, ordinal));
        }
        assertEquals(LARGE_OBJECT_SIZE, totalLength);
        assertEquals(chunkCount, orderedChunkIds.stream().distinct().count());
    }

    @Then("production object-content stages do not perform a global reduce, collectList, or whole-object byte-array assembly over the 256 MiB body")
    public void productionStagesDoNotPerformGlobalReduce() throws IOException {
        String dedup = Files.readString(repositoryRoot().resolve(
                "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/FixedWindowDedupStep.java"));
        String store = Files.readString(repositoryRoot().resolve(
                "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/FileSystemStorePort.java"));
        assertFalse(dedup.contains("DataBufferUtils.join"));
        assertFalse(dedup.contains("readAllBytes("));
        assertFalse(store.contains("DataBufferUtils.join"));
        assertFalse(store.contains("readAllBytes("));
    }

    @Then("the S3 client can read bucket {string} and key {string} and receive the exact bytes from fixture file {string}")
    public void s3ClientCanReadBucketAndKeyAndReceiveExactBytes(String bucket, String key, String fixturePath)
            throws NoSuchAlgorithmException, IOException {
        MessageDigest expected = digestFile(PROJECT_ROOT.resolve(fixturePath));
        MessageDigest actual = MessageDigest.getInstance("SHA-256");
        AtomicLong actualLength = new AtomicLong();
        var result = webTestClient.get()
                .uri(URI.create("/" + bucket + "/" + key))
                .exchange()
                .expectStatus().isOk()
                .returnResult(DataBuffer.class);
        result.getResponseBody().doOnNext(buffer -> {
            byte[] bytes = new byte[buffer.readableByteCount()];
            try {
                buffer.read(bytes);
                actual.update(bytes);
                actualLength.addAndGet(bytes.length);
            } finally {
                DataBufferUtils.release(buffer);
            }
        }).then().block();
        assertEquals(LARGE_OBJECT_SIZE, actualLength.get());
        assertArrayEquals(expected.digest(), actual.digest());
    }

    // ── REQ-PIPELINE-003 ─────────────────────────────────────────────────────────

    @Given("a committed object exists in bucket {string} at key {string} uploaded from fixture file {string}")
    public void aCommittedObjectExistsInBucket(String bucket, String key, String fixturePath)
            throws IOException {
        eventRecorder.observe(state.storageRoot);
        fixtureFileIsADeterministic256MiBObject(fixturePath);
        state.bucket = bucket;
        state.objectKey = key;
        largeUpload = new LargeWebClientUpload();
        var result = webTestClient.put()
                .uri(URI.create("/" + bucket + "/" + key))
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .header("x-amz-storage-class", largeUploadStorageClass)
                .contentLength(LARGE_OBJECT_SIZE)
                .body(largeUpload.flux(), DataBuffer.class)
                .exchange()
                .expectBody(byte[].class)
                .returnResult();
        assertEquals(200, result.getStatus().value(),
                "Expected committed object upload to succeed");
        assertTrue(largeUpload.allPayloadBuffersReleased());
    }

    @Then("the committed manifest lists multiple chunks with stable ordinal positions and checksums")
    public void committedManifestListsMultipleChunks() {
        Path manifest = onlyFile(state.storageRoot.resolve("metadata/manifests"), ".properties");
        Properties properties = new Properties();
        try (InputStream input = Files.newInputStream(manifest)) {
            properties.load(input);
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
        int count = manifestArtifactCount(properties);
        assertTrue(count > 1, "committed manifest must contain multiple ordered chunks");
        List<String> ids = new ArrayList<>();
        for (int ordinal = 0; ordinal < count; ordinal++) {
            String prefix = manifestArtifactPrefix(properties, ordinal);
            ids.add(manifestArtifactId(properties, ordinal));
            assertNotNull(properties.getProperty(prefix + "finalChecksum.algorithm"));
            assertFalse(properties.getProperty(prefix + "finalChecksum.value").isBlank());
        }
        manifestChunkIds = List.copyOf(ids);
    }

    @When("the selected validation runner reads bucket {string} and key {string} through the staged GetObject pipeline")
    public void selectedValidationRunnerReadsThroughPipeline(String bucket, String key)
            throws NoSuchAlgorithmException {
        streamedHttpReadDigest = MessageDigest.getInstance("SHA-256");
        streamedHttpReadLength = 0;
        var result = webTestClient.get()
                .uri(URI.create("/" + bucket + "/" + key))
                .exchange()
                .returnResult(DataBuffer.class);
        lastPipelineResponse = new Response(result.getStatus().value(), new byte[0]);
        result.getResponseBody().doOnNext(buffer -> {
            byte[] bytes = new byte[buffer.readableByteCount()];
            try {
                buffer.read(bytes);
                streamedHttpReadDigest.update(bytes);
                streamedHttpReadLength += bytes.length;
            } finally {
                DataBufferUtils.release(buffer);
            }
        }).then().block();
    }

    @Then("StorageEvent records show start and success for the write stages in this exact order:")
    public void storageEventRecordsShowWriteStagesInOrder(DataTable stages) {
        List<String> expected = stages.asLists().stream().skip(1).map(List::getFirst).toList();
        List<StorageEvent> events = capturedWriteEvents(state.bucket, state.objectKey);
        assertEquals(expected, stageNames(events, StorageEventType.STAGE_STARTED));
        assertEquals(expected, stageNames(events, StorageEventType.STAGE_SUCCEEDED));
    }

    @Then("StorageEvent records show start and success for the read stages in this exact order:")
    public void storageEventRecordsShowReadStagesInOrder(DataTable stages) {
        List<String> expected = stages.asLists().stream().skip(1).map(List::getFirst).toList();
        List<StorageEvent> reads = eventRecorder.events().stream()
                .filter(event -> event.operation() == StorageOperation.READ).toList();
        assertEquals(expected, stageNames(reads, StorageEventType.STAGE_STARTED));
        assertEquals(expected, stageNames(reads, StorageEventType.STAGE_SUCCEEDED));
    }

    @Then("chunk-reading emits chunks in the same ordinal order recorded in the committed manifest")
    public void chunkReadingEmitsChunksInManifestOrdinalOrder() {
        List<Phase3StorageEventRecorder.ReadObservation> emitted = eventRecorder.readObservations().stream()
                .filter(observation -> observation.kind().equals("emitted")).toList();
        assertEquals(java.util.stream.IntStream.range(0, manifestChunkIds.size()).boxed().toList(),
                emitted.stream().map(Phase3StorageEventRecorder.ReadObservation::ordinal).toList());
        assertEquals(manifestChunkIds, emitted.stream()
                .map(Phase3StorageEventRecorder.ReadObservation::chunkId).toList());
    }

    @Then("response-streaming begins after the first bounded filesystem buffer is available, without waiting for every artifact to be read")
    public void responseStreamingBeginsAfterFirstFilesystemBuffer() {
        List<Phase3StorageEventRecorder.ReadObservation> observations = eventRecorder.readObservations();
        int firstRequested = firstObservation(observations, "requested");
        int firstEmitted = firstObservation(observations, "emitted");
        int firstCompleted = firstObservation(observations, "verified");
        assertTrue(firstRequested >= 0 && firstRequested < firstEmitted,
                "artifact open must precede its first response buffer");
        assertTrue(firstEmitted < firstCompleted,
                "the first response buffer must not wait for complete artifact consumption");
        long readsBeforeFirstEmission = observations.subList(0, firstEmitted).stream()
                .filter(value -> value.kind().equals("requested")).count();
        assertTrue(readsBeforeFirstEmission < manifestChunkIds.size(),
                "response must begin before all manifest artifacts are opened");
    }

    @Then("downstream response demand controls how many chunks are read ahead")
    public void downstreamResponseDemandControlsChunksReadAhead() {
        int verified = 0;
        int emitted = 0;
        int maxAhead = 0;
        for (var observation : eventRecorder.readObservations()) {
            if (observation.kind().equals("verified")) verified++;
            if (observation.kind().equals("emitted")) emitted++;
            maxAhead = Math.max(maxAhead, verified - emitted);
        }
        assertTrue(eventRecorder.readObservations().stream().anyMatch(value -> value.kind().equals("demand")));
        assertTrue(maxAhead <= 1, "production read path must retain at most one verified chunk ahead");
    }

    @Then("the HTTP adapter validates one committed manifest and inverse-descriptor snapshot plus ordinary artifact metadata without reading complete payload bytes before response commitment")
    public void httpAdapterValidatesMetadataWithoutPayloadPreflight() throws IOException {
        Path root = repositoryRoot();
        String handler = Files.readString(root.resolve(
                "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/adapter/web/S3ObjectOperationsHandler.java"));
        String service = Files.readString(root.resolve(
                "object-store-reactive-application/src/main/java/com/example/magrathea/reactive/application/service/ReactiveObjectService.java"));
        String queryRepositoryPort = Files.readString(root.resolve(
                "object-store-reactive-repository-application/src/main/java/com/example/magrathea/objectstorage/reactive/repository/application/S3ObjectQueryRepository.java"));
        String storageEngineRepository = Files.readString(root.resolve(
                "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/StorageEngineReactiveS3ObjectRepository.java"));
        String clusterRepository = Files.readString(root.resolve(
                "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/ClusterReactiveS3ObjectRepository.java"));
        String orchestratorSource = Files.readString(root.resolve(
                "storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/service/ReactiveStorageOrchestrator.java"));

        assertTrue(handler.contains("getIntegrityVerifiedObjectWithContent(objectKey)"));
        String integrityUseCase = service.substring(
                service.indexOf("public Mono<ObjectWithContent> getIntegrityVerifiedObjectWithContent"),
                service.indexOf("public Mono<Flux<DataBuffer>> getObjectTorrent"));
        assertTrue(integrityUseCase.contains("getObject(objectKey)"));
        assertTrue(integrityUseCase.contains(
                ".prepareIntegrityVerifiedContent(object.key())"));
        assertTrue(integrityUseCase.contains("new ObjectWithContent(object, content)"));
        assertFalse(integrityUseCase.contains("validateContentIntegrity("));

        String defaultValidationPolicy = queryRepositoryPort.substring(
                queryRepositoryPort.indexOf("default boolean requiresPreResponseIntegrityValidation()"),
                queryRepositoryPort.indexOf("// ── Phase F object config queries"));
        assertTrue(defaultValidationPolicy.contains("return true;"),
                "ordinary repositories must retain pre-response integrity validation");
        assertTrue(defaultValidationPolicy.contains(
                "default Mono<Flux<DataBuffer>> prepareIntegrityVerifiedContent(ObjectKey key)"));
        assertTrue(defaultValidationPolicy.contains("validateContentIntegrity(key)"));
        String storageEngineValidation = storageEngineRepository.substring(
                storageEngineRepository.indexOf("public Mono<Void> validateContentIntegrity("),
                storageEngineRepository.indexOf("private Mono<ManifestId> resolveManifestId("));
        assertTrue(storageEngineValidation.contains("acquireCurrentManifest(key)"));
        assertTrue(storageEngineValidation.contains("orchestrator.validateReadable("));
        assertTrue(storageEngineValidation.contains(
                "acquired.manifestId(), key.bucket(), key.key())"));
        assertTrue(storageEngineValidation.contains(
                "public Mono<Flux<DataBuffer>> prepareIntegrityVerifiedContent("));
        assertTrue(storageEngineValidation.contains("orchestrator.prepareReadBuffers("));
        assertTrue(storageEngineValidation.contains("responseBufferFactory"));

        String preparedRead = orchestratorSource.substring(
                orchestratorSource.indexOf("public Mono<Flux<DataBuffer>> prepareReadBuffers("),
                orchestratorSource.indexOf("public Mono<Void> validateReadable"));
        assertTrue(preparedRead.contains("readPipelineStages(responseBufferFactory)"));
        String committedPlanning = orchestratorSource.substring(
                orchestratorSource.indexOf("private Mono<StorageContext> planRead("),
                orchestratorSource.indexOf("private Mono<StorageContext> prepareChunkReading("));
        assertEquals(1, occurrences(committedPlanning,
                "objectManifestRepository.findCommittedSnapshot("));
        assertEquals(0, occurrences(committedPlanning, "objectManifestRepository.findBy("));
        assertEquals(0, occurrences(committedPlanning, "findCompressionDescriptor("));
        assertEquals(0, occurrences(committedPlanning, "findEncryptionDescriptor("));

        String ordinaryPreparation = orchestratorSource.substring(
                orchestratorSource.indexOf("private Mono<StorageContext> prepareOrdinaryChunkReading("),
                orchestratorSource.indexOf("private boolean isEcManifest("));
        assertEquals(1, occurrences(ordinaryPreparation,
                "chunkStorePort.prepareReadBufferStream("));
        assertTrue(ordinaryPreparation.contains("artifactRead.content()"));
        assertTrue(ordinaryPreparation.contains("Collectors.toUnmodifiableList()"));
        assertFalse(ordinaryPreparation.contains("chunkStorePort.readStream("));
        assertFalse(ordinaryPreparation.contains("chunkStorePort.read("));
        assertFalse(ordinaryPreparation.contains("collectList("));
        assertFalse(ordinaryPreparation.contains("readAllBytes("));
        assertFalse(ordinaryPreparation.contains("byte[]"));

        String boundedEcStripe = orchestratorSource.substring(
                orchestratorSource.indexOf(
                        "private Mono<BoundedEcReconstructionPort.VerifiedStripe> reconstructStripe("),
                orchestratorSource.indexOf(
                        "private static List<DataBuffer> bufferForVerifiedStripe("));
        assertEquals(1, occurrences(boundedEcStripe, ".collectList()"));
        assertTrue(boundedEcStripe.contains("survivorCandidateCount != dataBlocks"));
        assertTrue(boundedEcStripe.contains("survivors.size() != dataBlocks"));
        assertFalse(boundedEcStripe.contains("readAllBytes("));
        assertFalse(boundedEcStripe.contains("toByteArray("));

        String clusterValidationPolicy = clusterRepository.substring(
                clusterRepository.indexOf("public boolean requiresPreResponseIntegrityValidation()"),
                clusterRepository.indexOf("public Mono<LegalHold> findLegalHold"));
        assertTrue(clusterValidationPolicy.contains("return false;"));
        assertFalse(clusterValidationPolicy.contains("return true;"));
        String clusterRead = clusterRepository.substring(
                clusterRepository.indexOf("public Flux<DataBuffer> getContent(ObjectKey key)"),
                clusterRepository.indexOf("public Mono<Void> validateContentIntegrity(ObjectKey key)"));
        int ecRead = clusterRead.indexOf("reconstructedEcStream(reference)");
        int missingRepair = clusterRead.indexOf("repairMissingBeforeResponse(reference)");
        int responseStream = clusterRead.indexOf("verifiedLocalStream(current)");
        int corruptRepair = clusterRead.indexOf("scheduleAfterIntegrityFailure(current)");
        assertTrue(ecRead >= 0 && ecRead < missingRepair,
                "an authoritative EC reference must select its bounded reconstruction path");
        assertTrue(missingRepair < responseStream);
        assertTrue(responseStream < corruptRepair);
        assertEquals(responseStream, clusterRead.lastIndexOf("verifiedLocalStream(current)"),
                "the whole-object cluster response path must open one integrity-verifying stream");
        assertTrue(clusterRead.contains(".thenMany(Flux.error(failure))"),
                "a corrupt response pass must fail while scheduling durable repair for a later read");
        assertFalse(clusterRead.contains("validateContentIntegrity("));
        assertFalse(clusterRead.contains("collectList("));
        assertFalse(clusterRead.contains("DataBufferUtils.join"));
        assertFalse(clusterRead.contains(".cache("));
        assertFalse(clusterRead.contains(".repeat("));
        String verifiedClusterStream = clusterRepository.substring(
                clusterRepository.indexOf("private Flux<DataBuffer> verifiedLocalStream("),
                clusterRepository.indexOf("private static S3Object restore("));
        assertTrue(verifiedClusterStream.contains("localArtifacts.openPublished(reference.artifactId())"));
        assertTrue(verifiedClusterStream.contains("Flux.<DataBuffer>generate(sink -> reader.read(sink))"));
        assertFalse(verifiedClusterStream.contains("collectList("));
        assertFalse(verifiedClusterStream.contains("DataBufferUtils.join"));
        assertFalse(verifiedClusterStream.contains("readAllBytes("));
    }

    @Then("each persisted payload artifact is opened once for the response stream")
    public void eachPersistedArtifactIsOpenedOnce() {
        List<Phase3StorageEventRecorder.ReadObservation> requested = eventRecorder.readObservations().stream()
                .filter(observation -> observation.kind().equals("requested"))
                .toList();
        assertEquals(manifestChunkIds.size(), requested.size());
        assertEquals(manifestChunkIds, requested.stream()
                .map(Phase3StorageEventRecorder.ReadObservation::chunkId).toList());
    }

    @Then("production read stages never globally aggregate object content; ordinary reads collect only immutable prepared handles and EC reads collect at most k survivor arrays for one bounded stripe")
    public void productionReadStagesDoNotPerformGlobalReduce() {
        String orchestratorSource = sourceText(
                "storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/service/ReactiveStorageOrchestrator.java");
        String ordinaryRead = sourceRange(orchestratorSource,
                "private Mono<StorageContext> prepareOrdinaryChunkReading",
                "private boolean isEcManifest");
        assertTrue(ordinaryRead.contains("PreparedArtifactRead"));
        assertTrue(ordinaryRead.contains("Collectors.toUnmodifiableList()"));
        assertNoObjectContentAggregation(ordinaryRead, false);

        String boundedStripeRead = sourceRange(orchestratorSource,
                "private Mono<BoundedEcReconstructionPort.VerifiedStripe> reconstructStripe",
                "private static List<DataBuffer> bufferForVerifiedStripe");
        assertEquals(1, occurrences(boundedStripeRead, ".collectList()"));
        assertTrue(boundedStripeRead.contains("survivorCandidateCount != dataBlocks"));
        assertTrue(boundedStripeRead.contains("survivors.size() != dataBlocks"));
        assertNoObjectContentAggregation(boundedStripeRead, true);

        assertReadPathHasNoAggregation(
                "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/StorageEngineReactiveS3ObjectRepository.java",
                "public Flux<DataBuffer> getContent", "// ── Phase F object config queries");
        assertReadPathHasNoAggregation(
                "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/adapter/web/S3ObjectOperationsHandler.java",
                "public Mono<ServerResponse> getObject", "private Mono<ServerResponse> serveRange");
    }

    @Then("the streamed S3 response bytes exactly match fixture file {string}")
    public void streamedS3ResponseBytesExactlyMatchFixtureFile(String fixturePath)
            throws IOException, NoSuchAlgorithmException {
        assertNotNull(lastPipelineResponse, "a pipeline GET response should have been captured");
        assertEquals(200, lastPipelineResponse.status(), lastPipelineResponse.bodyAsString());
        assertEquals(LARGE_OBJECT_SIZE, streamedHttpReadLength);
        assertArrayEquals(digestFile(PROJECT_ROOT.resolve(fixturePath)).digest(),
                streamedHttpReadDigest.digest());
    }

    // ── REQ-PIPELINE-004 ─────────────────────────────────────────────────────────

    /**
     * Maps the declared stage name to the available {@link RequirementsTestApp.MutableFileSystemWriteFaultInjector}.
     * Only {@code chunk-persistence} and {@code manifest-persistence} stage faults are supported
     * via the existing injector; other stage faults require StorageStage-level injection.
     */
    @Given("the pipeline failure injector causes stage {string} to fail with reason {string}")
    public void pipelineFailureInjectorCausesStageToFail(String failingStage, String failureReason) {
        configuredFailureReason = failureReason;
        switch (failingStage) {
            case "chunk-persistence" -> faultInjector.interruptAfterChunkTempWrite(false, failureReason);
            case "manifest-persistence" -> faultInjector.interruptAfterManifestTempWrite(false, failureReason);
            default -> throw new PendingException(
                    "REQ-PIPELINE-004: no fault injector is wired for pipeline stage '" + failingStage
                    + "'. Only chunk-persistence and manifest-persistence faults are available via"
                    + " MutableFileSystemWriteFaultInjector. Other stage faults require StorageStage"
                    + "-level injection.");
        }
    }

    @Then("the pipeline emits exactly one StorageEvent failure for stage {string} with reason {string}")
    public void pipelineEmitsExactlyOneStorageEventFailure(String failingStage, String failureReason) {
        List<StorageEvent.StageFailed> failures = capturedWriteEvents(state.bucket, state.objectKey).stream()
                .filter(StorageEvent.StageFailed.class::isInstance)
                .map(StorageEvent.StageFailed.class::cast)
                .toList();
        assertEquals(1, failures.size(), "the failed write must publish one typed StageFailed event");
        assertEquals(failingStage, failures.getFirst().stageName());
        assertEquals(failureReason, failures.getFirst().reason());
    }

    @Then("no stage after {string} emits a success event for this StorageContext")
    public void noStageAfterEmitsSuccessEvent(String failingStage) {
        int failedIndex = requiredWriteOrder().indexOf(failingStage);
        assertTrue(failedIndex >= 0);
        List<String> succeeded = stageNames(capturedWriteEvents(state.bucket, state.objectKey),
                StorageEventType.STAGE_SUCCEEDED);
        assertTrue(succeeded.stream().noneMatch(stage -> requiredWriteOrder().indexOf(stage) > failedIndex),
                "no later stage may succeed after " + failingStage + ": " + succeeded);
    }

    @Then("cleanup events run for every completed stage that owns temporary files, open buffers, or object publication handles")
    public void cleanupEventsRunForEveryCompletedStage() {
        List<String> succeeded = stageNames(capturedWriteEvents(state.bucket, state.objectKey),
                StorageEventType.STAGE_SUCCEEDED);
        List<String> expectedCleanup = new ArrayList<>();
        if (succeeded.contains("chunk-persistence")) expectedCleanup.add("chunk-persistence");
        if (succeeded.contains("chunking")) expectedCleanup.add("chunking");
        List<String> actualCleanup = capturedWriteEvents(state.bucket, state.objectKey).stream()
                .filter(StorageEvent.CleanupCompleted.class::isInstance)
                .map(event -> event.outcome().orElseThrow()).toList();
        assertEquals(expectedCleanup, actualCleanup);
    }

    @Then("all temporary files created for the failed write are removed or quarantined in filesystem root {string}")
    public void allTemporaryFilesCreatedForFailedWriteAreRemovedOrQuarantined(String storageRoot) {
        assertEquals(state.storageRoot, PROJECT_ROOT.resolve(storageRoot).normalize());
        assertEquals(0, countFilesMatching(state.storageRoot,
                path -> path.getFileName().toString().contains(".tmp.")),
                "failed staged writes must leave no temporary artifacts");
        assertEquals(0, countFilesMatching(state.storageRoot.resolve("nodes"), path -> true),
                "failed staged writes must remove unpublished chunk data and checksum sidecars");
        assertEquals(0, countFilesMatching(
                state.storageRoot.resolve("metadata/content-address-index"), path -> true),
                "failed staged writes must remove unpublished content-address references");
    }

    @Then("no committed manifest or object reference is published for bucket {string} and key {string}")
    public void noCommittedManifestOrObjectReferenceIsPublished(String bucket, String key) {
        assertEquals(state.bucket, bucket);
        assertEquals(state.objectKey, key);
        assertEquals(0, countFilesMatching(state.storageRoot.resolve("metadata/manifests"), path -> true));
        assertEquals(0, countFilesMatching(state.storageRoot.resolve("metadata/objects"), path -> true));
        assertEquals(0, countFilesMatching(state.storageRoot.resolve("metadata/s3-object-references"), path -> true));
    }

    @Then("the S3 PutObject response exposes a deterministic storage failure rather than a partial success")
    public void s3PutObjectResponseExposesDeterministicStorageFailure() {
        // HTTP-observable: the PutObject response must signal an error status.
        assertNotNull(lastPipelineResponse, "a pipeline PUT response should have been captured");
        assertEquals(500, lastPipelineResponse.status(), lastPipelineResponse.bodyAsString());
        assertTrue(lastPipelineResponse.bodyAsString().contains("<Code>InternalError</Code>"),
                "the S3 error code must be deterministic: " + lastPipelineResponse.bodyAsString());
        assertTrue(lastPipelineResponse.bodyAsString().contains(configuredFailureReason),
                "the declared fault reason must be exposed: " + lastPipelineResponse.bodyAsString());
    }

    @Then("a later S3 GetObject for bucket {string} and key {string} reports that the object is absent")
    public void laterS3GetObjectReportsThatObjectIsAbsent(String bucket, String key) {
        // HTTP-observable: after a failed upload the object must not be accessible.
        Response response = getObject(bucket, key);
        assertEquals(404, response.status(),
                "GetObject after failed upload should return 404 but got: "
                + response.status() + " " + response.bodyAsString());
    }

    // ── REQ-PIPELINE-005 ─────────────────────────────────────────────────────────

    @Given("a demand-controlled upload remains open after exactly {string} unpublished chunks are atomically persisted for bucket {string} and key {string}")
    public void stagedPutObjectPipelineHasPersistedUnpublishedChunks(String chunkCount, String bucket, String key) {
        assertEquals(state.bucket, bucket);
        assertEquals("PIPELINE", largeUploadStorageClass);
        state.objectKey = key;
        expectedPersistedChunks = Integer.parseInt(chunkCount);
        assertEquals(0, configuredChunkSizeBytes % LARGE_UPLOAD_BUFFER_SIZE);
        largeUpload = LargeWebClientUpload.demandControlled();
        eventRecorder.observe(state.storageRoot);
        cancellationServer = HttpServer.create()
                .host("127.0.0.1")
                .port(0)
                .handle(new ReactorHttpHandlerAdapter(RouterFunctions.toHttpHandler(s3Routes)))
                .bindNow();
        WebClient cancellableClient = WebClient.builder()
                .baseUrl("http://127.0.0.1:" + cancellationServer.port())
                .clientConnector(new ReactorClientHttpConnector())
                .build();
        cancellationSubscription = cancellableClient.put()
                .uri("/" + bucket + "/" + key)
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .header("x-amz-storage-class", largeUploadStorageClass)
                .contentLength(LARGE_OBJECT_SIZE)
                .body(largeUpload.flux(), DataBuffer.class)
                .retrieve()
                .toBodilessEntity()
                .subscribe(ignored -> { }, cancellationFailure::set);
        int buffersPerChunk = configuredChunkSizeBytes / LARGE_UPLOAD_BUFFER_SIZE;
        largeUpload.emitExactly((long) expectedPersistedChunks * buffersPerChunk);
        await(() -> countRegularFiles(state.storageRoot.resolve("nodes")) == expectedPersistedChunks
                        || cancellationFailure.get() != null,
                "exact persisted unpublished chunk count");
        assertNull(cancellationFailure.get(), () -> "cancellable HTTP request failed: " + cancellationFailure.get());
        assertEquals(expectedPersistedChunks,
                countRegularFiles(state.storageRoot.resolve("nodes")));
        assertEquals((long) expectedPersistedChunks * buffersPerChunk,
                largeUpload.emittedBuffers());
        assertFalse(largeUpload.cancelled());
        assertFalse(cancellationSubscription.isDisposed(),
                "demand-controlled HTTP upload must remain open before cancellation");
        assertEquals(0, countFilesMatching(state.storageRoot.resolve("metadata/manifests"), path -> true));
    }

    @When("the selected validation runner cancels the upload subscription before manifest-persistence starts")
    public void selectedValidationRunnerCancelsUploadBeforeManifestPersistence() {
        assertNotNull(cancellationSubscription);
        assertFalse(cancellationSubscription.isDisposed(), "upload must still be active before cancellation");
        cancellationSubscription.dispose();
        await(largeUpload::cancelled, "upstream request publisher cancellation");
        demandAtCancellation = largeUpload.totalRequested();
        await(() -> capturedWriteEvents(state.bucket, state.objectKey).stream()
                .anyMatch(event -> event.type() == StorageEventType.STAGE_CANCELLED),
                "pipeline cancellation event");
    }

    @Then("the pipeline emits a cancellation StorageEvent for the active StorageContext")
    public void pipelineEmitsCancellationStorageEvent() {
        List<StorageEvent> cancelled = capturedWriteEvents(state.bucket, state.objectKey).stream()
                .filter(event -> event.type() == StorageEventType.STAGE_CANCELLED)
                .toList();
        assertEquals(1, cancelled.size());
        assertEquals("chunk-persistence", cancelled.getFirst().stageName());
    }

    @Then("cancellation cleanup is owned by the reactive pipeline lifecycle rather than a detached subscription")
    public void cancellationCleanupIsOwnedByReactiveLifecycle() throws IOException {
        String executor = Files.readString(repositoryRoot().resolve(
                "storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/pipeline/StoragePipelineExecutor.java"));
        String orchestratorSource = Files.readString(repositoryRoot().resolve(
                "storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/service/ReactiveStorageOrchestrator.java"));
        assertTrue(executor.contains("Mono.usingWhen"));
        assertFalse(executor.contains(".subscribe()"));
        assertFalse(orchestratorSource.contains(".subscribe()"));
    }

    @Then("active upstream publishers stop receiving additional demand after cancellation")
    public void activeUpstreamPublishersStopReceivingDemandAfterCancellation() {
        sleep(100);
        assertTrue(largeUpload.cancelled());
        assertEquals(demandAtCancellation, largeUpload.totalRequested());
    }

    @Then("all retained DataBuffer instances and open file handles owned by the cancelled pipeline are released")
    public void allRetainedDataBufferInstancesAndFileHandlesAreReleased() {
        await(largeUpload::allPayloadBuffersReleased, "cancelled request payload release");
        assertTrue(largeUpload.allPayloadBuffersReleased());
    }

    @Then("cleanup events remove or quarantine unpublished chunks and temporary files in filesystem root {string}")
    public void cleanupEventsRemoveOrQuarantineUnpublishedChunks(String storageRoot) {
        assertEquals(state.storageRoot, PROJECT_ROOT.resolve(storageRoot).normalize());
        await(() -> countRegularFiles(state.storageRoot.resolve("nodes")) == 0,
                "cancelled chunk cleanup");
        assertEquals(0, countFilesMatching(state.storageRoot,
                path -> path.getFileName().toString().contains(".tmp.")));
        await(() -> eventRecorder.events().stream()
                        .anyMatch(event -> event.stageName().equals("cleanup")
                                && event.type() == StorageEventType.CLEANUP_COMPLETED),
                "cancellation cleanup event");
    }

    @Then("no manifest is committed for the cancelled upload")
    public void noManifestIsCommittedForCancelledUpload() {
        assertEquals(0, countFilesMatching(state.storageRoot.resolve("metadata/manifests"), path -> true));
    }

    @Then("no object reference is committed for bucket {string} and key {string}")
    public void noObjectReferenceIsCommittedForBucketAndKey(String bucket, String key) {
        assertEquals(state.bucket, bucket);
        assertEquals(state.objectKey, key);
        assertEquals(0, countFilesMatching(state.storageRoot.resolve("metadata/objects"), path -> true));
        assertEquals(0, countFilesMatching(
                state.storageRoot.resolve("metadata/s3-object-references"), path -> true));
    }

    // ── Private helpers ──────────────────────────────────────────────────────────

    private Response putObject(String bucket, String key, byte[] bytes) {
        var result = webTestClient.put()
                .uri(URI.create("/" + bucket + "/" + key))
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .bodyValue(bytes)
                .exchange()
                .expectBody(byte[].class)
                .returnResult();
        return new Response(
                result.getStatus().value(),
                result.getResponseBody() == null ? new byte[0] : result.getResponseBody());
    }

    private Response getObject(String bucket, String key) {
        var result = webTestClient.get()
                .uri(URI.create("/" + bucket + "/" + key))
                .exchange()
                .expectBody(byte[].class)
                .returnResult();
        return new Response(
                result.getStatus().value(),
                result.getResponseBody() == null ? new byte[0] : result.getResponseBody());
    }

    private List<StorageEvent> capturedWriteEvents(String bucket, String key) {
        return eventRecorder.events().stream()
            .filter(event -> event.operation() == StorageOperation.WRITE)
            .filter(event -> event.bucket().filter(bucket::equals).isPresent())
            .filter(event -> event.objectKey().filter(key::equals).isPresent())
            .toList();
    }

    private static StorageEvent.StageSucceeded succeeded(List<StorageEvent> events, String stage) {
        return events.stream()
            .filter(event -> event.type() == StorageEventType.STAGE_SUCCEEDED && event.stageName().equals(stage))
            .map(StorageEvent.StageSucceeded.class::cast)
            .findFirst()
            .orElseThrow(() -> new AssertionError("Missing successful stage event: " + stage));
    }

    private static List<String> stageNames(List<StorageEvent> events, StorageEventType type) {
        return events.stream().filter(event -> event.type() == type).map(StorageEvent::stageName).toList();
    }

    private static List<String> requiredWriteOrder() {
        return List.of("validation", "policy-resolution", "chunking", "dedup-lookup", "chunk-persistence",
            "manifest-persistence", "object-index-persistence");
    }

    private static int manifestArtifactCount(Properties manifest) {
        return Integer.parseInt(manifest.getProperty(
            "artifactCount", manifest.getProperty("chunkCount", "0")));
    }

    private static String manifestArtifactPrefix(Properties manifest, int ordinal) {
        return manifest.containsKey("artifactCount")
            ? "artifact." + ordinal + "."
            : "chunk." + ordinal + ".";
    }

    private static String manifestArtifactId(Properties manifest, int ordinal) {
        String prefix = manifestArtifactPrefix(manifest, ordinal);
        return manifest.getProperty(prefix + (manifest.containsKey("artifactCount") ? "artifactId" : "chunkId"));
    }

    private static Properties loadProperties(Path path) {
        Properties properties = new Properties();
        try (InputStream input = Files.newInputStream(path)) {
            properties.load(input);
            return properties;
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static byte[] readBytes(Path path) {
        try {
            return Files.readAllBytes(path);
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static String readString(Path path) {
        try {
            return Files.readString(path);
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 unavailable", error);
        }
    }

    private static Path onlyFile(Path root, String suffix) {
        try (var paths = Files.list(root)) {
            List<Path> matches = paths.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(suffix)).toList();
            assertEquals(1, matches.size(), "expected exactly one " + suffix + " file in " + root);
            return matches.getFirst();
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static int firstObservation(
            List<Phase3StorageEventRecorder.ReadObservation> observations, String kind) {
        for (int index = 0; index < observations.size(); index++) {
            if (observations.get(index).kind().equals(kind)) return index;
        }
        return -1;
    }

    private static int occurrences(String source, String token) {
        return source.split(java.util.regex.Pattern.quote(token), -1).length - 1;
    }

    private static void assertReadPathHasNoAggregation(String relativePath, String start, String end) {
        assertNoObjectContentAggregation(
                sourceRange(sourceText(relativePath), start, end), false);
    }

    private static String sourceText(String relativePath) {
        try {
            Path repositoryRoot = Files.exists(PROJECT_ROOT.resolve("s3-reactive-api-adapter/pom.xml"))
                    ? PROJECT_ROOT : PROJECT_ROOT.getParent();
            return Files.readString(repositoryRoot.resolve(relativePath));
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static String sourceRange(String source, String start, String end) {
        int startIndex = source.indexOf(start);
        int endIndex = source.indexOf(end, startIndex);
        assertTrue(startIndex >= 0, () -> "Missing source boundary: " + start);
        assertTrue(endIndex > startIndex, () -> "Missing source boundary after " + start + ": " + end);
        return source.substring(startIndex, endIndex);
    }

    private static void assertNoObjectContentAggregation(
            String source, boolean allowOneBoundedStripeCollection) {
        if (!allowOneBoundedStripeCollection) {
            assertFalse(source.contains("collectList("));
        }
        assertFalse(source.contains(".reduce("));
        assertFalse(source.contains("toByteArray("));
        assertFalse(source.contains("readAllBytes("));
    }

    private static void await(BooleanSupplier condition, String description) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            sleep(10);
        }
        assertTrue(condition.getAsBoolean(), "Timed out waiting for " + description);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while awaiting reactive state", error);
        }
    }

    private static long countFilesMatching(Path root, java.util.function.Predicate<Path> predicate) {
        if (!Files.isDirectory(root)) {
            return 0;
        }
        try (var paths = Files.walk(root)) {
            return paths.filter(Files::isRegularFile).filter(predicate).count();
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static long countRegularFiles(Path root) {
        if (!Files.isDirectory(root)) {
            return 0;
        }
        try (var paths = Files.walk(root)) {
            return paths.filter(Files::isRegularFile)
                .filter(path -> !path.getFileName().toString().contains(".tmp."))
                .filter(path -> !path.getFileName().toString().endsWith(".sha256"))
                .count();
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private Properties largeObjectManifest() {
        return loadProperties(onlyFile(state.storageRoot.resolve("metadata/manifests"), ".properties"));
    }

    private static MessageDigest digestFile(Path path) throws NoSuchAlgorithmException, IOException {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        try (InputStream input = Files.newInputStream(path)) {
            byte[] bytes = new byte[LARGE_UPLOAD_BUFFER_SIZE];
            int read;
            while ((read = input.read(bytes)) >= 0) {
                digest.update(bytes, 0, read);
            }
        }
        return digest;
    }

    private static Path repositoryRoot() {
        return Files.exists(PROJECT_ROOT.resolve("pom.xml"))
                && Files.exists(PROJECT_ROOT.resolve("storage-engine-reactive-infrastructure"))
                ? PROJECT_ROOT : PROJECT_ROOT.getParent();
    }

    private byte[] readFixture(String fixturePath) {
        // Try classpath first (for src/test/resources fixtures)
        InputStream classpathStream = Thread.currentThread().getContextClassLoader()
                .getResourceAsStream(fixturePath);
        if (classpathStream != null) {
            try (classpathStream) {
                return classpathStream.readAllBytes();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        // Fall back to project-relative path (for generated/target fixtures)
        Path file = PROJECT_ROOT.resolve(fixturePath).normalize();
        try {
            return Files.readAllBytes(file);
        } catch (IOException e) {
            throw new UncheckedIOException("Fixture not found on classpath or filesystem: " + fixturePath, e);
        }
    }

    private static final class LargeWebClientUpload {
        private final NettyDataBufferFactory factory =
                new NettyDataBufferFactory(PooledByteBufAllocator.DEFAULT);
        private final Queue<NettyDataBuffer> liveBuffers = new ConcurrentLinkedQueue<>();
        private final AtomicLong maxSingleRequest = new AtomicLong();
        private final AtomicLong totalRequested = new AtomicLong();
        private final AtomicLong maxLivePayloadBuffers = new AtomicLong();
        private final AtomicLong emittedBuffers = new AtomicLong();
        private final AtomicLong releasedBuffers = new AtomicLong();
        private final Sinks.Many<DataBuffer> controlledBody;
        private volatile boolean cancelled;

        private LargeWebClientUpload() {
            this.controlledBody = null;
        }

        private LargeWebClientUpload(Sinks.Many<DataBuffer> controlledBody) {
            this.controlledBody = controlledBody;
        }

        private static LargeWebClientUpload demandControlled() {
            return new LargeWebClientUpload(
                    Sinks.many().unicast().onBackpressureBuffer());
        }

        private Flux<DataBuffer> flux() {
            Flux<DataBuffer> content;
            if (controlledBody != null) {
                content = controlledBody.asFlux();
            } else {
                long totalBuffers = LARGE_OBJECT_SIZE / LARGE_UPLOAD_BUFFER_SIZE;
                content = Flux.<DataBuffer, Long>generate(() -> 0L, (index, sink) -> {
                    if (index >= totalBuffers) {
                        sink.complete();
                        return index;
                    }
                    sink.next(newTrackedBuffer(index));
                    return index + 1;
                });
            }
            return content
                    .doOnRequest(requested -> {
                        maxSingleRequest.accumulateAndGet(requested, Math::max);
                        totalRequested.addAndGet(requested);
                    })
                    .doOnCancel(() -> cancelled = true)
                    .doOnDiscard(DataBuffer.class, DataBufferUtils::release);
        }

        private void emitExactly(long bufferCount) {
            if (controlledBody == null) {
                throw new IllegalStateException(
                        "Exact emissions require a demand-controlled upload");
            }
            for (long index = 0; index < bufferCount; index++) {
                NettyDataBuffer buffer = newTrackedBuffer(index);
                Sinks.EmitResult result = controlledBody.tryEmitNext(buffer);
                if (result.isFailure()) {
                    DataBufferUtils.release(buffer);
                    throw new IllegalStateException(
                            "Demand-controlled HTTP upload emission failed: " + result);
                }
            }
        }

        private NettyDataBuffer newTrackedBuffer(long index) {
            long liveBeforeEmission = pruneReleasedBuffers();
            byte[] bytes = new byte[LARGE_UPLOAD_BUFFER_SIZE];
            NettyDataBuffer buffer = (NettyDataBuffer) factory.wrap(bytes);
            liveBuffers.add(buffer);
            maxLivePayloadBuffers.accumulateAndGet(liveBeforeEmission + 1, Math::max);
            emittedBuffers.incrementAndGet();
            return buffer;
        }

        private long maxSingleRequest() {
            return maxSingleRequest.get();
        }

        private long totalRequested() {
            return totalRequested.get();
        }

        private boolean cancelled() {
            return cancelled;
        }

        private long maxLivePayloadBuffers() {
            return maxLivePayloadBuffers.get();
        }

        private boolean allPayloadBuffersReleased() {
            pruneReleasedBuffers();
            return liveBuffers.isEmpty() && releasedBuffers.get() == emittedBuffers.get();
        }

        private long pruneReleasedBuffers() {
            liveBuffers.removeIf(buffer -> {
                if (buffer.getNativeBuffer().refCnt() == 0) {
                    releasedBuffers.incrementAndGet();
                    return true;
                }
                return false;
            });
            return liveBuffers.size();
        }

        private long emittedBuffers() {
            return emittedBuffers.get();
        }
    }

    private record Response(int status, byte[] body) {
        String bodyAsString() {
            return new String(body, StandardCharsets.UTF_8);
        }
    }
}
