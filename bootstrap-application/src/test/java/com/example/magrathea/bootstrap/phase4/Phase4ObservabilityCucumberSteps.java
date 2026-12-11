package com.example.magrathea.bootstrap.phase4;

import com.example.magrathea.bootstrap.Phase4ObservabilityTestSupport;
import com.example.magrathea.bootstrap.Phase4ObservabilityTestSupport.RecordingStorageEventListener;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveBucketRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveS3ObjectRepository;
import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.Region;
import com.example.magrathea.objectstore.domain.valueobject.StorageClass;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.storageengine.application.pipeline.StorageEvent;
import com.example.magrathea.storageengine.application.pipeline.StorageEventType;
import com.example.magrathea.storageengine.application.pipeline.StorageOperation;
import com.example.magrathea.storageengine.application.observability.StorageObservabilityFields;
import com.example.magrathea.storageengine.infrastructure.observability.MicrometerStorageEventListener;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemRecoveryScanner;
import com.example.magrathea.storageengine.application.port.StoragePolicyCatalog;
import com.example.magrathea.storageengine.domain.valueobject.StorageClassId;
import com.example.magrathea.storageengine.domain.valueobject.StoragePolicy;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.MeterRegistry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.SpanData;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.core.env.Environment;
import com.example.magrathea.bootstrap.ObjectStoreBackendStatus;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.core.read.ListAppender;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.LinkedHashMap;
import java.util.Set;
import reactor.core.publisher.Flux;

import static com.example.magrathea.bootstrap.Phase4ObservabilityTestSupport.cleanStorageRoot;
import static com.example.magrathea.bootstrap.Phase4ObservabilityTestSupport.drain;
import static com.example.magrathea.bootstrap.Phase4ObservabilityTestSupport.finishedSpans;
import static com.example.magrathea.bootstrap.Phase4ObservabilityTestSupport.path;
import static org.assertj.core.api.Assertions.assertThat;

public class Phase4ObservabilityCucumberSteps {

    private static final AttributeKey<String> CORRELATION_ID = AttributeKey.stringKey("correlation.id");
    private static final AttributeKey<String> REQUEST_ID = AttributeKey.stringKey("request.id");
    private static final AttributeKey<String> OPERATION = AttributeKey.stringKey("operation");
    private static final AttributeKey<String> BACKEND = AttributeKey.stringKey("backend");
    private static final AttributeKey<String> STAGE = AttributeKey.stringKey("stage");
    private static final AttributeKey<String> OUTCOME = AttributeKey.stringKey("outcome");
    private static final AttributeKey<String> MANIFEST_ID = AttributeKey.stringKey("manifest.id");
    private static final AttributeKey<String> BUCKET_HASH = AttributeKey.stringKey("bucket.hash");
    private static final AttributeKey<String> OBJECT_KEY_HASH = AttributeKey.stringKey("object.key.hash");
    private static final AttributeKey<Long> STAGE_DURATION = AttributeKey.longKey("stage.duration.ms");
    private static final Set<String> ALLOWED_METRIC_TAGS = Set.of(
            "operation", "stage", "backend", "outcome", "failure.classification", "direction",
            "artifact.type", "action");
    private static final Map<String, List<String>> VALIDATION_MODES = Map.of(
            "REQ-OBS-001", List.of("pipeline-unit", "webclient"),
            "REQ-OBS-002", List.of("pipeline-unit", "webclient", "bootstrap-integration"),
            "REQ-OBS-003", List.of("metrics-inspection"),
            "REQ-OBS-004", List.of("tracing-inspection"),
            "REQ-OBS-005", List.of("recovery-inspection"),
            "REQ-OBS-006", List.of("pipeline-unit", "observability-inspection"));

    @Autowired
    private RecordingStorageEventListener events;

    @Autowired
    private StorageEngineReactiveBucketRepository bucketRepository;

    @Autowired
    private StorageEngineReactiveS3ObjectRepository objectRepository;

    @Autowired
    private ReactiveBucketService reactiveBucketService;

    @Autowired
    private ReactiveObjectService reactiveObjectService;

    @Autowired
    private MeterRegistry meterRegistry;

    @Autowired
    private FileSystemRecoveryScanner recoveryScanner;

    @Autowired
    private StoragePolicyCatalog storagePolicyCatalog;

    @Autowired
    private InMemorySpanExporter spanExporter;

    @Autowired
    private Environment environment;

    @Autowired
    private ObjectStoreBackendStatus backendStatus;

    @LocalServerPort
    private int port;

    private WebTestClient client;
    private String validationMode;
    private String requirementId;
    private String selectedStorageClass = "STANDARD";
    private FileSystemRecoveryScanner.ScanReport recoveryScanReport;
    private String bucket;
    private String objectKey;
    private String fixtureFile;
    private byte[] fixtureBytes;
    private Map<String, String> userMetadata = Map.of();
    private String authorizationMaterial;
    private byte[] responseBytes;
    private String responseEtag;
    private String committedEtag;
    private byte[] corruptedArtifactBytes;
    private Logger rootLogger;
    private ListAppender<ch.qos.logback.classic.spi.ILoggingEvent> logAppender;

    @Before
    public void resetScenarioState() {
        bucketRepository.reset();
        objectRepository.reset();
        cleanStorageRoot(Phase4ObservabilityCucumberConfig.STORAGE_ROOT);
        objectRepository.reloadFromDisk();
        events.clear();
        meterRegistry.clear();
        spanExporter.reset();
        validationMode = null;
        requirementId = null;
        selectedStorageClass = "STANDARD";
        recoveryScanReport = null;
        bucket = null;
        objectKey = null;
        fixtureFile = null;
        fixtureBytes = null;
        userMetadata = Map.of();
        authorizationMaterial = null;
        responseBytes = null;
        responseEtag = null;
        committedEtag = null;
        corruptedArtifactBytes = null;
        client = WebTestClient.bindToServer()
                .baseUrl("http://127.0.0.1:" + port)
                .build();
        rootLogger = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
        logAppender = new ListAppender<>();
        logAppender.start();
        rootLogger.addAppender(logAppender);
    }

    @After
    public void releaseLogCapture() {
        if (rootLogger != null && logAppender != null) {
            rootLogger.detachAppender(logAppender);
            logAppender.stop();
        }
    }

    @Given("the S3 API is configured with profile {string} and backend {string}")
    public void s3ProfileAndBackend(String profile, String backend) {
        assertThat(profile).isEqualTo("storage-engine-it");
        assertThat(backend).isEqualTo("storage-engine");
        assertThat(environment.getActiveProfiles()).contains("storage-engine");
        assertThat(backendStatus.backend())
                .isEqualTo(ObjectStoreBackendStatus.Backend.STORAGE_ENGINE);
        assertThat(environment.getProperty("storage.engine.filesystem.root"))
                .as("the S3 backend uses the scenario's isolated persistent root")
                .isEqualTo(Phase4ObservabilityCucumberConfig.STORAGE_ROOT.toString());
    }

    @Given("the storage engine stores bytes, manifests, and object references on a real filesystem")
    public void storageEngineUsesFilesystem() {
        assertThat(Phase4ObservabilityCucumberConfig.STORAGE_ROOT)
                .isDirectory();
    }

    @Given("each scenario starts with a clean storage-engine filesystem root {string}")
    public void cleanFilesystemRoot(String rootPattern) throws IOException {
        assertThat(rootPattern).isEqualTo(Phase4ObservabilityCucumberConfig.STORAGE_ROOT_RELATIVE);
        Path root = repositoryRoot().resolve(rootPattern).normalize();
        assertThat(root).isEqualTo(Phase4ObservabilityCucumberConfig.STORAGE_ROOT);
        try (var paths = java.nio.file.Files.walk(root)) {
            assertThat(paths.filter(java.nio.file.Files::isRegularFile).toList()).isEmpty();
        }
    }

    @Given("observability listener capture, Micrometer metrics inspection, OpenTelemetry tracing inspection, and operational log inspection are enabled")
    public void allObservabilityProbesAreEnabled() {
        assertThat(events).isNotNull();
        assertThat(meterRegistry).isNotNull();
        assertThat(spanExporter).isNotNull();
        assertThat(logAppender).isNotNull();
        assertThat(logAppender.isStarted()).isTrue();
    }

    @Given("observability listener capture, metrics inspection, tracing inspection, and log inspection can be enabled independently")
    public void independentObservabilityProbesAreAvailable() {
        assertThat(events).isNotNull();
        assertThat(meterRegistry).isNotNull();
        assertThat(spanExporter).isNotNull();
        assertThat(logAppender).isNotNull();
        assertThat(logAppender.isStarted()).isTrue();
    }

    @Given("Micrometer metrics inspection is enabled with an empty registry for this scenario")
    public void metricsInspectionEnabled() {
        meterRegistry.clear();
        assertThat(meterRegistry.getMeters()).isEmpty();
    }

    @Given("the S3 client selects storage class {string} for bucket-scoped deduplication measurements")
    public void selectDeduplicationStorageClass(String storageClass) {
        assertThat(requirementId).isEqualTo("REQ-OBS-003");
        assertThat(storageClass).isEqualTo("OBSERVABILITY_DEDUP");
        StoragePolicy policy = storagePolicyCatalog.findBy(StorageClassId.of(storageClass)).block();
        assertThat(policy).isNotNull();
        assertThat(policy.dedup()).hasValueSatisfying(dedup ->
                assertThat(dedup.chunkSize()).isEqualTo(4096L));
        selectedStorageClass = storageClass;
    }

    @Given("an observability listener is registered for storage pipeline events")
    public void eventListenerIsRegistered() {
        assertThat(events).isNotNull();
        assertThat(events.events()).isEmpty();
    }

    @Given("the observability redaction policy is configured with the forbidden observability fields")
    public void redactionPolicyIsAvailable() {
        assertThat(StorageObservabilityFields.class).isNotNull();
        assertThat(MicrometerStorageEventListener.class).isNotNull();
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationModeSelected(String mode, String id) {
        validationMode = mode;
        requirementId = id;
        assertThat(VALIDATION_MODES).containsKey(requirementId);
        assertThat(VALIDATION_MODES.get(requirementId)).contains(validationMode);
    }

    @Given("the storage engine operator uses filesystem root {string}")
    public void operatorFilesystemRoot(String configuredRoot) {
        assertThat(configuredRoot).isEqualTo(Phase4ObservabilityCucumberConfig.STORAGE_ROOT_RELATIVE);
        assertThat(repositoryRoot().resolve(configuredRoot).normalize())
                .isEqualTo(Phase4ObservabilityCucumberConfig.STORAGE_ROOT);
    }

    @Given("bucket {string} exists")
    public void bucketExists(String bucketName) {
        bucket = bucketName;
        if ("pipeline-unit".equals(validationMode)) {
            Bucket aggregate = Bucket.create(
                    Bucket.Id.generate(), bucketName, Region.US_EAST_1, StorageClass.STANDARD);
            assertThat(reactiveBucketService.createBucket(aggregate).block()).isNotNull();
            return;
        }
        client.put()
                .uri(path(bucket))
                .exchange()
                .expectStatus().isOk();
    }

    @Given("OpenTelemetry tracing inspection is enabled with an in-memory exporter for this scenario")
    public void tracingExporterEnabled() {
        assertThat(spanExporter.getFinishedSpanItems()).isEmpty();
    }

    @Given("an S3 client has object content from fixture file {string} for bucket {string} and key {string}")
    public void objectFixtureSelected(String resource, String bucketName, String key) throws IOException {
        assertThat(bucketName).isEqualTo(bucket);
        fixtureFile = resource;
        objectKey = key;
        fixtureBytes = new ClassPathResource(resource).getContentAsByteArray();
        assertThat(fixtureBytes).isNotEmpty();
        if ("REQ-OBS-003".equals(requirementId)) {
            assertThat(resource).isEqualTo("fixtures/upload/observability-dedup-object.txt");
            assertThat(fixtureBytes).hasSize(4096);
        }
    }

    @Given("bucket {string} contains object {string} as storage class {string} with one committed whole-object artifact and user metadata {string}")
    public void createPlainObjectForCorruptedRead(
            String bucketName, String key, String storageClass, String metadataValue) {
        bucketExists(bucketName);
        objectKey = key;
        userMetadata = Map.of("x-amz-meta-secret", metadataValue);
        byte[] body = "CORRUPTIBLE-CONTENT-WITHOUT-SENSITIVE-PAYLOAD".getBytes(StandardCharsets.UTF_8);
        var putResult = client.put()
                .uri(path(bucketName, key))
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .header("x-amz-storage-class", storageClass)
                .header("x-amz-meta-secret", metadataValue)
                .bodyValue(body)
                .exchange()
                .expectStatus().isOk()
                .returnResult(Void.class);
        committedEtag = putResult.getResponseHeaders().getETag();
        assertThat(committedEtag).isNotBlank();
        List<Path> artifacts = Phase4ObservabilityTestSupport.committedStorageArtifacts(
                Phase4ObservabilityCucumberConfig.STORAGE_ROOT);
        assertThat(artifacts).hasSize(1);
        assertThat(artifacts.get(0).getParent().getFileName().toString()).isEqualTo("whole-objects");
    }

    @Given("the committed artifact bytes are corrupted outside the running application")
    public void corruptCommittedArtifactOutsideApplication() throws IOException {
        List<Path> artifacts = Phase4ObservabilityTestSupport.committedStorageArtifacts(
                Phase4ObservabilityCucumberConfig.STORAGE_ROOT);
        assertThat(artifacts).hasSize(1);
        byte[] corrupted = java.nio.file.Files.readAllBytes(artifacts.get(0));
        assertThat(corrupted).isNotEmpty();
        corrupted[0] ^= 0x7f;
        corruptedArtifactBytes = corrupted.clone();
        java.nio.file.Files.write(artifacts.get(0), corrupted);
        events.clear();
        meterRegistry.clear();
        spanExporter.reset();
        if (logAppender != null) {
            logAppender.list.clear();
        }
    }

    @When("an S3 client reads the object with an Authorization header that must be redacted")
    public void readCorruptedObjectWithAuthorization() {
        authorizationMaterial = "AWS4-HMAC-SHA256 Credential=AKIA-MUST-NOT-LEAK";
        var result = client.get()
                .uri(path(bucket, objectKey))
                .header(HttpHeaders.AUTHORIZATION, authorizationMaterial)
                .exchange()
                .expectStatus().isOk()
                .expectBody(byte[].class)
                .returnResult();
        responseBytes = result.getResponseBody();
        responseEtag = result.getResponseHeaders().getETag();
    }

    @Then("GetObject streams the available bytes once and exposes the committed ETag for client integrity validation")
    public void corruptedReadReturnsBytesAndEtag() {
        assertThat(responseBytes).containsExactly(corruptedArtifactBytes);
        assertThat(responseEtag).isEqualTo(committedEtag);
    }

    @Then("the listener receives a StageSucceeded event for stage {string}")
    public void readStageSucceeded(String stage) {
        assertThat(stage).isEqualTo("response-streaming");
        List<StorageEvent> matching = events.events().stream()
                .filter(event -> event.type() == StorageEventType.STAGE_SUCCEEDED)
                .filter(event -> event.operation() == StorageOperation.READ)
                .filter(event -> event.stageName().equals(stage))
                .filter(event -> event.bucket().filter(bucket::equals).isPresent())
                .filter(event -> event.objectKey().filter(objectKey::equals).isPresent())
                .toList();
        assertThat(matching).hasSize(1);
        assertThat(matching.get(0).measurements().bytesRead()).isEqualTo(responseBytes.length);
    }

    @Then("metrics and traces record successful response streaming without claiming a server-side payload preflight")
    public void metricsAndTracesShowSinglePassStreaming() {
        var bytes = meterRegistry.find(MicrometerStorageEventListener.BYTES)
                .tags("backend", "filesystem", "operation", "get-object", "stage", "response-streaming",
                        "direction", "read")
                .counter();
        assertThat(bytes).isNotNull();
        assertThat(bytes.count()).isEqualTo(responseBytes.length);
        assertThat(finishedSpans(spanExporter)).extracting(SpanData::getName)
                .contains("GetObject", "magrathea.storage.get-object.response-streaming");
        assertThat(events.events()).noneMatch(event ->
                event.type() == StorageEventType.STAGE_FAILED
                        && event.operation() == StorageOperation.READ);
        assertThat(logAppender.list.stream().map(
                ch.qos.logback.classic.spi.ILoggingEvent::getFormattedMessage)
                .collect(java.util.stream.Collectors.joining("\\n")))
                .doesNotContain("failureClassification=integrity-failure");
    }

    @Then("events, metrics, traces, and logs contain neither object payload bytes, user metadata values, nor Authorization credentials")
    public void allReadSignalsAreRedacted() {
        String returnedBody = new String(responseBytes, StandardCharsets.UTF_8);
        String signals = events.events() + "\\n" + meterRegistry.getMeters() + "\\n"
                + finishedSpans(spanExporter) + "\\n"
                + logAppender.list.stream()
                        .map(ch.qos.logback.classic.spi.ILoggingEvent::getFormattedMessage)
                        .collect(java.util.stream.Collectors.joining("\\n"));
        assertThat(signals)
                .doesNotContain("CORRUPTIBLE-CONTENT-WITHOUT-SENSITIVE-PAYLOAD")
                .doesNotContain(returnedBody)
                .doesNotContain("top-secret")
                .doesNotContain("AKIA-MUST-NOT-LEAK")
                .doesNotContain("Authorization");
    }

    @Given("the S3 client applies user metadata {string}")
    public void userMetadataSelected(String metadataText) {
        LinkedHashMap<String, String> parsed = new LinkedHashMap<>();
        for (String pair : metadataText.split(";")) {
            String[] parts = pair.trim().split("=", 2);
            assertThat(parts).hasSize(2);
            parsed.put(parts[0].trim(), parts[1].trim());
        }
        userMetadata = Map.copyOf(parsed);
    }

    @Given("the selected validation runner supplies synthetic Authorization material {string} when its boundary includes HTTP request headers")
    public void authorizationMaterialSelected(String material) {
        if ("not-applicable".equals(material)) {
            assertThat(validationMode).isEqualTo("pipeline-unit");
            authorizationMaterial = null;
            return;
        }
        assertThat(validationMode).isIn("observability-inspection", "tracing-inspection");
        assertThat(material).contains("AKIA-MUST-NOT-LEAK", "SIGNATURE-MUST-NOT-LEAK");
        authorizationMaterial = material;
    }

    @Given("the S3 client sends synthetic test-only Authorization material {string}")
    public void tracingAuthorizationMaterialSelected(String material) {
        assertThat(validationMode).isEqualTo("tracing-inspection");
        authorizationMaterialSelected(material);
    }

    @Given("the object content contains the sentinel text {string}")
    public void objectContentContainsSentinel(String sentinel) {
        assertThat(new String(fixtureBytes, StandardCharsets.UTF_8)).contains(sentinel);
    }

    @When("the selected validation runner uploads fixture file {string} to bucket {string} and key {string}")
    public void uploadFixture(String resource, String bucketName, String key) {
        assertThat(resource).isEqualTo(fixtureFile);
        assertThat(bucketName).isEqualTo(bucket);
        assertThat(key).isEqualTo(objectKey);
        var request = client.put()
                .uri(path(bucket, objectKey))
                .contentType(MediaType.TEXT_PLAIN)
                .contentLength(fixtureBytes.length)
                .header("x-amz-storage-class", selectedStorageClass);
        userMetadata.forEach((name, value) -> request.header(name, value));
        if (authorizationMaterial != null) {
            request.header(HttpHeaders.AUTHORIZATION, authorizationMaterial);
        }
        request.bodyValue(fixtureBytes)
                .exchange()
                .expectStatus().isOk();
    }

    @When("the selected validation runner uploads fixture file {string} through the staged PutObject pipeline")
    public void uploadThroughStagedPutObject(String resource) {
        assertThat(resource).isEqualTo(fixtureFile);
        if ("pipeline-unit".equals(validationMode)) {
            ActiveS3Object object = ActiveS3Object.create(
                    ObjectKey.of(bucket, objectKey),
                    "STANDARD",
                    userMetadata,
                    null,
                    ObjectChecksum.of(Set.of()),
                    fixtureBytes.length);
            var result = reactiveObjectService.saveObjectWithContent(
                    object,
                    Flux.just(new DefaultDataBufferFactory().wrap(fixtureBytes)),
                    "STANDARD").block();
            assertThat(result).isNotNull();
            assertThat(result.aggregate().key()).isEqualTo(ObjectKey.of(bucket, objectKey));
            return;
        }
        uploadFixture(resource, bucket, objectKey);
    }

    @When("the selected validation runner reads bucket {string} and key {string} through the staged GetObject pipeline")
    public void readThroughStagedGetObject(String bucketName, String key) {
        assertThat(bucketName).isEqualTo(bucket);
        assertThat(key).isEqualTo(objectKey);
        if ("pipeline-unit".equals(validationMode)) {
            String body = drain(reactiveObjectService.getContent(ObjectKey.of(bucket, objectKey)));
            responseBytes = body.getBytes(StandardCharsets.UTF_8);
            assertThat(responseBytes).containsExactly(fixtureBytes);
            return;
        }
        readFixture(bucketName, key);
    }

    @When("the selected validation runner performs a second upload of the same fixture to create a dedup lookup outcome")
    public void secondDeduplicatingUpload() {
        assertThat(requirementId).isEqualTo("REQ-OBS-003");
        assertThat(selectedStorageClass).isEqualTo("OBSERVABILITY_DEDUP");
        uploadFixture(fixtureFile, bucket, objectKey);
    }

    @When("the recovery scanner is triggered for filesystem root {string} with no corrupt artifacts")
    public void scanCleanFilesystemRoot(String rootPattern) {
        Path root = repositoryRoot().resolve(rootPattern).normalize();
        assertThat(root).isEqualTo(Phase4ObservabilityCucumberConfig.STORAGE_ROOT);
        recoveryScanReport = recoveryScanner.scan(root);
        assertThat(recoveryScanReport.findings()).isEmpty();
    }

    @Given("observability listener capture, Micrometer metrics inspection, and operational log inspection are enabled")
    public void recoveryObservabilityProbesAreEnabled() {
        assertThat(events).isNotNull();
        assertThat(meterRegistry).isNotNull();
        assertThat(logAppender).isNotNull();
        assertThat(logAppender.isStarted()).isTrue();
    }

    @Given("a valid committed object exists in bucket {string} at key {string} uploaded from fixture file {string}")
    public void validObjectForRecovery(String bucketName, String key, String resource) throws IOException {
        assertThat(bucketName).isEqualTo(bucket);
        objectFixtureSelected(resource, bucketName, key);
        uploadFixture(resource, bucketName, key);
    }

    @Given("an orphaned chunk, an incomplete manifest, a broken object reference, and a corrupted chunk checksum exist in filesystem root {string}")
    public void createRecoveryFindings(String rootPattern) throws IOException {
        Path root = repositoryRoot().resolve(rootPattern).normalize();
        assertThat(root).isEqualTo(Phase4ObservabilityCucumberConfig.STORAGE_ROOT);
        Path chunks = root.resolve("nodes/node-001/chunks");
        Files.createDirectories(chunks);
        Files.writeString(chunks.resolve("orphaned-observability.tmp.interrupted"),
                "ORPHANED-CHUNK-CONTENT-MUST-NOT-LEAK", StandardCharsets.UTF_8);
        Path corruptChunk = chunks.resolve("checksum-mismatch-observability.chunk");
        Files.writeString(corruptChunk, "CORRUPTED-CHUNK-CONTENT-MUST-NOT-LEAK", StandardCharsets.UTF_8);
        Files.writeString(Path.of(corruptChunk + ".sha256"), "0".repeat(64), StandardCharsets.UTF_8);

        Path manifests = root.resolve("metadata/manifests");
        Files.createDirectories(manifests);
        Files.writeString(manifests.resolve("incomplete-observability.properties"),
                "manifestId=incomplete-observability\n", StandardCharsets.UTF_8);

        Path references = root.resolve("metadata/s3-object-references/observability-recovery-fixture");
        Files.createDirectories(references);
        Files.writeString(references.resolve("broken-reference.properties"),
                "manifestId=missing-observability-manifest\n", StandardCharsets.UTF_8);
    }

    @When("the recovery scanner is triggered for filesystem root {string}")
    public void scanRecoveryFindings(String rootPattern) {
        Path root = repositoryRoot().resolve(rootPattern).normalize();
        assertThat(root).isEqualTo(Phase4ObservabilityCucumberConfig.STORAGE_ROOT);
        recoveryScanReport = recoveryScanner.scan(root);
    }

    @When("the recovery operator quarantines every finding from this scan")
    public void quarantineRecoveryFindings() {
        assertThat(recoveryScanReport).isNotNull();
        Path root = Phase4ObservabilityCucumberConfig.STORAGE_ROOT;
        recoveryScanner.quarantine(root, recoveryScanReport);
        for (FileSystemRecoveryScanner.Finding finding : recoveryScanReport.findings()) {
            Path artifact = Path.of(finding.artifactPath());
            Path quarantined = root.resolve("quarantine").resolve(root.relativize(artifact));
            assertThat(Files.exists(artifact)).isFalse();
            assertThat(Files.exists(quarantined)).isTrue();
        }
    }

    @Then("the listener receives recovery finding events for artifact types {string}, {string}, {string}, and {string}")
    public void recoveryFindingEvents(String firstType, String secondType, String thirdType, String fourthType) {
        List<String> expected = List.of(firstType, secondType, thirdType, fourthType);
        assertThat(recoveryScanReport.findings()).extracting(FileSystemRecoveryScanner.Finding::artifactType)
                .containsExactlyInAnyOrderElementsOf(expected);
        assertThat(recoveryFindingEvents()).extracting(StorageEvent.RecoveryFindingDetected::artifactType)
                .containsExactlyInAnyOrderElementsOf(expected);
    }

    @Then("each recovery event includes scan id, backend, hashed storage root identifier, artifact type, action, outcome, and a safe artifact reference")
    public void recoveryEventsHaveSafeIdentityAndOutcome() {
        String scanId = recoveryScanReport.correlationId();
        String rootHash = recoveryScanReport.storageRootHash();
        assertThat(scanId).isNotBlank();
        assertThat(rootHash).matches("[0-9a-f]{64}");
        recoveryFindingEvents().forEach(event -> {
            assertThat(event.correlationId()).isEqualTo(scanId);
            assertThat(event.storageRootHash()).isEqualTo(rootHash);
            assertThat(event.action()).isEqualTo("operator-review");
            assertThat(event.outcome()).contains("detected");
            assertThat(event.artifactHash()).matches("[0-9a-f]{64}");
        });
        quarantineEvents().forEach(event -> {
            assertThat(event.correlationId()).isEqualTo(scanId);
            assertThat(event.storageRootHash()).isEqualTo(rootHash);
            assertThat(event.action()).isEqualTo("quarantine");
            assertThat(event.outcome()).contains("quarantined");
            assertThat(event.artifactHash()).matches("[0-9a-f]{64}");
        });
    }

    @Then("quarantine events report action {string} and outcome {string} for every reported finding")
    public void quarantineOutcomes(String action, String outcome) {
        assertThat(quarantineEvents()).hasSize(recoveryScanReport.size()).allSatisfy(event -> {
            assertThat(event.action()).isEqualTo(action);
            assertThat(event.outcome()).contains(outcome);
        });
    }

    @Then("operational logs contain structured recovery entries with scan id, finding count, quarantine count, artifact type, action, and outcome")
    public void recoveryLogsAreStructured() {
        String logs = logAppender.list.stream()
                .map(ch.qos.logback.classic.spi.ILoggingEvent::getFormattedMessage)
                .collect(java.util.stream.Collectors.joining("\n"));
        assertThat(logs).contains(recoveryScanReport.correlationId(), recoveryScanReport.storageRootHash(),
                "findingCount=" + recoveryScanReport.size(), "action=operator-review", "outcome=detected",
                "action=quarantine", "outcome=quarantined", "quarantineCount=1");
        assertThat(recoveryScanReport.findings()).extracting(FileSystemRecoveryScanner.Finding::artifactType)
                .allSatisfy(type -> assertThat(logs).contains("artifactType=" + type));
    }

    @Then("Micrometer metrics include recovery scan, recovery finding, quarantine, and corruption counters tagged by backend, artifact type, action, and outcome")
    public void recoveryMetricsAreDimensioned() {
        assertCounterCount(MicrometerStorageEventListener.RECOVERY_SCANS, 1,
                "operation", "recovery", "stage", "recovery-scan", "outcome", "findings",
                "artifact.type", "all", "action", "scan");
        for (String type : List.of("orphaned-chunk", "incomplete-manifest", "broken-reference", "checksum-mismatch")) {
            assertCounterCount(MicrometerStorageEventListener.RECOVERY_FINDINGS, 1,
                    "operation", "recovery", "stage", "recovery-finding", "outcome", "detected",
                    "artifact.type", type, "action", "operator-review");
            assertCounterCount(MicrometerStorageEventListener.RECOVERY_QUARANTINES, 1,
                    "operation", "recovery", "stage", "recovery-quarantine", "outcome", "quarantined",
                    "artifact.type", type, "action", "quarantine");
        }
        assertCounterCount(MicrometerStorageEventListener.RECOVERY_CORRUPTIONS, 1,
                "operation", "recovery", "stage", "recovery-finding", "outcome", "detected",
                "artifact.type", "checksum-mismatch", "action", "operator-review");
    }

    @Then("the valid committed object remains readable through the S3 HTTP GetObject API after the scanner completes")
    public void validObjectRemainsReadableAfterRecovery() {
        readFixture(bucket, objectKey);
    }

    @Then("recovery events, metrics, and logs do not include object payload bytes, raw chunk content, Authorization headers, or sensitive user metadata")
    public void recoverySignalsContainNoSensitiveData() {
        String eventPayload = events.events().toString();
        String metricPayload = meterRegistry.getMeters().stream()
                .map(meter -> meter.getId().toString())
                .collect(java.util.stream.Collectors.joining("\n"));
        String tracePayload = finishedSpans(spanExporter).stream()
                .map(span -> span.getName() + span.getAttributes().asMap())
                .collect(java.util.stream.Collectors.joining("\n"));
        String logs = logAppender.list.stream()
                .map(ch.qos.logback.classic.spi.ILoggingEvent::getFormattedMessage)
                .collect(java.util.stream.Collectors.joining("\n"));
        String fixtureText = new String(fixtureBytes, StandardCharsets.UTF_8);
        for (String rendered : List.of(eventPayload, metricPayload, tracePayload, logs)) {
            assertThat(rendered).doesNotContain(fixtureText, "ORPHANED-CHUNK-CONTENT-MUST-NOT-LEAK",
                    "CORRUPTED-CHUNK-CONTENT-MUST-NOT-LEAK", "Authorization", "AKIA-MUST-NOT-LEAK",
                    "top-secret", "token-123", "customer@example.test");
        }
    }

    private List<StorageEvent.RecoveryFindingDetected> recoveryFindingEvents() {
        return events.events().stream()
                .filter(StorageEvent.RecoveryFindingDetected.class::isInstance)
                .map(StorageEvent.RecoveryFindingDetected.class::cast)
                .toList();
    }

    private List<StorageEvent.RecoveryArtifactQuarantined> quarantineEvents() {
        return events.events().stream()
                .filter(StorageEvent.RecoveryArtifactQuarantined.class::isInstance)
                .map(StorageEvent.RecoveryArtifactQuarantined.class::cast)
                .toList();
    }

    @When("the selected validation runner reads bucket {string} and key {string}")
    public void readFixture(String bucketName, String key) {
        assertThat(bucketName).isEqualTo(bucket);
        assertThat(key).isEqualTo(objectKey);
        String body = drain(client.get()
                .uri(path(bucket, objectKey))
                .exchange()
                .expectStatus().isOk()
                .returnResult(org.springframework.core.io.buffer.DataBuffer.class)
                .getResponseBody());
        responseBytes = body.getBytes(StandardCharsets.UTF_8);
        assertThat(responseBytes).containsExactly(fixtureBytes);
    }

    @Then("metrics inspection reports only one fixture's bytes written because the repeated deduplicated upload reuses its stored chunk")
    public void uploadedBytesAreMeasured() {
        Counter counter = meterRegistry.find(MicrometerStorageEventListener.BYTES)
                .tags("backend", "filesystem", "operation", "put-object",
                        "stage", "chunk-persistence", "direction", "write")
                .counter();
        assertThat(counter).isNotNull();
        assertThat(counter.count()).isEqualTo((double) fixtureBytes.length);
    }

    @Then("metrics inspection reports chunk and manifest counters incremented for persisted or reused storage artifacts")
    public void chunksAndManifestsAreMeasured() {
        assertCounterCount(MicrometerStorageEventListener.CHUNKS, 2,
                "operation", "put-object", "stage", "chunk-persistence", "outcome", "success");
        assertCounterCount(MicrometerStorageEventListener.MANIFESTS, 2,
                "operation", "put-object", "stage", "manifest-persistence", "outcome", "success");
    }

    @Then("metrics inspection reports dedup lookup counters with hit and miss outcomes using low-cardinality tags")
    public void dedupOutcomesAreMeasured() {
        assertCounterCount(MicrometerStorageEventListener.DEDUP_MISSES, 1,
                "operation", "put-object", "stage", "chunk-persistence", "outcome", "success");
        assertCounterCount(MicrometerStorageEventListener.DEDUP_HITS, 1,
                "operation", "put-object", "stage", "chunk-persistence", "outcome", "success");
    }

    @Then("metrics inspection reports pipeline failure counters with zero or no increment for this successful scenario")
    public void successfulScenarioHasNoFailureMetric() {
        assertThat(events.events()).noneMatch(event -> event.type() == StorageEventType.STAGE_FAILED);
        assertThat(meterRegistry.find(MicrometerStorageEventListener.FAILURES).meters()).isEmpty();
    }

    @Then("metrics inspection reports one recovery-scan counter increment and zero recovery findings for the clean scan")
    public void cleanRecoveryMetricsAreReported() {
        assertThat(recoveryScanReport).isNotNull();
        assertThat(recoveryScanReport.findings()).isEmpty();
        assertCounterCount(MicrometerStorageEventListener.RECOVERY_SCANS, 1,
                "operation", "recovery", "stage", "recovery-scan", "outcome", "clean",
                "artifact.type", "all", "action", "scan");
        assertThat(meterRegistry.find(MicrometerStorageEventListener.RECOVERY_FINDINGS).meters()).isEmpty();
    }

    @Then("metrics inspection reports timers for write stages, read stages, and end-to-end put-object and get-object latency")
    public void pipelineStageAndRequestTimersAreReported() {
        for (String stage : List.of("validation", "policy-resolution", "chunking", "dedup-lookup",
                "chunk-persistence", "manifest-persistence", "object-index-persistence")) {
            assertTimerCount(MicrometerStorageEventListener.STAGE_DURATION, 2,
                    "operation", "put-object", "stage", stage, "outcome", "success");
        }
        for (String stage : List.of("validation", "policy-resolution", "read-planning",
                "chunk-reading", "response-streaming")) {
            assertTimerCount(MicrometerStorageEventListener.STAGE_DURATION, 1,
                    "operation", "get-object", "stage", stage, "outcome", "success");
        }
        assertTimerCount("magrathea.storage.pipeline.request.duration", 2,
                "operation", "put-object", "stage", "request", "outcome", "success");
        assertTimerCount("magrathea.storage.pipeline.request.duration", 1,
                "operation", "get-object", "stage", "request", "outcome", "success");
    }

    @Then("metric tags include operation, stage, outcome, backend, and failure classification only where applicable")
    public void metricTagsAreLowCardinality() {
        assertThat(meterRegistry.getMeters()).isNotEmpty().allSatisfy(meter -> {
            assertThat(meter.getId().getTags()).allSatisfy(tag ->
                    assertThat(ALLOWED_METRIC_TAGS).contains(tag.getKey()));
            String tags = meter.getId().getTags().toString();
            assertThat(tags).doesNotContain("SECRET-PAYLOAD-MUST-NOT-LEAK", "top-secret",
                    "token-123", "customer@example.test", "AKIA-MUST-NOT-LEAK");
        });
    }

    @Then("metric tags do not include object payload bytes, raw user metadata values, Authorization headers, or unbounded exception text")
    public void metricTagsContainNoSensitiveValues() {
        metricTagsAreLowCardinality();
    }

    @Then("listener events include correlation id, request id, operation, stage, outcome, numeric byte count, numeric chunk count, and timing")
    public void redactionPipelineEventsAreMeasured() {
        List<StorageEvent> pipelineEvents = events.events().stream()
                .filter(event -> event.operation() == StorageOperation.WRITE
                        || event.operation() == StorageOperation.READ)
                .toList();
        assertThat(pipelineEvents).isNotEmpty().allSatisfy(event -> {
            assertThat(event.correlationId()).isNotBlank();
            assertThat(event.operation()).isIn(StorageOperation.WRITE, StorageOperation.READ);
            assertThat(event.stageName()).isNotBlank();
            assertThat(event.measurements().bytesWritten()).isGreaterThanOrEqualTo(0L);
            assertThat(event.measurements().bytesRead()).isGreaterThanOrEqualTo(0L);
            assertThat(event.measurements().chunks()).isGreaterThanOrEqualTo(0L);
            assertThat(event.measurements().manifests()).isGreaterThanOrEqualTo(0L);
            assertThat(event.outcome()).isPresent();
        });
        List<StorageEvent> successes = pipelineEvents.stream()
                .filter(event -> event.type() == StorageEventType.STAGE_SUCCEEDED)
                .toList();
        assertThat(successes).isNotEmpty().allSatisfy(event ->
                assertThat(event.duration()).hasValueSatisfying(duration ->
                        assertThat(duration.toNanos()).isGreaterThanOrEqualTo(0L)));
        assertThat(pipelineEvents.stream().mapToLong(event -> event.measurements().bytesWritten()
                + event.measurements().bytesRead() + event.measurements().chunks()).sum()).isPositive();
    }

    @Then("metrics include low-cardinality operation, stage, backend, outcome, and classification tags only")
    public void redactionMetricsUseLowCardinalityTags() {
        metricTagsAreLowCardinality();
    }

    @Then("tracing spans include safe request, correlation, stage, backend, outcome, manifest, and timing attributes only")
    public void redactionSpansUseSafeAttributes() {
        List<SpanData> spans = finishedSpans(spanExporter);
        assertThat(spans).extracting(SpanData::getName).contains("PutObject", "GetObject");
        Set<String> allowedAttributes = Set.of("correlation.id", "request.id", "operation", "backend",
                "event.type", "stage", "outcome", "failure.classification", "bucket.hash",
                "object.key.hash", "manifest.id", "duration.ms", "bytes.written", "bytes.read",
                "chunks", "manifests", "failures", "recovery.findings", "recovery.quarantines",
                "dedup.hits", "dedup.misses", "request.duration.ns", "stage.duration.ms", "span.kind");
        spans.forEach(span -> {
            Set<String> attributeNames = span.getAttributes().asMap().keySet().stream()
                    .map(AttributeKey::getKey)
                    .collect(java.util.stream.Collectors.toSet());
            assertThat(attributeNames).allSatisfy(name -> assertThat(allowedAttributes).contains(name));
        });
        assertThat(stageSpans()).isNotEmpty().allSatisfy(span -> {
            assertThat(span.getAttributes().get(CORRELATION_ID)).isNotBlank();
            assertThat(span.getAttributes().get(REQUEST_ID)).isNotBlank();
            assertThat(span.getAttributes().get(BACKEND)).isEqualTo("filesystem");
            assertThat(span.getAttributes().get(STAGE)).isNotBlank();
            assertThat(span.getAttributes().get(OUTCOME)).isNotBlank();
            assertThat(span.getAttributes().get(STAGE_DURATION)).isNotNull().isGreaterThanOrEqualTo(0L);
        });
        assertThat(stageSpans()).anySatisfy(span ->
                assertThat(span.getAttributes().get(MANIFEST_ID)).isNotBlank());
    }

    @Then("operational logs include structured safe fields needed to troubleshoot the request and stage outcomes")
    public void redactionLogsAreStructuredAndSafe() {
        List<String> logs = logAppender.list.stream()
                .map(ch.qos.logback.classic.spi.ILoggingEvent::getFormattedMessage)
                .toList();
        assertThat(logs).isNotEmpty().anySatisfy(message ->
                assertThat(message).contains("correlationId=", "requestId=", "operation=", "stage=",
                        "outcome=", "backend="));
    }

    @Then("events, metrics, traces, and logs do not contain {string}, {string}, {string}, {string}, or {string}")
    public void redactionSignalsDoNotLeak(String payload, String secret, String token, String email,
            String authorizationSentinel) {
        String signals = capturedSignals();
        assertThat(signals).doesNotContain(payload, secret, token, email, authorizationSentinel,
                "SIGNATURE-MUST-NOT-LEAK", "Authorization");
        if (authorizationMaterial != null) {
            assertThat(signals).doesNotContain(authorizationMaterial);
        }
    }

    @Then("redacted signals consistently replace forbidden metadata values with {string} or omit the field according to the documented policy")
    public void forbiddenObservabilityFieldsAreOmitted(String redactionMarker) {
        assertThat(redactionMarker).isEqualTo("[REDACTED]");
        for (StorageEvent event : events.events()) {
            assertThat(StorageObservabilityFields.safeFields(event).keySet())
                    .noneMatch(key -> key.toLowerCase().contains("authorization")
                            || key.toLowerCase().contains("user.metadata")
                            || key.toLowerCase().contains("payload"));
        }
        assertThat(capturedSignals()).doesNotContain("SECRET-PAYLOAD-MUST-NOT-LEAK", "top-secret",
                "token-123", "customer@example.test", "AKIA-MUST-NOT-LEAK", "SIGNATURE-MUST-NOT-LEAK");
    }

    @Then("the selected validation runner still receives the original object body through GetObject, proving redaction affects observability signals and not stored object content")
    public void selectedRunnerReceivesOriginalBody() {
        assertThat(responseBytes).containsExactly(fixtureBytes);
    }

    @Then("the listener receives one correlation identifier shared by the write pipeline events for bucket {string} and key {string}")
    public void oneWriteCorrelation(String bucketName, String key) {
        assertSingleCorrelation(StorageOperation.WRITE, bucketName, key);
    }

    @Then("the listener receives one correlation identifier shared by the read pipeline events for bucket {string} and key {string}")
    public void oneReadCorrelation(String bucketName, String key) {
        assertSingleCorrelation(StorageOperation.READ, bucketName, key);
    }

    @Then("^write pipeline events include start and success outcomes for (.+)$")
    public void writeStageLifecycle(String stageList) {
        assertStageLifecycle(StorageOperation.WRITE, stageList);
    }

    @Then("^read pipeline events include start and success outcomes for (.+)$")
    public void readStageLifecycle(String stageList) {
        assertStageLifecycle(StorageOperation.READ, stageList);
    }

    @Then("each success event includes a non-negative duration for its stage and an operation value of {string} or {string}")
    public void successEventsIncludeDurationAndOperation(String writeOperation, String readOperation) {
        List<StorageEvent> successes = events.events().stream()
                .filter(event -> event.type() == StorageEventType.STAGE_SUCCEEDED)
                .toList();
        assertThat(successes).isNotEmpty().allSatisfy(event -> {
            assertThat(event.duration()).isPresent();
            assertThat(event.duration().orElseThrow().toNanos()).isGreaterThanOrEqualTo(0L);
            String expected = event.operation() == StorageOperation.WRITE ? writeOperation : readOperation;
            assertThat(StorageObservabilityFields.operationName(event)).isEqualTo(expected);
        });
    }

    @Then("successful manifest-persistence and subsequent write events include the committed manifest identifier {string}")
    public void writeEventsIncludeManifestIdentity(String expected) {
        assertThat(expected).isEqualTo("present");
        List<StorageEvent> manifestEvents = events.events().stream()
                .filter(event -> event.operation() == StorageOperation.WRITE)
                .filter(event -> event.type() == StorageEventType.STAGE_SUCCEEDED)
                .filter(event -> List.of("manifest-persistence", "object-index-persistence")
                        .contains(event.stageName()))
                .toList();
        assertThat(manifestEvents).hasSize(2).allSatisfy(event -> {
            assertThat(event.manifestId()).isPresent();
            assertThat(event.manifestId().orElseThrow()).isNotBlank();
        });
    }

    @Then("the event payload contains object identity and numeric byte or chunk totals but does not contain object payload bytes or complete chunk contents")
    public void eventPayloadIsSafeAndMeasured() {
        List<StorageEvent> pipelineEvents = events.events().stream()
                .filter(event -> event.operation() == StorageOperation.WRITE
                        || event.operation() == StorageOperation.READ)
                .toList();
        assertThat(pipelineEvents).isNotEmpty().allSatisfy(event -> {
            assertThat(event.bucket()).contains(bucket);
            assertThat(event.objectKey()).contains(objectKey);
        });
        assertThat(pipelineEvents).anySatisfy(event -> {
            var measurements = event.measurements();
            assertThat(measurements.bytesWritten() + measurements.bytesRead()
                    + measurements.chunks() + measurements.manifests()).isPositive();
        });
        assertThat(pipelineEvents.toString())
                .doesNotContain(new String(fixtureBytes, StandardCharsets.UTF_8));
    }

    @Then("^tracing inspection finds a request span for (PutObject|GetObject) and child spans for (.+)$")
    public void requestAndChildStageSpans(String operation, String stageList) {
        List<SpanData> spans = finishedSpans(spanExporter);
        SpanData request = spans.stream()
                .filter(span -> span.getName().equals(operation))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Missing " + operation + " request span in " + spans));
        assertThat(request.getSpanContext().isValid()).isTrue();
        String normalizedStages = stageList.replaceFirst(",\\s+and\\s+", ", ");
        List<String> expectedStages = Arrays.stream(normalizedStages.split(",\\s*"))
                .map(String::trim)
                .filter(value -> !value.isEmpty())
                .toList();
        String operationName = operation.equals("PutObject") ? "put-object" : "get-object";
        List<SpanData> children = spans.stream()
                .filter(span -> span.getName().startsWith("magrathea.storage." + operationName + "."))
                .filter(span -> span.getParentSpanContext().isValid()
                        && span.getParentSpanContext().getSpanId().equals(request.getSpanContext().getSpanId()))
                .toList();
        assertThat(children).extracting(span -> span.getAttributes().get(STAGE))
                .containsExactlyInAnyOrderElementsOf(expectedStages);
        assertThat(children).allSatisfy(span ->
                assertThat(span.getSpanContext().getTraceId()).isEqualTo(request.getSpanContext().getTraceId()));
    }

    @Then("each storage stage span includes correlation id, request id, operation, backend, stage name, outcome, and stage duration attributes")
    public void storageStageSpansHaveRequiredAttributes() {
        List<SpanData> stageSpans = stageSpans();
        assertThat(stageSpans).isNotEmpty();
        assertThat(stageSpans).allSatisfy(span -> {
            var attributes = span.getAttributes();
            assertThat(attributes.get(CORRELATION_ID)).isNotBlank();
            assertThat(attributes.get(REQUEST_ID)).isNotBlank();
            assertThat(attributes.get(OPERATION)).isIn("put-object", "get-object");
            assertThat(attributes.get(BACKEND)).isEqualTo("filesystem");
            assertThat(attributes.get(STAGE)).isNotBlank();
            assertThat(attributes.get(OUTCOME)).isEqualTo("success");
            assertThat(attributes.get(STAGE_DURATION)).isNotNull().isGreaterThanOrEqualTo(0L);
        });
    }

    @Then("spans at or after manifest-persistence include a manifest identifier attribute when a manifest is committed")
    public void committedManifestIsOnLaterWriteSpans() {
        List<SpanData> writes = stageSpans().stream()
                .filter(span -> "put-object".equals(span.getAttributes().get(OPERATION)))
                .toList();
        List<SpanData> manifestAndLater = writes.stream()
                .filter(span -> List.of("manifest-persistence", "object-index-persistence")
                        .contains(span.getAttributes().get(STAGE)))
                .toList();
        assertThat(manifestAndLater).hasSize(2)
                .allSatisfy(span -> assertThat(span.getAttributes().get(MANIFEST_ID)).isNotBlank());
    }

    @Then("spans identify bucket {string} and object key {string} according to the safe identifier policy for this non-sensitive test key")
    public void safeObjectIdentityIsPresent(String bucketName, String key) {
        assertThat(bucketName).isEqualTo(bucket);
        assertThat(key).isEqualTo(objectKey);
        String expectedBucketHash = StorageObservabilityFields.sha256Hex(bucketName);
        String expectedKeyHash = StorageObservabilityFields.sha256Hex(key);
        List<SpanData> storageSpans = stageSpans();
        for (String operation : List.of("put-object", "get-object")) {
            assertThat(storageSpans)
                    .filteredOn(span -> operation.equals(span.getAttributes().get(OPERATION)))
                    .anySatisfy(span -> {
                        assertThat(span.getAttributes().get(BUCKET_HASH)).isEqualTo(expectedBucketHash);
                        assertThat(span.getAttributes().get(OBJECT_KEY_HASH)).isEqualTo(expectedKeyHash);
                    });
        }
        assertThat(storageSpans).allSatisfy(span ->
                assertThat(span.getAttributes().asMap().toString())
                        .doesNotContain(bucketName, key));
    }

    @Then("no span name, span attribute, span event, or exception attribute contains object body content, raw chunk content, Authorization headers, or the value {string}")
    public void noSensitiveTracingFields(String forbiddenMetadataValue) {
        String rendered = finishedSpans(spanExporter).stream()
                .map(span -> span.getName() + " " + span.getAttributes().asMap() + " "
                        + span.getStatus() + " "
                        + span.getEvents().stream()
                                .map(event -> event.getName() + " " + event.getAttributes().asMap())
                                .toList())
                .collect(java.util.stream.Collectors.joining("\n"));
        assertThat(rendered)
                .doesNotContain(new String(fixtureBytes, StandardCharsets.UTF_8))
                .doesNotContain(forbiddenMetadataValue)
                .doesNotContain("Authorization")
                .doesNotContain("AKIA-MUST-NOT-LEAK")
                .doesNotContain("SIGNATURE-MUST-NOT-LEAK");
    }

    private String capturedSignals() {
        String metricText = meterRegistry.getMeters().stream()
                .map(meter -> meter.getId().toString())
                .collect(java.util.stream.Collectors.joining("\n"));
        String traceText = finishedSpans(spanExporter).stream()
                .map(span -> span.getName() + " " + span.getAttributes().asMap() + " " + span.getEvents())
                .collect(java.util.stream.Collectors.joining("\n"));
        String logText = logAppender.list.stream()
                .map(ch.qos.logback.classic.spi.ILoggingEvent::getFormattedMessage)
                .collect(java.util.stream.Collectors.joining("\n"));
        return events.events() + "\n" + metricText + "\n" + traceText + "\n" + logText;
    }

    private void assertCounterCount(String name, double expected, String... tags) {
        var search = meterRegistry.find(name).tag("backend", "filesystem");
        for (int index = 0; index < tags.length; index += 2) {
            search.tag(tags[index], tags[index + 1]);
        }
        Counter counter = search.counter();
        assertThat(counter).as("%s %s", name, List.of(tags)).isNotNull();
        assertThat(counter.count()).as("%s %s", name, List.of(tags)).isEqualTo(expected);
    }

    private void assertTimerCount(String name, long expected, String... tags) {
        var search = meterRegistry.find(name).tag("backend", "filesystem");
        for (int index = 0; index < tags.length; index += 2) {
            search.tag(tags[index], tags[index + 1]);
        }
        Timer timer = search.timer();
        assertThat(timer).as("%s %s", name, List.of(tags)).isNotNull();
        assertThat(timer.count()).as("%s %s", name, List.of(tags)).isEqualTo(expected);
        assertThat(timer.totalTime(java.util.concurrent.TimeUnit.NANOSECONDS)).isGreaterThanOrEqualTo(0d);
    }

    private void assertSingleCorrelation(StorageOperation operation, String bucketName, String key) {
        assertThat(bucketName).isEqualTo(bucket);
        assertThat(key).isEqualTo(objectKey);
        List<StorageEvent> matching = events.events().stream()
                .filter(event -> event.operation() == operation)
                .filter(event -> event.bucket().filter(bucketName::equals).isPresent())
                .filter(event -> event.objectKey().filter(key::equals).isPresent())
                .toList();
        assertThat(matching).isNotEmpty();
        List<String> correlations = matching.stream()
                .map(StorageEvent::correlationId)
                .distinct()
                .toList();
        assertThat(correlations).hasSize(1);
        assertThat(correlations.get(0)).isNotBlank();
    }

    private void assertStageLifecycle(StorageOperation operation, String stageList) {
        String normalizedStages = stageList.replaceFirst(",\\s+and\\s+", ", ");
        List<String> stages = Arrays.stream(normalizedStages.split(",\\s*"))
                .map(String::trim)
                .filter(value -> !value.isEmpty())
                .toList();
        List<StorageEvent> matching = events.events().stream()
                .filter(event -> event.operation() == operation)
                .filter(event -> event.bucket().filter(bucket::equals).isPresent())
                .filter(event -> event.objectKey().filter(objectKey::equals).isPresent())
                .toList();
        for (String stage : stages) {
            List<StorageEvent> stageEvents = matching.stream()
                    .filter(event -> event.stageName().equals(stage))
                    .toList();
            assertThat(stageEvents).filteredOn(event -> event.type() == StorageEventType.STAGE_STARTED)
                    .as("one start event for %s/%s stage %s", operation, bucket, stage)
                    .hasSize(1);
            assertThat(stageEvents).filteredOn(event -> event.type() == StorageEventType.STAGE_SUCCEEDED)
                    .as("one success event for %s/%s stage %s", operation, bucket, stage)
                    .hasSize(1);
        }
    }

    private List<SpanData> stageSpans() {
        return finishedSpans(spanExporter).stream()
                .filter(span -> span.getName().startsWith("magrathea.storage."))
                .toList();
    }

    private static Path repositoryRoot() {
        Path current = Path.of("").toAbsolutePath().normalize();
        while (current != null) {
            if (java.nio.file.Files.isRegularFile(current.resolve("s3-reactive-api-adapter/pom.xml"))) {
                return current;
            }
            current = current.getParent();
        }
        throw new IllegalStateException("Repository root not found");
    }
}
