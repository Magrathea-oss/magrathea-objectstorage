package com.example.magrathea.bootstrap.phase4failure;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.core.read.ListAppender;
import com.example.magrathea.bootstrap.ObjectStoreBackendStatus;
import com.example.magrathea.bootstrap.Phase4ObservabilityTestSupport;
import com.example.magrathea.bootstrap.Phase4ObservabilityTestSupport.RecordingStorageEventListener;
import com.example.magrathea.bootstrap.phase4.Phase4ObservabilityCucumberConfig;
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
import com.example.magrathea.storageengine.application.observability.StorageObservabilityFields;
import com.example.magrathea.storageengine.application.pipeline.StorageEvent;
import com.example.magrathea.storageengine.application.pipeline.StorageEventType;
import com.example.magrathea.storageengine.application.pipeline.StorageOperation;
import com.example.magrathea.storageengine.infrastructure.observability.MicrometerStorageEventListener;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import io.micrometer.core.instrument.MeterRegistry;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.core.env.Environment;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.slf4j.LoggerFactory;
import ch.qos.logback.classic.spi.ILoggingEvent;
import reactor.core.publisher.Flux;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static com.example.magrathea.bootstrap.Phase4ObservabilityTestSupport.cleanStorageRoot;
import static com.example.magrathea.bootstrap.Phase4ObservabilityTestSupport.path;
import static org.assertj.core.api.Assertions.assertThat;

public class Phase4ObservabilityFailureSteps {

    private static final List<String> WRITE_STAGES = List.of(
            "validation", "policy-resolution", "chunking", "dedup-lookup", "chunk-persistence",
            "manifest-persistence", "object-index-persistence");

    @Autowired
    private RecordingStorageEventListener events;

    @Autowired
    private StorageEngineReactiveBucketRepository bucketRepository;

    @Autowired
    private StorageEngineReactiveS3ObjectRepository objectRepository;

    @Autowired
    private ReactiveBucketService bucketService;

    @Autowired
    private ReactiveObjectService objectService;

    @Autowired
    private MeterRegistry meterRegistry;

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
    private String bucket;
    private String objectKey;
    private String fixtureFile;
    private byte[] fixtureBytes;
    private Map<String, String> userMetadata = Map.of();
    private String authorizationMaterial;
    private String failureStage;
    private String failureClassification;
    private String failedCorrelationId;
    private Logger rootLogger;
    private ListAppender<ILoggingEvent> logAppender;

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
        bucket = null;
        objectKey = null;
        fixtureFile = null;
        fixtureBytes = null;
        userMetadata = Map.of();
        authorizationMaterial = null;
        failureStage = null;
        failureClassification = null;
        failedCorrelationId = null;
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
        assertThat(backendStatus.backend()).isEqualTo(ObjectStoreBackendStatus.Backend.STORAGE_ENGINE);
        assertThat(environment.getProperty("storage.engine.filesystem.root"))
                .isEqualTo(Phase4ObservabilityCucumberConfig.STORAGE_ROOT.toString());
    }

    @Given("the storage engine stores bytes, manifests, and object references on a real filesystem")
    public void storageEngineUsesFilesystem() {
        assertThat(Phase4ObservabilityCucumberConfig.STORAGE_ROOT).isDirectory();
    }

    @Given("each scenario starts with a clean storage-engine filesystem root {string}")
    public void cleanFilesystemRoot(String rootPattern) throws IOException {
        assertThat(rootPattern).isEqualTo(Phase4ObservabilityCucumberConfig.STORAGE_ROOT_RELATIVE);
        Path root = Phase4ObservabilityCucumberConfig.STORAGE_ROOT;
        try (var paths = java.nio.file.Files.walk(root)) {
            assertThat(paths.filter(java.nio.file.Files::isRegularFile).toList()).isEmpty();
        }
    }

    @Given("observability listener capture, metrics inspection, tracing inspection, and log inspection can be enabled independently")
    public void independentProbesAreAvailable() {
        assertThat(events).isNotNull();
        assertThat(meterRegistry).isNotNull();
        assertThat(spanExporter).isNotNull();
        assertThat(logAppender).isNotNull().extracting(ListAppender::isStarted).isEqualTo(true);
    }

    @Given("the observability redaction policy is configured with the forbidden observability fields")
    public void redactionPolicyIsAvailable() {
        assertThat(StorageObservabilityFields.class).isNotNull();
        assertThat(MicrometerStorageEventListener.class).isNotNull();
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationModeSelected(String mode, String requirementId) {
        assertThat(requirementId).isEqualTo("REQ-OBS-002");
        assertThat(mode).isIn("pipeline-unit", "webclient");
        validationMode = mode;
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
            assertThat(bucketService.createBucket(aggregate).block()).isNotNull();
            return;
        }
        client.put().uri(path(bucketName)).exchange().expectStatus().isOk();
    }

    @Given("no object exists in bucket {string} for key {string}")
    public void noObjectExists(String bucketName, String key) {
        assertThat(bucketName).isEqualTo(bucket);
        assertThat(objectRepository.findByBucketAndKey(ObjectKey.of(bucketName, key)).blockOptional())
                .isEmpty();
    }

    @Given("an observability listener and operational log capture are registered")
    public void listenerAndLogCaptureRegistered() {
        assertThat(events.events()).isEmpty();
        assertThat(logAppender.isStarted()).isTrue();
    }

    @Given("an S3 client has object content from fixture file {string} for bucket {string} and key {string}")
    public void objectFixtureSelected(String resource, String bucketName, String key) throws IOException {
        assertThat(bucketName).isEqualTo(bucket);
        fixtureFile = resource;
        objectKey = key;
        fixtureBytes = new ClassPathResource(resource).getContentAsByteArray();
        assertThat(fixtureBytes).isNotEmpty();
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

    @Given("the S3 client sends synthetic test-only Authorization material {string}")
    public void authorizationMaterialSelected(String material) {
        assertThat(material).contains("AKIA-MUST-NOT-LEAK", "SIGNATURE-MUST-NOT-LEAK");
        authorizationMaterial = material;
    }

    @Given("the pipeline failure injector causes stage {string} to fail with classification {string}")
    public void failureInjectorSelected(String stage, String classification) {
        failureStage = stage;
        failureClassification = classification;
        assertThat(stage).isEqualTo("chunk-persistence");
        assertThat(classification).isEqualTo("storage-io-failure");
        assertThat(environment.getProperty(
                "storage.engine.filesystem.fault-injection.interrupt-after-chunk-temp-write", Boolean.class))
                .isTrue();
        assertThat(environment.getProperty(
                "storage.engine.filesystem.fault-injection.leave-partial-temporary-artifacts", Boolean.class))
                .isTrue();
    }

    @When("the selected validation runner uploads fixture file {string} through the staged PutObject pipeline")
    public void uploadThroughStagedPipeline(String resource) {
        assertThat(resource).isEqualTo(fixtureFile);
        if ("pipeline-unit".equals(validationMode)) {
            ActiveS3Object object = ActiveS3Object.create(
                    ObjectKey.of(bucket, objectKey),
                    "STANDARD",
                    userMetadata,
                    null,
                    ObjectChecksum.of(Set.of()),
                    fixtureBytes.length);
            RuntimeException failure = null;
            try {
                objectService.saveObjectWithContent(
                        object,
                        Flux.just(new DefaultDataBufferFactory().wrap(fixtureBytes)),
                        "STANDARD").block();
            } catch (RuntimeException expected) {
                failure = expected;
            }
            assertThat(failure).isNotNull();
            return;
        }
        client.put()
                .uri(path(bucket, objectKey))
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .header("x-amz-storage-class", "STANDARD")
                .header(HttpHeaders.AUTHORIZATION, authorizationMaterial)
                .headers(headers -> userMetadata.forEach(headers::add))
                .bodyValue(fixtureBytes)
                .exchange()
                .expectStatus().is5xxServerError();
    }

    @Then("the listener receives exactly one failure event for stage {string} with classification {string}")
    public void exactlyOneClassifiedFailure(String stage, String classification) {
        assertThat(stage).isEqualTo(failureStage);
        assertThat(classification).isEqualTo(failureClassification);
        List<StorageEvent.StageFailed> failures = events.events().stream()
                .filter(StorageEvent.StageFailed.class::isInstance)
                .map(StorageEvent.StageFailed.class::cast)
                .toList();
        assertThat(failures).hasSize(1);
        StorageEvent.StageFailed failure = failures.get(0);
        assertThat(failure.stageName()).isEqualTo(stage);
        assertThat(StorageObservabilityFields.failureClassification(failure)).isEqualTo(classification);
        failedCorrelationId = failure.correlationId();
    }

    @Then("the failure event includes correlation id, request id, bucket, object key, stage name, operation {string}, and failure classification")
    public void failureEventHasSafeIdentity(String operation) {
        StorageEvent.StageFailed failure = failedEvent();
        Map<String, String> safe = StorageObservabilityFields.safeFields(failure);
        assertThat(failure.correlationId()).isEqualTo(failedCorrelationId).isNotBlank();
        assertThat(failure.bucket()).contains(bucket);
        assertThat(failure.objectKey()).contains(objectKey);
        assertThat(failure.stageName()).isEqualTo(failureStage);
        assertThat(failure.operation()).isEqualTo(StorageOperation.WRITE);
        assertThat(safe).containsEntry("correlation.id", failedCorrelationId)
                .containsEntry("request.id", failedCorrelationId)
                .containsEntry("operation", operation)
                .containsEntry("stage", failureStage)
                .containsEntry("failure.classification", failureClassification);
    }

    @Then("the listener receives cleanup events for pipeline-owned temporary chunks, manifests, buffers, or publication handles created before the failure")
    public void cleanupEventsArePublished() {
        List<StorageEvent> cleanup = events.events().stream()
                .filter(event -> event.type() == StorageEventType.CLEANUP_COMPLETED)
                .filter(event -> event.correlationId().equals(failedCorrelationId))
                .toList();
        assertThat(cleanup).isNotEmpty().allSatisfy(event -> {
            assertThat(event.bucket()).contains(bucket);
            assertThat(event.objectKey()).contains(objectKey);
            assertThat(event.duration()).isPresent();
            assertThat(event.outcome()).isPresent();
        });
    }

    @Then("no success event is emitted for any stage after {string} for the same correlation identifier")
    public void noLaterStageSuccess(String stage) {
        assertThat(stage).isEqualTo(failureStage);
        int failureIndex = WRITE_STAGES.indexOf(stage);
        assertThat(failureIndex).isGreaterThanOrEqualTo(0);
        assertThat(events.events()).noneMatch(event ->
                event.type() == StorageEventType.STAGE_SUCCEEDED
                        && event.correlationId().equals(failedCorrelationId)
                        && WRITE_STAGES.indexOf(event.stageName()) > failureIndex);
    }

    @Then("the operational log contains one structured warning or error with the same correlation id and failure classification")
    public void structuredFailureLogExists() {
        List<String> matching = logAppender.list.stream()
                .map(ILoggingEvent::getFormattedMessage)
                .filter(message -> message.contains("Storage pipeline event correlationId=" + failedCorrelationId))
                .filter(message -> message.contains("failureClassification=" + failureClassification))
                .toList();
        assertThat(matching).hasSize(1);
    }

    @Then("bucket {string} and key {string} do not resolve to a committed manifest after the failure")
    public void failedObjectRemainsUncommitted(String bucketName, String key) {
        assertThat(bucketName).isEqualTo(bucket);
        assertThat(key).isEqualTo(objectKey);
        assertThat(objectRepository.findByBucketAndKey(ObjectKey.of(bucketName, key)).blockOptional())
                .isEmpty();
    }

    @Then("neither events nor logs contain object payload bytes, raw chunk content, Authorization headers, or sensitive user metadata")
    public void observabilitySignalsAreRedacted() {
        String rendered = events.events() + "\n" + logAppender.list.stream()
                .map(ILoggingEvent::getFormattedMessage)
                .collect(Collectors.joining("\n"));
        assertThat(rendered)
                .doesNotContain(new String(fixtureBytes, StandardCharsets.UTF_8))
                .doesNotContain("top-secret")
                .doesNotContain("Authorization")
                .doesNotContain("AKIA-MUST-NOT-LEAK")
                .doesNotContain("SIGNATURE-MUST-NOT-LEAK");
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

    private StorageEvent.StageFailed failedEvent() {
        return events.events().stream()
                .filter(StorageEvent.StageFailed.class::isInstance)
                .map(StorageEvent.StageFailed.class::cast)
                .filter(event -> event.correlationId().equals(failedCorrelationId))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Missing failure event for " + failedCorrelationId));
    }
}
