package com.example.magrathea.s3api.cucumber.capacity;

import com.example.magrathea.s3api.capacity.S3CapacityMetrics;
import com.example.magrathea.s3api.capacity.S3CapacityProperties;
import com.example.magrathea.s3api.capacity.S3CapacityWebFilter;
import io.cucumber.java.en.And;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.buffer.UnpooledByteBufAllocator;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.NettyDataBuffer;
import org.springframework.core.io.buffer.NettyDataBufferFactory;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.WebFilterChain;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

public class PhaseEp6CapacityComponentSteps {
    private S3CapacityProperties properties;
    private SimpleMeterRegistry registry;
    private S3CapacityWebFilter filter;
    private MutableClock clock;
    private MockServerWebExchange exchange;
    private AtomicBoolean invoked;
    private Disposable holder;
    private long observedChunks;
    private List<DataBuffer> streamedBuffers = List.of();
    private String objectHandlerSource;
    private String storageRepositorySource;
    private String requirementsAppSource;
    private String requirementsConfigSource;
    private String phase3RecorderSource;
    private String noEcValidationSource;
    private String healthConfigurationSource;
    private String healthRepositorySource;
    private String healthCoordinatorSource;
    private String pipelineConfigurationSource;
    private String filesystemConfigurationSource;
    private String filesystemStoreSource;
    private String manifestRepositorySource;
    private String referenceStoreSource;
    private String auditSinkSource;
    private String capacityFilterSource;
    private String s3ApiConfigurationSource;
    private String s3SecurityConfigurationSource;
    private String scrubConditionSource;
    private String clusterProfileConfigurationSource;

    @Given("a default S3 capacity configuration")
    public void defaultConfiguration() { properties = new S3CapacityProperties(); }

    @Then("capacity controls are enabled with {long} single PUT bytes, {long} multipart part bytes, and {long} assembled bytes")
    public void defaultSizes(long single, long part, long assembled) {
        assertThat(properties.isEnabled()).isTrue();
        assertThat(properties.getMaxSinglePutBytes()).isEqualTo(single);
        assertThat(properties.getMaxMultipartPartBytes()).isEqualTo(part);
        assertThat(properties.getMaxAssembledMultipartBytes()).isEqualTo(assembled);
    }

    @And("the defaults allow {int} concurrent requests with a {int} second timeout")
    public void defaultAdmission(int concurrent, int seconds) {
        assertThat(properties.getMaxConcurrentRequests()).isEqualTo(concurrent);
        assertThat(properties.getRequestTimeout()).isEqualTo(Duration.ofSeconds(seconds));
    }

    @And("the default token bucket refills {int} requests per second with burst {int}")
    public void defaultRate(int rate, int burst) {
        assertThat(properties.getRateLimitPerSecond()).isEqualTo(rate);
        assertThat(properties.getRateLimitBurst()).isEqualTo(burst);
    }

    @Given("a component capacity filter with a {long} byte single PUT limit")
    public void componentFilter(long limit) {
        properties = new S3CapacityProperties();
        properties.setMaxSinglePutBytes(limit);
        properties.setRateLimitBurst(100);
        registry = new SimpleMeterRegistry();
        filter = new S3CapacityWebFilter(properties, new S3CapacityMetrics(registry));
    }

    @When("PUT declares a {long} byte Content-Length")
    public void declaredPut(long length) {
        exchange = MockServerWebExchange.from(MockServerHttpRequest.put("/bucket/known.bin")
            .header("Content-Length", Long.toString(length)).build());
        invoked = new AtomicBoolean();
        filter.filter(exchange, downstream(invoked)).block(Duration.ofSeconds(1));
    }

    @Then("the filter rejects it as {string} without invoking downstream storage")
    public void rejectedBeforeStorage(String code) {
        assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.PAYLOAD_TOO_LARGE);
        assertThat(exchange.getResponse().getBodyAsString().block()).contains(code);
        assertThat(invoked).isFalse();
    }

    @When("an unknown-length PUT streams chunks of {int}, {int}, and {int} bytes")
    public void streamedPut(int first, int second, int discarded) {
        var factory = new NettyDataBufferFactory(
            new UnpooledByteBufAllocator(false));
        streamedBuffers = List.of(
            factory.wrap(new byte[first]),
            factory.wrap(new byte[second]),
            factory.wrap(new byte[discarded]));
        var body = Flux.fromIterable(streamedBuffers);
        exchange = MockServerWebExchange.from(
            MockServerHttpRequest.put("/bucket/stream.bin").body(body));
        observedChunks = 0;
        WebFilterChain consuming = current -> current.getRequest().getBody()
            .doOnNext(buffer -> {
                observedChunks++;
                DataBufferUtils.release(buffer);
            })
            .then();
        filter.filter(exchange, consuming).block(Duration.ofSeconds(1));
    }

    @Then("the filter rejects it incrementally as {string} after observing the excess chunk")
    public void rejectedIncrementally(String code) {
        assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.PAYLOAD_TOO_LARGE);
        assertThat(exchange.getResponse().getBodyAsString().block()).contains(code);
        assertThat(observedChunks).isEqualTo(1);
    }

    @Then("every rejected or subsequently discarded pooled body buffer is released exactly once")
    public void pooledBuffersAreReleased() {
        assertThat(streamedBuffers).hasSize(3);
        assertThat(streamedBuffers)
            .allSatisfy(buffer -> assertThat(
                ((NettyDataBuffer) buffer).getNativeBuffer().refCnt()).isZero());
    }

    @Given("deterministic capacity controls with one concurrency permit, a {int} millisecond timeout, and a two-token burst")
    public void deterministicControls(int timeoutMillis) {
        properties = new S3CapacityProperties();
        properties.setMaxConcurrentRequests(1);
        properties.setRequestTimeout(Duration.ofMillis(timeoutMillis));
        properties.setRateLimitPerSecond(100);
        properties.setRateLimitBurst(2);
        registry = new SimpleMeterRegistry();
        clock = new MutableClock();
        filter = new S3CapacityWebFilter(properties, new S3CapacityMetrics(registry), clock);
    }

    @Then("a third immediate token request is rejected as {string} with Retry-After {string}")
    public void burstRejected(String code, String retryAfter) {
        completeRequest("/bucket/one");
        completeRequest("/bucket/two");
        exchange = execute("/bucket/three", current -> Mono.empty());
        assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(exchange.getResponse().getHeaders().getFirst("Retry-After")).isEqualTo(retryAfter);
        assertThat(exchange.getResponse().getBodyAsString().block()).contains(code);
    }

    @And("advancing one refill interval admits another token request")
    public void refillAdmits() {
        clock.advanceMillis(10);
        exchange = execute("/bucket/four", current -> Mono.empty());
        assertThat(exchange.getResponse().getStatusCode()).isNull();
        resetFilterForConcurrency();
    }

    @When("one request holds the only concurrency permit")
    public void holdPermit() {
        exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/bucket/holder").build());
        holder = filter.filter(exchange, current -> Mono.never()).subscribe();
    }

    @Then("another request is rejected immediately as {string} without a pending subscription")
    public void concurrencyRejected(String code) {
        var subscribed = new AtomicBoolean();
        exchange = execute("/bucket/excess", current -> Mono.defer(() -> {
            subscribed.set(true);
            return Mono.empty();
        }));
        assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(exchange.getResponse().getBodyAsString().block()).contains(code);
        assertThat(subscribed).isFalse();
    }

    @And("cancelling the holder permits the next request")
    public void cancellingReleases() {
        holder.dispose();
        completeRequest("/bucket/recovered");
    }

    @When("an admitted request remains stalled beyond {int} milliseconds")
    public void requestStalls(int millis) {
        exchange = execute("/bucket/stalled", current -> Mono.never());
        assertThat(properties.getRequestTimeout()).isEqualTo(Duration.ofMillis(millis));
    }

    @Then("it is cancelled as {string} and its permit is reusable")
    public void timeoutAndReuse(String code) {
        assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.REQUEST_TIMEOUT);
        assertThat(exchange.getResponse().getBodyAsString().block()).contains(code);
        completeRequest("/bucket/after-timeout");
    }

    @And("capacity metric tags contain only operation and outcome vocabularies")
    public void boundedTags() {
        assertThat(registry.getMeters()).isNotEmpty();
        registry.getMeters().forEach(meter -> assertThat(meter.getId().getTags().stream()
            .map(tag -> tag.getKey()).collect(java.util.stream.Collectors.toSet()))
            .isSubsetOf(Set.of("operation", "outcome")));
    }

    @Given("the no-EC child application and Phase 3 recorder configuration sources")
    public void performanceChildAndRecorderSources() throws Exception {
        Path requirementsPackage = Path.of(
            "src/test/java/com/example/magrathea/s3api/cucumber/requirements");
        requirementsAppSource = Files.readString(requirementsPackage.resolve("RequirementsTestApp.java"));
        requirementsConfigSource = Files.readString(
            requirementsPackage.resolve("RequirementsCucumberConfig.java"));
        phase3RecorderSource = Files.readString(
            requirementsPackage.resolve("Phase3StorageEventRecorder.java"));
        noEcValidationSource = Files.readString(Path.of(
            "src/test/java/com/example/magrathea/s3api/cucumber/noecperformance/"
                + "SingleNodeNoEcPerformanceValidation.java"));
    }

    @When("the maintainer inspects the scenario event-capture boundary")
    public void inspectScenarioEventCaptureBoundary() {
        assertThat(requirementsAppSource).contains("phase3StorageEventRecorder()");
    }

    @Then("the recorder bean is activated only by the in-process requirements context")
    public void recorderIsActivatedOnlyForRequirementsContext() {
        assertThat(requirementsAppSource).contains(
            "@ConditionalOnProperty(name = \"test.phase3.storage-event-recorder.enabled\", havingValue = \"true\")");
        assertThat(requirementsConfigSource).contains(
            "\"test.phase3.storage-event-recorder.enabled=true\"");
        assertThat(noEcValidationSource).contains(
            "\"--test.phase3.storage-event-recorder.enabled=false\"");
        assertThat(noEcValidationSource).contains(
            "\"scenarioEventRecorderEnabled\", false");
        assertThat(requirementsAppSource).doesNotContain("matchIfMissing = true");
    }

    @Then("an inactive recorder retains no read-demand or chunk observations")
    public void inactiveRecorderDropsReadObservations() {
        assertThat(phase3RecorderSource).contains("if (storageRoot != null)");
    }

    @Then("active scenario capture uses an append-scalable concurrent collection rather than copy-on-write retention")
    public void recorderUsesAppendScalableCollection() {
        assertThat(phase3RecorderSource).contains("ConcurrentLinkedQueue");
        assertThat(phase3RecorderSource).doesNotContain("CopyOnWriteArrayList");
    }

    @Given("the production storage-engine repository, calendar, and configuration sources")
    public void healthCalendarSources() throws Exception {
        healthConfigurationSource = Files.readString(Path.of(
            "../bootstrap-application/src/main/resources/application.yml"));
        healthRepositorySource = Files.readString(Path.of(
            "../object-store-reactive-repository-storage-engine-infrastructure/src/main/java/"
                + "com/example/magrathea/objectstorage/repository/storageengine/adapter/"
                + "StorageEngineReactiveS3ObjectRepository.java"));
        healthCoordinatorSource = Files.readString(Path.of(
            "../bootstrap-application/src/main/java/com/example/magrathea/bootstrap/"
                + "SystemHealthMaintenanceCoordinator.java"));
    }

    @When("the maintainer inspects foreground and maintenance execution ownership")
    public void inspectHealthExecutionOwnership() {
        assertThat(healthConfigurationSource).contains("enabled: ${STORAGE_HEALTH_ENABLED:true}");
        assertThat(healthRepositorySource).contains("runArtifactMaintenance");
        assertThat(healthCoordinatorSource).contains("implements SmartLifecycle");
    }

    @Then("request-fed retirement classes, properties, executors, queues, and submission calls are absent")
    public void requestFedRetirementIsAbsent() {
        assertThat(healthConfigurationSource).doesNotContain(
            "retirement-enabled", "retirement-threads", "retirement-queue-capacity");
        assertThat(healthRepositorySource).doesNotContain(
            "FileSystemArtifactRetirementService", "retirementService", "worker.execute");
        assertThat(Path.of(
            "../object-store-reactive-repository-storage-engine-infrastructure/src/main/java/"
                + "com/example/magrathea/objectstorage/repository/storageengine/adapter/"
                + "FileSystemArtifactRetirementService.java")).doesNotExist();
    }

    @Then("disabling the system-health calendar constructs no maintenance timer or worker")
    public void disabledCalendarConstructsNoWorkers() {
        assertThat(healthCoordinatorSource)
            .contains("if (running || !properties.isEnabled()) return;")
            .contains("system-health-calendar-", "system-health-worker-");
        assertThat(healthCoordinatorSource.indexOf(
            "if (running || !properties.isEnabled()) return;"))
            .isLessThan(healthCoordinatorSource.indexOf("new ScheduledThreadPoolExecutor("));
    }

    @Then("obsolete manifests remain authoritative calendar-discovery input without request-side counters")
    public void obsoleteManifestsRemainCalendarInput() {
        assertThat(healthRepositorySource)
            .contains("pendingManifestIds(maximumManifests)")
            .contains("orphanManifestIds(live, remaining)")
            .doesNotContain("retained.incrementAndGet()", "submitted.incrementAndGet()");
    }

    @Then("close and status inspection remain safe without a started maintenance lifecycle")
    public void disabledCalendarLifecycleIsSafe() {
        assertThat(healthCoordinatorSource)
            .contains("if (!running && timer == null && worker == null) return;")
            .contains("public Map<String, Object> status()")
            .contains("properties.isEnabled()");
    }

    @Given("the production PutObject handler and storage-engine object repository sources")
    public void productionPutHandlerAndStorageRepositorySources() throws Exception {
        objectHandlerSource = Files.readString(Path.of(
            "src/main/java/com/example/magrathea/s3api/adapter/web/S3ObjectOperationsHandler.java"));
        storageRepositorySource = Files.readString(Path.of(
            "../object-store-reactive-repository-storage-engine-infrastructure/src/main/java/"
                + "com/example/magrathea/objectstorage/repository/storageengine/adapter/"
                + "StorageEngineReactiveS3ObjectRepository.java"));
    }

    @When("the maintainer inspects the non-SSE plain-object completion path")
    public void inspectPlainObjectCompletionPath() {
        assertThat(objectHandlerSource).contains("persistComputedUploadMeasurements(");
        assertThat(storageRepositorySource).contains("private static final class UploadMeasurement");
    }

    @Then("the handler passes the bounded body downstream without computing a second MD5 digest")
    public void handlerDoesNotDuplicateMd5() {
        assertThat(objectHandlerSource).doesNotContain("class UploadDigest");
        assertThat(objectHandlerSource).doesNotContain("MessageDigest.getInstance(\"MD5\")");
        assertThat(objectHandlerSource).contains(
            "var content = S3StreamingBody.bounded(request.bodyToFlux(DataBuffer.class));");
    }

    @Then("the repository-returned object supplies the plain-object size and ETag without a second metadata save")
    public void repositoryOwnsPlainMeasurements() {
        assertThat(storageRepositorySource).contains(".withEtag(measurement.etag())");
        assertThat(objectHandlerSource).contains(
            "if (plaintextMeasurements == null || !(saved instanceof ActiveS3Object active))");
        assertThat(objectHandlerSource).contains("return Mono.just(saved);");
    }

    @Then("SSE plaintext measurements may still request an explicit metadata overlay after encrypted persistence")
    public void sseMayOverlayPlaintextMeasurements() {
        assertThat(objectHandlerSource).contains("plaintextMeasurements.length()");
        assertThat(objectHandlerSource).contains("plaintextMeasurements.etag()");
        assertThat(objectHandlerSource).contains("objectService.saveObject(measured)");
    }

    @Given("the production non-cluster storage-engine configuration and signed PutObject sources")
    public void productionPlainPutExecutionResourceSources() throws Exception {
        objectHandlerSource = readProjectSource(
            "src/main/java/com/example/magrathea/s3api/adapter/web/"
                + "S3ObjectOperationsHandler.java");
        storageRepositorySource = readProjectSource(
            "../object-store-reactive-repository-storage-engine-infrastructure/src/main/java/"
                + "com/example/magrathea/objectstorage/repository/storageengine/adapter/"
                + "StorageEngineReactiveS3ObjectRepository.java");
        healthRepositorySource = storageRepositorySource;
        healthCoordinatorSource = readProjectSource(
            "../bootstrap-application/src/main/java/com/example/magrathea/bootstrap/"
                + "SystemHealthMaintenanceCoordinator.java");
        pipelineConfigurationSource = readProjectSource(
            "../storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/"
                + "storageengine/infrastructure/filesystem/config/StorageEnginePipelineConfig.java");
        filesystemConfigurationSource = readProjectSource(
            "../storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/"
                + "storageengine/infrastructure/filesystem/config/StorageEngineFilesystemConfig.java");
        filesystemStoreSource = readProjectSource(
            "../storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/"
                + "storageengine/infrastructure/pipeline/FileSystemStorePort.java");
        manifestRepositorySource = readProjectSource(
            "../storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/"
                + "storageengine/infrastructure/filesystem/FileSystemManifestRepository.java");
        referenceStoreSource = readProjectSource(
            "../object-store-reactive-repository-storage-engine-infrastructure/src/main/java/"
                + "com/example/magrathea/objectstorage/repository/storageengine/adapter/"
                + "S3ObjectManifestReferenceStore.java");
        auditSinkSource = readProjectSource(
            "src/main/java/com/example/magrathea/s3api/security/FileS3SecurityAuditSink.java");
        capacityFilterSource = readProjectSource(
            "src/main/java/com/example/magrathea/s3api/capacity/S3CapacityWebFilter.java");
        s3ApiConfigurationSource = readProjectSource(
            "src/main/java/com/example/magrathea/s3api/config/S3ApiConfig.java");
        s3SecurityConfigurationSource = readProjectSource(
            "src/main/java/com/example/magrathea/s3api/config/S3SecurityConfig.java");
        scrubConditionSource = readProjectSource(
            "../storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/"
                + "storageengine/infrastructure/filesystem/config/"
                + "StorageEngineIntegrityScrubEnabledCondition.java");
        clusterProfileConfigurationSource = readProjectSource(
            "../bootstrap-application/src/main/java/com/example/magrathea/bootstrap/"
                + "ClusterProfileConfiguration.java");
    }

    @When("the component runner inspects PLAIN write execution resources")
    public void inspectPlainPutExecutionResources() {
        assertThat(pipelineConfigurationSource)
            .doesNotContain("boundedEcReconstructionScheduler")
            .contains("storageEcReconstructionScheduler");
        assertThat(filesystemConfigurationSource).contains(
            "storageEngineAsyncFileExecutor", "new BoundedFilesystemAsyncIoExecutor(");
    }

    @Then("no EC reconstruction, integrity scrub, cluster healing, or maintenance task is activated by the diagnostic requests")
    public void noUnrelatedDiagnosticMaintenanceIsActivated() {
        assertThat(pipelineConfigurationSource)
            .doesNotContain("boundedEcReconstructionScheduler")
            .contains("storageEcReconstructionScheduler", "boundedEcReconstructionPort");
        assertThat(scrubConditionSource).contains(
            "storage.engine.integrity.scrub.enabled", "Boolean.class, false");
        assertThat(clusterProfileConfigurationSource).contains(
            "@Profile(\"storage-engine & cluster\")");
        assertThat(healthRepositorySource).doesNotContain(
            "SystemHealthTask", "SystemHealthMaintenanceCoordinator", "worker.execute");
        assertThat(healthCoordinatorSource).contains(
            "scheduleNext(clock.instant())", "system-health-worker-");
    }

    @Then("request deadlines use one shared timer rather than the default Reactor parallel scheduler")
    public void requestDeadlinesUseOneSharedTimer() {
        assertThat(s3ApiConfigurationSource).contains(
            "Schedulers.newSingle(\"s3-request-deadline\")",
            "@Bean(name = \"s3RequestDeadlineScheduler\", destroyMethod = \"dispose\")");
        assertThat(capacityFilterSource).containsOnlyOnce(
            ".timeout(properties.getRequestTimeout(), requestDeadlineScheduler)");
        assertThat(capacityFilterSource).doesNotContain(
            "Schedulers.parallel()", ".timeout(properties.getRequestTimeout())");
    }

    @Then("signed SigV4 authentication uses no WebSession-backed security context")
    public void sigV4AuthenticationIsStateless() {
        assertThat(s3SecurityConfigurationSource).contains(
            "NoOpServerSecurityContextRepository.getInstance()",
            "authenticationWebFilter.setSecurityContextRepository(statelessSecurityContext)",
            ".securityContextRepository(statelessSecurityContext)",
            ".requestCache(ServerHttpSecurity.RequestCacheSpec::disable)");
        assertThat(s3SecurityConfigurationSource).doesNotContain(
            "WebSessionServerSecurityContextRepository",
            "WebSessionServerRequestCache");
    }

    @Then("payload, manifest, latest-reference, and audit asynchronous channels use one shared bounded filesystem executor")
    public void asynchronousWritesShareOneBoundedExecutor() {
        assertThat(filesystemConfigurationSource).contains(
            "@Bean(name = \"storageEngineAsyncFileExecutor\", destroyMethod = \"shutdown\")",
            "storage.engine.filesystem.async-io-threads:16",
            "storage.engine.filesystem.async-io-queue-capacity:256",
            "new ArrayBlockingQueue<>(queueCapacity)",
            "new BoundedFilesystemAsyncIoExecutor(",
            "new ThreadPoolExecutor.AbortPolicy()");
        assertThat(filesystemStoreSource).contains(
            "Set.of(CREATE_NEW, WRITE), asyncFileExecutor",
            "Set.of(READ), asyncFileExecutor");
        assertThat(manifestRepositorySource).contains(
            "Set.of(CREATE_NEW, WRITE), asyncFileExecutor");
        assertThat(referenceStoreSource).contains(
            "Set.of(CREATE_NEW, WRITE)", "asyncFileExecutor");
        assertThat(auditSinkSource).contains(
            "Set.of(StandardOpenOption.CREATE, StandardOpenOption.WRITE)",
            "asyncFileExecutor");
        assertThat(s3SecurityConfigurationSource).contains(
            "@Profile(\"storage-engine\")",
            "@Qualifier(\"storageEngineAsyncFileExecutor\")",
            "Path.of(properties.getAuditFile()), asyncFileExecutor");
    }

    @Then("no request handler, repository save method, or asynchronous-channel factory creates an executor or thread")
    public void requestPathDoesNotCreateExecutionResources() {
        assertThat(objectHandlerSource).doesNotContain(
            "Executors.", "new Thread(", "Thread.ofPlatform", "Thread.ofVirtual");
        assertThat(storageRepositorySource).doesNotContain(
            "Executors.", "new Thread(", "Thread.ofPlatform", "Thread.ofVirtual");
        assertThat(filesystemStoreSource).doesNotContain("Executors.");
        assertThat(manifestRepositorySource).doesNotContain("Executors.");
        assertThat(referenceStoreSource).doesNotContain("Executors.");
        assertThat(auditSinkSource).doesNotContain("Executors.");
    }

    @Then("executor shutdown remains owned by the Spring application lifecycle")
    public void executorShutdownIsLifecycleOwned() {
        assertThat(filesystemConfigurationSource).contains(
            "@Bean(name = \"storageEngineAsyncFileExecutor\", destroyMethod = \"shutdown\")");
        assertThat(s3ApiConfigurationSource).contains(
            "@Bean(name = \"s3RequestDeadlineScheduler\", destroyMethod = \"dispose\")");
        assertThat(filesystemStoreSource).doesNotContain("asyncFileExecutor.shutdown");
        assertThat(manifestRepositorySource).doesNotContain("asyncFileExecutor.shutdown");
        assertThat(referenceStoreSource).doesNotContain("asyncFileExecutor.shutdown");
        assertThat(auditSinkSource).doesNotContain("asyncFileExecutor.shutdown");
    }

    private static String readProjectSource(String path) throws Exception {
        return Files.readString(Path.of(path));
    }

    private void resetFilterForConcurrency() {
        properties.setRateLimitBurst(100);
        filter = new S3CapacityWebFilter(properties, new S3CapacityMetrics(registry), clock);
    }

    private void completeRequest(String path) { execute(path, current -> Mono.empty()); }

    private MockServerWebExchange execute(String path, WebFilterChain chain) {
        var result = MockServerWebExchange.from(MockServerHttpRequest.get(path).build());
        filter.filter(result, chain).block(Duration.ofSeconds(1));
        return result;
    }

    private static WebFilterChain downstream(AtomicBoolean invoked) {
        return current -> Mono.fromRunnable(() -> invoked.set(true));
    }
}
