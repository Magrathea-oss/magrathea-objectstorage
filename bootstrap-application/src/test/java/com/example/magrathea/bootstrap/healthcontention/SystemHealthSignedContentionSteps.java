package com.example.magrathea.bootstrap.healthcontention;

import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.bootstrap.SystemHealthMaintenanceCoordinator;
import com.example.magrathea.bootstrap.SystemHealthPressure;
import com.example.magrathea.bootstrap.SystemHealthProperties;
import com.example.magrathea.bootstrap.SystemHealthTask;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveS3ObjectRepository;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.s3api.capacity.S3CapacityMetrics;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.BodyInserters;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/** Real-listener and component evidence for the process-local signed REQ-HEALTH-004 slice. */
public class SystemHealthSignedContentionSteps {

    private static final String REGION = "us-east-1";
    private static final String HOST = "localhost";
    private static final String SIGNED_HEADERS = "host;x-amz-content-sha256;x-amz-date";
    private static final int ONE_MIB = 1024 * 1024;
    private static final int FIRST_CHUNK = 64 * 1024;
    private static final byte[] EMPTY = new byte[0];

    private ConfigurableApplicationContext applicationContext;
    private SystemHealthMaintenanceCoordinator coordinator;
    private SystemHealthProperties properties;
    private SystemHealthPressure pressure;
    private S3CapacityMetrics capacityMetrics;
    private MeterRegistry meterRegistry;
    private StorageEngineReactiveS3ObjectRepository repository;
    private ExecutorService filesystemAio;
    private DeadlineProofTask deadlineProofTask;
    private WebTestClient client;
    private ExecutorService clientWorkers;
    private Path storageRoot;
    private int port;
    private String accessKey;
    private String secretKey;

    private final byte[] firstGeneration = fixture(17);
    private final byte[] secondGeneration = fixture(83);
    private final List<byte[]> heldBodies = new ArrayList<>();
    private final List<CompletableFuture<TimedResponse>> heldRequests = new ArrayList<>();
    private Sinks.Empty<Void> heldRelease;
    private CountDownLatch heldFirstChunks;
    private long heldReleaseNanos;
    private List<TimedResponse> heldResults = List.of();
    private String firstManifestId;
    private Path firstManifest;
    private Path firstPayload;
    private Path firstChecksum;

    private CountDownLatch filesystemBlockerEntered;
    private CountDownLatch filesystemBlockerRelease;
    private Future<?> filesystemBlocker;

    private Sinks.Empty<Void> publicationRelease;
    private CompletableFuture<TimedResponse> publicationRequest;
    private StorageEngineReactiveS3ObjectRepository.ArtifactMaintenanceReport publicationReport;
    private long publicationPageMillis;

    private Flux<DataBuffer> preparedFirstGeneration;
    private StorageEngineReactiveS3ObjectRepository.ArtifactMaintenanceReport readerDeferredReport;
    private long readerPageMillis;
    private byte[] preparedBytes;
    private Response currentAfterOverwrite;
    private long timeoutOldFileCount;
    private long releaseToTerminalP99Millis;
    private int maximumCalendarThreads;
    private int maximumWorkerThreads;

    @Before
    public void startScenario() {
        startApplication();
    }

    @After
    public void stopScenario() {
        if (coordinator != null) coordinator.stop();
        if (heldRelease != null) heldRelease.tryEmitEmpty();
        if (publicationRelease != null) publicationRelease.tryEmitEmpty();
        if (filesystemBlockerRelease != null) filesystemBlockerRelease.countDown();
        if (clientWorkers != null) {
            clientWorkers.shutdownNow();
            try {
                clientWorkers.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        if (applicationContext != null) {
            applicationContext.close();
            applicationContext = null;
        }
    }

    @Given("validation mode {string} is selected for the signed-contention slice of requirement {string}")
    public void validationModeSelected(String mode, String requirement) {
        assertThat(mode).isEqualTo(
                "secured real S3 listener, production pressure gauge and coordinator, shared filesystem AIO inspection, repository fence inspection, and filesystem outcomes");
        assertThat(requirement).isEqualTo("REQ-HEALTH-004");
    }

    @Given("one UTC cycle has these finite bounds and pressure thresholds:")
    public void finiteBoundsAndPressureThresholds(DataTable table) {
        Map<String, String> row = table.asMaps(String.class, String.class).getFirst();
        assertThat(properties.getMaximumRecords()).isEqualTo(integer(row, "records"));
        assertThat(properties.getMaximumInspectedBytes()).isEqualTo(parseLong(row, "inspected bytes"));
        assertThat(properties.getMaximumRepairs()).isEqualTo(integer(row, "repairs"));
        assertThat(properties.getMaximumDeletions()).isEqualTo(integer(row, "physical deletions"));
        assertThat(properties.getMaximumCycleDuration()).isEqualTo(
                Duration.parse(row.get("duration")));
        assertThat(properties.getActiveS3RequestPressureThreshold()).isEqualTo(
                integer(row, "active S3 requests"));
        assertThat(properties.getFilesystemAioActivePressureThreshold()).isEqualTo(
                integer(row, "active filesystem AIO tasks"));
        assertThat(properties.getFilesystemAioQueuePressureThreshold()).isEqualTo(
                integer(row, "queued filesystem AIO tasks"));
        assertThat(properties.getZone()).isEqualTo("UTC");
        assertThat(properties.getCron()).isEqualTo("*/3 * * * * *");
        assertThat(properties.isEnabled()).isTrue();
        assertThat(coordinator.isRunning()).isFalse();
        assertThat(pressure.snapshot().busy()).isFalse();
    }

    @Given("secured bucket {string} contains current non-transformed PLAIN object {string} with exactly {int} fixture bytes")
    public void bucketContainsCurrentPlainObject(
            String bucket, String key, int fixtureBytes) {
        assertThat(bucket).isEqualTo("health-under-load");
        assertThat(key).isEqualTo("fences/current.bin");
        assertThat(fixtureBytes).isEqualTo(ONE_MIB);
        Response created = signedRequest(HttpMethod.PUT, "/" + bucket, EMPTY, Map.of());
        assertThat(created.status()).isEqualTo(200);
        Response stored = signedRequest(HttpMethod.PUT, path(key), firstGeneration,
                Map.of("x-amz-storage-class", "PLAIN"));
        assertThat(stored.status()).isEqualTo(200);
        assertThat(stored.header(HttpHeaders.ETAG)).isEqualTo(quotedMd5(firstGeneration));
        firstManifestId = currentManifestId(bucket, key);
        FirstGenerationFiles files = generationFiles(firstManifestId);
        firstManifest = files.manifest();
        firstPayload = files.payload();
        firstChecksum = files.checksum();
        assertThat(firstManifest).isRegularFile();
        assertThat(firstPayload).isRegularFile();
        assertThat(firstChecksum).isRegularFile();
        assertThat(capacityMetrics.activeRequests()).isZero();
        assertThat(number(coordinator.status(), "cyclesStarted")).isZero();
    }

    @When("{int} signed one-MiB PutObject clients under {string} are admitted and each is held after its first {int} request-body bytes")
    public void signedClientsAreHeld(int clientCount, String keyPrefix, int firstBytes) {
        assertThat(clientCount).isEqualTo(16);
        assertThat(keyPrefix).isEqualTo("uploads/held/");
        assertThat(firstBytes).isEqualTo(FIRST_CHUNK);
        heldRelease = Sinks.empty();
        heldFirstChunks = new CountDownLatch(clientCount);
        clientWorkers = Executors.newFixedThreadPool(clientCount,
                namedDaemonThreads("req-health-004-client-"));
        for (int index = 0; index < clientCount; index++) {
            byte[] body = fixture(101 + index);
            heldBodies.add(body);
            String requestPath = path(keyPrefix + String.format("object-%02d.bin", index));
            heldRequests.add(CompletableFuture.supplyAsync(
                    () -> timedStreamingPut(requestPath, body, heldRelease,
                            heldFirstChunks), clientWorkers));
        }
        awaitLatch(heldFirstChunks, Duration.ofSeconds(20),
                "sixteen signed first chunks were not emitted");
        awaitCondition(() -> capacityMetrics.activeRequests() == clientCount,
                Duration.ofSeconds(20), "sixteen signed requests were not concurrently admitted");
        coordinator.start();
    }

    @Then("the next independently scheduled due instant reports pressure reason {string} with exactly {int} active S3 requests")
    public void dueReportsActiveRequestPressure(String reason, int activeRequests) {
        awaitCounter("foregroundPressureSkips", 1, Duration.ofSeconds(6));
        SystemHealthPressure.Snapshot snapshot = pressure.snapshot();
        assertThat(snapshot.activeS3Requests()).isEqualTo(activeRequests);
        assertThat(snapshot.reasons()).containsExactly(reason);
        assertThat(pressureStatus(coordinator.status()).get("reasons").toString())
                .contains(reason);
    }

    @Then("it increments the foreground-pressure skip count without starting a cycle, invoking a task, creating a worker thread, advancing a cursor, or mutating the current object")
    public void pressureSkipHasNoTaskSideEffect() {
        Map<String, Object> status = coordinator.status();
        assertThat(number(status, "foregroundPressureSkips")).isEqualTo(1);
        assertThat(number(status, "cyclesStarted")).isZero();
        assertThat(deadlineProofTask.invocations()).isZero();
        assertThat(healthThreadCount("system-health-worker-"))
                .as("live health workers: %s", healthThreadDiagnostics("system-health-worker-"))
                .isZero();
        assertThat(currentManifestId("health-under-load", "fences/current.bin"))
                .isEqualTo(firstManifestId);
        assertThat(taskStatus(status, "local-artifact-garbage-collection"))
                .containsEntry("executionState", "pending-first-run");
    }

    @When("all held request bodies are released without an S3 or Admin maintenance signal")
    public void heldBodiesAreReleased() {
        coordinator.stop();
        heldReleaseNanos = System.nanoTime();
        assertThat(heldRelease.tryEmitEmpty()).isEqualTo(Sinks.EmitResult.OK);
        heldResults = heldRequests.stream()
                .map(future -> future.orTimeout(30, TimeUnit.SECONDS).join())
                .toList();
        awaitCondition(() -> capacityMetrics.activeRequests() == 0,
                Duration.ofSeconds(5), "held request admission did not return to zero");
    }

    @Then("all {int} PutObject requests return HTTP {int} with the exact body MD5 ETag before the {int}-second request deadline")
    public void heldRequestsCompleteExactly(int count, int status, int deadlineSeconds) {
        assertThat(heldResults).hasSize(count);
        for (int index = 0; index < heldResults.size(); index++) {
            TimedResponse result = heldResults.get(index);
            assertThat(result.response().status()).isEqualTo(status);
            assertThat(result.response().header(HttpHeaders.ETAG))
                    .isEqualTo(quotedMd5(heldBodies.get(index)));
            assertThat(Duration.ofNanos(result.completedNanos() - heldReleaseNanos))
                    .isLessThan(Duration.ofSeconds(deadlineSeconds));
        }
        assertThat(capacityMetrics.activeRequests()).isZero();
    }

    @Then("release-to-terminal p99 is recorded separately from throughput with zero rejected, timed-out, or integrity-failed requests")
    public void releaseP99IsRecordedWithoutFailures() {
        List<Long> millis = heldResults.stream()
                .map(result -> Duration.ofNanos(
                        result.completedNanos() - heldReleaseNanos).toMillis())
                .sorted()
                .toList();
        releaseToTerminalP99Millis = millis.get(millis.size() - 1);
        assertThat(releaseToTerminalP99Millis).isLessThan(30_000);
        assertThat(meterCount("magrathea.s3.rejections")).isZero();
        assertThat(heldResults).allSatisfy(result -> {
            assertThat(result.response().successful()).isTrue();
            assertThat(result.response().body()).isEmpty();
        });
        System.out.printf(
                "REQ-HEALTH-004 signed release p99Millis=%d observations=%d throughputClaim=false%n",
                releaseToTerminalP99Millis, millis.size());
    }

    @When("one test-owned blocker occupies the shared filesystem AIO provider with no active S3 request until another due instant")
    public void filesystemAioIsOccupied() {
        assertThat(capacityMetrics.activeRequests()).isZero();
        filesystemBlockerEntered = new CountDownLatch(1);
        filesystemBlockerRelease = new CountDownLatch(1);
        filesystemBlocker = filesystemAio.submit(() -> {
            filesystemBlockerEntered.countDown();
            try {
                filesystemBlockerRelease.await();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        awaitLatch(filesystemBlockerEntered, Duration.ofSeconds(5),
                "filesystem AIO blocker did not enter");
        awaitCondition(() -> pressure.snapshot().busy(), Duration.ofSeconds(5),
                "filesystem pressure gauge did not become busy");
        coordinator.start();
    }

    @Then("that due instant reports pressure reason {string} and again skips before task invocation")
    public void dueReportsFilesystemPressure(String reason) {
        awaitCounter("foregroundPressureSkips", 2, Duration.ofSeconds(6));
        SystemHealthPressure.Snapshot snapshot = pressure.snapshot();
        assertThat(snapshot.activeS3Requests()).isZero();
        assertThat(snapshot.reasons()).contains(reason);
        assertThat(number(coordinator.status(), "cyclesStarted")).isZero();
        assertThat(deadlineProofTask.invocations()).isZero();
    }

    @When("the test-owned filesystem blocker is released")
    public void filesystemBlockerIsReleased() {
        coordinator.stop();
        filesystemBlockerRelease.countDown();
        awaitFuture(filesystemBlocker, Duration.ofSeconds(5),
                "filesystem blocker did not terminate");
        awaitCondition(() -> !pressure.snapshot().busy(), Duration.ofSeconds(5),
                "filesystem pressure gauge did not clear");
    }

    @When("one later signed PutObject publication is held after its first {int} bytes while a provider page polls only atomic publication state")
    public void onePublicationIsHeld(int firstBytes) {
        assertThat(firstBytes).isEqualTo(FIRST_CHUNK);
        publicationRelease = Sinks.empty();
        CountDownLatch firstChunk = new CountDownLatch(1);
        byte[] body = fixture(211);
        publicationRequest = CompletableFuture.supplyAsync(
                () -> timedStreamingPut(path("uploads/publication-held.bin"),
                        body, publicationRelease, firstChunk), clientWorkers);
        awaitLatch(firstChunk, Duration.ofSeconds(10),
                "held publication first chunk was not emitted");
        awaitCondition(() -> capacityMetrics.activeRequests() == 1,
                Duration.ofSeconds(10), "held publication was not admitted");

        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        do {
            long started = System.nanoTime();
            publicationReport = repository.runArtifactMaintenance(
                    64, 64, () -> false).block(Duration.ofSeconds(2));
            publicationPageMillis = Duration.ofNanos(
                    System.nanoTime() - started).toMillis();
            if (publicationReport != null
                    && "FOREGROUND_PRESSURE".equals(
                            publicationReport.exhaustedBudget())) {
                break;
            }
            sleep(Duration.ofMillis(10));
        } while (System.nanoTime() < deadline);
    }

    @Then("the provider page returns incomplete with exhausted budget {string}, scans and deletes nothing, and does not wait for publication")
    public void publicationFenceDefersProvider(String exhaustedBudget) {
        assertThat(publicationReport).isNotNull();
        assertThat(publicationReport.incomplete()).isTrue();
        assertThat(publicationReport.exhaustedBudget()).isEqualTo(exhaustedBudget);
        assertThat(publicationReport.scanned()).isZero();
        assertThat(publicationReport.deletedArtifacts()).isZero();
        assertThat(publicationPageMillis).isLessThan(1_000);
        assertThat(publicationRequest).isNotCompleted();
    }

    @When("that publication completes and a prepared read retains the first generation of {string} while a signed overwrite commits a second exact generation")
    public void publicationCompletesAndReaderRetainsFirstGeneration(String key) {
        assertThat(publicationRelease.tryEmitEmpty()).isEqualTo(Sinks.EmitResult.OK);
        TimedResponse publication = publicationRequest.orTimeout(
                30, TimeUnit.SECONDS).join();
        assertThat(publication.response().status()).isEqualTo(200);
        awaitCondition(() -> capacityMetrics.activeRequests() == 0,
                Duration.ofSeconds(5), "publication admission did not clear");

        preparedFirstGeneration = repository.prepareIntegrityVerifiedContent(
                ObjectKey.of("health-under-load", key)).block(Duration.ofSeconds(5));
        assertThat(preparedFirstGeneration).isNotNull();
        Response overwrite = signedRequest(HttpMethod.PUT, path(key), secondGeneration,
                Map.of("x-amz-storage-class", "PLAIN"));
        assertThat(overwrite.status()).isEqualTo(200);
        assertThat(overwrite.header(HttpHeaders.ETAG)).isEqualTo(quotedMd5(secondGeneration));
        assertThat(currentManifestId("health-under-load", key)).isNotEqualTo(firstManifestId);
    }

    @Then("one provider page rechecks durable liveness, defers the reader-held obsolete generation, deletes nothing, and returns without making the prepared read wait")
    public void readerHeldGenerationIsDeferred() {
        long started = System.nanoTime();
        readerDeferredReport = repository.runArtifactMaintenance(
                64, 64, () -> false).block(Duration.ofSeconds(2));
        readerPageMillis = Duration.ofNanos(System.nanoTime() - started).toMillis();
        assertThat(readerDeferredReport).isNotNull();
        assertThat(readerDeferredReport.scanned()).isEqualTo(1);
        assertThat(readerDeferredReport.deferred()).isEqualTo(1);
        assertThat(readerDeferredReport.deletedArtifacts()).isZero();
        assertThat(readerDeferredReport.failures()).isZero();
        assertThat(readerPageMillis).isLessThan(1_000);
        assertThat(firstManifest).isRegularFile();
        assertThat(firstPayload).isRegularFile();
        assertThat(firstChecksum).isRegularFile();
    }

    @Then("the prepared read terminates with the exact first-generation fixture while a signed GetObject returns only the exact second-generation fixture")
    public void generationsRemainExact() {
        preparedBytes = preparedFirstGeneration
                .reduce(new byte[0], SystemHealthSignedContentionSteps::append)
                .block(Duration.ofSeconds(10));
        assertThat(preparedBytes).isEqualTo(firstGeneration);
        currentAfterOverwrite = signedRequest(
                HttpMethod.GET, path("fences/current.bin"), EMPTY, Map.of());
        assertThat(currentAfterOverwrite.status()).isEqualTo(200);
        assertThat(currentAfterOverwrite.body()).isEqualTo(secondGeneration);
        assertThat(currentAfterOverwrite.header(HttpHeaders.ETAG))
                .isEqualTo(quotedMd5(secondGeneration));
    }

    @When("a timer-free proof task exceeds the two-second cycle deadline after all foreground and filesystem pressure has cleared")
    public void taskExceedsDeadline() {
        assertThat(capacityMetrics.activeRequests()).isZero();
        assertThat(pressure.snapshot().busy()).isFalse();
        timeoutOldFileCount = oldGenerationFileCount();
        deadlineProofTask.arm();
        coordinator.start();
        awaitCondition(deadlineProofTask::inFlight, Duration.ofSeconds(6),
                "deadline proof task did not start");
        maximumCalendarThreads = Math.max(maximumCalendarThreads,
                healthThreadCount("system-health-calendar-"));
        maximumWorkerThreads = Math.max(maximumWorkerThreads,
                healthThreadCount("system-health-worker-"));
        awaitCounter("cyclesTimedOut", 1, Duration.ofSeconds(5));
        awaitCondition(deadlineProofTask::cancelled, Duration.ofSeconds(2),
                "deadline proof task was not cancelled");
    }

    @Then("the lifecycle owner cancels it, records one timed-out failed cycle, leaves provider progress repeatable, and owns no additional timer, worker, or pending cycle")
    public void timeoutIsBoundedAndRepeatable() {
        coordinator.stop();
        Map<String, Object> status = coordinator.status();
        assertThat(number(status, "cyclesStarted")).isEqualTo(1);
        assertThat(number(status, "cyclesTimedOut")).isEqualTo(1);
        assertThat(number(status, "cyclesFailed")).isEqualTo(1);
        assertThat(number(status, "cyclesCompleted")).isZero();
        assertThat(status).containsEntry("active", false);
        assertThat(deadlineProofTask.invocations()).isEqualTo(1);
        assertThat(deadlineProofTask.workerThread()).startsWith("system-health-worker-");
        assertThat(maximumCalendarThreads).isEqualTo(1);
        assertThat(maximumWorkerThreads).isEqualTo(1);
        assertThat(oldGenerationFileCount()).isEqualTo(timeoutOldFileCount);
        awaitNoHealthThreads(Duration.ofSeconds(5));
    }

    @When("a later independently scheduled cycle runs after that proof task is disarmed and the prepared read is closed")
    public void laterCycleRuns() {
        deadlineProofTask.disarm();
        coordinator.start();
        awaitCounter("cyclesCompleted", 1, Duration.ofSeconds(6));
        awaitCondition(() -> oldGenerationFileCount() == 0,
                Duration.ofSeconds(3), "obsolete generation did not converge");
        coordinator.stop();
    }

    @Then("the obsolete PLAIN payload, checksum, and manifest are reclaimed within the declared record and physical-deletion limits")
    public void obsoletePlainGenerationIsReclaimed() {
        assertThat(firstManifest).doesNotExist();
        assertThat(firstPayload).doesNotExist();
        assertThat(firstChecksum).doesNotExist();
        Map<String, Object> task = taskStatus(
                coordinator.status(), "local-artifact-garbage-collection");
        assertThat(number(task, "scanned")).isLessThanOrEqualTo(64);
        assertThat(number(task, "deleted")).isEqualTo(3);
        assertThat(number(task, "failed")).isZero();
        assertThat(number(cycleBudget(coordinator.status()), "consumedDeletions"))
                .isEqualTo(3);
        assertThat(number(cycleBudget(coordinator.status()), "remainingDeletions"))
                .isEqualTo(61);
    }

    @Then("the current second generation remains byte-exact and no request waited for a namespace-wide, process-wide, or maintenance-held lock")
    public void currentGenerationRemainsExactWithoutGlobalLockWait() {
        Response current = signedRequest(
                HttpMethod.GET, path("fences/current.bin"), EMPTY, Map.of());
        assertThat(current.status()).isEqualTo(200);
        assertThat(current.body()).isEqualTo(secondGeneration);
        assertThat(current.header(HttpHeaders.ETAG)).isEqualTo(quotedMd5(secondGeneration));
        assertThat(readerPageMillis).isLessThan(1_000);
        assertThat(publicationPageMillis).isLessThan(1_000);
        assertThat(releaseToTerminalP99Millis).isLessThan(30_000);
    }

    @Then("the local manifest fence uses finite atomic try-acquisition without a lock, wait, park, sleep, timer, or detached subscription")
    public void manifestFenceIsAtomicTryStyle() {
        Path root = Path.of(System.getProperty(
                "maven.multiModuleProjectDirectory", "..")).toAbsolutePath().normalize();
        Path source = root.resolve(
                "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/"
                        + "com/example/magrathea/objectstorage/repository/storageengine/adapter/"
                        + "ManifestAccessFence.java");
        String text = readString(source);
        assertThat(text).contains("AtomicInteger", "compareAndSet");
        assertThat(text).doesNotContain(
                "ReentrantLock", ".lock(", ".tryLock(", ".wait(",
                "LockSupport", "Thread.sleep", "Flux.interval", "Mono.delay", ".subscribe(");
        assertThat(healthThreadCount("system-health-calendar-")).isZero();
        assertThat(healthThreadCount("system-health-worker-")).isZero();
    }

    private void startApplication() {
        String runId = UUID.randomUUID().toString();
        Path runRoot = Path.of("").toAbsolutePath().normalize()
                .resolve("target/system-health-contention/run-" + runId);
        storageRoot = runRoot.resolve("storage");
        Path securityRoot = runRoot.resolve("security");
        Path catalogRoot = runRoot.resolve("catalog");
        try {
            Files.createDirectories(storageRoot);
            Files.createDirectories(securityRoot);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
        Path policies = extractCatalogDir(catalogRoot, "storage-policies",
                List.of("minio-standard.yaml", "plain-streaming.yaml"));
        Path devices = extractCatalogDir(catalogRoot, "storage-devices",
                List.of("local-disk-0.yaml"));
        Path diskSets = extractCatalogDir(catalogRoot, "disk-sets",
                List.of("default-diskset.yaml"));
        String token = UUID.randomUUID().toString().replace("-", "");
        accessKey = "AKIA" + token.substring(0, 16).toUpperCase();
        secretKey = token + UUID.randomUUID().toString().replace("-", "");

        SpringApplication application = MagratheaApplication.createApplication(
                MagratheaApplication.class, ProofTaskConfiguration.class);
        applicationContext = application.run(
                "--spring.profiles.active=storage-engine",
                "--server.port=0",
                "--admin.server.port=0",
                "--storage.engine.filesystem.root=" + storageRoot,
                "--storage.engine.filesystem.node-count=1",
                "--storage.engine.policies.dir=" + policies,
                "--storage.engine.devices.dir=" + devices,
                "--storage.engine.disksets.dir=" + diskSets,
                "--storage.engine.integrity.scrub.enabled=false",
                "--storage.health.enabled=false",
                "--storage.health.readiness-required=false",
                "--storage.health.cron=*/3 * * * * *",
                "--storage.health.zone=UTC",
                "--storage.health.jitter=PT0S",
                "--storage.health.maximum-cycle-duration=PT2S",
                "--storage.health.maximum-records=64",
                "--storage.health.maximum-repairs=16",
                "--storage.health.maximum-deletions=64",
                "--storage.health.maximum-inspected-bytes=268435456",
                "--storage.health.active-s3-request-pressure-threshold=1",
                "--storage.health.filesystem-aio-active-pressure-threshold=1",
                "--storage.health.filesystem-aio-queue-pressure-threshold=1",
                "--s3.capacity.rate-limit-per-second=50000",
                "--s3.capacity.rate-limit-burst=20000",
                "--s3.capacity.max-concurrent-requests=32",
                "--s3.capacity.request-timeout=PT30S",
                "--s3.security.enabled=true",
                "--s3.security.region=" + REGION,
                "--s3.security.allowed-clock-skew-seconds=900",
                "--s3.security.credentials[0].access-key=" + accessKey,
                "--s3.security.credentials[0].secret-key=" + secretKey,
                "--s3.security.credentials[0].principal=health-contention-writer",
                "--s3.security.allow-rules[0].principal=health-contention-writer",
                "--s3.security.allow-rules[0].action=s3:CreateBucket",
                "--s3.security.allow-rules[0].bucket=health-under-load",
                "--s3.security.allow-rules[1].principal=health-contention-writer",
                "--s3.security.allow-rules[1].action=s3:PutObject",
                "--s3.security.allow-rules[1].bucket=health-under-load",
                "--s3.security.allow-rules[1].key-prefix=uploads/",
                "--s3.security.allow-rules[2].principal=health-contention-writer",
                "--s3.security.allow-rules[2].action=s3:PutObject",
                "--s3.security.allow-rules[2].bucket=health-under-load",
                "--s3.security.allow-rules[2].key-prefix=fences/",
                "--s3.security.allow-rules[3].principal=health-contention-writer",
                "--s3.security.allow-rules[3].action=s3:GetObject",
                "--s3.security.allow-rules[3].bucket=health-under-load",
                "--s3.security.allow-rules[3].key-prefix=fences/",
                "--s3.security.key-file=" + securityRoot.resolve("local-master.key"),
                "--s3.security.audit-file=" + securityRoot.resolve("events.tsv"),
                "--test.system-health.controlled-readiness.enabled=false",
                "--spring.main.banner-mode=off",
                "--logging.level.root=ERROR");
        assertThat(applicationContext).isInstanceOf(WebServerApplicationContext.class);
        port = ((WebServerApplicationContext) applicationContext).getWebServer().getPort();
        coordinator = applicationContext.getBean(SystemHealthMaintenanceCoordinator.class);
        properties = applicationContext.getBean(SystemHealthProperties.class);
        pressure = applicationContext.getBean(SystemHealthPressure.class);
        capacityMetrics = applicationContext.getBean(S3CapacityMetrics.class);
        meterRegistry = applicationContext.getBean(MeterRegistry.class);
        repository = applicationContext.getBean(StorageEngineReactiveS3ObjectRepository.class);
        filesystemAio = applicationContext.getBean(
                "storageEngineAsyncFileExecutor", ExecutorService.class);
        deadlineProofTask = applicationContext.getBean(DeadlineProofTask.class);
        coordinator.stop();
        properties.setEnabled(true);
        client = WebTestClient.bindToServer()
                .baseUrl("http://localhost:" + port)
                .responseTimeout(Duration.ofSeconds(35))
                .codecs(configurer -> configurer.defaultCodecs()
                        .maxInMemorySize(2 * ONE_MIB))
                .build();
    }

    private TimedResponse timedStreamingPut(
            String requestPath,
            byte[] body,
            Sinks.Empty<Void> release,
            CountDownLatch firstChunkEmitted) {
        String payloadHash = sha256Hex(body);
        SignedHeaders signed = signedHeaders(HttpMethod.PUT.name(), requestPath, payloadHash);
        DefaultDataBufferFactory buffers = new DefaultDataBufferFactory();
        Flux<DataBuffer> content = Flux.concat(
                Mono.<DataBuffer>fromSupplier(() -> buffers.wrap(
                                Arrays.copyOfRange(body, 0, FIRST_CHUNK)))
                        .doOnNext(ignored -> firstChunkEmitted.countDown()),
                release.asMono().then(Mono.<DataBuffer>fromSupplier(() -> buffers.wrap(
                        Arrays.copyOfRange(body, FIRST_CHUNK, body.length)))))
                .doOnDiscard(DataBuffer.class, DataBufferUtils::release);
        EntityExchangeResult<byte[]> result = client.put()
                .uri(requestPath)
                .header(HttpHeaders.HOST, HOST)
                .header("X-Amz-Date", signed.amzDate())
                .header("X-Amz-Content-SHA256", payloadHash)
                .header(HttpHeaders.AUTHORIZATION, signed.authorization())
                .header("x-amz-storage-class", "PLAIN")
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .contentLength(body.length)
                .body(BodyInserters.fromDataBuffers(content))
                .exchange()
                .expectBody(byte[].class)
                .returnResult();
        return new TimedResponse(response(result), System.nanoTime());
    }

    private Response signedRequest(
            HttpMethod method,
            String requestPath,
            byte[] payload,
            Map<String, String> extraHeaders) {
        byte[] body = payload == null ? EMPTY : payload;
        String payloadHash = sha256Hex(body);
        SignedHeaders signed = signedHeaders(method.name(), requestPath, payloadHash);
        WebTestClient.RequestBodySpec request = client.method(method)
                .uri(requestPath)
                .header(HttpHeaders.HOST, HOST)
                .header("X-Amz-Date", signed.amzDate())
                .header("X-Amz-Content-SHA256", payloadHash)
                .header(HttpHeaders.AUTHORIZATION, signed.authorization());
        extraHeaders.forEach(request::header);
        EntityExchangeResult<byte[]> result = request.bodyValue(body)
                .exchange()
                .expectBody(byte[].class)
                .returnResult();
        return response(result);
    }

    private SignedHeaders signedHeaders(
            String method, String requestPath, String payloadHash) {
        Instant instant = Instant.now();
        String amzDate = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'")
                .withZone(ZoneOffset.UTC).format(instant);
        String shortDate = DateTimeFormatter.BASIC_ISO_DATE
                .withZone(ZoneOffset.UTC).format(instant);
        String canonicalRequest = String.join("\n",
                method,
                requestPath,
                "",
                "host:" + HOST + "\n"
                        + "x-amz-content-sha256:" + payloadHash + "\n"
                        + "x-amz-date:" + amzDate + "\n",
                SIGNED_HEADERS,
                payloadHash);
        String scope = shortDate + "/" + REGION + "/s3/aws4_request";
        String stringToSign = String.join("\n",
                "AWS4-HMAC-SHA256", amzDate, scope, sha256Hex(canonicalRequest));
        String signature = HexFormat.of().formatHex(hmac(
                signingKey(secretKey, shortDate, REGION, "s3"), stringToSign));
        String authorization = "AWS4-HMAC-SHA256 Credential=" + accessKey + "/" + scope
                + ", SignedHeaders=" + SIGNED_HEADERS + ", Signature=" + signature;
        return new SignedHeaders(amzDate, authorization);
    }

    private String currentManifestId(String bucket, String key) {
        Path references = storageRoot.resolve("metadata/s3-object-references");
        try (var paths = Files.walk(references)) {
            return paths.filter(Files::isRegularFile)
                    .map(SystemHealthSignedContentionSteps::loadProperties)
                    .filter(value -> bucket.equals(value.getProperty("bucket"))
                            && key.equals(value.getProperty("key")))
                    .map(value -> value.getProperty("manifestId"))
                    .filter(Objects::nonNull)
                    .findFirst()
                    .orElseThrow(() -> new AssertionError(
                            "current manifest reference not found"));
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private FirstGenerationFiles generationFiles(String manifestId) {
        Path manifest = storageRoot.resolve("metadata/manifests")
                .resolve(manifestId + ".properties");
        Properties properties = loadProperties(manifest);
        String artifactId = Objects.requireNonNull(
                properties.getProperty("artifact.0.artifactId"),
                "PLAIN manifest artifact identity");
        Path payload = findRegularFile(
                storageRoot.resolve("nodes"), artifactId);
        Path checksum = Path.of(payload + ".sha256");
        return new FirstGenerationFiles(manifest, payload, checksum);
    }

    private long oldGenerationFileCount() {
        return List.of(firstManifest, firstPayload, firstChecksum).stream()
                .filter(Files::isRegularFile)
                .count();
    }

    private static Path findRegularFile(Path root, String fileName) {
        try (var paths = Files.walk(root)) {
            return paths.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().equals(fileName))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError(
                            "artifact file not found: " + fileName));
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static Path extractCatalogDir(
            Path catalogRoot, String classpathDir, List<String> fileNames) {
        try {
            Path directory = catalogRoot.resolve(classpathDir);
            Files.createDirectories(directory);
            ClassLoader loader = Thread.currentThread().getContextClassLoader();
            for (String fileName : fileNames) {
                String resourcePath = classpathDir + "/" + fileName;
                try (var input = loader.getResourceAsStream(resourcePath)) {
                    if (input == null) {
                        throw new IOException("Classpath resource not found: " + resourcePath);
                    }
                    Files.write(directory.resolve(fileName), input.readAllBytes());
                }
            }
            return directory;
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private void awaitCounter(String key, long expected, Duration timeout) {
        awaitCondition(() -> number(coordinator.status(), key) >= expected,
                timeout, key + " did not reach " + expected);
        assertThat(number(coordinator.status(), key)).isGreaterThanOrEqualTo(expected);
    }

    private static void awaitCondition(
            java.util.function.BooleanSupplier condition,
            Duration timeout,
            String failureMessage) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            sleep(Duration.ofMillis(10));
        }
        if (!condition.getAsBoolean()) fail(failureMessage);
    }

    private static void awaitLatch(
            CountDownLatch latch, Duration timeout, String failureMessage) {
        try {
            if (!latch.await(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                fail(failureMessage);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(failureMessage, interrupted);
        }
    }

    private static void awaitFuture(
            Future<?> future, Duration timeout, String failureMessage) {
        try {
            future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (Exception failure) {
            throw new AssertionError(failureMessage, failure);
        }
    }

    private static void awaitNoHealthThreads(Duration timeout) {
        awaitCondition(() -> healthThreadCount("system-health-calendar-") == 0
                        && healthThreadCount("system-health-worker-") == 0,
                timeout, "system-health lifecycle threads did not terminate");
    }

    private static String healthThreadDiagnostics(String prefix) {
        return Thread.getAllStackTraces().entrySet().stream()
                .filter(entry -> entry.getKey().isAlive() && entry.getKey().getName().startsWith(prefix))
                .map(entry -> entry.getKey() + " " + java.util.Arrays.toString(entry.getValue()))
                .collect(java.util.stream.Collectors.joining("; "));
    }

    private static int healthThreadCount(String prefix) {
        return (int) Thread.getAllStackTraces().keySet().stream()
                .filter(Thread::isAlive)
                .map(Thread::getName)
                .filter(name -> name.startsWith(prefix))
                .count();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> pressureStatus(Map<String, Object> status) {
        return (Map<String, Object>) status.get("foregroundPressure");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> cycleBudget(Map<String, Object> status) {
        return (Map<String, Object>) status.get("cycleBudget");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> taskStatus(
            Map<String, Object> status, String taskId) {
        Map<String, Object> tasks = (Map<String, Object>) status.get("tasks");
        return (Map<String, Object>) tasks.get(taskId);
    }

    private double meterCount(String name) {
        return meterRegistry.find(name).meters().stream()
                .mapToDouble(meter -> meter.measure().iterator().hasNext()
                        ? meter.measure().iterator().next().getValue() : 0.0)
                .sum();
    }

    private String path(String key) {
        return "/health-under-load/" + key;
    }

    private static int integer(Map<String, String> row, String key) {
        return Integer.parseInt(row.get(key).trim());
    }

    private static long parseLong(Map<String, String> row, String key) {
        return Long.parseLong(row.get(key).trim());
    }

    private static long number(Map<String, Object> row, String key) {
        return ((Number) row.get(key)).longValue();
    }

    private static byte[] fixture(int seed) {
        byte[] bytes = new byte[ONE_MIB];
        for (int index = 0; index < bytes.length; index++) {
            bytes[index] = (byte) Math.floorMod(seed * 31 + index * 17, 251);
        }
        byte[] marker = ("req-health-004-seed=" + seed + ";")
                .getBytes(StandardCharsets.UTF_8);
        System.arraycopy(marker, 0, bytes, 0, marker.length);
        return bytes;
    }

    private static byte[] append(byte[] left, DataBuffer buffer) {
        byte[] right = new byte[buffer.readableByteCount()];
        buffer.read(right);
        DataBufferUtils.release(buffer);
        byte[] joined = Arrays.copyOf(left, left.length + right.length);
        System.arraycopy(right, 0, joined, left.length, right.length);
        return joined;
    }

    private static String quotedMd5(byte[] bytes) {
        try {
            return "\"" + HexFormat.of().formatHex(
                    MessageDigest.getInstance("MD5").digest(bytes)) + "\"";
        } catch (Exception failure) {
            throw new IllegalStateException("MD5 unavailable", failure);
        }
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception failure) {
            throw new IllegalStateException("SHA-256 unavailable", failure);
        }
    }

    private static String sha256Hex(String value) {
        return sha256Hex(value.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] signingKey(
            String secret, String date, String region, String service) {
        return hmac(hmac(hmac(hmac(
                ("AWS4" + secret).getBytes(StandardCharsets.UTF_8), date), region),
                service), "aws4_request");
    }

    private static byte[] hmac(byte[] key, String value) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(value.getBytes(StandardCharsets.UTF_8));
        } catch (Exception failure) {
            throw new IllegalStateException("HmacSHA256 unavailable", failure);
        }
    }

    private static Response response(EntityExchangeResult<byte[]> result) {
        return new Response(
                result.getStatus().value(),
                result.getResponseHeaders(),
                result.getResponseBody() == null ? EMPTY : result.getResponseBody());
    }

    private static Properties loadProperties(Path path) {
        try {
            return loadProperties(Files.readString(path));
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static Properties loadProperties(String text) {
        Properties properties = new Properties();
        try {
            properties.load(new StringReader(text));
            return properties;
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static String readString(Path path) {
        try {
            return Files.readString(path);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static void sleep(Duration duration) {
        try {
            Thread.sleep(duration.toMillis());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted while awaiting contention outcome", interrupted);
        }
    }

    private static ThreadFactory namedDaemonThreads(String prefix) {
        AtomicInteger sequence = new AtomicInteger();
        return task -> {
            Thread thread = new Thread(task, prefix + sequence.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    @TestConfiguration(proxyBeanMethods = false)
    public static class ProofTaskConfiguration {
        @Bean
        DeadlineProofTask deadlineProofTask() {
            return new DeadlineProofTask();
        }
    }

    static final class DeadlineProofTask implements SystemHealthTask {
        private final AtomicBoolean armed = new AtomicBoolean();
        private final AtomicBoolean inFlight = new AtomicBoolean();
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private final AtomicLong invocations = new AtomicLong();
        private final AtomicReference<String> workerThread = new AtomicReference<>("never");

        @Override public String id() { return "deadline-proof-task"; }
        @Override public int order() { return 10; }

        @Override
        public Mono<Result> run(Context context) {
            return Mono.defer(() -> {
                invocations.incrementAndGet();
                workerThread.set(Thread.currentThread().getName());
                if (!armed.get()) {
                    return Mono.just(new Result(id(), "COMPLETED",
                            0, 0, 0, 0, 0, 0, false, "NONE"));
                }
                inFlight.set(true);
                return Mono.<Result>never()
                        .doOnCancel(() -> {
                            cancelled.set(true);
                            inFlight.set(false);
                        });
            });
        }

        void arm() {
            cancelled.set(false);
            inFlight.set(false);
            armed.set(true);
        }

        void disarm() {
            armed.set(false);
            cancelled.set(false);
            inFlight.set(false);
        }

        long invocations() { return invocations.get(); }
        boolean inFlight() { return inFlight.get(); }
        boolean cancelled() { return cancelled.get(); }
        String workerThread() { return workerThread.get(); }
    }

    private record SignedHeaders(String amzDate, String authorization) {}

    private record Response(int status, HttpHeaders headers, byte[] body) {
        private Response {
            headers = HttpHeaders.readOnlyHttpHeaders(headers);
            body = body.clone();
        }
        @Override public byte[] body() { return body.clone(); }
        String header(String name) { return headers.getFirst(name); }
        boolean successful() { return status >= 200 && status < 300; }
    }

    private record TimedResponse(Response response, long completedNanos) {}
    private record FirstGenerationFiles(Path manifest, Path payload, Path checksum) {}
}
