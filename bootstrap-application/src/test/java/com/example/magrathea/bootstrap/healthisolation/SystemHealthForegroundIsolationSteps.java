package com.example.magrathea.bootstrap.healthisolation;

import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.bootstrap.SystemHealthMaintenanceCoordinator;
import com.example.magrathea.bootstrap.SystemHealthProperties;
import com.example.magrathea.s3api.capacity.S3CapacityMetrics;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.test.web.reactive.server.WebTestClient;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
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
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/** Semantic real-listener gate for the focused REQ-HEALTH-010 request-isolation slice. */
public class SystemHealthForegroundIsolationSteps {

    private static final String ACCESS_KEY = "AKIAHEALTHISOLATION";
    private static final String SECRET_KEY = "health-isolation-transient-secret";
    private static final String REGION = "us-east-1";
    private static final String HOST = "localhost";
    private static final String SIGNED_HEADERS = "host;x-amz-content-sha256;x-amz-date";
    private static final byte[] EMPTY = new byte[0];
    private static final int KEY_COUNT = 64;
    private static final int READ_COUNT = 9_808;
    private static final int EXPECTED_FOREGROUND_OPERATIONS = 10_000;
    private static final int EXPECTED_MANIFESTS = 128;

    private int port;
    private ConfigurableApplicationContext applicationContext;
    private SystemHealthMaintenanceCoordinator coordinator;
    private SystemHealthProperties healthProperties;
    private S3CapacityMetrics capacityMetrics;
    private MeterRegistry meterRegistry;

    private final Map<String, Long> operationCounts = new LinkedHashMap<>();
    private final Map<Integer, byte[]> currentBodies = new LinkedHashMap<>();
    private final List<PageObservation> pageObservations = new ArrayList<>();

    private WebTestClient client;
    private Path storageRoot;
    private String bucket;
    private String keyPrefix;
    private long foregroundOperations;
    private long signedRequests;
    private long signedRequestsAtCalendarActivation;
    private long phaseElapsedMillis;
    private boolean calendarActivated;
    private boolean converged;

    @Before
    public void resetScenario() {
        startApplication();
        coordinator.stop();
        healthProperties.setEnabled(false);
        bucket = null;
        keyPrefix = null;
        foregroundOperations = 0;
        signedRequests = 0;
        signedRequestsAtCalendarActivation = -1;
        phaseElapsedMillis = -1;
        calendarActivated = false;
        converged = false;
        operationCounts.clear();
        currentBodies.clear();
        pageObservations.clear();
        client = WebTestClient.bindToServer()
                .baseUrl("http://localhost:" + port)
                .responseTimeout(Duration.ofSeconds(30))
                .codecs(configurer -> configurer.defaultCodecs()
                        .maxInMemorySize(1024 * 1024))
                .build();
    }

    @After
    public void stopCalendar() {
        if (coordinator != null) {
            coordinator.stop();
        }
        if (healthProperties != null) {
            healthProperties.setEnabled(false);
        }
        if (applicationContext != null) {
            applicationContext.close();
            applicationContext = null;
        }
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationModeIsSelected(String validationMode, String requirement) {
        assertThat(validationMode).isEqualTo(
                "secured real S3 listener, atomic coordinator inspection, thread inspection, and filesystem convergence");
        assertThat(requirement).isEqualTo("REQ-HEALTH-010");
    }

    @Given("the single-node storage-engine root is fresh, system-health scheduling is disabled with readiness enforcement explicitly disabled, and no maintenance timer or worker exists")
    public void freshRootAndDisabledCalendar() {
        assertThat(storageRoot).isDirectory();
        assertThat(healthProperties.isEnabled()).isFalse();
        assertThat(healthProperties.isReadinessRequired()).isFalse();
        assertThat(coordinator.isRunning()).isFalse();
        assertThat(number(coordinator.status(), "cyclesStarted")).isZero();
        assertThat(healthThreadCount()).as("live health threads: %s", healthThreadDiagnostics()).isZero();
        assertThat(countManifestFiles()).isZero();
        assertThat(countReferenceFiles()).isZero();
        assertThat(countNodePayloadFiles()).isZero();
        assertThat(countPendingMarkers()).isZero();
        assertThat(scrubCursor()).doesNotExist();
    }

    @Given("bucket {string} is prepared outside the counted phase for {int} current keys under {string}")
    public void bucketIsPrepared(String configuredBucket, int currentKeys, String prefix) {
        assertThat(currentKeys).isEqualTo(KEY_COUNT);
        bucket = configuredBucket;
        keyPrefix = prefix;
        Response response = signedRequest(HttpMethod.PUT, "/" + bucket, EMPTY, Map.of());
        assertThat(response.status()).isEqualTo(200);
        assertThat(signedRequests).isEqualTo(1);
        assertThat(foregroundOperations).isZero();
        assertDormantCoordinator();
    }

    @When("the signed real-listener phase completes exactly {int} successful foreground operations:")
    public void signedForegroundPhaseCompletes(int expectedTotal, DataTable declaredOperations) {
        assertThat(expectedTotal).isEqualTo(EXPECTED_FOREGROUND_OPERATIONS);
        assertDeclaredWorkload(declaredOperations);
        Instant started = Instant.now();

        for (int index = 0; index < KEY_COUNT; index++) {
            byte[] initial = objectBody(index, 0);
            Response response = signedRequest(HttpMethod.PUT, objectPath(index), initial,
                    Map.of("x-amz-storage-class", "PLAIN"));
            requireStatus(response, 200, "PutObject initial", index);
            recordForeground("PutObject initial");
        }
        progress();

        for (int index = 0; index < KEY_COUNT; index++) {
            byte[] replacement = objectBody(index, 1);
            Response response = signedRequest(HttpMethod.PUT, objectPath(index), replacement,
                    Map.of("x-amz-storage-class", "PLAIN"));
            requireStatus(response, 200, "PutObject overwrite", index);
            assertThat(response.header(HttpHeaders.ETAG)).isNotBlank();
            currentBodies.put(index, replacement);
            recordForeground("PutObject overwrite");
        }
        progress();

        for (int operation = 0; operation < READ_COUNT; operation++) {
            int index = operation % KEY_COUNT;
            Response response = signedRequest(HttpMethod.GET, objectPath(index), EMPTY, Map.of());
            requireStatus(response, 200, "GetObject", operation);
            assertThat(response.body()).isEqualTo(currentBodies.get(index));
            recordForeground("GetObject");
            progressEveryThousand();
        }

        for (int index = 0; index < KEY_COUNT; index++) {
            Response response = signedRequest(HttpMethod.DELETE, objectPath(index), EMPTY, Map.of());
            requireStatus(response, 204, "DeleteObject", index);
            recordForeground("DeleteObject");
        }

        phaseElapsedMillis = Duration.between(started, Instant.now()).toMillis();
        assertThat(foregroundOperations).isEqualTo(EXPECTED_FOREGROUND_OPERATIONS);
        assertThat(signedRequests).isEqualTo(EXPECTED_FOREGROUND_OPERATIONS + 1L);
        assertThat(operationCounts).containsExactly(
                Map.entry("PutObject initial", 64L),
                Map.entry("PutObject overwrite", 64L),
                Map.entry("GetObject", 9_808L),
                Map.entry("DeleteObject", 64L));
        assertThat(capacityMetrics.activeRequests()).isZero();
        assertThat(acceptedRequestCount()).isEqualTo(EXPECTED_FOREGROUND_OPERATIONS + 1L);
        System.out.printf("REQ-HEALTH-010 foreground complete operations=%d elapsedMillis=%d%n",
                foregroundOperations, phaseElapsedMillis);
    }

    @Then("the coordinator still reports {int} started, completed, and failed cycles and the local garbage-collection task remains {string}")
    public void coordinatorRemainsDormant(
            int expectedCycles, String expectedExecutionState) {
        Map<String, Object> status = coordinator.status();
        assertThat(number(status, "cyclesStarted")).isEqualTo(expectedCycles);
        assertThat(number(status, "cyclesCompleted")).isEqualTo(expectedCycles);
        assertThat(number(status, "cyclesFailed")).isEqualTo(expectedCycles);
        assertThat(number(status, "overlapsSkipped")).isZero();
        assertThat(number(status, "foregroundPressureSkips")).isZero();
        assertThat(status).containsEntry("active", false);
        assertThat(taskStatus(status)).containsEntry(
                "executionState", expectedExecutionState);
        assertThat(taskStatus(status)).containsEntry("outcome", "PENDING_FIRST_RUN");
    }

    @Then("no system-health calendar or worker thread, maintenance marker, scrub cursor, task invocation, or request-fed repair, healing, cleanup, or retirement record was created")
    public void noMaintenanceActivationWasCreated() {
        assertDormantCoordinator();
        assertThat(healthThreadCount()).isZero();
        assertThat(countPendingMarkers()).isZero();
        assertThat(countFilesWithNameFragment(".tmp.")).isZero();
        assertThat(scrubCursor()).doesNotExist();
        assertThat(taskStatus(coordinator.status())).containsEntry(
                "executionState", "pending-first-run");
    }

    @Then("all {int} committed manifests and their persisted representations remain physically present while {int} current references remain")
    public void obsoleteRepresentationsRemain(int expectedManifests, int expectedReferences) {
        assertThat(expectedManifests).isEqualTo(EXPECTED_MANIFESTS);
        logArtifactInventory();
        assertThat(countManifestFiles()).isEqualTo(expectedManifests);
        assertThat(countNodePayloadFiles()).isEqualTo(expectedManifests);
        assertThat(countNodeChecksumFiles()).isEqualTo(expectedManifests);
        assertThat(countReferenceFiles()).isEqualTo(expectedReferences);
        assertThat(countPendingMarkers()).isZero();
        assertThat(countFilesWithNameFragment(".tmp.")).isZero();
    }

    @When("foreground execution has stopped and the exact production coordinator is explicitly enabled with a one-second UTC calendar and 64-record and 64-charged-deletion page bounds")
    public void explicitlyEnableProductionCoordinator() {
        assertThat(foregroundOperations).isEqualTo(EXPECTED_FOREGROUND_OPERATIONS);
        assertThat(capacityMetrics.activeRequests()).isZero();
        assertDormantCoordinator();
        assertThat(healthProperties.getCron()).isEqualTo("* * * * * *");
        assertThat(healthProperties.getZone()).isEqualTo("UTC");
        assertThat(healthProperties.getMaximumRecords()).isEqualTo(64);
        assertThat(healthProperties.getMaximumDeletions()).isEqualTo(64);
        signedRequestsAtCalendarActivation = signedRequests;
        calendarActivated = true;
        healthProperties.setEnabled(true);
        coordinator.start();
        assertThat(coordinator.isRunning()).isTrue();
        assertThat(coordinator.status().get("nextDue")).isNotEqualTo("never");
    }

    @Then("independently scheduled bounded pages reach {int} references, manifests, payloads, pending markers, temporary files, and task failures within {int} seconds")
    public void boundedPagesReachConvergence(int expectedRemaining, int maximumSeconds) {
        assertThat(expectedRemaining).isZero();
        assertThat(maximumSeconds).isEqualTo(120);
        long deadline = System.nanoTime() + Duration.ofSeconds(maximumSeconds).toNanos();
        long lastObservedCompletion = 0;
        Map<String, Object> finalStatus = null;

        while (System.nanoTime() < deadline) {
            Map<String, Object> status = coordinator.status();
            long completed = number(status, "cyclesCompleted");
            if (completed > lastObservedCompletion) {
                Map<String, Object> task = taskStatus(status);
                pageObservations.add(new PageObservation(
                        completed,
                        number(task, "scanned"),
                        number(task, "deleted"),
                        Boolean.TRUE.equals(task.get("incomplete")),
                        String.valueOf(task.get("exhaustedBudget")),
                        number(task, "failed")));
                lastObservedCompletion = completed;
            }
            if (!Boolean.TRUE.equals(status.get("active"))
                    && number(status, "cyclesFailed") == 0
                    && completed >= 7
                    && hasSixDeletionBoundedReclamationPages()
                    && hasEmptyConvergencePage()) {
                try {
                    if (countReferenceFiles() == expectedRemaining
                            && countManifestFiles() == expectedRemaining
                            && countAllNodeFiles() == expectedRemaining
                            && countPendingMarkers() == expectedRemaining
                            && countFilesWithNameFragment(".tmp.") == expectedRemaining) {
                        finalStatus = status;
                        break;
                    }
                } catch (UncheckedIOException concurrentFilesystemChange) {
                    // A page may have started between the atomic status read and filesystem walk.
                }
            }
            sleep(Duration.ofMillis(10));
        }

        if (finalStatus == null) {
            fail("REQ-HEALTH-010 did not reach bounded convergence; status="
                    + coordinator.status() + ", pages=" + pageObservations);
        }
        assertThat(number(finalStatus, "cyclesFailed")).isZero();
        assertThat(number(taskStatus(finalStatus), "failed")).isZero();
        assertThat(capacityMetrics.activeRequests()).isZero();
        converged = true;
        coordinator.stop();
        awaitNoHealthThreads(Duration.ofSeconds(5));
        System.out.printf("REQ-HEALTH-010 convergence complete cycles=%d pages=%s%n",
                number(finalStatus, "cyclesCompleted"), pageObservations);
    }

    @Then("at least {int} admitted cycles prove six 64-deletion reclamation pages plus one independently discovered empty convergence page")
    public void admittedCyclesProveFinitePages(int minimumCycles) {
        assertThat(converged).isTrue();
        assertThat(minimumCycles).isEqualTo(7);
        assertThat(pageObservations).hasSizeGreaterThanOrEqualTo(minimumCycles);
        assertThat(pageObservations.stream()
                .filter(page -> page.deleted() == 64
                        && page.incomplete()
                        && "DELETION_LIMIT".equals(page.exhaustedBudget())
                        && page.failed() == 0)
                .count()).isEqualTo(6);
        assertThat(pageObservations.stream()
                .anyMatch(page -> page.scanned() == 0
                        && page.deleted() == 0
                        && !page.incomplete()
                        && "NONE".equals(page.exhaustedBudget())
                        && page.failed() == 0)).isTrue();
        assertThat(pageObservations)
                .allSatisfy(page -> assertThat(page.scanned()).isLessThanOrEqualTo(64));
    }

    @Then("every non-empty reclamation page reports exactly {int} charged deletions and exhausted budget {string}")
    public void eachNonEmptyPageReportsItsDeletionLimit(
            int expectedDeletions, String expectedBudget) {
        assertThat(expectedDeletions).isEqualTo(64);
        assertThat(expectedBudget).isEqualTo("DELETION_LIMIT");
        assertThat(pageObservations.stream()
                .filter(page -> page.deleted() > 0)
                .toList())
                .hasSize(6)
                .allSatisfy(page -> {
                    assertThat(page.deleted()).isEqualTo(expectedDeletions);
                    assertThat(page.incomplete()).isTrue();
                    assertThat(page.exhaustedBudget()).isEqualTo(expectedBudget);
                    assertThat(page.failed()).isZero();
                });
    }

    @Then("no S3 or Admin request is issued to start, wake, advance, or complete that maintenance")
    public void noRequestCompletesMaintenance() {
        assertThat(calendarActivated).isTrue();
        assertThat(signedRequestsAtCalendarActivation)
                .isEqualTo(EXPECTED_FOREGROUND_OPERATIONS + 1L);
        assertThat(signedRequests).isEqualTo(signedRequestsAtCalendarActivation);
        assertThat(capacityMetrics.activeRequests()).isZero();
        assertThat(acceptedRequestCount()).isEqualTo(signedRequestsAtCalendarActivation);
        assertThat(healthThreadCount()).isZero();
    }

    private void startApplication() {
        String runId = UUID.randomUUID().toString();
        Path runRoot = Path.of("").toAbsolutePath().normalize()
                .resolve("target/system-health-isolation/run-" + runId);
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

        SpringApplication application = MagratheaApplication.createApplication(
                MagratheaApplication.class);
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
                "--storage.health.cron=* * * * * *",
                "--storage.health.zone=UTC",
                "--storage.health.jitter=PT0S",
                "--storage.health.maximum-cycle-duration=PT30S",
                "--storage.health.maximum-records=64",
                "--storage.health.maximum-repairs=16",
                "--storage.health.maximum-deletions=64",
                "--storage.health.maximum-inspected-bytes=268435456",
                "--s3.capacity.rate-limit-per-second=50000",
                "--s3.capacity.rate-limit-burst=20000",
                "--s3.capacity.max-concurrent-requests=16",
                "--s3.capacity.request-timeout=PT30S",
                "--s3.security.enabled=true",
                "--s3.security.region=" + REGION,
                "--s3.security.allowed-clock-skew-seconds=900",
                "--s3.security.credentials[0].access-key=" + ACCESS_KEY,
                "--s3.security.credentials[0].secret-key=" + SECRET_KEY,
                "--s3.security.credentials[0].principal=health-isolation-writer",
                "--s3.security.allow-rules[0].principal=health-isolation-writer",
                "--s3.security.allow-rules[0].action=s3:CreateBucket",
                "--s3.security.allow-rules[0].bucket=health-isolation-10000",
                "--s3.security.allow-rules[1].principal=health-isolation-writer",
                "--s3.security.allow-rules[1].action=s3:PutObject",
                "--s3.security.allow-rules[1].bucket=health-isolation-10000",
                "--s3.security.allow-rules[1].key-prefix=datasets/current/",
                "--s3.security.allow-rules[2].principal=health-isolation-writer",
                "--s3.security.allow-rules[2].action=s3:GetObject",
                "--s3.security.allow-rules[2].bucket=health-isolation-10000",
                "--s3.security.allow-rules[2].key-prefix=datasets/current/",
                "--s3.security.allow-rules[3].principal=health-isolation-writer",
                "--s3.security.allow-rules[3].action=s3:DeleteObject",
                "--s3.security.allow-rules[3].bucket=health-isolation-10000",
                "--s3.security.allow-rules[3].key-prefix=datasets/current/",
                "--s3.security.key-file=" + securityRoot.resolve("local-master.key"),
                "--s3.security.audit-file=" + securityRoot.resolve("events.tsv"),
                "--test.system-health.controlled-readiness.enabled=false",
                "--spring.main.banner-mode=off",
                "--logging.level.root=ERROR");
        assertThat(applicationContext).isInstanceOf(WebServerApplicationContext.class);
        port = ((WebServerApplicationContext) applicationContext).getWebServer().getPort();
        coordinator = applicationContext.getBean(
                SystemHealthMaintenanceCoordinator.class);
        healthProperties = applicationContext.getBean(SystemHealthProperties.class);
        capacityMetrics = applicationContext.getBean(S3CapacityMetrics.class);
        meterRegistry = applicationContext.getBean(MeterRegistry.class);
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

    private void assertDeclaredWorkload(DataTable table) {
        Map<String, Integer> declared = new LinkedHashMap<>();
        for (Map<String, String> row : table.asMaps(String.class, String.class)) {
            declared.put(row.get("operation").trim(), Integer.parseInt(row.get("count").trim()));
            assertThat(row.get("semantic outcome")).isNotBlank();
        }
        assertThat(declared).containsExactly(
                Map.entry("PutObject initial", 64),
                Map.entry("PutObject overwrite", 64),
                Map.entry("GetObject", 9_808),
                Map.entry("DeleteObject", 64));
        assertThat(declared.values().stream().mapToInt(Integer::intValue).sum())
                .isEqualTo(EXPECTED_FOREGROUND_OPERATIONS);
    }

    private Response signedRequest(
            HttpMethod method, String path, byte[] payload, Map<String, String> extraHeaders) {
        if (calendarActivated) {
            throw new IllegalStateException(
                    "S3 request attempted after explicit calendar activation");
        }
        byte[] body = payload == null ? EMPTY : payload;
        String payloadHash = sha256Hex(body);
        SignedHeaders signed = signedHeaders(method.name(), path, payloadHash);
        WebTestClient.RequestBodySpec request = client.method(method)
                .uri(path)
                .header(HttpHeaders.HOST, HOST)
                .header("X-Amz-Date", signed.amzDate())
                .header("X-Amz-Content-SHA256", payloadHash)
                .header(HttpHeaders.AUTHORIZATION, signed.authorization());
        extraHeaders.forEach(request::header);
        EntityExchangeResult<byte[]> result = request.bodyValue(body)
                .exchange()
                .expectBody(byte[].class)
                .returnResult();
        signedRequests++;
        return new Response(
                result.getStatus().value(),
                result.getResponseHeaders(),
                result.getResponseBody() == null ? EMPTY : result.getResponseBody());
    }

    private static SignedHeaders signedHeaders(
            String method, String path, String payloadHash) {
        Instant instant = Instant.now();
        String amzDate = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'")
                .withZone(ZoneOffset.UTC).format(instant);
        String shortDate = DateTimeFormatter.BASIC_ISO_DATE
                .withZone(ZoneOffset.UTC).format(instant);
        String canonicalRequest = String.join("\n",
                method,
                path,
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
                signingKey(SECRET_KEY, shortDate, REGION, "s3"), stringToSign));
        String authorization = "AWS4-HMAC-SHA256 Credential=" + ACCESS_KEY + "/" + scope
                + ", SignedHeaders=" + SIGNED_HEADERS + ", Signature=" + signature;
        return new SignedHeaders(amzDate, authorization);
    }

    private static byte[] signingKey(
            String secretKey, String date, String region, String service) {
        byte[] dateKey = hmac(("AWS4" + secretKey).getBytes(StandardCharsets.UTF_8), date);
        byte[] regionKey = hmac(dateKey, region);
        byte[] serviceKey = hmac(regionKey, service);
        return hmac(serviceKey, "aws4_request");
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

    private void recordForeground(String operation) {
        foregroundOperations++;
        operationCounts.merge(operation, 1L, Long::sum);
    }

    private void progressEveryThousand() {
        if (foregroundOperations % 1_000 == 0) progress();
    }

    private void progress() {
        System.out.printf("REQ-HEALTH-010 progress operations=%d%n", foregroundOperations);
    }

    private void requireStatus(
            Response response, int expectedStatus, String operation, int sequence) {
        assertThat(response.status())
                .as("%s response at sequence %d", operation, sequence)
                .isEqualTo(expectedStatus);
    }

    private String objectPath(int index) {
        return "/" + bucket + "/" + keyPrefix + String.format("object-%02d.bin", index);
    }

    private static byte[] objectBody(int keyIndex, int generation) {
        byte[] body = new byte[4_096];
        for (int offset = 0; offset < body.length; offset++) {
            body[offset] = (byte) Math.floorMod(
                    keyIndex * 17 + generation * 97 + offset, 251);
        }
        byte[] marker = ("generation=" + generation + ";slot=" + keyIndex + ";")
                .getBytes(StandardCharsets.UTF_8);
        System.arraycopy(marker, 0, body, 0, marker.length);
        return body;
    }

    private void assertDormantCoordinator() {
        Map<String, Object> status = coordinator.status();
        assertThat(coordinator.isRunning()).isFalse();
        assertThat(status).containsEntry("enabled", false);
        assertThat(status).containsEntry("running", false);
        assertThat(status).containsEntry("active", false);
        assertThat(number(status, "cyclesStarted")).isZero();
        assertThat(number(status, "cyclesCompleted")).isZero();
        assertThat(number(status, "cyclesFailed")).isZero();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> taskStatus(Map<String, Object> coordinatorStatus) {
        Map<String, Object> tasks = (Map<String, Object>) coordinatorStatus.get("tasks");
        return (Map<String, Object>) tasks.get("local-artifact-garbage-collection");
    }

    private static long number(Map<String, Object> values, String key) {
        return ((Number) values.get(key)).longValue();
    }

    private boolean hasSixDeletionBoundedReclamationPages() {
        return pageObservations.stream()
                .filter(page -> page.deleted() == 64
                        && page.incomplete()
                        && "DELETION_LIMIT".equals(page.exhaustedBudget())
                        && page.failed() == 0)
                .count() >= 6;
    }

    private boolean hasEmptyConvergencePage() {
        return pageObservations.stream().anyMatch(page -> page.scanned() == 0
                && page.deleted() == 0
                && !page.incomplete()
                && "NONE".equals(page.exhaustedBudget())
                && page.failed() == 0);
    }

    private long acceptedRequestCount() {
        return meterRegistry.find("magrathea.s3.requests").counters().stream()
                .mapToLong(counter -> Math.round(counter.count()))
                .sum();
    }

    private void logArtifactInventory() {
        Map<String, Long> artifactKinds = new java.util.TreeMap<>();
        Path manifests = storageRoot.resolve("metadata/manifests");
        try (var files = Files.list(manifests)) {
            for (Path manifest : files.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(".properties")
                            || path.getFileName().toString().endsWith(".json"))
                    .toList()) {
                java.util.Properties properties = new java.util.Properties();
                properties.load(new java.io.StringReader(Files.readString(manifest)));
                int schema = Integer.parseInt(properties.getProperty("manifest.schemaVersion", "0"));
                int artifacts = Integer.parseInt(properties.getProperty(
                        schema >= 2 ? "artifactCount" : "chunkCount", "0"));
                for (int index = 0; index < artifacts; index++) {
                    String prefix = schema >= 2 ? "artifact." + index + "." : "chunk." + index + ".";
                    String kind = properties.getProperty(prefix + (schema >= 2 ? "kind" : ""),
                            schema >= 2 ? "UNKNOWN" : "LEGACY_CHUNK");
                    artifactKinds.merge(kind, 1L, Long::sum);
                }
            }
            System.out.printf("REQ-HEALTH-010 pre-maintenance manifests=%d artifactKinds=%s "
                            + "indexEntries=%d nodePayloads=%d nodeChecksums=%d metadataObjects=%d%n",
                    countManifestFiles(), artifactKinds,
                    countRegularFiles(storageRoot.resolve("metadata/content-address-index"), ignored -> true),
                    countNodePayloadFiles(), countNodeChecksumFiles(),
                    countRegularFiles(storageRoot.resolve("metadata/objects"), ignored -> true));
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to inspect REQ-HEALTH-010 artifacts", failure);
        }
    }

    private long countManifestFiles() {
        return countRegularFiles(storageRoot.resolve("metadata/manifests"),
                path -> path.getFileName().toString().endsWith(".properties")
                        || path.getFileName().toString().endsWith(".json"));
    }

    private long countReferenceFiles() {
        return countRegularFiles(storageRoot.resolve("metadata/s3-object-references"),
                path -> path.getFileName().toString().endsWith(".properties"));
    }

    private long countNodePayloadFiles() {
        return countRegularFiles(storageRoot.resolve("nodes"),
                path -> !path.getFileName().toString().endsWith(".sha256"));
    }

    private long countNodeChecksumFiles() {
        return countRegularFiles(storageRoot.resolve("nodes"),
                path -> path.getFileName().toString().endsWith(".sha256"));
    }

    private long countAllNodeFiles() {
        return countRegularFiles(storageRoot.resolve("nodes"), ignored -> true);
    }

    private long countPendingMarkers() {
        return countRegularFiles(storageRoot,
                path -> path.getFileName().toString().endsWith(".pending"));
    }

    private long countFilesWithNameFragment(String fragment) {
        return countRegularFiles(storageRoot,
                path -> path.getFileName().toString().contains(fragment));
    }

    private Path scrubCursor() {
        return storageRoot.resolve("metadata/system-health/integrity-scrub.cursor");
    }

    private static long countRegularFiles(
            Path root, java.util.function.Predicate<Path> predicate) {
        if (!Files.isDirectory(root)) return 0;
        try (var paths = Files.walk(root)) {
            return paths.filter(Files::isRegularFile).filter(predicate).count();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static String healthThreadDiagnostics() {
        return Thread.getAllStackTraces().entrySet().stream()
                .filter(entry -> entry.getKey().isAlive())
                .filter(entry -> entry.getKey().getName().startsWith("system-health-calendar-")
                        || entry.getKey().getName().startsWith("system-health-worker-"))
                .map(entry -> entry.getKey() + " " + java.util.Arrays.toString(entry.getValue()))
                .collect(java.util.stream.Collectors.joining("; "));
    }

    private static long healthThreadCount() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(Thread::isAlive)
                .map(Thread::getName)
                .filter(name -> name.startsWith("system-health-calendar-")
                        || name.startsWith("system-health-worker-"))
                .count();
    }

    private static void awaitNoHealthThreads(Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (healthThreadCount() != 0 && System.nanoTime() < deadline) {
            sleep(Duration.ofMillis(10));
        }
        assertThat(healthThreadCount()).isZero();
    }

    private static void sleep(Duration duration) {
        try {
            Thread.sleep(duration.toMillis());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("REQ-HEALTH-010 interrupted", interrupted);
        }
    }

    private record SignedHeaders(String amzDate, String authorization) {
    }

    private record Response(int status, HttpHeaders headers, byte[] body) {
        private Response {
            body = body == null ? EMPTY : Arrays.copyOf(body, body.length);
        }

        @Override
        public byte[] body() {
            return Arrays.copyOf(body, body.length);
        }

        String header(String name) {
            return headers.getFirst(name);
        }
    }

    private record PageObservation(
            long completion,
            long scanned,
            long deleted,
            boolean incomplete,
            String exhaustedBudget,
            long failed) {
    }
}
