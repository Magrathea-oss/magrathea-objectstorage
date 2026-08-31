package com.example.magrathea.bootstrap.healthmultipart;

import com.example.magrathea.bootstrap.MultipartUploadCleanupSystemTask;
import com.example.magrathea.bootstrap.SystemHealthMaintenanceCoordinator;
import com.example.magrathea.bootstrap.SystemHealthProperties;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveMultipartUploadRepository;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.PartNumber;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.objectstore.domain.valueobject.UploadPart;
import com.example.magrathea.s3api.adapter.web.MultipartUploadAccessFence;
import com.example.magrathea.s3api.adapter.web.S3MultipartPartStore;
import com.example.magrathea.s3api.maintenance.LocalMultipartUploadCleanupTask;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class SystemHealthMultipartExpirySteps {

    private static final String TASK_ID = "local-expired-multipart-cleanup";
    private static final String BUCKET = "health-multipart-expiry";
    private static final UploadId UPLOAD_A = UploadId.of("uploadaexpired");
    private static final UploadId UPLOAD_B = UploadId.of("uploadbcurrent");

    private final List<PageOutcome> outcomes = new ArrayList<>();
    private final Map<String, Instant> documentedActivity = new LinkedHashMap<>();
    private Path fixtureRoot;
    private Path storageRoot;
    private Path partRoot;
    private Path cursorPath;
    private Path stateRoot;
    private MutableClock policyClock;
    private Duration expiryAge;
    private SystemHealthProperties properties;
    private SystemHealthMaintenanceCoordinator coordinator;
    private Components firstComponents;
    private MultipartUploadAccessFence.ForegroundLease heldForeground;

    @After
    public void cleanup() throws IOException {
        if (heldForeground != null) {
            heldForeground.close();
            heldForeground = null;
        }
        if (coordinator != null) {
            coordinator.close();
        }
        if (fixtureRoot != null && Files.exists(fixtureRoot)) {
            try (var paths = Files.walk(fixtureRoot)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(path);
                }
            }
        }
    }

    @Given("validation mode {string} is selected for the multipart-expiry slice of requirement {string}")
    public void validationModeSelected(String mode, String requirement) {
        assertThat(mode).isEqualTo(
                "real lifecycle coordinator, storage-engine multipart state, local part store, process-local CAS fence, durable cursor, component restart boundary, and filesystem inspection");
        assertThat(requirement).isEqualTo("REQ-HEALTH-003");
    }

    @Given("controlled process-local UTC clock {string} applies multipart expiry age {string}")
    public void controlledClock(String instant, String age) throws IOException {
        fixtureRoot = Files.createTempDirectory("req-health-003-multipart-");
        storageRoot = fixtureRoot.resolve("storage-engine");
        partRoot = storageRoot.resolve("metadata/s3-multipart-parts");
        stateRoot = storageRoot.resolve("metadata/multipart-uploads");
        cursorPath = storageRoot.resolve(
                "metadata/system-health/expired-multipart-cleanup.cursor");
        Files.createDirectories(storageRoot);
        policyClock = new MutableClock(Instant.parse(instant));
        expiryAge = Duration.parse(age);
    }

    @Given("durable multipart authority and local part artifacts contain:")
    public void multipartAuthorityAndArtifacts(DataTable table) throws IOException {
        var repository = repository();
        for (Map<String, String> row : table.asMaps()) {
            String uploadId = row.get("upload id");
            assertThat(row.get("state")).isEqualTo("active");
            Instant activity = Instant.parse(row.get("latest committed activity"));
            documentedActivity.put(uploadId, activity);
            List<String> artifacts = List.of(
                    row.get("regular part or temporary artifacts").split(","));
            List<UploadPart> committedParts = artifacts.stream()
                    .filter(name -> name.matches("part-[0-9]+\\.bin"))
                    .map(name -> UploadPart.of(
                            PartNumber.of(partNumber(name)),
                            "\"etag-" + partNumber(name) + "\"",
                            16,
                            activity))
                    .toList();
            MultipartUpload upload = MultipartUpload.restore(
                    MultipartUpload.Id.of("aggregate-" + uploadId),
                    Bucket.Id.of(BUCKET),
                    ObjectKey.of(BUCKET, "uploads/" + uploadId + ".bin"),
                    UploadId.of(uploadId),
                    activity,
                    committedParts,
                    false,
                    false);
            repository.save(upload).block(Duration.ofSeconds(2));
            Path directory = partRoot.resolve(uploadId);
            Files.createDirectories(directory);
            for (String artifact : artifacts) {
                Files.writeString(directory.resolve(artifact), "temporary-" + artifact);
            }
        }
        assertThat(documentedActivity)
                .containsEntry(UPLOAD_A.value(), Instant.parse("2026-08-31T01:59:59Z"))
                .containsEntry(UPLOAD_B.value(), Instant.parse("2026-09-07T02:00:00Z"));
        assertThat(regularPartArtifactCount()).isEqualTo(4);
        assertThat(stateDocumentCount()).isEqualTo(2);
    }

    @Given("each multipart-expiry page admits at most {int} upload records and {int} charged physical deletions with no request notification")
    public void configurePage(int maximumRecords, int maximumDeletions) {
        assertThat(maximumRecords).isEqualTo(2);
        assertThat(maximumDeletions).isEqualTo(2);
        properties = new SystemHealthProperties();
        properties.setCron("*/1 * * * * *");
        properties.setJitter(Duration.ZERO);
        properties.setMaximumRecords(maximumRecords);
        properties.setMaximumDeletions(maximumDeletions);
        properties.setMaximumCycleDuration(Duration.ofSeconds(5));
        properties.setReadinessRequired(false);
    }

    @Given("one foreground UploadPart operation holds the process-local fence for {string} before the first due instant")
    public void foregroundPartHoldsFence(String uploadId) {
        assertThat(uploadId).isEqualTo(UPLOAD_A.value());
        firstComponents = reconstructComponents();
        heldForeground = firstComponents.fence().tryAcquireForeground(UPLOAD_A)
                .orElseThrow();
        assertThat(firstComponents.fence().activeForegroundOperations(UPLOAD_A))
                .isEqualTo(1);
        assertThat(firstComponents.fence().tryAcquireCleanup(UPLOAD_A)).isEmpty();
    }

    @When("the first reconstructed coordinator runs one real calendar due")
    public void firstDueRuns() throws Exception {
        outcomes.add(runOnePage(firstComponents));
    }

    @Then("its page inspects only {string}, reports one foreground-fenced upload, deletes nothing, advances no cursor, and leaves both upload authority and artifacts unchanged")
    public void firstPageDefers(String uploadId) throws IOException {
        PageOutcome outcome = outcomes.getFirst();
        assertPage(outcome, uploadId, 1, 0, 1, 0, true, "FOREGROUND_PRESSURE");
        assertThat(outcome.page().nextCursor()).isEmpty();
        assertThat(Files.exists(cursorPath)).isFalse();
        assertActive(firstComponents.repository(), UPLOAD_A);
        assertActive(firstComponents.repository(), UPLOAD_B);
        assertThat(regularPartArtifactCount()).isEqualTo(4);
        assertTaskStatus(outcome, false, 1, 0, 1,
                "PAUSED_FOR_FOREGROUND", true, "FOREGROUND_PRESSURE");
    }

    @When("that held foreground operation commits {string} with activity {string} and releases its fence without signalling maintenance")
    public void foregroundCommitsPartAndReleases(String artifact, String activity)
            throws IOException {
        assertThat(artifact).isEqualTo("part-4.bin");
        Instant committedAt = Instant.parse(activity);
        MultipartUpload current = firstComponents.repository().findById(UPLOAD_A)
                .block(Duration.ofSeconds(2));
        assertThat(current).isNotNull();
        MultipartUpload refreshed = current.withPart(UploadPart.of(
                PartNumber.of(4), "\"etag-4\"", 16, committedAt));
        Files.writeString(partRoot.resolve(UPLOAD_A.value()).resolve(artifact),
                "foreground-part-4");
        firstComponents.repository().save(refreshed).block(Duration.ofSeconds(2));
        heldForeground.close();
        heldForeground = null;
        assertThat(firstComponents.fence().activeForegroundOperations(UPLOAD_A)).isZero();
        assertThat(regularPartArtifactCount()).isEqualTo(5);
        assertActive(firstComponents.repository(), UPLOAD_A);
    }

    @Then("the next independently scheduled page scans {string} as current, deletes nothing, completes, and retains no cursor")
    public void currentPageIsUntouched(String uploadIds) throws Exception {
        PageOutcome outcome = runOnePage(reconstructComponents());
        outcomes.add(outcome);
        assertPage(outcome, uploadIds, 2, 0, 0, 2, false, "NONE");
        assertThat(Files.exists(cursorPath)).isFalse();
        assertThat(regularPartArtifactCount()).isEqualTo(5);
        assertActive(outcome.repository(), UPLOAD_A);
        assertActive(outcome.repository(), UPLOAD_B);
        assertTaskStatus(outcome, false, 2, 0, 0,
                "COMPLETED", false, "NONE");
    }

    @When("the controlled clock advances to {string} without an S3 or Admin maintenance signal")
    public void clockAdvances(String instant) {
        policyClock.set(Instant.parse(instant));
        assertThat(policyClock.instant()).isEqualTo(Instant.parse("2026-09-16T02:00:00Z"));
        assertThat(outcomes).hasSize(2);
    }

    @Then("the next independently scheduled page durably aborts {string} before deleting exactly {int} artifacts, stops at {string}, and does not advance past that upload")
    public void firstDeletionPage(String uploadId, int deleted, String stopReason)
            throws Exception {
        PageOutcome outcome = runOnePage(reconstructComponents());
        outcomes.add(outcome);
        assertPage(outcome, uploadId, 1, deleted, 0, 0, true, stopReason);
        assertThat(outcome.page().nextCursor()).isEmpty();
        assertThat(Files.exists(cursorPath)).isFalse();
        assertAborted(outcome.repository(), UPLOAD_A);
        assertActive(outcome.repository(), UPLOAD_B);
        assertThat(regularFiles(partRoot.resolve(UPLOAD_A.value()))).hasSize(2);
        assertThat(stateDocumentCount()).isEqualTo(2);
        assertTaskStatus(outcome, false, 1, deleted, 0,
                "INCOMPLETE", true, "DELETION_LIMIT");
    }

    @When("repository, part-store, fence, provider, task adapter, and coordinator components reconstruct over the same roots")
    public void componentsReconstruct() {
        assertThat(outcomes).hasSize(3);
        assertThat(coordinator.isRunning()).isFalse();
    }

    @Then("the next real due resumes the terminal {string}, deletes its remaining {int} artifacts, stops at {string}, and durably records cursor {string}")
    public void resumedDeletionPage(
            String uploadId, int deleted, String stopReason, String cursor)
            throws Exception {
        PageOutcome outcome = runOnePage(reconstructComponents());
        outcomes.add(outcome);
        assertPage(outcome, uploadId, 1, deleted, 0, 0, true, stopReason);
        assertThat(Files.exists(partRoot.resolve(uploadId))).isFalse();
        assertThat(outcome.page().nextCursor()).contains(cursor);
        assertThat(outcome.provider().currentCursor()).contains(cursor);
        assertThat(Files.isRegularFile(cursorPath)).isTrue();
        assertThat(Files.readString(cursorPath))
                .doesNotContain(uploadId, BUCKET, "uploads/", storageRoot.toString());
        assertAborted(outcome.repository(), UPLOAD_A);
        assertTaskStatus(outcome, true, 1, deleted, 0,
                "INCOMPLETE", true, "DELETION_LIMIT");
    }

    @Then("a final reconstructed due seeks after that cursor, durably aborts {string}, deletes its one artifact, completes, and removes the cursor")
    public void finalPageCompletes(String uploadId) throws Exception {
        PageOutcome outcome = runOnePage(reconstructComponents());
        outcomes.add(outcome);
        assertPage(outcome, uploadId, 1, 1, 0, 0, false, "NONE");
        assertThat(Files.exists(partRoot.resolve(uploadId))).isFalse();
        assertThat(Files.exists(cursorPath)).isFalse();
        assertThat(outcome.provider().currentCursor()).isEmpty();
        assertAborted(outcome.repository(), UPLOAD_B);
        assertTaskStatus(outcome, false, 1, 1, 0,
                "COMPLETED", false, "NONE");
    }

    @Then("the five pages cumulatively inspect exactly {int} upload records and charge exactly {int} regular-file deletions while retaining both terminal state documents")
    public void cumulativeEvidence(int scanned, int deleted) throws IOException {
        assertThat(outcomes).hasSize(5);
        assertThat(outcomes.stream().mapToLong(value -> value.page().scanned()).sum())
                .isEqualTo(scanned);
        assertThat(outcomes.stream().mapToLong(value -> value.page().deleted()).sum())
                .isEqualTo(deleted);
        assertThat(outcomes.stream().mapToLong(value -> value.page().failed()).sum())
                .isZero();
        assertThat(regularPartArtifactCount()).isZero();
        assertThat(stateDocumentCount()).isEqualTo(2);
        var reconstructed = repository();
        assertAborted(reconstructed, UPLOAD_A);
        assertAborted(reconstructed, UPLOAD_B);
        MultipartUpload terminal = reconstructed.findById(UPLOAD_A)
                .block(Duration.ofSeconds(2));
        assertThat(terminal).isNotNull();
        assertThatThrownBy(() -> terminal.withPart(UploadPart.of(
                PartNumber.of(9), "\"late\"", 1, policyClock.instant())))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("aborted");
    }

    @Then("no page reads more than {int} canonical upload-state entries including its one-record continuation lookahead")
    public void boundedCatalogLookahead(int maximumEntries) {
        List<Long> reads = outcomes.stream()
                .map(value -> value.page().catalogEntriesRead()).toList();
        assertThat(reads).containsExactly(2L, 2L, 2L, 2L, 1L);
        reads.forEach(entries -> assertThat(entries)
                .isLessThanOrEqualTo((long) maximumEntries));
    }

    @Then("task status exposes provider availability, cursor presence, aggregate counters, and sanitized outcomes without bucket, object-key, upload-id, part-path, credential, or filesystem-root identity")
    public void statusIsSanitized() {
        for (PageOutcome outcome : outcomes) {
            String status = taskStatus(outcome.status()).toString();
            assertThat(status)
                    .contains("providerAvailability=available")
                    .doesNotContain(BUCKET, UPLOAD_A.value(), UPLOAD_B.value())
                    .doesNotContain("uploads/", "part-1.bin", "part-4.bin")
                    .doesNotContain(storageRoot.toString())
                    .doesNotContain("credential", "signature", "secret");
        }
    }

    @Then("every mutating multipart route uses the same non-waiting foreground fence while the cleanup provider owns no timer, scheduler, thread, subscription, listener, or retry")
    public void routeAndProviderArchitectureIsNonWaiting() throws IOException {
        MultipartUploadAccessFence proof = new MultipartUploadAccessFence();
        try (var cleanup = proof.tryAcquireCleanup(UPLOAD_A).orElseThrow()) {
            assertThat(proof.tryAcquireForeground(UPLOAD_A)).isEmpty();
        }
        try (var foreground = proof.tryAcquireForeground(UPLOAD_A).orElseThrow()) {
            assertThat(proof.tryAcquireCleanup(UPLOAD_A)).isEmpty();
        }

        Path root = reactorRoot();
        String handler = Files.readString(root.resolve(
                "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/adapter/web/S3MultipartHandler.java"));
        String provider = Files.readString(root.resolve(
                "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/maintenance/LocalMultipartUploadCleanupTask.java"));
        String fence = Files.readString(root.resolve(
                "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/adapter/web/MultipartUploadAccessFence.java"));

        assertThat(count(handler, "withForegroundFence(uploadId"))
                .isGreaterThanOrEqualTo(4);
        assertThat(provider)
                .doesNotContain("Schedulers.", ".subscribe(", "Mono.delay", "Flux.interval",
                        "scheduleAtFixedRate", "scheduleWithFixedDelay", "@Scheduled", "retryWhen");
        assertThat(fence)
                .doesNotContain("ReentrantLock", "synchronized", ".wait(", ".park(",
                        "Thread.sleep", "Mono.delay", "retryWhen");
        assertThat(liveThreadNames())
                .noneMatch(name -> name.startsWith("multipart-expiry-"));
    }

    private Components reconstructComponents() {
        StorageEngineReactiveMultipartUploadRepository repository = repository();
        S3MultipartPartStore partStore = new S3MultipartPartStore(partRoot);
        MultipartUploadAccessFence fence = new MultipartUploadAccessFence();
        LocalMultipartUploadCleanupTask provider = new LocalMultipartUploadCleanupTask(
                repository, partStore, fence, storageRoot, expiryAge, policyClock);
        return new Components(repository, partStore, fence, provider);
    }

    private PageOutcome runOnePage(Components components) throws Exception {
        if (coordinator != null) {
            coordinator.close();
        }
        var task = new MultipartUploadCleanupSystemTask(components.provider());
        coordinator = new SystemHealthMaintenanceCoordinator(
                properties, List.of(task), "multipart-expiry-proof");
        awaitStartWindow();
        coordinator.start();
        await(() -> cycleCount("cyclesCompleted") == 1, Duration.ofSeconds(3));
        Map<String, Object> status = coordinator.status();
        LocalMultipartUploadCleanupTask.MultipartCleanupPage page =
                components.provider().lastPage().orElseThrow();
        coordinator.stop();
        await(SystemHealthMultipartExpirySteps::noCoordinatorThreads,
                Duration.ofSeconds(5));
        return new PageOutcome(components.repository(), components.provider(), page, status);
    }

    private StorageEngineReactiveMultipartUploadRepository repository() {
        return new StorageEngineReactiveMultipartUploadRepository(
                null, storageRoot.toString());
    }

    private static void assertPage(
            PageOutcome outcome,
            String commaSeparatedIds,
            long scanned,
            long deleted,
            long blocked,
            long skipped,
            boolean incomplete,
            String stopReason) {
        assertThat(outcome.page().inspectedUploadIds())
                .containsExactly(commaSeparatedIds.split(","));
        assertThat(outcome.page().scanned()).isEqualTo(scanned);
        assertThat(outcome.page().deleted()).isEqualTo(deleted);
        assertThat(outcome.page().blocked()).isEqualTo(blocked);
        assertThat(outcome.page().skipped()).isEqualTo(skipped);
        assertThat(outcome.page().failed()).isZero();
        assertThat(outcome.page().incomplete()).isEqualTo(incomplete);
        assertThat(outcome.page().stopReason()).isEqualTo(stopReason);
    }

    private static void assertTaskStatus(
            PageOutcome outcome,
            boolean cursorPresent,
            long scanned,
            long deleted,
            long blocked,
            String taskOutcome,
            boolean incomplete,
            String exhaustedBudget) {
        assertThat(taskStatus(outcome.status()))
                .containsEntry("providerAvailability", "available")
                .containsEntry("cursorSupported", true)
                .containsEntry("cursorPresent", cursorPresent)
                .containsEntry("backlogEstimate", "not-estimated")
                .containsEntry("executionState", "observed")
                .containsEntry("outcome", taskOutcome)
                .containsEntry("scanned", scanned)
                .containsEntry("deleted", deleted)
                .containsEntry("blocked", blocked)
                .containsEntry("failed", 0L)
                .containsEntry("incomplete", incomplete)
                .containsEntry("lastFailureCategory", "NONE")
                .containsEntry("exhaustedBudget", exhaustedBudget);
    }

    private static void assertActive(
            StorageEngineReactiveMultipartUploadRepository repository,
            UploadId uploadId) {
        MultipartUpload upload = repository.findById(uploadId)
                .block(Duration.ofSeconds(2));
        assertThat(upload).isNotNull();
        assertThat(upload.isActive()).isTrue();
    }

    private static void assertAborted(
            StorageEngineReactiveMultipartUploadRepository repository,
            UploadId uploadId) {
        MultipartUpload upload = repository.findById(uploadId)
                .block(Duration.ofSeconds(2));
        assertThat(upload).isNotNull();
        assertThat(upload.aborted()).isTrue();
        assertThat(upload.completed()).isFalse();
    }

    private long regularPartArtifactCount() throws IOException {
        return regularFiles(partRoot).size();
    }

    private long stateDocumentCount() throws IOException {
        return regularFiles(stateRoot).stream()
                .filter(path -> path.getFileName().toString().endsWith(".json"))
                .count();
    }

    private static List<Path> regularFiles(Path root) throws IOException {
        if (!Files.exists(root)) {
            return List.of();
        }
        try (var paths = Files.walk(root)) {
            return paths.filter(Files::isRegularFile).toList();
        }
    }

    private static int partNumber(String fileName) {
        int dash = fileName.indexOf('-');
        int dot = fileName.indexOf('.', dash + 1);
        return Integer.parseInt(fileName.substring(dash + 1, dot));
    }

    private long cycleCount(String field) {
        return ((Number) coordinator.status().get(field)).longValue();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> taskStatus(Map<String, Object> status) {
        return (Map<String, Object>) ((Map<String, Object>) status.get("tasks")).get(TASK_ID);
    }

    private static Path reactorRoot() {
        String configured = System.getProperty("maven.multiModuleProjectDirectory");
        Path root = configured == null || configured.isBlank()
                ? Path.of("..") : Path.of(configured);
        return root.toAbsolutePath().normalize();
    }

    private static int count(String source, String token) {
        int count = 0;
        int from = 0;
        while ((from = source.indexOf(token, from)) >= 0) {
            count++;
            from += token.length();
        }
        return count;
    }

    private static void await(BooleanSupplier condition, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }

    private static void awaitStartWindow() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (System.currentTimeMillis() % 1000L > 100L
                && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertThat(System.currentTimeMillis() % 1000L).isLessThanOrEqualTo(150L);
    }

    private static Set<String> liveThreadNames() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(Thread::isAlive)
                .map(Thread::getName)
                .collect(Collectors.toSet());
    }

    private static boolean noCoordinatorThreads() {
        return liveThreadNames().stream().noneMatch(name ->
                name.startsWith("system-health-calendar-multipart-expiry-proof-")
                        || name.startsWith("system-health-worker-multipart-expiry-proof-"));
    }

    private record Components(
            StorageEngineReactiveMultipartUploadRepository repository,
            S3MultipartPartStore partStore,
            MultipartUploadAccessFence fence,
            LocalMultipartUploadCleanupTask provider) {
    }

    private record PageOutcome(
            StorageEngineReactiveMultipartUploadRepository repository,
            LocalMultipartUploadCleanupTask provider,
            LocalMultipartUploadCleanupTask.MultipartCleanupPage page,
            Map<String, Object> status) {
    }

    private static final class MutableClock extends Clock {
        private final AtomicReference<Instant> current;
        private final ZoneId zone;

        private MutableClock(Instant initial) {
            this(initial, ZoneOffset.UTC);
        }

        private MutableClock(Instant initial, ZoneId zone) {
            this.current = new AtomicReference<>(initial);
            this.zone = zone;
        }

        void set(Instant value) {
            current.set(value);
        }

        @Override
        public ZoneId getZone() {
            return zone;
        }

        @Override
        public Clock withZone(ZoneId requestedZone) {
            return new MutableClock(current.get(), requestedZone);
        }

        @Override
        public Instant instant() {
            return current.get();
        }
    }
}
