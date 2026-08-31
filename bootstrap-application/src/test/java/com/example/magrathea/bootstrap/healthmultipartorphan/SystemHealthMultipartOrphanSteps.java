package com.example.magrathea.bootstrap.healthmultipartorphan;

import com.example.magrathea.bootstrap.MultipartOrphanCleanupSystemTask;
import com.example.magrathea.bootstrap.SystemHealthMaintenanceCoordinator;
import com.example.magrathea.bootstrap.SystemHealthProperties;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveMultipartUploadRepository;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.PartNumber;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.s3api.adapter.web.MultipartUploadAccessFence;
import com.example.magrathea.s3api.adapter.web.S3MultipartPartStore;
import com.example.magrathea.s3api.maintenance.LocalMultipartOrphanCleanupTask;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;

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

public class SystemHealthMultipartOrphanSteps {

    private static final String TASK_ID = "local-orphan-multipart-cleanup";
    private static final String BUCKET = "health-orphan-cleanup";
    private static final UploadId ORPHAN_A = UploadId.of("orphanacrash");
    private static final UploadId ORPHAN_B = UploadId.of("orphanbboundary");
    private static final UploadId ORPHAN_C = UploadId.of("orphancblocked");
    private static final UploadId ORPHAN_D = UploadId.of("orphandstate");
    private static final UploadId ORPHAN_E = UploadId.of("orphaneprocess");

    private final List<PageOutcome> outcomes = new ArrayList<>();
    private final Map<String, Instant> documentedActivity = new LinkedHashMap<>();
    private Path fixtureRoot;
    private Path storageRoot;
    private Path partRoot;
    private Path provenanceRoot;
    private Path stateRoot;
    private Path cursorPath;
    private Path legacyDirectory;
    private MutableClock policyClock;
    private MutableClock artifactClock;
    private Duration expiryAge;
    private SystemHealthProperties properties;
    private SystemHealthMaintenanceCoordinator coordinator;
    private Components components;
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

    @Given("validation mode {string} is selected for the state-free multipart slice of requirement {string}")
    public void validationModeSelected(String mode, String requirement) {
        assertThat(mode).isEqualTo(
                "real lifecycle coordinator, durable multipart provenance, exact state-presence probe, process-local CAS fence, opaque cursor, component restart boundary, and filesystem inspection");
        assertThat(requirement).isEqualTo("REQ-HEALTH-003");
    }

    @Given("controlled process-local UTC clock {string} applies state-free multipart expiry age {string}")
    public void controlledClock(String instant, String age) throws IOException {
        fixtureRoot = Files.createTempDirectory("req-health-003-orphan-");
        storageRoot = fixtureRoot.resolve("storage-engine");
        partRoot = storageRoot.resolve("metadata/s3-multipart-parts");
        provenanceRoot = storageRoot.resolve(
                "metadata/s3-multipart-part-provenance");
        stateRoot = storageRoot.resolve("metadata/multipart-uploads");
        cursorPath = storageRoot.resolve(
                "metadata/system-health/orphan-multipart-cleanup.cursor");
        Files.createDirectories(storageRoot);
        policyClock = new MutableClock(Instant.parse(instant));
        artifactClock = new MutableClock(Instant.parse(instant));
        expiryAge = Duration.parse(age);
    }

    @Given("a stopped prior process durably registered these canonical multipart candidates:")
    public void priorProcessCandidates(DataTable table) throws IOException {
        var priorStore = new S3MultipartPartStore(
                partRoot, provenanceRoot, artifactClock, "priorprocess0001");
        var repository = repository();
        for (Map<String, String> row : table.asMaps()) {
            UploadId uploadId = UploadId.of(row.get("upload id"));
            Instant activity = Instant.parse(row.get("recorded activity"));
            artifactClock.set(activity);
            documentedActivity.put(uploadId.value(), activity);
            List<String> artifacts = List.of(
                    row.get("regular part or temporary artifacts").split(","));
            int part = 1;
            for (String artifact : artifacts) {
                writePart(priorStore, uploadId, part, "prior-" + artifact);
                Path committed = partRoot.resolve(uploadId.value())
                        .resolve("part-" + part + ".bin");
                if (artifact.endsWith(".tmp")) {
                    Files.move(committed, committed.resolveSibling(artifact));
                }
                part++;
            }
            if (row.get("committed upload state").startsWith("active")) {
                repository.save(activeUpload(uploadId, activity))
                        .block(Duration.ofSeconds(2));
            } else {
                assertThat(row.get("committed upload state")).isEqualTo("absent");
            }
        }
        assertThat(documentedActivity).containsOnlyKeys(
                ORPHAN_A.value(), ORPHAN_B.value(), ORPHAN_C.value(), ORPHAN_D.value());
        assertThat(provenanceRecordCount()).isEqualTo(4);
        assertThat(regularPartArtifactCount()).isEqualTo(6);
        assertThat(stateDocumentCount()).isEqualTo(1);
    }

    @Given("unmarked legacy directory {string} contains old regular file {string} without a provenance record")
    public void unmarkedLegacyDirectory(String uploadId, String artifact)
            throws IOException {
        legacyDirectory = partRoot.resolve(uploadId);
        Files.createDirectories(legacyDirectory);
        Files.writeString(legacyDirectory.resolve(artifact), "legacy-unmarked");
        assertThat(Files.isRegularFile(legacyDirectory.resolve(artifact))).isTrue();
        assertThat(provenanceRecordCount()).isEqualTo(4);
    }

    @Given("each state-free multipart page admits at most {int} provenance records and {int} charged physical deletions with no request notification")
    public void configurePage(int maximumRecords, int maximumDeletions) {
        assertThat(maximumRecords).isEqualTo(3);
        assertThat(maximumDeletions).isEqualTo(2);
        properties = new SystemHealthProperties();
        properties.setCron("*/1 * * * * *");
        properties.setJitter(Duration.ZERO);
        properties.setMaximumRecords(maximumRecords);
        properties.setMaximumDeletions(maximumDeletions);
        properties.setMaximumCycleDuration(Duration.ofSeconds(5));
        properties.setReadinessRequired(false);
        components = reconstructComponents("currentprocess0002");
    }

    @When("the first real calendar due runs after the prior process has stopped")
    public void firstDueRuns() throws Exception {
        outcomes.add(runOnePage(components));
    }

    @Then("its page scans only {string}, deletes exactly {int} regular artifacts, stops at {string}, and advances no cursor")
    public void firstPage(String uploadId, int deleted, String stopReason)
            throws IOException {
        PageOutcome outcome = outcomes.getFirst();
        assertPage(outcome, uploadId, 1, deleted, 0, 0, true, stopReason);
        assertThat(outcome.page().nextCursor()).isEmpty();
        assertThat(Files.exists(cursorPath)).isFalse();
        assertThat(regularFiles(partRoot.resolve(uploadId))).hasSize(1);
        assertThat(provenanceExists(UploadId.of(uploadId))).isTrue();
        assertTaskStatus(outcome, false, 1, deleted, 0,
                "INCOMPLETE", true, "DELETION_LIMIT");
    }

    @When("provider, part-store, fence, task adapter, and coordinator reconstruct over the same roots")
    public void reconstructAfterPartialPage() {
        assertThat(outcomes).hasSize(1);
        assertThat(coordinator.isRunning()).isFalse();
        components = reconstructComponents("currentprocess0003");
    }

    @Then("the next independently scheduled page rescans only {string}, deletes its final regular artifact and provenance record, removes its empty directory, and durably records cursor {string}")
    public void secondPage(String uploadId, String cursor) throws Exception {
        PageOutcome outcome = runOnePage(components);
        outcomes.add(outcome);
        assertPage(outcome, uploadId, 1, 2, 0, 0, true, "DELETION_LIMIT");
        assertThat(Files.exists(partRoot.resolve(uploadId))).isFalse();
        assertThat(provenanceExists(UploadId.of(uploadId))).isFalse();
        assertThat(outcome.page().nextCursor()).contains(cursor);
        assertThat(outcome.provider().currentCursor()).contains(cursor);
        assertOpaqueCursor();
    }

    @Then("that current reconstructed process registers state-free candidate {string} with activity {string} and artifact {string}")
    public void currentProcessCandidate(String uploadId, String activity, String artifact)
            throws IOException {
        assertThat(uploadId).isEqualTo(ORPHAN_E.value());
        artifactClock.set(Instant.parse(activity));
        writePart(components.partStore(), ORPHAN_E, 1, "current-process-part");
        assertThat(Files.isRegularFile(
                partRoot.resolve(uploadId).resolve(artifact))).isTrue();
        assertThat(provenanceExists(ORPHAN_E)).isTrue();
        assertThat(components.partStore().processSession())
                .isEqualTo("currentprocess0003");
    }

    @Then("one foreground multipart lease holds {string} before the next due instant")
    public void foregroundLeaseHolds(String uploadId) {
        assertThat(uploadId).isEqualTo(ORPHAN_C.value());
        heldForeground = components.fence().tryAcquireForeground(ORPHAN_C)
                .orElseThrow();
        assertThat(components.fence().tryAcquireCleanup(ORPHAN_C)).isEmpty();
    }

    @When("that due instant scans {string}")
    public void heldDueScans(String uploadIds) throws Exception {
        PageOutcome outcome = runOnePage(components);
        outcomes.add(outcome);
        assertThat(String.join(",", outcome.page().inspectedUploadIds()))
                .isEqualTo(uploadIds);
    }

    @Then("equality at the strict cutoff preserves {string}, the held candidate reports {string}, no artifact is deleted, and cursor {string} is retained")
    public void strictBoundaryAndFence(
            String boundaryId, String stopReason, String cursor) throws IOException {
        PageOutcome outcome = outcomes.get(2);
        assertPage(outcome, boundaryId + "," + ORPHAN_C.value(),
                2, 0, 1, 1, true, stopReason);
        assertThat(outcome.page().nextCursor()).contains(cursor);
        assertThat(outcome.provider().currentCursor()).contains(cursor);
        assertThat(regularFiles(partRoot.resolve(boundaryId))).hasSize(1);
        assertThat(regularFiles(partRoot.resolve(ORPHAN_C.value()))).hasSize(1);
        assertTaskStatus(outcome, true, 2, 0, 1,
                "PAUSED_FOR_FOREGROUND", true, stopReason);
    }

    @When("the lease is released without signalling maintenance and a later independent due runs")
    public void releaseAndLaterDue() throws Exception {
        heldForeground.close();
        heldForeground = null;
        outcomes.add(runOnePage(components));
    }

    @Then("only {string} is reclaimed with exactly {int} charged deletions before the page stops and records cursor {string}")
    public void blockedCandidateReclaimed(String uploadId, int deleted, String cursor)
            throws IOException {
        PageOutcome outcome = outcomes.get(3);
        assertPage(outcome, uploadId, 1, deleted, 0, 0, true, "DELETION_LIMIT");
        assertThat(Files.exists(partRoot.resolve(uploadId))).isFalse();
        assertThat(provenanceExists(UploadId.of(uploadId))).isFalse();
        assertThat(outcome.page().nextCursor()).contains(cursor);
        assertTaskStatus(outcome, true, 1, deleted, 0,
                "INCOMPLETE", true, "DELETION_LIMIT");
    }

    @When("that cursor is deliberately lost without changing any multipart authority")
    public void cursorIsLost() throws IOException {
        assertThat(Files.deleteIfExists(cursorPath)).isTrue();
        assertThat(components.provider().currentCursor()).isEmpty();
        assertThat(provenanceRecordCount()).isEqualTo(3);
    }

    @Then("the next independent due safely repeats only {string}, deletes nothing, completes, and retains no cursor")
    public void repeatAfterCursorLoss(String uploadIds) throws Exception {
        PageOutcome outcome = runOnePage(components);
        outcomes.add(outcome);
        assertPage(outcome, uploadIds, 3, 0, 1, 2, false, "NONE");
        assertThat(outcome.page().nextCursor()).isEmpty();
        assertThat(Files.exists(cursorPath)).isFalse();
        assertTaskStatus(outcome, false, 3, 0, 1,
                "COMPLETED_WITH_BLOCKS", false, "NONE");
    }

    @Then("exact readable state preserves {string} while the current process session preserves {string}")
    public void stateAndSessionPreserve(String stateId, String processId) throws IOException {
        assertThat(repository().findById(UploadId.of(stateId))
                .block(Duration.ofSeconds(2))).isNotNull();
        assertThat(regularFiles(partRoot.resolve(stateId))).hasSize(1);
        assertThat(regularFiles(partRoot.resolve(processId))).hasSize(1);
        assertThat(provenanceExists(UploadId.of(stateId))).isTrue();
        assertThat(provenanceExists(UploadId.of(processId))).isTrue();
    }

    @When("components reconstruct once more so the owner of {string} is no longer the current process")
    public void finalReconstruction(String uploadId) {
        assertThat(uploadId).isEqualTo(ORPHAN_E.value());
        assertThat(components.partStore().processSession())
                .isEqualTo("currentprocess0003");
        components = reconstructComponents("currentprocess0004");
    }

    @Then("one final independent due rechecks {string}, reclaims only {string} with exactly {int} charged deletions, and completes without a cursor")
    public void finalDue(String rechecked, String reclaimed, int deleted)
            throws Exception {
        PageOutcome outcome = runOnePage(components);
        outcomes.add(outcome);
        assertPage(outcome, rechecked, 3, deleted, 0, 2, false, "NONE");
        assertThat(reclaimed).isEqualTo(ORPHAN_E.value());
        assertThat(Files.exists(partRoot.resolve(reclaimed))).isFalse();
        assertThat(provenanceExists(ORPHAN_E)).isFalse();
        assertThat(Files.exists(cursorPath)).isFalse();
        assertTaskStatus(outcome, false, 3, deleted, 0,
                "COMPLETED", false, "NONE");
    }

    @Then("the six pages cumulatively scan exactly {int} provenance records and charge exactly {int} physical-file deletions")
    public void cumulativeEvidence(int scanned, int deleted) {
        assertThat(outcomes).hasSize(6);
        assertThat(outcomes.stream().mapToLong(value -> value.page().scanned()).sum())
                .isEqualTo(scanned);
        assertThat(outcomes.stream().mapToLong(value -> value.page().deleted()).sum())
                .isEqualTo(deleted);
        assertThat(outcomes.stream().mapToLong(value -> value.page().failed()).sum())
                .isZero();
    }

    @Then("no page reads or retains more than {int} canonical provenance records including its one-record continuation lookahead")
    public void boundedCatalog(int maximum) {
        List<Long> reads = outcomes.stream()
                .map(value -> value.page().catalogEntriesRead()).toList();
        assertThat(reads).containsExactly(4L, 4L, 4L, 3L, 3L, 3L);
        reads.forEach(read -> assertThat(read)
                .isLessThanOrEqualTo((long) maximum));
    }

    @Then("the unmarked legacy directory, strict-boundary candidate, readable-state candidate, and their bytes remain unchanged")
    public void protectedBytesRemain() throws IOException {
        assertThat(Files.readString(legacyDirectory.resolve("part-1.bin")))
                .isEqualTo("legacy-unmarked");
        assertThat(Files.readString(partRoot.resolve(ORPHAN_B.value())
                .resolve("part-1.bin"))).isEqualTo("prior-part-1.bin");
        assertThat(Files.readString(partRoot.resolve(ORPHAN_D.value())
                .resolve("part-1.bin"))).isEqualTo("prior-part-1.bin");
        assertThat(provenanceExists(ORPHAN_B)).isTrue();
        assertThat(provenanceExists(ORPHAN_D)).isTrue();
        assertThat(stateDocumentCount()).isEqualTo(1);
    }

    @Then("task status exposes provider availability, cursor presence, aggregate counters, and sanitized outcomes without upload ID, part name, process session, mutation token, credential, or filesystem identity")
    public void statusIsSanitized() {
        for (PageOutcome outcome : outcomes) {
            String status = taskStatus(outcome.status()).toString();
            assertThat(status)
                    .contains("providerAvailability=available")
                    .doesNotContain(ORPHAN_A.value(), ORPHAN_B.value(), ORPHAN_C.value(),
                            ORPHAN_D.value(), ORPHAN_E.value())
                    .doesNotContain("part-1.bin", "part-3.bin.tmp")
                    .doesNotContain("priorprocess", "currentprocess", "mutationToken")
                    .doesNotContain(storageRoot.toString())
                    .doesNotContain("credential", "signature", "secret");
        }
    }

    @Then("foreground mutation and cleanup use the same non-waiting fence while the provider owns no timer, scheduler, thread, subscription, listener, retry, state mutation, or request callback")
    public void architectureIsNonWaiting() throws IOException {
        MultipartUploadAccessFence proof = new MultipartUploadAccessFence();
        try (var cleanup = proof.tryAcquireCleanup(ORPHAN_A).orElseThrow()) {
            assertThat(proof.tryAcquireForeground(ORPHAN_A)).isEmpty();
        }
        try (var foreground = proof.tryAcquireForeground(ORPHAN_A).orElseThrow()) {
            assertThat(proof.tryAcquireCleanup(ORPHAN_A)).isEmpty();
        }

        Path root = reactorRoot();
        String handler = Files.readString(root.resolve(
                "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/adapter/web/S3MultipartHandler.java"));
        String provider = Files.readString(root.resolve(
                "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/maintenance/LocalMultipartOrphanCleanupTask.java"));
        String partStore = Files.readString(root.resolve(
                "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/adapter/web/S3MultipartPartStore.java"));
        String apiConfig = Files.readString(root.resolve(
                "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/config/S3ApiConfig.java"));

        assertThat(count(handler, "withForegroundFence(uploadId"))
                .isGreaterThanOrEqualTo(5);
        assertThat(provider)
                .doesNotContain("Schedulers.", ".subscribe(", "Mono.delay", "Flux.interval",
                        "scheduleAtFixedRate", "scheduleWithFixedDelay", "@Scheduled", "retryWhen");
        assertThat(partStore)
                .doesNotContain("getLastModifiedTime", "reclaimExpired(Instant")
                .contains("multipart-part-provenance");
        assertThat(apiConfig)
                .contains("metadata/s3-multipart-part-provenance")
                .doesNotContain("metadata/system-health/multipart-part-provenance");
        assertThat(liveThreadNames())
                .noneMatch(name -> name.startsWith("multipart-orphan-"));
    }

    private Components reconstructComponents(String processSession) {
        StorageEngineReactiveMultipartUploadRepository repository = repository();
        S3MultipartPartStore partStore = new S3MultipartPartStore(
                partRoot, provenanceRoot, artifactClock, processSession);
        MultipartUploadAccessFence fence = new MultipartUploadAccessFence();
        LocalMultipartOrphanCleanupTask provider = new LocalMultipartOrphanCleanupTask(
                repository, partStore, fence, storageRoot, expiryAge, policyClock);
        return new Components(repository, partStore, fence, provider);
    }

    private PageOutcome runOnePage(Components active) throws Exception {
        if (coordinator != null) {
            coordinator.close();
        }
        var task = new MultipartOrphanCleanupSystemTask(active.provider());
        coordinator = new SystemHealthMaintenanceCoordinator(
                properties, List.of(task), "multipart-orphan-proof");
        awaitStartWindow();
        coordinator.start();
        await(() -> cycleCount("cyclesCompleted") == 1, Duration.ofSeconds(3));
        Map<String, Object> status = coordinator.status();
        LocalMultipartOrphanCleanupTask.OrphanCleanupPage page =
                active.provider().lastPage().orElseThrow();
        coordinator.stop();
        await(SystemHealthMultipartOrphanSteps::noCoordinatorThreads,
                Duration.ofSeconds(5));
        return new PageOutcome(active.provider(), page, status);
    }

    private StorageEngineReactiveMultipartUploadRepository repository() {
        return new StorageEngineReactiveMultipartUploadRepository(
                null, storageRoot.toString());
    }

    private static MultipartUpload activeUpload(UploadId uploadId, Instant initiated) {
        return MultipartUpload.restore(
                MultipartUpload.Id.of("aggregate-" + uploadId.value()),
                Bucket.Id.of(BUCKET),
                ObjectKey.of(BUCKET, "uploads/" + uploadId.value() + ".bin"),
                uploadId, initiated, List.of(), false, false);
    }

    private static void writePart(
            S3MultipartPartStore store,
            UploadId uploadId,
            int partNumber,
            String content) {
        var buffer = new DefaultDataBufferFactory().wrap(content.getBytes(
                java.nio.charset.StandardCharsets.UTF_8));
        store.savePart(uploadId, PartNumber.of(partNumber), Flux.just(buffer))
                .block(Duration.ofSeconds(2));
    }

    private boolean provenanceExists(UploadId uploadId) {
        return components == null
                ? regularFilesUnchecked(provenanceRoot).stream().anyMatch(path ->
                        path.getFileName().toString().contains(uploadId.value()))
                : components.partStore().currentProvenance(uploadId).isPresent();
    }

    private long provenanceRecordCount() throws IOException {
        return regularFiles(provenanceRoot).size();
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
        if (root == null || !Files.exists(root)) {
            return List.of();
        }
        try (var paths = Files.walk(root)) {
            return paths.filter(Files::isRegularFile).toList();
        }
    }

    private static List<Path> regularFilesUnchecked(Path root) {
        try {
            return regularFiles(root);
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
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

    private void assertOpaqueCursor() throws IOException {
        String body = Files.readString(cursorPath);
        assertThat(body)
                .contains("version=1", "afterUploadIdBase64=")
                .doesNotContain(ORPHAN_A.value(), ORPHAN_B.value(), ORPHAN_C.value(),
                        ORPHAN_D.value(), ORPHAN_E.value())
                .doesNotContain(storageRoot.toString(), "part-");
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
                name.startsWith("system-health-calendar-multipart-orphan-proof-")
                        || name.startsWith("system-health-worker-multipart-orphan-proof-"));
    }

    private record Components(
            StorageEngineReactiveMultipartUploadRepository repository,
            S3MultipartPartStore partStore,
            MultipartUploadAccessFence fence,
            LocalMultipartOrphanCleanupTask provider) {
    }

    private record PageOutcome(
            LocalMultipartOrphanCleanupTask provider,
            LocalMultipartOrphanCleanupTask.OrphanCleanupPage page,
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
