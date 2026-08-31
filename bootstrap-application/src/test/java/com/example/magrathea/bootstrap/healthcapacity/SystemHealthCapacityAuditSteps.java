package com.example.magrathea.bootstrap.healthcapacity;

import com.example.magrathea.bootstrap.BucketCapacityAuditSystemTask;
import com.example.magrathea.bootstrap.SystemHealthMaintenanceCoordinator;
import com.example.magrathea.bootstrap.SystemHealthProperties;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.LocalBucketCapacityAuditTask;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveS3ObjectRepository;
import com.example.magrathea.storageengine.application.port.BucketCapacityPort;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.core.io.buffer.DataBufferFactory;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

public class SystemHealthCapacityAuditSteps {

    private static final String TASK_ID = "local-referenced-capacity-audit";
    private static final String BUCKET_A = "capacity-archive-a";
    private static final String BUCKET_B = "capacity-archive-b";

    private final List<PageOutcome> outcomes = new ArrayList<>();
    private final ControlledCapacityPort capacity = new ControlledCapacityPort();
    private final AtomicInteger executorSequence = new AtomicInteger();
    private Path fixtureRoot;
    private Path storageRoot;
    private Path cursorPath;
    private SystemHealthProperties properties;
    private SystemHealthMaintenanceCoordinator coordinator;
    private ExecutorService asyncFileExecutor;
    private Components components;
    private Map<String, BucketCapacityPort.BucketCapacity> originalObservations;

    @After
    public void cleanup() throws IOException {
        if (coordinator != null) {
            coordinator.close();
        }
        if (components != null) {
            components.repository().close();
        }
        if (asyncFileExecutor != null) {
            asyncFileExecutor.shutdownNow();
        }
        if (fixtureRoot != null && Files.exists(fixtureRoot)) {
            try (var paths = Files.walk(fixtureRoot)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(path);
                }
            }
        }
    }

    @Given("validation mode {string} is selected for the capacity-audit slice of requirement {string}")
    public void validationModeSelected(String mode, String requirement) throws IOException {
        assertThat(mode).isEqualTo(
                "real lifecycle coordinator, storage-engine current-reference snapshot, lock-free capacity observation, durable opaque cursor, component restart boundary, and sanitized atomic status");
        assertThat(requirement).isEqualTo("REQ-HEALTH-003");
        fixtureRoot = Files.createTempDirectory("req-health-003-capacity-");
        storageRoot = fixtureRoot.resolve("storage-engine");
        cursorPath = storageRoot.resolve(
                "metadata/system-health/referenced-capacity-audit.cursor");
        Files.createDirectories(storageRoot);
        asyncFileExecutor = Executors.newSingleThreadExecutor(runnable ->
                new Thread(runnable,
                        "capacity-audit-fixture-aio-" + executorSequence.incrementAndGet()));
    }

    @Given("durable latest-object references contain these committed logical lengths:")
    public void durableReferences(DataTable table) throws IOException {
        for (Map<String, String> row : table.asMaps()) {
            writeReference(
                    row.get("bucket"),
                    row.get("object key"),
                    Long.parseLong(row.get("committed length")));
        }
        assertThat(referenceFiles()).hasSize(5);
    }

    @Given("lock-free capacity observations report:")
    public void capacityObservations(DataTable table) {
        for (Map<String, String> row : table.asMaps()) {
            capacity.put(new BucketCapacityPort.BucketCapacity(
                    row.get("bucket"),
                    Long.parseLong(row.get("used bytes")),
                    Long.parseLong(row.get("reserved bytes")),
                    Long.parseLong(row.get("quota bytes")),
                    Long.parseLong(row.get("rejected reservations")),
                    Long.parseLong(row.get("last rejected bytes"))));
        }
        originalObservations = capacity.snapshot();
        assertThat(originalObservations).containsOnlyKeys(BUCKET_A, BUCKET_B);
    }

    @Given("each capacity-audit page admits at most {int} committed-reference records with no request notification")
    public void configurePage(int maximumRecords) {
        assertThat(maximumRecords).isEqualTo(2);
        properties = new SystemHealthProperties();
        properties.setCron("*/1 * * * * *");
        properties.setJitter(Duration.ZERO);
        properties.setMaximumRecords(maximumRecords);
        properties.setMaximumCycleDuration(Duration.ofSeconds(5));
        properties.setReadinessRequired(false);
        components = reconstructComponents();
    }

    @When("the first coordinator starts between due instants and one real calendar due runs")
    public void firstDueRuns() throws Exception {
        outcomes.add(runOnePage(components));
    }

    @Then("the first page scans only {string}, reports no finding before that bucket is complete, and durably records a partial opaque cursor")
    public void firstPage(String coordinates) throws IOException {
        PageOutcome outcome = outcomes.getFirst();
        assertPage(outcome, coordinates, 2, 0, 0, true, "RECORD_LIMIT");
        assertThat(outcome.page().findings()).isEmpty();
        assertThat(outcome.page().nextCursor()).isPresent();
        assertThat(Files.isRegularFile(cursorPath)).isTrue();
        assertOpaqueCursor();
        assertTaskStatus(outcome, true, "INCOMPLETE", 2, 0, true, "RECORD_LIMIT");
    }

    @When("repository, provider, task adapter, and coordinator reconstruct over the same storage root")
    public void reconstruct() {
        assertThat(outcomes).hasSize(1);
        assertThat(coordinator.isRunning()).isFalse();
        components.repository().close();
        components = reconstructComponents();
    }

    @Then("the next real due invalidates the prior process epoch before comparison, scans no record, reports {string}, and removes that cursor")
    public void restartInvalidates(String reason) throws Exception {
        PageOutcome outcome = runOnePage(components);
        outcomes.add(outcome);
        assertPage(outcome, "", 0, 0, 0, true, reason);
        assertThat(outcome.page().findings()).isEmpty();
        assertThat(outcome.page().nextCursor()).isEmpty();
        assertThat(Files.exists(cursorPath)).isFalse();
        assertTaskStatus(outcome, false, "INCOMPLETE", 0, 0, true, reason);
    }

    @Then("a later independently scheduled due safely repeats only the first {int} canonical reference records and recreates a partial cursor")
    public void repeatAfterRestart(int records) throws Exception {
        PageOutcome outcome = runOnePage(components);
        outcomes.add(outcome);
        assertThat(records).isEqualTo(2);
        assertPage(outcome,
                BUCKET_A + "/objects/alpha.bin," + BUCKET_A + "/objects/bravo.bin",
                2, 0, 0, true, "RECORD_LIMIT");
        assertThat(outcome.page().nextCursor()).isPresent();
        assertThat(Files.isRegularFile(cursorPath)).isTrue();
    }

    @When("committed reference {string} changes from length {long} to {long} without a maintenance signal")
    public void committedReferenceChanges(String coordinate, long before, long after)
            throws IOException {
        assertThat(coordinate).isEqualTo(BUCKET_A + "/objects/charlie.bin");
        assertThat(before).isEqualTo(80);
        assertThat(after).isEqualTo(90);
        writeReference(BUCKET_A, "objects/charlie.bin", after);
        components.repository().reloadFromDisk();
        assertThat(outcomes).hasSize(3);
        assertThat(capacity.snapshot()).isEqualTo(originalObservations);
    }

    @Then("the next independently scheduled due invalidates the partial generation before comparison, scans no record, reports {string}, and removes that cursor")
    public void generationInvalidates(String reason) throws Exception {
        PageOutcome outcome = runOnePage(components);
        outcomes.add(outcome);
        assertPage(outcome, "", 0, 0, 0, true, reason);
        assertThat(outcome.page().findings()).isEmpty();
        assertThat(Files.exists(cursorPath)).isFalse();
    }

    @Then("the following due safely rescans only the first {int} canonical reference records")
    public void rescanAfterMutation(int records) throws Exception {
        assertThat(records).isEqualTo(2);
        PageOutcome outcome = runOnePage(components);
        outcomes.add(outcome);
        assertPage(outcome,
                BUCKET_A + "/objects/alpha.bin," + BUCKET_A + "/objects/bravo.bin",
                2, 0, 0, true, "RECORD_LIMIT");
    }

    @Then("one more due scans {string}, reports exactly one drift finding with authoritative used bytes {long} and observed used bytes {long}, and retains a cursor within the second bucket")
    public void driftPage(
            String coordinates, long authoritative, long observed) throws Exception {
        PageOutcome outcome = runOnePage(components);
        outcomes.add(outcome);
        assertPage(outcome, coordinates, 2, 1, 1, true, "RECORD_LIMIT");
        assertThat(outcome.page().findings()).singleElement().satisfies(finding -> {
            assertThat(finding.bucket()).isEqualTo(BUCKET_A);
            assertThat(finding.authoritativeUsedBytes()).isEqualTo(authoritative);
            assertThat(finding.observedUsedBytes()).isEqualTo(observed);
        });
        assertThat(outcome.page().nextCursor()).isPresent();
        assertThat(Files.isRegularFile(cursorPath)).isTrue();
        assertOpaqueCursor();
        assertTaskStatus(outcome, true, "INCOMPLETE_WITH_FINDINGS",
                2, 1, true, "RECORD_LIMIT");
    }

    @Then("the final due scans only {string}, confirms authoritative and observed used bytes {long}, completes, and removes the cursor")
    public void finalPage(String coordinate, long used) throws Exception {
        PageOutcome outcome = runOnePage(components);
        outcomes.add(outcome);
        assertPage(outcome, coordinate, 1, 1, 0, false, "NONE");
        assertThat(outcome.page().findings()).isEmpty();
        assertThat(outcome.page().matchedBuckets()).isEqualTo(1);
        assertThat(used).isEqualTo(150);
        assertThat(Files.exists(cursorPath)).isFalse();
        assertThat(outcome.provider().currentCursor()).isEmpty();
        assertTaskStatus(outcome, false, "COMPLETED", 1, 0, false, "NONE");
    }

    @Then("the seven pages cumulatively scan exactly {int} committed-reference records without changing used, reserved, quota, rejection-count, or last-rejected capacity authority")
    public void cumulativeEvidence(int scanned) {
        assertThat(outcomes).hasSize(7);
        assertThat(outcomes.stream().mapToLong(value -> value.page().scanned()).sum())
                .isEqualTo(scanned);
        assertThat(outcomes.stream().mapToLong(value -> value.page().driftedBuckets()).sum())
                .isEqualTo(1);
        assertThat(outcomes.stream().mapToLong(value -> value.page().failed()).sum())
                .isZero();
        assertThat(capacity.snapshot()).isEqualTo(originalObservations);
    }

    @Then("no page retains or reads more than {int} canonical reference entries including its one-record continuation lookahead")
    public void boundedLookahead(int maximumEntries) {
        List<Long> reads = outcomes.stream()
                .map(value -> value.page().catalogEntriesRead()).toList();
        assertThat(reads).containsExactly(3L, 3L, 3L, 3L, 3L, 3L, 1L);
        reads.forEach(entries -> assertThat(entries)
                .isLessThanOrEqualTo((long) maximumEntries));
    }

    @Then("task status exposes provider availability, cursor presence, aggregate counters, and sanitized outcomes without bucket, object-key, manifest, credential, or filesystem identity")
    public void statusIsSanitized() {
        for (PageOutcome outcome : outcomes) {
            String status = taskStatus(outcome.status()).toString();
            assertThat(status)
                    .contains("providerAvailability=available")
                    .doesNotContain(BUCKET_A, BUCKET_B, "objects/", "manifest")
                    .doesNotContain(storageRoot.toString())
                    .doesNotContain("credential", "signature", "secret");
        }
    }

    @Then("the audit provider owns no timer, scheduler, thread, subscription, listener, retry, quota mutation, or request callback")
    public void providerArchitecture() throws IOException {
        Path root = reactorRoot();
        String provider = Files.readString(root.resolve(
                "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/LocalBucketCapacityAuditTask.java"));
        String references = Files.readString(root.resolve(
                "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/S3ObjectManifestReferenceStore.java"));
        String capacityStore = Files.readString(root.resolve(
                "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemBucketCapacityStore.java"));
        assertThat(provider)
                .doesNotContain("Schedulers.", ".subscribe(", "Mono.delay", "Flux.interval",
                        "scheduleAtFixedRate", "scheduleWithFixedDelay", "@Scheduled", "retryWhen",
                        "configureQuota(", ".reserve(", ".resize(", ".commit(", ".release(");
        assertThat(references)
                .contains("ConcurrentSkipListMap", "maximumRecords")
                .doesNotContain("collectSortedList");
        assertThat(capacityStore)
                .contains("maintenanceSnapshot", "AtomicReference")
                .doesNotContain("maintenanceSnapshot(String bucket) {\n        synchronized");
        assertThat(liveThreadNames())
                .noneMatch(name -> name.startsWith("capacity-audit-provider-"));
    }

    private Components reconstructComponents() {
        var providerFactory = new DefaultListableBeanFactory();
        StorageEngineReactiveS3ObjectRepository repository =
                new StorageEngineReactiveS3ObjectRepository(
                        null, null, storageRoot.toString(), capacity,
                        asyncFileExecutor,
                        providerFactory.getBeanProvider(DataBufferFactory.class));
        LocalBucketCapacityAuditTask provider =
                new LocalBucketCapacityAuditTask(repository, storageRoot);
        return new Components(repository, provider);
    }

    private PageOutcome runOnePage(Components selected) throws Exception {
        if (coordinator != null) {
            coordinator.close();
        }
        var task = new BucketCapacityAuditSystemTask(selected.provider());
        coordinator = new SystemHealthMaintenanceCoordinator(
                properties, List.of(task), "capacity-audit-proof");
        awaitStartWindow();
        coordinator.start();
        await(() -> cycleCount("cyclesCompleted") == 1, Duration.ofSeconds(3));
        Map<String, Object> status = coordinator.status();
        LocalBucketCapacityAuditTask.CapacityAuditPage page =
                selected.provider().lastPage().orElseThrow();
        coordinator.stop();
        await(SystemHealthCapacityAuditSteps::noCoordinatorThreads,
                Duration.ofSeconds(5));
        return new PageOutcome(selected.provider(), page, status);
    }

    private void writeReference(String bucket, String key, long size)
            throws IOException {
        Path directory = storageRoot.resolve("metadata/s3-object-references")
                .resolve(encode(bucket));
        Files.createDirectories(directory);
        Properties properties = new Properties();
        properties.setProperty("reference.schemaVersion", "1");
        properties.setProperty("bucket", bucket);
        properties.setProperty("key", key);
        properties.setProperty("size", Long.toString(size));
        properties.setProperty("manifestId", UUID.nameUUIDFromBytes(
                (bucket + "\u0000" + key).getBytes(StandardCharsets.UTF_8)).toString());
        properties.setProperty("versionId", "capacity-audit-version");
        properties.setProperty("latest", "true");
        properties.setProperty("createdAt", "2026-09-01T00:00:00Z");
        properties.setProperty("userMetadata.count", "0");
        properties.setProperty("objectTags.count", "0");
        try (OutputStream output = Files.newOutputStream(
                directory.resolve(encode(key) + ".properties"))) {
            properties.store(output, "capacity audit fixture");
        }
    }

    private List<Path> referenceFiles() throws IOException {
        Path root = storageRoot.resolve("metadata/s3-object-references");
        try (var paths = Files.walk(root)) {
            return paths.filter(Files::isRegularFile).toList();
        }
    }

    private void assertOpaqueCursor() throws IOException {
        String body = Files.readString(cursorPath);
        assertThat(body)
                .doesNotContain(BUCKET_A, BUCKET_B, "objects/", storageRoot.toString());
    }

    private static void assertPage(
            PageOutcome outcome,
            String coordinates,
            long scanned,
            long auditedBuckets,
            long drifted,
            boolean incomplete,
            String stopReason) {
        List<String> expected = coordinates.isBlank()
                ? List.of() : List.of(coordinates.split(","));
        assertThat(outcome.page().inspectedCoordinates()).containsExactlyElementsOf(expected);
        assertThat(outcome.page().scanned()).isEqualTo(scanned);
        assertThat(outcome.page().auditedBuckets()).isEqualTo(auditedBuckets);
        assertThat(outcome.page().driftedBuckets()).isEqualTo(drifted);
        assertThat(outcome.page().blocked()).isEqualTo(drifted);
        assertThat(outcome.page().failed()).isZero();
        assertThat(outcome.page().incomplete()).isEqualTo(incomplete);
        assertThat(outcome.page().stopReason()).isEqualTo(stopReason);
    }

    private static void assertTaskStatus(
            PageOutcome outcome,
            boolean cursorPresent,
            String taskOutcome,
            long scanned,
            long blocked,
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
                .containsEntry("blocked", blocked)
                .containsEntry("failed", 0L)
                .containsEntry("incomplete", incomplete)
                .containsEntry("lastFailureCategory", "NONE")
                .containsEntry("exhaustedBudget", exhaustedBudget);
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

    private static String encode(String value) {
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString(value.getBytes(StandardCharsets.UTF_8));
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
                name.startsWith("system-health-calendar-capacity-audit-proof-")
                        || name.startsWith("system-health-worker-capacity-audit-proof-"));
    }

    private record Components(
            StorageEngineReactiveS3ObjectRepository repository,
            LocalBucketCapacityAuditTask provider) {
    }

    private record PageOutcome(
            LocalBucketCapacityAuditTask provider,
            LocalBucketCapacityAuditTask.CapacityAuditPage page,
            Map<String, Object> status) {
    }

    private static final class ControlledCapacityPort implements BucketCapacityPort {
        private final Map<String, BucketCapacity> observations = new LinkedHashMap<>();

        void put(BucketCapacity capacity) {
            observations.put(capacity.bucket(), capacity);
        }

        Map<String, BucketCapacity> snapshot() {
            return Map.copyOf(observations);
        }

        @Override
        public Optional<BucketCapacity> maintenanceSnapshot(String bucket) {
            return Optional.ofNullable(observations.get(bucket));
        }

        @Override
        public Mono<Reservation> reserve(
                String bucket, String objectKey, long requestedBytes, long replacedBytes) {
            return Mono.error(new AssertionError("capacity audit cannot reserve"));
        }

        @Override
        public Mono<BucketCapacity> configureQuota(String bucket, long quotaBytes) {
            return Mono.error(new AssertionError("capacity audit cannot configure quota"));
        }

        @Override
        public Mono<BucketCapacity> capacity(String bucket) {
            return Mono.justOrEmpty(observations.get(bucket));
        }

        @Override
        public Mono<Reservation> resize(Reservation reservation, long requestedBytes) {
            return Mono.error(new AssertionError("capacity audit cannot resize"));
        }

        @Override
        public Mono<BucketCapacity> commit(Reservation reservation, long committedBytes) {
            return Mono.error(new AssertionError("capacity audit cannot commit"));
        }

        @Override
        public Mono<Void> release(Reservation reservation) {
            return Mono.error(new AssertionError("capacity audit cannot release"));
        }
    }
}
