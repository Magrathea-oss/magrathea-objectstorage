package com.example.magrathea.bootstrap.healthemptycapacity;

import com.example.magrathea.bootstrap.ConfiguredEmptyBucketCapacityAuditSystemTask;
import com.example.magrathea.bootstrap.SystemHealthMaintenanceCoordinator;
import com.example.magrathea.bootstrap.SystemHealthProperties;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.LocalConfiguredEmptyBucketCapacityAuditTask;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveS3ObjectRepository;
import com.example.magrathea.storageengine.application.port.BucketCapacityPort;
import com.example.magrathea.storageengine.application.port.ConfiguredBucketCapacityAuditSource;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemBucketCapacityStore;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.core.io.buffer.DataBufferFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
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

public class SystemHealthConfiguredEmptyCapacitySteps {

    private static final String TASK_ID = "local-configured-empty-capacity-audit";
    private static final String BUCKET_A = "capacity-configured-a";
    private static final String BUCKET_B = "capacity-configured-b";
    private static final String BUCKET_C = "capacity-referenced-c";
    private static final String BUCKET_D = "capacity-referenced-d";
    private static final String KEY_C = "objects/charlie.bin";
    private static final String KEY_D = "objects/delta.bin";

    private final List<PageOutcome> outcomes = new ArrayList<>();
    private final AtomicInteger executorSequence = new AtomicInteger();
    private Path fixtureRoot;
    private Path storageRoot;
    private Path cursorPath;
    private SystemHealthProperties properties;
    private SystemHealthMaintenanceCoordinator coordinator;
    private ExecutorService asyncFileExecutor;
    private FileSystemBucketCapacityStore capacityStore;
    private Components components;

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

    @Given("validation mode {string} is selected for the configured-empty capacity-audit slice of requirement {string}")
    public void validationModeSelected(String mode, String requirement) throws IOException {
        assertThat(mode).isEqualTo(
                "real lifecycle coordinator, production filesystem capacity-ledger inventory, storage-engine current-reference membership, dual-generation durable opaque cursor, component restart boundary, and sanitized atomic status");
        assertThat(requirement).isEqualTo("REQ-HEALTH-003");
        fixtureRoot = Files.createTempDirectory("req-health-003-configured-capacity-");
        storageRoot = fixtureRoot.resolve("storage-engine");
        cursorPath = storageRoot.resolve(
                "metadata/system-health/configured-empty-capacity-audit.cursor");
        Files.createDirectories(storageRoot);
        asyncFileExecutor = Executors.newSingleThreadExecutor(runnable ->
                new Thread(runnable,
                        "configured-capacity-fixture-aio-"
                                + executorSequence.incrementAndGet()));
    }

    @Given("durable quota entries plus current lock-free capacity observations contain:")
    public void durableCapacityEntries(DataTable table) throws Exception {
        writeReference(BUCKET_C, KEY_C, 40);
        writeReference(BUCKET_D, KEY_D, 30);
        capacityStore = new FileSystemBucketCapacityStore(storageRoot);

        Map<String, Map<String, String>> rows = table.asMaps().stream()
                .collect(Collectors.toMap(
                        row -> row.get("bucket"), row -> row,
                        (left, right) -> right, LinkedHashMap::new));
        assertThat(rows.keySet()).containsExactly(
                BUCKET_A, BUCKET_B, BUCKET_C, BUCKET_D);
        for (Map<String, String> row : rows.values()) {
            capacityStore.configureQuota(
                    row.get("bucket"),
                    Long.parseLong(row.get("quota bytes"))).block();
        }
        introduceDrift(BUCKET_B, 25);
        assertCapacity(BUCKET_A, 0, 1_000);
        assertCapacity(BUCKET_B, 25, 1_000);
        assertCapacity(BUCKET_C, 40, 1_000);
        assertCapacity(BUCKET_D, 30, 1_000);
        assertThat(rows.get(BUCKET_A).get("committed latest-reference fact"))
                .isEqualTo("absent");
        assertThat(rows.get(BUCKET_B).get("committed latest-reference fact"))
                .isEqualTo("absent");
        assertThat(rows.get(BUCKET_C).get("committed latest-reference fact"))
                .isEqualTo("one 40-byte reference");
        assertThat(rows.get(BUCKET_D).get("committed latest-reference fact"))
                .isEqualTo("one 30-byte reference");
        components = components(capacityStore);
    }

    @Given("each configured-empty capacity page admits at most {int} durable ledger entries, one continuation lookahead, and constant-time reference membership checks with no request notification")
    public void configurePages(int maximumRecords) {
        assertThat(maximumRecords).isEqualTo(2);
        properties = new SystemHealthProperties();
        properties.setCron("*/1 * * * * *");
        properties.setJitter(Duration.ZERO);
        properties.setMaximumRecords(maximumRecords);
        properties.setMaximumCycleDuration(Duration.ofSeconds(5));
        properties.setReadinessRequired(false);
    }

    @When("the first coordinator starts between due instants and one real calendar due runs")
    public void firstDueRuns() throws Exception {
        outcomes.add(runOnePage(components));
    }

    @Then("the first page scans only {string}, matches the first empty bucket, reports one exact zero-versus-25 drift finding for the second, and durably records an opaque cursor")
    public void firstPage(String buckets) throws IOException {
        PageOutcome outcome = outcomes.getFirst();
        assertPage(outcome, buckets, 2, 2, 1, 1, 0,
                true, "RECORD_LIMIT");
        assertThat(outcome.page().findings()).singleElement().satisfies(finding -> {
            assertThat(finding.bucket()).isEqualTo(BUCKET_B);
            assertThat(finding.authoritativeUsedBytes()).isZero();
            assertThat(finding.observedUsedBytes()).isEqualTo(25);
        });
        assertThat(Files.isRegularFile(cursorPath)).isTrue();
        assertOpaqueCursor();
        assertTaskStatus(outcome, true, "INCOMPLETE_WITH_FINDINGS",
                2, 1, true, "RECORD_LIMIT");
    }

    @When("capacity store, reference repository, provider, task adapter, and coordinator reconstruct over the same storage root")
    public void reconstruct() {
        assertThat(outcomes).hasSize(1);
        assertThat(coordinator.isRunning()).isFalse();
        components.repository().close();
        capacityStore = new FileSystemBucketCapacityStore(storageRoot);
        components = components(capacityStore);
        assertCapacity(BUCKET_B, 0, 1_000);
    }

    @Then("the next real due invalidates both prior process identities before comparison, scans no entry, reports {string}, and removes that cursor")
    public void restartInvalidates(String reason) throws Exception {
        PageOutcome outcome = runOnePage(components);
        outcomes.add(outcome);
        assertPage(outcome, "", 0, 0, 0, 0, 0,
                true, reason);
        assertThat(outcome.page().findings()).isEmpty();
        assertThat(Files.exists(cursorPath)).isFalse();
        assertTaskStatus(outcome, false, "INCOMPLETE", 0, 0,
                true, reason);
    }

    @When("the process-local {long}-byte empty-bucket drift is reintroduced without a maintenance signal")
    public void reintroduceDrift(long bytes) {
        assertThat(bytes).isEqualTo(25);
        introduceDrift(BUCKET_B, bytes);
        assertCapacity(BUCKET_B, 25, 1_000);
    }

    @Then("a later independent due safely rescans only {string}, reports the same exact drift, and recreates the cursor")
    public void repeatDrift(String buckets) throws Exception {
        PageOutcome outcome = runOnePage(components);
        outcomes.add(outcome);
        assertPage(outcome, buckets, 2, 2, 1, 1, 0,
                true, "RECORD_LIMIT");
        assertThat(outcome.page().findings()).singleElement().satisfies(finding -> {
            assertThat(finding.bucket()).isEqualTo(BUCKET_B);
            assertThat(finding.authoritativeUsedBytes()).isZero();
            assertThat(finding.observedUsedBytes()).isEqualTo(25);
        });
        assertThat(Files.isRegularFile(cursorPath)).isTrue();
    }

    @When("foreground quota configuration for {string} changes from {long} to {long} without a maintenance signal")
    public void quotaChanges(String bucket, long before, long after) {
        assertThat(bucket).isEqualTo(BUCKET_D);
        assertCapacity(bucket, 30, before);
        capacityStore.configureQuota(bucket, after).block();
        assertCapacity(bucket, 30, after);
    }

    @Then("the next independent due invalidates the configured-capacity generation before comparison, scans no entry, reports {string}, and removes the cursor")
    public void capacityGenerationInvalidates(String reason) throws Exception {
        PageOutcome outcome = runOnePage(components);
        outcomes.add(outcome);
        assertPage(outcome, "", 0, 0, 0, 0, 0,
                true, reason);
        assertThat(Files.exists(cursorPath)).isFalse();
    }

    @Then("a later independent due again scans only {string} and reports the unchanged exact drift")
    public void rescanAfterCapacityMutation(String buckets) throws Exception {
        PageOutcome outcome = runOnePage(components);
        outcomes.add(outcome);
        assertPage(outcome, buckets, 2, 2, 1, 1, 0,
                true, "RECORD_LIMIT");
        assertThat(outcome.page().findings()).singleElement().satisfies(finding -> {
            assertThat(finding.bucket()).isEqualTo(BUCKET_B);
            assertThat(finding.observedUsedBytes()).isEqualTo(25);
        });
    }

    @When("a crash-boundary fixture removes the {long}-byte committed latest reference from {string} after reference deletion and before the process-local capacity commit without a maintenance signal")
    public void removeReferenceAtCrashBoundary(long bytes, String bucket) {
        assertThat(bytes).isEqualTo(30);
        assertThat(bucket).isEqualTo(BUCKET_D);
        S3Object object = components.repository()
                .findByBucketAndKey(ObjectKey.of(BUCKET_D, KEY_D)).block();
        assertThat(object).isNotNull();
        components.repository().delete(object).block();
        assertThat(referencePath(BUCKET_D, KEY_D)).doesNotExist();
        assertCapacity(BUCKET_D, 30, 1_200);
    }

    @Then("the next independent due invalidates the latest-reference generation before comparison, scans no entry, reports {string}, and removes the cursor")
    public void referenceGenerationInvalidates(String reason) throws Exception {
        PageOutcome outcome = runOnePage(components);
        outcomes.add(outcome);
        assertPage(outcome, "", 0, 0, 0, 0, 0,
                true, reason);
        assertThat(Files.exists(cursorPath)).isFalse();
    }

    @When("the process-local drift for {string} is remediated to zero without a maintenance signal")
    public void remediateDrift(String bucket) {
        assertThat(bucket).isEqualTo(BUCKET_B);
        BucketCapacityPort.Reservation replacement = capacityStore.reserve(
                BUCKET_B, "fault/empty-drift.bin", 0, 25).block();
        capacityStore.commit(replacement, 0).block();
        assertCapacity(BUCKET_B, 0, 1_000);
    }

    @Then("the next {int} independent due pages scan {string} followed by {string}, match both earlier configured-empty buckets, skip the still-referenced bucket, report one exact zero-versus-30 drift for the newly empty bucket, complete, and retain no cursor")
    public void finalPages(int count, String firstBuckets, String secondBuckets)
            throws Exception {
        assertThat(count).isEqualTo(2);
        PageOutcome first = runOnePage(components);
        outcomes.add(first);
        assertPage(first, firstBuckets, 2, 2, 2, 0, 0,
                true, "RECORD_LIMIT");
        assertThat(first.page().findings()).isEmpty();

        PageOutcome second = runOnePage(components);
        outcomes.add(second);
        assertPage(second, secondBuckets, 2, 1, 0, 1, 1,
                false, "NONE");
        assertThat(second.page().findings()).singleElement().satisfies(finding -> {
            assertThat(finding.bucket()).isEqualTo(BUCKET_D);
            assertThat(finding.authoritativeUsedBytes()).isZero();
            assertThat(finding.observedUsedBytes()).isEqualTo(30);
        });
        assertThat(Files.exists(cursorPath)).isFalse();
        assertThat(second.provider().currentCursor()).isEmpty();
        assertTaskStatus(second, false, "COMPLETED_WITH_FINDINGS",
                2, 1, false, "NONE");
    }

    @Then("the {int} pages cumulatively scan exactly {int} durable capacity-ledger entries, report exactly {int} drift findings, match {int} configured-empty observations, skip {int} referenced observation, and perform {int} constant-time reference membership checks")
    public void cumulativeEvidence(
            int pages, int scanned, int drifted, int matched,
            int referenced, int membershipChecks) {
        assertThat(outcomes).hasSize(pages);
        assertThat(outcomes.stream().mapToLong(value -> value.page().scanned()).sum())
                .isEqualTo(scanned);
        assertThat(outcomes.stream().mapToLong(value -> value.page().driftedBuckets()).sum())
                .isEqualTo(drifted);
        assertThat(outcomes.stream().mapToLong(value -> value.page().matchedBuckets()).sum())
                .isEqualTo(matched);
        assertThat(outcomes.stream().mapToLong(value -> value.page().referencedBuckets()).sum())
                .isEqualTo(referenced);
        assertThat(outcomes.stream().mapToLong(value -> value.page().referenceEntriesRead()).sum())
                .isEqualTo(membershipChecks);
        assertThat(outcomes.stream().mapToLong(value -> value.page().failed()).sum())
                .isZero();
    }

    @Then("no page reads or retains more than {int} canonical capacity entries including its one-record continuation lookahead or more than one reference entry per scanned bucket")
    public void boundedLookahead(int maximumEntries) {
        assertThat(outcomes.stream().map(value -> value.page().catalogEntriesRead()).toList())
                .containsExactly(3L, 2L, 3L, 2L, 3L, 2L, 3L, 2L);
        outcomes.forEach(outcome -> {
            assertThat(outcome.page().catalogEntriesRead())
                    .isLessThanOrEqualTo(maximumEntries);
            assertThat(outcome.page().referenceEntriesRead())
                    .isLessThanOrEqualTo(outcome.page().scanned());
        });
    }

    @Then("task status exposes only provider availability, cursor presence, aggregate counters, and sanitized outcomes without bucket, object-key, quota, reference, manifest, credential, or filesystem identity")
    public void statusIsSanitized() {
        for (PageOutcome outcome : outcomes) {
            String status = taskStatus(outcome.status()).toString();
            assertThat(status)
                    .contains("providerAvailability=available")
                    .doesNotContain(BUCKET_A, BUCKET_B, BUCKET_C, BUCKET_D,
                            "objects/", "quota", "reference", "manifest")
                    .doesNotContain(storageRoot.toString(),
                            "credential", "signature", "secret");
        }
    }

    @Then("explicit foreground fixture mutations are the only capacity or reference changes while the provider owns no timer, scheduler, thread, queue, subscription, listener, retry, bucket creation, quota mutation, reservation, commit, release, correction, request callback, or readiness transition")
    public void providerArchitecture() throws Exception {
        Path root = reactorRoot();
        String provider = Files.readString(root.resolve(
                "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/LocalConfiguredEmptyBucketCapacityAuditTask.java"));
        String source = Files.readString(root.resolve(
                "storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/port/ConfiguredBucketCapacityAuditSource.java"));
        String capacity = Files.readString(root.resolve(
                "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemBucketCapacityStore.java"));
        String references = Files.readString(root.resolve(
                "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/S3ObjectManifestReferenceStore.java"));
        assertThat(provider)
                .contains("ConfiguredBucketCapacityAuditSource")
                .doesNotContain("BucketCapacityPort", "Schedulers.", ".subscribe(",
                        "Mono.delay", "Flux.interval", "scheduleAtFixedRate",
                        "scheduleWithFixedDelay", "@Scheduled", "retryWhen",
                        "configureQuota(", ".reserve(", ".resize(", ".commit(",
                        ".release(", "createBucket", "correct");
        assertThat(source)
                .doesNotContain("configureQuota", "reserve(", "resize(",
                        "commit(", "release(", "createBucket");
        assertThat(capacity)
                .contains("ConcurrentSkipListMap", "maximumRecords",
                        "AtomicReference")
                .doesNotContain("configuredCapacityAuditPageAfter(String bucket) {\n        synchronized");
        assertThat(references)
                .contains("capacityAuditBucketPresence",
                        "committedBucketReferenceCounts",
                        "committedBucketReferenceCounts.containsKey(bucket)")
                .doesNotContain("currentReferences.ceilingEntry(prefix)",
                        "collectSortedList");
        assertThat(LocalConfiguredEmptyBucketCapacityAuditTask.class
                .getConstructors()).singleElement().satisfies(constructor ->
                        assertThat(constructor.getParameterTypes()).containsExactly(
                                com.example.magrathea.objectstore.reactive.repository.application.BucketCapacityAuditRepository.class,
                                ConfiguredBucketCapacityAuditSource.class,
                                Path.class));
        assertThat(liveThreadNames())
                .noneMatch(name -> name.startsWith("configured-capacity-provider-"));
    }

    private Components components(FileSystemBucketCapacityStore source) {
        var providerFactory = new DefaultListableBeanFactory();
        StorageEngineReactiveS3ObjectRepository repository =
                new StorageEngineReactiveS3ObjectRepository(
                        null, null, storageRoot.toString(),
                        new ReferenceOnlyCapacityPort(), asyncFileExecutor,
                        providerFactory.getBeanProvider(DataBufferFactory.class));
        LocalConfiguredEmptyBucketCapacityAuditTask provider =
                new LocalConfiguredEmptyBucketCapacityAuditTask(
                        repository, source, storageRoot);
        return new Components(repository, provider);
    }

    private PageOutcome runOnePage(Components selected) throws Exception {
        if (coordinator != null) {
            coordinator.close();
        }
        Map<String, BucketCapacityPort.BucketCapacity> capacityBefore =
                capacitySnapshot();
        Map<Path, byte[]> referencesBefore = referenceSnapshot();
        var task = new ConfiguredEmptyBucketCapacityAuditSystemTask(
                selected.provider());
        coordinator = new SystemHealthMaintenanceCoordinator(
                properties, List.of(task), "configured-capacity-proof");
        awaitStartWindow();
        coordinator.start();
        await(() -> cycleCount("cyclesCompleted") == 1, Duration.ofSeconds(3));
        Map<String, Object> status = coordinator.status();
        LocalConfiguredEmptyBucketCapacityAuditTask.ConfiguredCapacityAuditPage page =
                selected.provider().lastPage().orElseThrow();
        coordinator.stop();
        await(SystemHealthConfiguredEmptyCapacitySteps::noCoordinatorThreads,
                Duration.ofSeconds(5));
        assertThat(capacitySnapshot()).isEqualTo(capacityBefore);
        assertReferenceSnapshotsEqual(referenceSnapshot(), referencesBefore);
        return new PageOutcome(selected.provider(), page, status);
    }

    private void introduceDrift(String bucket, long bytes) {
        BucketCapacityPort.Reservation reservation = capacityStore.reserve(
                bucket, "fault/empty-drift.bin", bytes, 0).block();
        capacityStore.commit(reservation, bytes).block();
    }

    private void assertCapacity(String bucket, long used, long quota) {
        BucketCapacityPort.BucketCapacity observation = capacityStore
                .maintenanceSnapshot(bucket).orElseThrow();
        assertThat(observation.usedBytes()).isEqualTo(used);
        assertThat(observation.reservedBytes()).isZero();
        assertThat(observation.quotaBytes()).isEqualTo(quota);
    }

    private Map<String, BucketCapacityPort.BucketCapacity> capacitySnapshot() {
        Map<String, BucketCapacityPort.BucketCapacity> snapshot = new LinkedHashMap<>();
        for (String bucket : List.of(BUCKET_A, BUCKET_B, BUCKET_C, BUCKET_D)) {
            snapshot.put(bucket, capacityStore.maintenanceSnapshot(bucket).orElseThrow());
        }
        return Map.copyOf(snapshot);
    }

    private void writeReference(String bucket, String key, long size)
            throws IOException {
        Path path = referencePath(bucket, key);
        Files.createDirectories(path.getParent());
        Properties properties = new Properties();
        properties.setProperty("reference.schemaVersion", "1");
        properties.setProperty("bucket", bucket);
        properties.setProperty("key", key);
        properties.setProperty("size", Long.toString(size));
        properties.setProperty("manifestId", UUID.nameUUIDFromBytes(
                (bucket + "\u0000" + key).getBytes(StandardCharsets.UTF_8)).toString());
        properties.setProperty("versionId", "configured-capacity-version");
        properties.setProperty("latest", "true");
        properties.setProperty("createdAt", "2026-09-01T00:00:00Z");
        properties.setProperty("userMetadata.count", "0");
        properties.setProperty("objectTags.count", "0");
        try (OutputStream output = Files.newOutputStream(path)) {
            properties.store(output, "configured empty capacity fixture");
        }
    }

    private Path referencePath(String bucket, String key) {
        return storageRoot.resolve("metadata/s3-object-references")
                .resolve(encode(bucket)).resolve(encode(key) + ".properties");
    }

    private Map<Path, byte[]> referenceSnapshot() throws IOException {
        Path root = storageRoot.resolve("metadata/s3-object-references");
        if (!Files.isDirectory(root)) {
            return Map.of();
        }
        Map<Path, byte[]> snapshot = new LinkedHashMap<>();
        try (var paths = Files.walk(root)) {
            for (Path path : paths.filter(Files::isRegularFile).sorted().toList()) {
                snapshot.put(root.relativize(path), Files.readAllBytes(path));
            }
        }
        return snapshot;
    }

    private static void assertReferenceSnapshotsEqual(
            Map<Path, byte[]> actual, Map<Path, byte[]> expected) {
        assertThat(actual.keySet()).isEqualTo(expected.keySet());
        expected.forEach((path, bytes) ->
                assertThat(actual.get(path)).containsExactly(bytes));
    }

    private void assertOpaqueCursor() throws IOException {
        String body = Files.readString(cursorPath);
        assertThat(body)
                .doesNotContain(BUCKET_A, BUCKET_B, BUCKET_C, BUCKET_D,
                        "objects/", storageRoot.toString());
    }

    private static void assertPage(
            PageOutcome outcome,
            String buckets,
            long scanned,
            long auditedEmpty,
            long matched,
            long drifted,
            long referenced,
            boolean incomplete,
            String stopReason) {
        List<String> expected = buckets.isBlank()
                ? List.of() : List.of(buckets.split(","));
        assertThat(outcome.page().inspectedBuckets())
                .containsExactlyElementsOf(expected);
        assertThat(outcome.page().scanned()).isEqualTo(scanned);
        assertThat(outcome.page().auditedEmptyBuckets()).isEqualTo(auditedEmpty);
        assertThat(outcome.page().matchedBuckets()).isEqualTo(matched);
        assertThat(outcome.page().driftedBuckets()).isEqualTo(drifted);
        assertThat(outcome.page().referencedBuckets()).isEqualTo(referenced);
        assertThat(outcome.page().blocked()).isEqualTo(drifted);
        assertThat(outcome.page().failed()).isZero();
        assertThat(outcome.page().referenceEntriesRead()).isEqualTo(scanned);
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
        return (Map<String, Object>) ((Map<String, Object>) status.get("tasks"))
                .get(TASK_ID);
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
        assertThat(System.currentTimeMillis() % 1000L)
                .isLessThanOrEqualTo(150L);
    }

    private static Set<String> liveThreadNames() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(Thread::isAlive)
                .map(Thread::getName)
                .collect(Collectors.toSet());
    }

    private static boolean noCoordinatorThreads() {
        return liveThreadNames().stream().noneMatch(name ->
                name.startsWith("system-health-calendar-configured-capacity-proof-")
                        || name.startsWith("system-health-worker-configured-capacity-proof-"));
    }

    private record Components(
            StorageEngineReactiveS3ObjectRepository repository,
            LocalConfiguredEmptyBucketCapacityAuditTask provider) {
    }

    private record PageOutcome(
            LocalConfiguredEmptyBucketCapacityAuditTask provider,
            LocalConfiguredEmptyBucketCapacityAuditTask.ConfiguredCapacityAuditPage page,
            Map<String, Object> status) {
    }

    private static final class ReferenceOnlyCapacityPort
            implements BucketCapacityPort {
        @Override
        public reactor.core.publisher.Mono<Reservation> reserve(
                String bucket, String objectKey,
                long requestedBytes, long replacedBytes) {
            return reactor.core.publisher.Mono.just(new Reservation(
                    UUID.randomUUID().toString(), bucket, objectKey,
                    requestedBytes, replacedBytes));
        }

        @Override
        public reactor.core.publisher.Mono<BucketCapacity> configureQuota(
                String bucket, long quotaBytes) {
            return reactor.core.publisher.Mono.just(new BucketCapacity(
                    bucket, 0, 0, quotaBytes, 0, 0));
        }

        @Override
        public reactor.core.publisher.Mono<BucketCapacity> capacity(String bucket) {
            return reactor.core.publisher.Mono.just(new BucketCapacity(
                    bucket, 0, 0, -1, 0, 0));
        }

        @Override
        public reactor.core.publisher.Mono<Reservation> resize(
                Reservation reservation, long requestedBytes) {
            return reactor.core.publisher.Mono.just(new Reservation(
                    reservation.id(), reservation.bucket(),
                    reservation.objectKey(), requestedBytes,
                    reservation.replacedBytes()));
        }

        @Override
        public reactor.core.publisher.Mono<BucketCapacity> commit(
                Reservation reservation, long committedBytes) {
            return capacity(reservation.bucket());
        }

        @Override
        public reactor.core.publisher.Mono<Void> release(Reservation reservation) {
            return reactor.core.publisher.Mono.empty();
        }
    }
}
