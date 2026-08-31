package com.example.magrathea.bootstrap.healthdevice;

import com.example.magrathea.bootstrap.StorageDeviceHealthSystemTask;
import com.example.magrathea.bootstrap.SystemHealthMaintenanceCoordinator;
import com.example.magrathea.bootstrap.SystemHealthProperties;
import com.example.magrathea.bootstrap.SystemHealthTask;
import com.example.magrathea.storageengine.domain.valueobject.DeviceHealth;
import com.example.magrathea.storageengine.domain.valueobject.StorageDevice;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemStorageDeviceHealthTask;
import com.example.magrathea.storageengine.infrastructure.yaml.YamlStorageDeviceCatalog;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

public class SystemHealthDeviceDiscoverySteps {

    private static final String TASK_ID = "local-storage-device-health";

    private final List<ProcessOutcome> outcomes = new ArrayList<>();
    private final Map<String, DeviceHealth> expectedHealth = new LinkedHashMap<>();
    private Path fixtureRoot;
    private Path catalogRoot;
    private Path storageRoot;
    private Path cursorPath;
    private SystemHealthProperties properties;
    private SystemHealthMaintenanceCoordinator coordinator;

    @After
    public void cleanup() throws IOException {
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

    @Given("validation mode {string} is selected for the device-health slice of requirement {string}")
    public void validationModeSelected(String mode, String requirement) {
        assertThat(mode).isEqualTo(
                "real lifecycle coordinator, filesystem YAML catalog, durable cursor, component restart boundary, and sanitized atomic status");
        assertThat(requirement).isEqualTo("REQ-HEALTH-003");
    }

    @Given("filesystem-backed YAML catalog {string} declares:")
    public void yamlCatalogDeclares(String documentedCatalog, DataTable table) throws IOException {
        assertThat(documentedCatalog).isEqualTo("target/health-device-catalog/catalog");
        fixtureRoot = Files.createTempDirectory("req-health-003-device-");
        catalogRoot = fixtureRoot.resolve("target/health-device-catalog/catalog");
        storageRoot = fixtureRoot.resolve("target/health-device-catalog/storage-root");
        cursorPath = storageRoot.resolve("metadata/system-health/storage-device-health.cursor");
        Files.createDirectories(catalogRoot);
        Files.createDirectories(storageRoot);

        for (Map<String, String> row : table.asMaps()) {
            String id = row.get("device id");
            String relative = row.get(
                    "storage path relative to target/health-device-catalog/storage-root");
            DeviceHealth health = DeviceHealth.valueOf(row.get("configured health"));
            String fact = row.get("authoritative filesystem fact");
            Path path = storageRoot.resolve(relative);
            if ("readable directory".equals(fact)) {
                Files.createDirectories(path);
                assertThat(Files.isReadable(path)).isTrue();
            } else {
                assertThat(fact).isEqualTo("absent");
                assertThat(Files.exists(path)).isFalse();
            }
            expectedHealth.put(id, health);
            Files.writeString(catalogRoot.resolve(id + ".yaml"), """
                    deviceId: %s
                    storagePath: %s
                    totalCapacityBytes: 1048576
                    availableCapacityBytes: 1048576
                    health: %s
                    failureDomain: DISK
                    """.formatted(id, yamlString(path), health));
        }
        assertCatalogAuthorityUnchanged();
    }

    @Given("each device-health page admits at most {int} records with no foreground pressure and no request notification")
    public void configurePage(int maximumRecords) {
        assertThat(maximumRecords).isEqualTo(2);
        properties = new SystemHealthProperties();
        properties.setCron("*/1 * * * * *");
        properties.setJitter(Duration.ZERO);
        properties.setMaximumRecords(maximumRecords);
        properties.setMaximumCycleDuration(Duration.ofSeconds(5));
        properties.setReadinessRequired(false);
    }

    @When("the first coordinator starts between due instants and one real calendar due runs")
    public void firstCalendarPageRuns() throws Exception {
        outcomes.add(runOneReconstructedProcess());
    }

    @Then("its first device-health page scans {string}, reports {int} blocked device and no failure, stops at {string}, and durably records cursor {string}")
    public void firstPageIsBounded(
            String ids, int blocked, String stopReason, String cursor) throws IOException {
        assertPage(outcomes.getFirst(), ids, 2, blocked, true, stopReason);
        assertThat(Files.isRegularFile(cursorPath)).isTrue();
        assertThat(outcomes.getFirst().provider().currentCursor()).contains(cursor);
        assertThat(Files.readString(cursorPath))
                .isNotBlank()
                .doesNotContain(storageRoot.toString(), "devices/alpha", "devices/bravo");
    }

    @When("that coordinator stops, the cursor is lost, and fresh production components reconstruct from the same YAML catalog and storage root")
    public void loseCursorAndReconstruct() throws Exception {
        assertThat(coordinator.isRunning()).isFalse();
        Files.delete(cursorPath);
        assertThat(Files.exists(cursorPath)).isFalse();
        outcomes.add(runOneReconstructedProcess());
    }

    @Then("the next real calendar due safely repeats only {string} with the same bounded result and no catalog or filesystem mutation")
    public void lostCursorRepeatsBoundedPage(String ids) throws IOException {
        assertPage(outcomes.get(1), ids, 2, 1, true, "RECORD_LIMIT");
        assertThat(outcomes.get(1).provider().currentCursor()).contains("device-b");
        assertCatalogAuthorityUnchanged();
    }

    @When("those components stop and reconstruct again with their second cursor intact")
    public void reconstructWithCursor() throws Exception {
        assertThat(coordinator.isRunning()).isFalse();
        assertThat(Files.isRegularFile(cursorPath)).isTrue();
        outcomes.add(runOneReconstructedProcess());
    }

    @Then("the next independent real calendar due scans only {string}, reports {int} blocked device and no failure, completes the catalog page, and removes the cursor")
    public void finalPageCompletes(String ids, int blocked) throws IOException {
        assertPage(outcomes.get(2), ids, 1, blocked, false, "NONE");
        assertThat(outcomes.get(2).provider().currentCursor()).isEmpty();
        assertThat(Files.exists(cursorPath)).isFalse();
        assertCatalogAuthorityUnchanged();
    }

    @Then("the three pages cumulatively scan exactly {int} records while the configured health values and readable or absent filesystem facts remain unchanged")
    public void cumulativeReadOnlyEvidence(int records) throws IOException {
        assertThat(outcomes).hasSize(3);
        assertThat(outcomes.stream().mapToLong(outcome -> outcome.page().scanned()).sum())
                .isEqualTo(records);
        assertThat(outcomes.stream().mapToLong(outcome -> outcome.page().blocked()).sum())
                .isEqualTo(3);
        assertThat(outcomes.stream().mapToLong(outcome -> outcome.page().failed()).sum())
                .isZero();
        assertCatalogAuthorityUnchanged();
    }

    @Then("no page reads more than {int} canonical catalog entries including its one-record continuation lookahead")
    public void catalogLookaheadIsBounded(int maximumEntries) {
        List<Long> reads = outcomes.stream()
                .map(outcome -> outcome.page().catalogEntriesRead())
                .toList();
        assertThat(reads).containsExactly(3L, 3L, 1L)
                .allSatisfy(entries -> assertThat(entries)
                        .isLessThanOrEqualTo((long) maximumEntries));
    }

    @Then("task status exposes provider availability, cursor presence, aggregate counters, and a sanitized outcome without a device identifier or filesystem path")
    public void statusIsSanitized() {
        assertTaskStatus(outcomes.get(0), true, 2, 1, "INCOMPLETE_WITH_FINDINGS", true);
        assertTaskStatus(outcomes.get(1), true, 2, 1, "INCOMPLETE_WITH_FINDINGS", true);
        assertTaskStatus(outcomes.get(2), false, 1, 1, "COMPLETED_WITH_FINDINGS", false);
        for (ProcessOutcome outcome : outcomes) {
            String status = taskStatus(outcome.status()).toString();
            assertThat(status)
                    .doesNotContain("device-a", "device-b", "device-c")
                    .doesNotContain(storageRoot.toString())
                    .doesNotContain("devices/alpha", "devices/bravo", "devices/missing");
        }
    }

    @Then("no inspection creates a configured device storage path, changes device eligibility, infers a policy transition, or owns a timer, scheduler, subscription, or retry")
    public void providerOwnsNoAuthorityOrExecutionResource() throws IOException {
        assertCatalogAuthorityUnchanged();
        assertThat(Files.exists(storageRoot.resolve("devices/missing"))).isFalse();
        assertThat(liveThreadNames())
                .noneMatch(name -> name.startsWith("storage-device-health-"));

        Path root = Path.of(System.getProperty(
                "maven.multiModuleProjectDirectory", "..")).toAbsolutePath().normalize();
        String providerSource = Files.readString(root.resolve(
                "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemStorageDeviceHealthTask.java"));
        assertThat(providerSource)
                .doesNotContain("Schedulers.", ".subscribe(", "Mono.delay", "Flux.interval",
                        "scheduleAtFixedRate", "scheduleWithFixedDelay", "@Scheduled", "retryWhen");
    }

    private ProcessOutcome runOneReconstructedProcess() throws Exception {
        if (coordinator != null) {
            coordinator.close();
        }
        YamlStorageDeviceCatalog catalog = new YamlStorageDeviceCatalog(catalogRoot);
        FileSystemStorageDeviceHealthTask provider =
                new FileSystemStorageDeviceHealthTask(catalog, storageRoot);
        SystemHealthTask task = new StorageDeviceHealthSystemTask(provider);
        coordinator = new SystemHealthMaintenanceCoordinator(
                properties, List.of(task), "device-health-proof");
        awaitStartWindow();
        coordinator.start();
        await(() -> cycleCount("cyclesCompleted") == 1, Duration.ofSeconds(3));
        Map<String, Object> status = coordinator.status();
        FileSystemStorageDeviceHealthTask.DeviceHealthPage page =
                provider.lastPage().orElseThrow();
        coordinator.stop();
        await(() -> noCoordinatorThreads(), Duration.ofSeconds(5));
        return new ProcessOutcome(provider, page, status);
    }

    private void assertPage(
            ProcessOutcome outcome,
            String commaSeparatedIds,
            long scanned,
            long blocked,
            boolean incomplete,
            String stopReason) {
        assertThat(outcome.page().inspectedDeviceIds())
                .containsExactly(commaSeparatedIds.split(","));
        assertThat(outcome.page().scanned()).isEqualTo(scanned);
        assertThat(outcome.page().blocked()).isEqualTo(blocked);
        assertThat(outcome.page().failed()).isZero();
        assertThat(outcome.page().incomplete()).isEqualTo(incomplete);
        assertThat(outcome.page().stopReason()).isEqualTo(stopReason);
    }

    private void assertTaskStatus(
            ProcessOutcome outcome,
            boolean cursorPresent,
            long scanned,
            long blocked,
            String taskOutcome,
            boolean incomplete) {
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
                .containsEntry("exhaustedBudget", incomplete ? "RECORD_LIMIT" : "NONE");
    }

    private void assertCatalogAuthorityUnchanged() throws IOException {
        YamlStorageDeviceCatalog catalog = new YamlStorageDeviceCatalog(catalogRoot);
        Map<String, DeviceHealth> actual = catalog.findAll()
                .collectMap(device -> device.id().value(), StorageDevice::health)
                .block(Duration.ofSeconds(1));
        assertThat(actual).containsExactlyInAnyOrderEntriesOf(expectedHealth);
        assertThat(Files.isDirectory(storageRoot.resolve("devices/alpha"))).isTrue();
        assertThat(Files.isDirectory(storageRoot.resolve("devices/bravo"))).isTrue();
        assertThat(Files.exists(storageRoot.resolve("devices/missing"))).isFalse();
    }

    private long cycleCount(String field) {
        return ((Number) coordinator.status().get(field)).longValue();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> taskStatus(Map<String, Object> status) {
        return (Map<String, Object>) ((Map<String, Object>) status.get("tasks")).get(TASK_ID);
    }

    private static String yamlString(Path path) {
        return "\"" + path.toAbsolutePath().normalize().toString()
                .replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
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
                name.startsWith("system-health-calendar-device-health-proof-")
                        || name.startsWith("system-health-worker-device-health-proof-"));
    }

    private record ProcessOutcome(
            FileSystemStorageDeviceHealthTask provider,
            FileSystemStorageDeviceHealthTask.DeviceHealthPage page,
            Map<String, Object> status) {
    }
}
