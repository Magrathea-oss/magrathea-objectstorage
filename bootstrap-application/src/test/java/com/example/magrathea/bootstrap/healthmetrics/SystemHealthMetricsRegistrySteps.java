package com.example.magrathea.bootstrap.healthmetrics;

import com.example.magrathea.bootstrap.MetricsRegistryHealthSystemTask;
import com.example.magrathea.bootstrap.SystemHealthMaintenanceCoordinator;
import com.example.magrathea.bootstrap.SystemHealthProperties;
import com.example.magrathea.storageengine.application.observability.StorageObservabilityRegistrySource;
import com.example.magrathea.storageengine.application.pipeline.StorageEvent;
import com.example.magrathea.storageengine.application.pipeline.StorageEventMeasurements;
import com.example.magrathea.storageengine.application.pipeline.StorageOperation;
import com.example.magrathea.storageengine.infrastructure.observability.MicrometerStorageEventListener;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

public class SystemHealthMetricsRegistrySteps {

    private static final String TASK_ID = MetricsRegistryHealthSystemTask.TASK_ID;
    private static final int TIMER_LIMIT = 256;
    private static final int COUNTER_LIMIT = 256;
    private static final int MANAGED_METER_LIMIT = TIMER_LIMIT + COUNTER_LIMIT + 2;
    private static final Instant EVENT_TIME = Instant.parse("2026-09-01T12:00:00Z");

    private final List<DueOutcome> dueOutcomes = new ArrayList<>();
    private final List<CompletableFuture<Void>> concurrentEvents = new ArrayList<>();

    private SimpleMeterRegistry registry;
    private MicrometerStorageEventListener listener;
    private MetricsRegistryHealthSystemTask task;
    private SystemHealthMaintenanceCoordinator coordinator;
    private SystemHealthProperties properties;
    private ExecutorService callers;
    private String admittedConcurrentStage;
    private long admittedTimerCountBefore;
    private double admittedCounterCountBefore;
    private SimpleMeterRegistry priorRegistry;
    private StorageObservabilityRegistrySource.RegistryObservation priorObservation;
    private int priorMeterCount;
    private boolean allSequentialCompleted;
    private boolean allConcurrentCompleted;

    @After
    public void cleanup() throws InterruptedException {
        if (coordinator != null) {
            coordinator.close();
        }
        if (callers != null) {
            callers.shutdownNow();
            callers.awaitTermination(5, TimeUnit.SECONDS);
        }
        if (registry != null) {
            registry.close();
        }
        if (priorRegistry != null && priorRegistry != registry) {
            priorRegistry.close();
        }
    }

    @Given("validation mode {string} is selected for the metrics-retention slice of requirement {string}")
    public void sequentialValidationMode(String mode, String requirement) {
        assertThat(mode).isEqualTo(
                "real lifecycle coordinator, production Micrometer storage listener, simple meter registry, immutable aggregate registry snapshot, and sanitized atomic task status");
        assertThat(requirement).isEqualTo("REQ-HEALTH-003");
        initializeFreshProcess();
    }

    @Given("the listener admits at most {int} timer identities and {int} counter identities plus one fixed overflow meter for each category")
    public void listenerBounds(int timers, int counters) {
        assertThat(timers).isEqualTo(TIMER_LIMIT)
                .isEqualTo(MicrometerStorageEventListener.MAXIMUM_TIMER_IDENTITIES);
        assertThat(counters).isEqualTo(COUNTER_LIMIT)
                .isEqualTo(MicrometerStorageEventListener.MAXIMUM_COUNTER_IDENTITIES);
        assertFreshObservation(listener.registryObservation());
        assertThat(registry.getMeters()).isEmpty();
        assertThat(task.lastObservation()).isEmpty();
        assertThat(task.invocations()).isZero();
    }

    @When("{int} sequential foreground stage-success events offer one distinct timer identity and one distinct counter identity each before the first calendar due")
    public void recordSequentialEvents(int count) {
        for (int index = 0; index < count; index++) {
            recordEvent(listener, "sequential-stage-" + String.format("%03d", index), index);
        }
        allSequentialCompleted = true;
    }

    @Then("all {int} foreground metric events complete without invoking the health task")
    public void sequentialEventsComplete(int count) {
        assertThat(count).isEqualTo(257);
        assertThat(allSequentialCompleted).isTrue();
        assertThat(task.invocations()).isZero();
        assertThat(task.lastObservation()).isEmpty();
    }

    @Then("exactly {int} timer identities, {int} counter identities, one overflow timer, and one overflow counter remain registered")
    public void exactRetainedMeters(int timers, int counters) {
        StorageObservabilityRegistrySource.RegistryObservation observation =
                listener.registryObservation();
        assertThat(observation.retainedTimerIdentities()).isEqualTo(timers);
        assertThat(observation.retainedCounterIdentities()).isEqualTo(counters);
        assertThat(observation.overflowTimerPresent()).isTrue();
        assertThat(observation.overflowCounterPresent()).isTrue();
        assertThat(observation.retainedManagedMeters()).isEqualTo(MANAGED_METER_LIMIT);
        assertThat(registry.getMeters()).hasSize(MANAGED_METER_LIMIT);
        assertOverflowMetersPresent();
    }

    @Then("exactly {long} identity offers use the fixed overflow meters while every admitted identity remains usable")
    public void exactInitialOverflow(long blocked) {
        assertThat(listener.registryObservation().blockedIdentityOffers())
                .isEqualTo(blocked);
        assertAdmittedIdentity("sequential-stage-000", 1L, 1.0);
    }

    @When("one real independent calendar due observes the metrics registry")
    public void firstDue() throws Exception {
        dueOutcomes.add(runOneDue(listener, "metrics-sequential-first"));
    }

    @Then("the task scans one atomic registry snapshot, reports {long} blocked identity offers and no failure, and removes no meter")
    public void firstDueObservation(long blocked) {
        DueOutcome outcome = dueOutcomes.getFirst();
        assertObservation(outcome, MANAGED_METER_LIMIT, blocked, "COMPLETED_WITH_FINDINGS");
        assertThat(outcome.metersBefore()).isEqualTo(MANAGED_METER_LIMIT);
        assertThat(outcome.metersAfter()).isEqualTo(MANAGED_METER_LIMIT);
        assertThat(registry.getMeters()).hasSize(MANAGED_METER_LIMIT);
    }

    @When("one already-admitted identity records again and {int} unseen identities are offered after that due")
    public void admittedAndUnseenAfterDue(int unseen) {
        Timer admittedTimer = timer("sequential-stage-000");
        Counter admittedCounter = counter("sequential-stage-000");
        long timerBefore = admittedTimer.count();
        double counterBefore = admittedCounter.count();
        long invocationsBefore = dueOutcomes.getFirst().task().invocations();

        recordEvent(listener, "sequential-stage-000", 1_000);
        for (int index = 0; index < unseen; index++) {
            recordEvent(listener, "late-stage-" + String.format("%03d", index), 2_000 + index);
        }

        assertThat(admittedTimer.count()).isEqualTo(timerBefore + 1);
        assertThat(admittedCounter.count()).isEqualTo(counterBefore + 1.0);
        assertThat(dueOutcomes.getFirst().task().invocations())
                .isEqualTo(invocationsBefore);
    }

    @Then("the admitted timer and counter advance, retained managed meters remain exactly {int}, cumulative blocked identity offers become {long}, and no health task runs again")
    public void postDueForegroundEvidence(int retained, long blocked) {
        assertAdmittedIdentity("sequential-stage-000", 2L, 2.0);
        StorageObservabilityRegistrySource.RegistryObservation observation =
                listener.registryObservation();
        assertThat(observation.retainedManagedMeters()).isEqualTo(retained);
        assertThat(observation.blockedIdentityOffers()).isEqualTo(blocked);
        assertThat(registry.getMeters()).hasSize(retained);
        assertThat(dueOutcomes.getFirst().task().invocations()).isEqualTo(1);
    }

    @When("a later independently scheduled due observes the registry")
    public void laterDue() throws Exception {
        dueOutcomes.add(runOneDue(listener, "metrics-sequential-later"));
    }

    @Then("task status reports one scanned source, {long} blocked offers, zero bytes, no cursor, no backlog estimate, no failure, and a sanitized finding outcome")
    public void statusReportsAggregateFinding(long blocked) {
        DueOutcome outcome = dueOutcomes.getLast();
        assertObservation(outcome, MANAGED_METER_LIMIT, blocked, "COMPLETED_WITH_FINDINGS");
        Map<String, Object> status = taskStatus(outcome.status());
        assertThat(status)
                .containsEntry("providerAvailability", "available")
                .containsEntry("cursorSupported", false)
                .containsEntry("cursorPresent", false)
                .containsEntry("backlogEstimate", "not-estimated")
                .containsEntry("executionState", "observed")
                .containsEntry("outcome", "COMPLETED_WITH_FINDINGS")
                .containsEntry("scanned", 1L)
                .containsEntry("inspectedBytes", 0L)
                .containsEntry("blocked", blocked)
                .containsEntry("failed", 0L)
                .containsEntry("incomplete", false)
                .containsEntry("lastFailureCategory", "NONE")
                .containsEntry("exhaustedBudget", "NONE");
    }

    @Then("status exposes no metric name, tag, stage, correlation id, request id, bucket, object key, manifest, credential, exporter endpoint, or secret")
    public void statusIsSanitized() {
        for (DueOutcome outcome : dueOutcomes) {
            String rendered = taskStatus(outcome.status()).toString();
            assertThat(rendered)
                    .doesNotContain("magrathea.storage.pipeline", "operation=", "stage=",
                            "sequential-stage", "late-stage", "corr-", "request.id",
                            "bucket", "object", "manifest", "credential", "exporter",
                            "endpoint", "secret");
        }
    }

    @Then("neither metric events nor status reads enqueue, wake, retry, or wait for maintenance")
    public void eventsAndStatusReadsDoNotSignalMaintenance() {
        for (DueOutcome outcome : dueOutcomes) {
            long invocations = outcome.task().invocations();
            for (int count = 0; count < 100; count++) {
                outcome.coordinator().status();
            }
            assertThat(outcome.task().invocations()).isEqualTo(invocations);
        }
    }

    @Given("validation mode {string} is selected for the concurrent metrics-retention slice of requirement {string}")
    public void concurrentValidationMode(String mode, String requirement) {
        assertThat(mode).isEqualTo(
                "production Micrometer listener, 16 concurrent callers, real lifecycle coordinator, process reconstruction, and sanitized atomic task status");
        assertThat(requirement).isEqualTo("REQ-HEALTH-003");
    }

    @Given("a fresh process-local listener and meter registry have no retained storage metric identity")
    public void freshConcurrentProcess() {
        initializeFreshProcess();
        assertFreshObservation(listener.registryObservation());
    }

    @When("{int} distinct stage-success events are concurrently recorded through {int} foreground callers")
    public void concurrentEvents(int eventCount, int callerCount) {
        callers = Executors.newFixedThreadPool(callerCount, runnable -> {
            Thread thread = new Thread(runnable, "metrics-foreground-caller");
            thread.setDaemon(false);
            return thread;
        });
        for (int index = 0; index < eventCount; index++) {
            int eventIndex = index;
            concurrentEvents.add(CompletableFuture.runAsync(
                    () -> recordEvent(listener,
                            "concurrent-stage-" + String.format("%03d", eventIndex),
                            eventIndex), callers));
        }
        CompletableFuture.allOf(concurrentEvents.toArray(CompletableFuture[]::new))
                .orTimeout(10, TimeUnit.SECONDS)
                .join();
        callers.shutdown();
        try {
            assertThat(callers.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
        allConcurrentCompleted = true;
    }

    @Then("all {int} events complete without error or maintenance invocation")
    public void concurrentEventsComplete(int eventCount) {
        assertThat(concurrentEvents).hasSize(eventCount);
        assertThat(allConcurrentCompleted).isTrue();
        assertThat(concurrentEvents).allSatisfy(future -> {
            assertThat(future.isDone()).isTrue();
            assertThat(future.isCompletedExceptionally()).isFalse();
        });
        assertThat(task.invocations()).isZero();
    }

    @Then("retained timer and counter identities never exceed {int} each, exactly two fixed overflow meters exist, and exactly {long} identity offers are blocked")
    public void concurrentBounds(int maximumEach, long blocked) {
        StorageObservabilityRegistrySource.RegistryObservation observation =
                listener.registryObservation();
        assertThat(observation.retainedTimerIdentities()).isEqualTo(maximumEach);
        assertThat(observation.retainedCounterIdentities()).isEqualTo(maximumEach);
        assertThat(observation.maximumTimerIdentities()).isEqualTo(maximumEach);
        assertThat(observation.maximumCounterIdentities()).isEqualTo(maximumEach);
        assertThat(observation.overflowMeterCount()).isEqualTo(2);
        assertThat(observation.blockedIdentityOffers()).isEqualTo(blocked);
        assertThat(observation.retainedManagedMeters()).isEqualTo(MANAGED_METER_LIMIT);
        assertThat(registry.getMeters()).hasSize(MANAGED_METER_LIMIT);
    }

    @Then("an already-admitted identity still records its next timer sample and counter increment after saturation")
    public void concurrentAdmittedIdentityRemainsUsable() {
        admittedConcurrentStage = registry.getMeters().stream()
                .map(Meter::getId)
                .filter(id -> MicrometerStorageEventListener.STAGE_DURATION.equals(id.getName()))
                .map(id -> id.getTag("stage"))
                .filter(stage -> stage != null && !"identity-overflow".equals(stage))
                .findFirst()
                .orElseThrow();
        Timer admittedTimer = timer(admittedConcurrentStage);
        Counter admittedCounter = counter(admittedConcurrentStage);
        admittedTimerCountBefore = admittedTimer.count();
        admittedCounterCountBefore = admittedCounter.count();
        long blockedBefore = listener.registryObservation().blockedIdentityOffers();

        recordEvent(listener, admittedConcurrentStage, 10_000);

        assertThat(admittedTimer.count()).isEqualTo(admittedTimerCountBefore + 1);
        assertThat(admittedCounter.count()).isEqualTo(admittedCounterCountBefore + 1.0);
        assertThat(listener.registryObservation().blockedIdentityOffers())
                .isEqualTo(blockedBefore);
    }

    @When("task adapter and coordinator reconstruct around that unchanged listener and one real due runs")
    public void reconstructTaskAroundListener() throws Exception {
        dueOutcomes.add(runOneDue(listener, "metrics-concurrent-retained"));
    }

    @Then("one aggregate source is observed with {long} blocked offers and no registry enumeration, eviction, clearing, closure, or exporter call")
    public void aggregateSourceOnly(long blocked) throws IOException {
        DueOutcome outcome = dueOutcomes.getLast();
        assertObservation(outcome, MANAGED_METER_LIMIT, blocked, "COMPLETED_WITH_FINDINGS");
        Path root = reactorRoot();
        String taskSource = Files.readString(root.resolve(
                "bootstrap-application/src/main/java/com/example/magrathea/bootstrap/MetricsRegistryHealthSystemTask.java"));
        assertThat(taskSource)
                .contains("source.registryObservation()")
                .doesNotContain("getMeters(", ".clear(", ".remove(", ".close(",
                        "export(", "exporter.", "MeterRegistry", "Schedulers.", "ExecutorService",
                        "ThreadPoolExecutor", ".subscribe(", "Mono.delay", "Flux.interval",
                        "@Scheduled", "retryWhen");
    }

    @When("a fresh listener, meter registry, task adapter, and coordinator represent a new process with no telemetry replay")
    public void freshProcessWithoutReplay() throws Exception {
        priorRegistry = registry;
        priorObservation = listener.registryObservation();
        priorMeterCount = registry.getMeters().size();
        registry = null;
        listener = null;
        task = null;
        initializeFreshProcess();
        dueOutcomes.add(runOneDue(listener, "metrics-concurrent-fresh"));
    }

    @Then("its next independent due truthfully reports zero retained identities and zero blocked offers without a cursor or fabricated prior-process backlog")
    public void freshProcessStatus() {
        DueOutcome outcome = dueOutcomes.getLast();
        assertObservation(outcome, 0, 0, "COMPLETED");
        assertFreshObservation(outcome.observation());
        Map<String, Object> status = taskStatus(outcome.status());
        assertThat(status)
                .containsEntry("cursorSupported", false)
                .containsEntry("cursorPresent", false)
                .containsEntry("backlogEstimate", "not-estimated")
                .containsEntry("scanned", 1L)
                .containsEntry("blocked", 0L)
                .containsEntry("failed", 0L)
                .containsEntry("outcome", "COMPLETED");
    }

    @Then("the prior registry remains unchanged and no provider-owned timer, scheduler, executor, thread, queue, listener, subscription, retry, retention deletion, request callback, or readiness transition exists")
    public void priorRegistryAndArchitecture() throws IOException {
        assertThat(priorRegistry.getMeters()).hasSize(priorMeterCount);
        assertThat(priorObservation.retainedManagedMeters())
                .isEqualTo(MANAGED_METER_LIMIT);
        assertThat(liveThreadNames())
                .noneMatch(name -> name.startsWith("metrics-foreground-caller")
                        || name.startsWith("metrics-registry-health-"));
        Path root = reactorRoot();
        String listenerSource = Files.readString(root.resolve(
                "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/observability/MicrometerStorageEventListener.java"));
        String taskSource = Files.readString(root.resolve(
                "bootstrap-application/src/main/java/com/example/magrathea/bootstrap/MetricsRegistryHealthSystemTask.java"));
        assertThat(listenerSource)
                .doesNotContain("registry.remove(", "registry.clear(", "registry.close(",
                        "Schedulers.", "ExecutorService", "ThreadPoolExecutor",
                        ".subscribe(", "Mono.delay", "Flux.interval", "@Scheduled",
                        "retryWhen");
        assertThat(taskSource)
                .doesNotContain("Schedulers.", "ExecutorService", "ThreadPoolExecutor",
                        ".subscribe(", "Mono.delay", "Flux.interval", "@Scheduled",
                        "retryWhen", "MeterRegistry", "getMeters(", ".clear(",
                        ".remove(", ".close(");
    }

    private void initializeFreshProcess() {
        if (registry != null) {
            throw new IllegalStateException("metrics process is already initialized");
        }
        registry = new SimpleMeterRegistry();
        listener = new MicrometerStorageEventListener(registry);
        task = new MetricsRegistryHealthSystemTask(listener);
        properties = new SystemHealthProperties();
        properties.setCron("*/1 * * * * *");
        properties.setJitter(Duration.ZERO);
        properties.setMaximumRecords(1);
        properties.setMaximumCycleDuration(Duration.ofSeconds(5));
        properties.setReadinessRequired(false);
    }

    private DueOutcome runOneDue(
            MicrometerStorageEventListener source,
            String identity) throws Exception {
        if (coordinator != null) {
            coordinator.close();
        }
        MetricsRegistryHealthSystemTask dueTask =
                new MetricsRegistryHealthSystemTask(source);
        coordinator = new SystemHealthMaintenanceCoordinator(
                properties, List.of(dueTask), identity);
        int metersBefore = registryFor(source).getMeters().size();
        assertThat(dueTask.lastObservation()).isEmpty();
        assertThat(dueTask.invocations()).isZero();
        awaitStartWindow();
        coordinator.start();
        await(() -> cycleCount(coordinator, "cyclesCompleted")
                        + cycleCount(coordinator, "cyclesFailed") == 1,
                Duration.ofSeconds(3));
        Map<String, Object> status = coordinator.status();
        StorageObservabilityRegistrySource.RegistryObservation observation =
                dueTask.lastObservation().orElseThrow();
        int metersAfter = registryFor(source).getMeters().size();
        coordinator.stop();
        await(() -> noCoordinatorThreads(identity), Duration.ofSeconds(5));
        DueOutcome outcome = new DueOutcome(
                dueTask, coordinator, observation, status, metersBefore, metersAfter);
        task = dueTask;
        return outcome;
    }

    private SimpleMeterRegistry registryFor(MicrometerStorageEventListener source) {
        if (source == listener) {
            return registry;
        }
        throw new IllegalArgumentException("unknown metrics source");
    }

    private static void recordEvent(
            MicrometerStorageEventListener target,
            String stage,
            int sequence) {
        target.onEvent(new StorageEvent.StageSucceeded(
                StorageOperation.WRITE,
                "corr-" + sequence,
                stage,
                Optional.of("metrics-private-bucket"),
                Optional.of("metrics/private-key-" + sequence),
                Optional.of("manifest-" + sequence),
                EVENT_TIME.plusMillis(sequence),
                Duration.ofMillis(1),
                StorageEventMeasurements.manifestStage(1))).block(Duration.ofSeconds(2));
    }

    private void assertObservation(
            DueOutcome outcome,
            int retainedMeters,
            long blocked,
            String expectedOutcome) {
        StorageObservabilityRegistrySource.RegistryObservation observation =
                outcome.observation();
        assertThat(observation.retainedManagedMeters()).isEqualTo(retainedMeters);
        assertThat(observation.blockedIdentityOffers()).isEqualTo(blocked);
        assertThat(outcome.task().invocations()).isEqualTo(1);
        Map<String, Object> taskStatus = taskStatus(outcome.status());
        assertThat(taskStatus)
                .containsEntry("outcome", expectedOutcome)
                .containsEntry("scanned", 1L)
                .containsEntry("blocked", blocked)
                .containsEntry("failed", 0L)
                .containsEntry("inspectedBytes", 0L)
                .containsEntry("incomplete", false)
                .containsEntry("lastFailureCategory", "NONE")
                .containsEntry("exhaustedBudget", "NONE");
    }

    private static void assertFreshObservation(
            StorageObservabilityRegistrySource.RegistryObservation observation) {
        assertThat(observation.sourceId()).isEqualTo("storage-pipeline-metrics");
        assertThat(observation.retainedTimerIdentities()).isZero();
        assertThat(observation.retainedCounterIdentities()).isZero();
        assertThat(observation.maximumTimerIdentities()).isEqualTo(TIMER_LIMIT);
        assertThat(observation.maximumCounterIdentities()).isEqualTo(COUNTER_LIMIT);
        assertThat(observation.overflowTimerPresent()).isFalse();
        assertThat(observation.overflowCounterPresent()).isFalse();
        assertThat(observation.blockedIdentityOffers()).isZero();
        assertThat(observation.retainedManagedMeters()).isZero();
    }

    private void assertOverflowMetersPresent() {
        assertThat(registry.find(MicrometerStorageEventListener.IDENTITY_OVERFLOW_DURATION)
                .tags("operation", "overflow", "stage", "identity-overflow",
                        "backend", "filesystem", "outcome", "overflow")
                .timer()).isNotNull();
        assertThat(registry.find(MicrometerStorageEventListener.IDENTITY_OVERFLOW)
                .tags("source", "storage-pipeline-metrics", "category", "counter")
                .counter()).isNotNull();
    }

    private void assertAdmittedIdentity(
            String stage,
            long expectedTimerCount,
            double expectedCounterCount) {
        assertThat(timer(stage).count()).isEqualTo(expectedTimerCount);
        assertThat(counter(stage).count()).isEqualTo(expectedCounterCount);
    }

    private Timer timer(String stage) {
        return registry.find(MicrometerStorageEventListener.STAGE_DURATION)
                .tags("operation", "put-object", "stage", stage,
                        "backend", "filesystem", "outcome", "success")
                .timer();
    }

    private Counter counter(String stage) {
        return registry.find(MicrometerStorageEventListener.MANIFESTS)
                .tags("operation", "put-object", "stage", stage,
                        "backend", "filesystem", "outcome", "success")
                .counter();
    }

    private static long cycleCount(
            SystemHealthMaintenanceCoordinator candidate,
            String field) {
        return ((Number) candidate.status().get(field)).longValue();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> taskStatus(Map<String, Object> status) {
        return (Map<String, Object>) ((Map<String, Object>) status.get("tasks"))
                .get(TASK_ID);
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

    private static boolean noCoordinatorThreads(String identity) {
        return liveThreadNames().stream().noneMatch(name ->
                name.startsWith("system-health-calendar-" + identity + "-")
                        || name.startsWith("system-health-worker-" + identity + "-"));
    }

    private static Path reactorRoot() {
        return Path.of(System.getProperty(
                "maven.multiModuleProjectDirectory", ".."))
                .toAbsolutePath().normalize();
    }

    private record DueOutcome(
            MetricsRegistryHealthSystemTask task,
            SystemHealthMaintenanceCoordinator coordinator,
            StorageObservabilityRegistrySource.RegistryObservation observation,
            Map<String, Object> status,
            int metersBefore,
            int metersAfter) {
    }
}
