package com.example.magrathea.bootstrap.healthspanrecorder;

import com.example.magrathea.bootstrap.SpanRecorderHealthConfiguration;
import com.example.magrathea.bootstrap.SpanRecorderHealthSystemTask;
import com.example.magrathea.bootstrap.SystemHealthMaintenanceCoordinator;
import com.example.magrathea.bootstrap.SystemHealthProperties;
import com.example.magrathea.storageengine.application.observability.StorageSpan;
import com.example.magrathea.storageengine.application.observability.StorageSpanRecorder;
import com.example.magrathea.storageengine.application.observability.StorageSpanRecorderRetentionSource;
import com.example.magrathea.storageengine.application.pipeline.StorageEvent;
import com.example.magrathea.storageengine.application.pipeline.StorageEventListener;
import com.example.magrathea.storageengine.application.pipeline.StorageOperation;
import com.example.magrathea.storageengine.infrastructure.observability.InMemoryStorageSpanRecorder;
import com.example.magrathea.storageengine.infrastructure.observability.StorageTracingEventListener;
import com.example.magrathea.storageengine.infrastructure.observability.config.StorageEngineObservabilityConfig;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

public class SystemHealthSpanRecorderSteps {

    private static final String TASK_ID = SpanRecorderHealthSystemTask.TASK_ID;
    private static final int RETENTION_LIMIT = 256;
    private static final Instant EVENT_TIME = Instant.parse("2026-09-01T16:00:00Z");

    private final List<DueOutcome> dueOutcomes = new ArrayList<>();

    private InMemoryStorageSpanRecorder recorder;
    private StorageSpanRecorderRetentionSource source;
    private StorageTracingEventListener listener;
    private SpanRecorderHealthSystemTask task;
    private SystemHealthMaintenanceCoordinator coordinator;
    private SystemHealthProperties properties;
    private StorageSpan firstRetained;
    private InMemoryStorageSpanRecorder priorRecorder;
    private StorageSpanRecorderRetentionSource.RetentionObservation priorObservation;
    private List<StorageSpan> priorSpans;
    private boolean sequentialEventsCompleted;
    private boolean concurrentEventsCompleted;
    private boolean absentProviderVerified;

    @After
    public void cleanup() {
        if (coordinator != null) {
            coordinator.close();
        }
    }

    @Given("validation mode {string} is selected for the span-recorder slice of requirement {string}")
    public void sequentialValidationMode(String mode, String requirement) {
        assertThat(mode).isEqualTo(
                "production storage tracing listener, explicitly configured in-memory recorder, real lifecycle coordinator, separate immutable count-only source, and sanitized atomic task status");
        assertThat(requirement).isEqualTo("REQ-HEALTH-003");
        initializeFreshProcess();
    }

    @Given("property {string} is {string} for the optional recorder while missing or false keeps it unavailable")
    public void optionalRecorderProperty(String property, String value) {
        assertThat(property).isEqualTo(
                "storage.observability.in-memory-span-recorder.enabled");
        assertThat(value).isEqualTo("true");
    }

    @Given("the recorder admits at most {int} completed safe span records while the health task receives neither recorder nor span object")
    public void recorderBoundAndTaskBoundary(int maximum) throws IOException {
        assertThat(maximum).isEqualTo(RETENTION_LIMIT)
                .isEqualTo(InMemoryStorageSpanRecorder.MAXIMUM_RETAINED_SPANS);
        assertFreshObservation(source.retentionObservation());
        assertThat(source).isNotSameAs(recorder)
                .isNotInstanceOf(StorageSpanRecorder.class)
                .isNotInstanceOf(InMemoryStorageSpanRecorder.class);
        assertThat(task.lastObservation()).isEmpty();
        assertThat(task.invocations()).isZero();
        assertThat(Arrays.stream(task.getClass().getDeclaredFields())
                .map(Field::getType))
                .noneMatch(type -> type == StorageSpan.class
                        || type == StorageSpanRecorder.class
                        || type == InMemoryStorageSpanRecorder.class
                        || List.class.isAssignableFrom(type));

        Path root = reactorRoot();
        String taskSource = Files.readString(root.resolve(
                "bootstrap-application/src/main/java/com/example/magrathea/bootstrap/SpanRecorderHealthSystemTask.java"));
        assertThat(taskSource)
                .contains("source.retentionObservation()")
                .doesNotContain("StorageSpan;", "StorageSpanRecorder;",
                        "InMemoryStorageSpanRecorder", ".spans(", ".clear(",
                        ".remove(", ".export(");

        configuredContextRunner()
                .withPropertyValues(
                        "storage.observability.in-memory-span-recorder.enabled=true")
                .run(context -> {
                    assertThat(context).hasSingleBean(InMemoryStorageSpanRecorder.class);
                    assertThat(context).hasSingleBean(SpanRecorderHealthSystemTask.class);
                    assertThat(context.getBean("storageTracingEventListener"))
                            .isInstanceOf(StorageTracingEventListener.class);
                });
    }

    @When("{int} distinct foreground terminal stage-success events are recorded sequentially before the first calendar due")
    public void sequentialEvents(int count) {
        for (int index = 0; index < count; index++) {
            recordTerminal(listener, index);
        }
        firstRetained = recorder.spans().getFirst();
        sequentialEventsCompleted = true;
    }

    @Then("all {int} foreground trace events complete without invoking the health task")
    public void sequentialEventsComplete(int count) {
        assertThat(count).isEqualTo(257);
        assertThat(sequentialEventsCompleted).isTrue();
        assertThat(task.invocations()).isZero();
        assertThat(task.lastObservation()).isEmpty();
    }

    @Then("exactly {int} span records remain retained, one retention offer is blocked, the first admitted record is unchanged, and the blocked record is absent")
    public void sequentialSaturation(int retained) {
        var observation = source.retentionObservation();
        assertThat(observation.retainedSpanRecords()).isEqualTo(retained);
        assertThat(observation.maximumRetainedSpanRecords()).isEqualTo(RETENTION_LIMIT);
        assertThat(observation.blockedSpanRecordOffers()).isEqualTo(1);
        assertThat(observation.generation()).isEqualTo(257);
        assertThat(recorder.spans()).hasSize(retained);
        assertThat(recorder.spans().getFirst()).isEqualTo(firstRetained);
        assertThat(retainedCorrelations()).doesNotContain(correlation(256));
    }

    @When("{int} further distinct terminal stage-success events are recorded")
    public void furtherEvents(int count) {
        for (int index = 257; index < 257 + count; index++) {
            recordTerminal(listener, index);
        }
    }

    @Then("retained records remain exactly {int} without eviction or overwrite, the first admitted record is unchanged, and blocked offers total {long}")
    public void laterOffersDoNotEvict(int retained, long blocked) {
        var observation = source.retentionObservation();
        assertThat(observation.retainedSpanRecords()).isEqualTo(retained);
        assertThat(observation.blockedSpanRecordOffers()).isEqualTo(blocked);
        assertThat(observation.generation()).isEqualTo(514);
        assertThat(recorder.spans()).hasSize(retained);
        assertThat(recorder.spans().getFirst()).isEqualTo(firstRetained);
        assertThat(retainedCorrelations()).doesNotContain(correlation(256), correlation(513));
    }

    @When("one real independent calendar due observes span-recorder retention")
    public void oneCalendarDue() throws Exception {
        dueOutcomes.add(runOneDue(recorder, source, "span-recorder-sequential"));
    }

    @Then("the task scans one atomic source, reports retained {int} of {int}, {long} blocked offers, generation {long}, zero bytes, no cursor, no failure, and a sanitized finding outcome")
    public void sequentialDueObservation(
            int retained,
            int maximum,
            long blocked,
            long generation) {
        DueOutcome outcome = dueOutcomes.getLast();
        var observation = outcome.observation();
        assertThat(outcome.sourceReads()).isEqualTo(1);
        assertThat(observation.retainedSpanRecords()).isEqualTo(retained);
        assertThat(observation.maximumRetainedSpanRecords()).isEqualTo(maximum);
        assertThat(observation.blockedSpanRecordOffers()).isEqualTo(blocked);
        assertThat(observation.generation()).isEqualTo(generation);
        assertTaskStatus(outcome, blocked, "COMPLETED_WITH_FINDINGS");
    }

    @Then("the due enumerates, evicts, overwrites, clears, exports, and deletes no span record and leaves recorder state unchanged")
    public void dueIsReadOnly() {
        DueOutcome outcome = dueOutcomes.getLast();
        assertThat(outcome.before()).isEqualTo(outcome.after());
        assertThat(outcome.spansBefore()).isEqualTo(outcome.spansAfter());
        assertThat(source.retentionObservation()).isEqualTo(outcome.after());
        assertThat(recorder.spans()).isEqualTo(outcome.spansAfter());
    }

    @Then("status exposes no span name, attribute, correlation id, request id, stage, bucket, object key, manifest, filesystem path, exporter endpoint, credential, or secret")
    public void statusIsSanitized() {
        for (DueOutcome outcome : dueOutcomes) {
            String rendered = taskStatus(outcome.status()).toString();
            assertThat(rendered)
                    .doesNotContain("magrathea.storage", "attribute", "span-record-",
                            "correlation", "request.id", "stage", "bucket", "object",
                            "manifest", "filesystem", "path", "exporter", "endpoint",
                            "credential", "secret");
        }
    }

    @Then("neither trace events nor status reads enqueue, wake, retry, or wait for maintenance")
    public void traceAndStatusReadsDoNotSignalMaintenance() {
        for (DueOutcome outcome : dueOutcomes) {
            long invocations = outcome.task().invocations();
            for (int count = 0; count < 100; count++) {
                outcome.coordinator().status();
            }
            assertThat(outcome.task().invocations()).isEqualTo(invocations);
        }
    }

    @Given("validation mode {string} is selected for the concurrent span-recorder slice of requirement {string}")
    public void concurrentValidationMode(String mode, String requirement) {
        assertThat(mode).isEqualTo(
                "production storage tracing listener, explicitly configured in-memory recorder, 16 concurrent callers, real lifecycle coordinator, process reconstruction, and sanitized atomic task status");
        assertThat(requirement).isEqualTo("REQ-HEALTH-003");
    }

    @Given("a fresh process-local recorder has no retained, blocked, or replayed span evidence")
    public void freshConcurrentProcess() {
        initializeFreshProcess();
        assertFreshObservation(source.retentionObservation());
    }

    @When("{int} distinct terminal stage-success events are concurrently recorded through {int} foreground callers")
    public void concurrentEvents(int eventCount, int callerCount) {
        runConcurrently(eventCount, callerCount, index -> recordTerminal(listener, index));
        concurrentEventsCompleted = true;
    }

    @Then("all {int} foreground events complete without error or maintenance invocation")
    public void concurrentEventsComplete(int count) {
        assertThat(count).isEqualTo(512);
        assertThat(concurrentEventsCompleted).isTrue();
        assertThat(task.invocations()).isZero();
        assertThat(task.lastObservation()).isEmpty();
    }

    @Then("retained span records never exceed {int} while exactly {long} offers are blocked and no admitted record is overwritten")
    public void concurrentSaturation(int maximum, long blocked) {
        var observation = source.retentionObservation();
        assertThat(observation.retainedSpanRecords()).isEqualTo(maximum);
        assertThat(observation.maximumRetainedSpanRecords()).isEqualTo(maximum);
        assertThat(observation.blockedSpanRecordOffers()).isEqualTo(blocked);
        assertThat(observation.generation()).isEqualTo(512);
        assertThat(recorder.spans()).hasSize(maximum).doesNotHaveDuplicates();
    }

    @When("task adapter and coordinator reconstruct around the unchanged recorder and one real due runs")
    public void reconstructAroundRecorder() throws Exception {
        dueOutcomes.add(runOneDue(recorder, source, "span-recorder-concurrent-retained"));
    }

    @Then("one aggregate source reports retained {int} of {int}, {long} blocked offers, and no recorder mutation or span-payload access")
    public void retainedAggregateObservation(int retained, int maximum, long blocked) {
        DueOutcome outcome = dueOutcomes.getLast();
        var observation = outcome.observation();
        assertThat(outcome.sourceReads()).isEqualTo(1);
        assertThat(observation.retainedSpanRecords()).isEqualTo(retained);
        assertThat(observation.maximumRetainedSpanRecords()).isEqualTo(maximum);
        assertThat(observation.blockedSpanRecordOffers()).isEqualTo(blocked);
        assertTaskStatus(outcome, blocked, "COMPLETED_WITH_FINDINGS");
        assertThat(outcome.before()).isEqualTo(outcome.after());
        assertThat(outcome.spansBefore()).isEqualTo(outcome.spansAfter());
    }

    @When("a fresh recorder, count-only source, task adapter, and coordinator represent a new process with no telemetry replay")
    public void reconstructFreshProcess() throws Exception {
        priorRecorder = recorder;
        priorObservation = source.retentionObservation();
        priorSpans = recorder.spans();
        recorder = null;
        source = null;
        listener = null;
        task = null;
        initializeFreshProcess();
        dueOutcomes.add(runOneDue(recorder, source, "span-recorder-concurrent-fresh"));
    }

    @Then("its next independent due truthfully reports zero retained and blocked span evidence without a cursor or fabricated prior-process backlog")
    public void freshProcessDue() {
        DueOutcome outcome = dueOutcomes.getLast();
        assertFreshObservation(outcome.observation());
        assertTaskStatus(outcome, 0, "COMPLETED");
        assertThat(taskStatus(outcome.status()))
                .containsEntry("cursorSupported", false)
                .containsEntry("cursorPresent", false)
                .containsEntry("backlogEstimate", "not-estimated")
                .containsEntry("failed", 0L)
                .containsEntry("incomplete", false);
    }

    @When("configuration omits or disables property {string} and has no StorageSpanRecorder bean")
    public void configurationWithoutRecorder(String property) {
        assertThat(property).isEqualTo(
                "storage.observability.in-memory-span-recorder.enabled");
        configuredContextRunner().run(context -> {
            assertThat(context).doesNotHaveBean(InMemoryStorageSpanRecorder.class);
            assertThat(context).doesNotHaveBean(SpanRecorderHealthSystemTask.class);
            assertThat(context.getBean("storageTracingEventListener"))
                    .isNotInstanceOf(StorageTracingEventListener.class);
        });
        absentProviderVerified = true;
    }

    @Then("the storage span-recorder listener is a no-op and the span-recorder health task is unavailable rather than reporting fabricated zero state")
    public void absentProviderIsNotFabricated() {
        assertThat(absentProviderVerified).isTrue();
    }

    @Then("the prior recorder remains unchanged and no provider-owned timer, scheduler, executor, thread, queue, listener, subscription, retry, expiry, eviction, deletion, request callback, or readiness transition exists")
    public void priorStateAndArchitectureRemainUnchanged() throws IOException {
        assertThat(priorRecorder.retentionSource().retentionObservation())
                .isEqualTo(priorObservation);
        assertThat(priorRecorder.spans()).isEqualTo(priorSpans);
        assertThat(liveThreadNames())
                .noneMatch(name -> name.startsWith("span-recorder-foreground-caller")
                        || name.startsWith("span-recorder-health-"));

        Path root = reactorRoot();
        String recorderSource = Files.readString(root.resolve(
                "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/observability/InMemoryStorageSpanRecorder.java"));
        String taskSource = Files.readString(root.resolve(
                "bootstrap-application/src/main/java/com/example/magrathea/bootstrap/SpanRecorderHealthSystemTask.java"));
        assertThat(recorderSource)
                .doesNotContain("Schedulers.", "ExecutorService", "ThreadPoolExecutor",
                        ".subscribe(", "Mono.delay", "Flux.interval", "@Scheduled",
                        "retryWhen", ".remove(", ".clear(");
        assertThat(taskSource)
                .doesNotContain("Schedulers.", "ExecutorService", "ThreadPoolExecutor",
                        ".subscribe(", "Mono.delay", "Flux.interval", "@Scheduled",
                        "retryWhen", "@EventListener", "@Readiness", ".spans(",
                        ".remove(", ".clear(", ".export(");
    }

    private void initializeFreshProcess() {
        if (recorder != null) {
            throw new IllegalStateException("span-recorder process is already initialized");
        }
        recorder = new InMemoryStorageSpanRecorder();
        source = recorder.retentionSource();
        listener = new StorageTracingEventListener(recorder);
        task = new SpanRecorderHealthSystemTask(source);

        properties = new SystemHealthProperties();
        properties.setCron("*/1 * * * * *");
        properties.setJitter(Duration.ZERO);
        properties.setMaximumRecords(1);
        properties.setMaximumCycleDuration(Duration.ofSeconds(5));
        properties.setReadinessRequired(false);
    }

    private DueOutcome runOneDue(
            InMemoryStorageSpanRecorder targetRecorder,
            StorageSpanRecorderRetentionSource targetSource,
            String identity) throws Exception {
        if (coordinator != null) {
            coordinator.close();
        }
        AtomicLong sourceReads = new AtomicLong();
        StorageSpanRecorderRetentionSource countedSource = () -> {
            sourceReads.incrementAndGet();
            return targetSource.retentionObservation();
        };
        SpanRecorderHealthSystemTask dueTask =
                new SpanRecorderHealthSystemTask(countedSource);
        coordinator = new SystemHealthMaintenanceCoordinator(
                properties, List.of(dueTask), identity);
        StorageSpanRecorderRetentionSource.RetentionObservation before =
                targetSource.retentionObservation();
        List<StorageSpan> spansBefore = targetRecorder.spans();
        assertThat(dueTask.lastObservation()).isEmpty();
        assertThat(dueTask.invocations()).isZero();
        awaitStartWindow();
        coordinator.start();
        await(() -> cycleCount(coordinator, "cyclesCompleted")
                        + cycleCount(coordinator, "cyclesFailed") == 1,
                Duration.ofSeconds(3));
        Map<String, Object> status = coordinator.status();
        StorageSpanRecorderRetentionSource.RetentionObservation observation =
                dueTask.lastObservation().orElseThrow();
        StorageSpanRecorderRetentionSource.RetentionObservation after =
                targetSource.retentionObservation();
        List<StorageSpan> spansAfter = targetRecorder.spans();
        coordinator.stop();
        await(() -> noCoordinatorThreads(identity), Duration.ofSeconds(5));
        task = dueTask;
        return new DueOutcome(
                dueTask, coordinator, observation, before, after,
                status, spansBefore, spansAfter, sourceReads.get());
    }

    private static ApplicationContextRunner configuredContextRunner() {
        return new ApplicationContextRunner()
                .withInitializer(context ->
                        context.getEnvironment().setActiveProfiles("storage-engine"))
                .withUserConfiguration(
                        StorageEngineObservabilityConfig.class,
                        SpanRecorderHealthConfiguration.class);
    }

    private static void recordTerminal(
            StorageEventListener target,
            int sequence) {
        target.onEvent(new StorageEvent.StageSucceeded(
                StorageOperation.WRITE,
                correlation(sequence),
                "span-recorder-validation",
                Optional.of("span-recorder-private-bucket"),
                Optional.of("span-recorder/private-key-" + sequence),
                Optional.of("span-recorder-manifest-" + sequence),
                EVENT_TIME.plusMillis(sequence),
                Duration.ofMillis(1))).block(Duration.ofSeconds(2));
    }

    private static void runConcurrently(
            int eventCount,
            int callerCount,
            java.util.function.IntConsumer action) {
        ExecutorService callers = Executors.newFixedThreadPool(callerCount, runnable -> {
            Thread thread = new Thread(runnable, "span-recorder-foreground-caller");
            thread.setDaemon(false);
            return thread;
        });
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        try {
            for (int index = 0; index < eventCount; index++) {
                int sequence = index;
                futures.add(CompletableFuture.runAsync(
                        () -> action.accept(sequence), callers));
            }
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                    .orTimeout(10, TimeUnit.SECONDS)
                    .join();
            assertThat(futures).allSatisfy(future -> {
                assertThat(future.isDone()).isTrue();
                assertThat(future.isCompletedExceptionally()).isFalse();
            });
        } finally {
            callers.shutdownNow();
            try {
                assertThat(callers.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(interrupted);
            }
        }
    }

    private List<String> retainedCorrelations() {
        return recorder.spans().stream()
                .map(span -> span.attributes().get("correlation.id"))
                .toList();
    }

    private static String correlation(int index) {
        return "span-record-" + String.format("%03d", index);
    }

    private static void assertFreshObservation(
            StorageSpanRecorderRetentionSource.RetentionObservation observation) {
        assertThat(observation.sourceId()).isEqualTo("storage-in-memory-span-recorder");
        assertThat(observation.retainedSpanRecords()).isZero();
        assertThat(observation.maximumRetainedSpanRecords()).isEqualTo(RETENTION_LIMIT);
        assertThat(observation.blockedSpanRecordOffers()).isZero();
        assertThat(observation.generation()).isZero();
    }

    private static void assertTaskStatus(
            DueOutcome outcome,
            long blocked,
            String expectedOutcome) {
        assertThat(outcome.task().invocations()).isEqualTo(1);
        assertThat(taskStatus(outcome.status()))
                .containsEntry("providerAvailability", "available")
                .containsEntry("cursorSupported", false)
                .containsEntry("cursorPresent", false)
                .containsEntry("backlogEstimate", "not-estimated")
                .containsEntry("executionState", "observed")
                .containsEntry("outcome", expectedOutcome)
                .containsEntry("scanned", 1L)
                .containsEntry("inspectedBytes", 0L)
                .containsEntry("blocked", blocked)
                .containsEntry("failed", 0L)
                .containsEntry("incomplete", false)
                .containsEntry("lastFailureCategory", "NONE")
                .containsEntry("exhaustedBudget", "NONE");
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
            SpanRecorderHealthSystemTask task,
            SystemHealthMaintenanceCoordinator coordinator,
            StorageSpanRecorderRetentionSource.RetentionObservation observation,
            StorageSpanRecorderRetentionSource.RetentionObservation before,
            StorageSpanRecorderRetentionSource.RetentionObservation after,
            Map<String, Object> status,
            List<StorageSpan> spansBefore,
            List<StorageSpan> spansAfter,
            long sourceReads) {
    }
}
