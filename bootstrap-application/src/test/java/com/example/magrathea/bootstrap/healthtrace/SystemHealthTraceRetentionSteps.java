package com.example.magrathea.bootstrap.healthtrace;

import com.example.magrathea.bootstrap.SystemHealthMaintenanceCoordinator;
import com.example.magrathea.bootstrap.SystemHealthProperties;
import com.example.magrathea.bootstrap.TraceRetentionHealthSystemTask;
import com.example.magrathea.storageengine.application.observability.StorageTraceRetentionSource;
import com.example.magrathea.storageengine.application.pipeline.StorageEvent;
import com.example.magrathea.storageengine.application.pipeline.StorageOperation;
import com.example.magrathea.storageengine.infrastructure.observability.OpenTelemetryStorageEventListener;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;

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

public class SystemHealthTraceRetentionSteps {

    private static final String TASK_ID = TraceRetentionHealthSystemTask.TASK_ID;
    private static final int ACTIVE_LIMIT = 256;
    private static final Instant EVENT_TIME = Instant.parse("2026-09-01T14:00:00Z");
    private static final AttributeKey<String> CORRELATION_ID =
            AttributeKey.stringKey("correlation.id");

    private final List<SdkTracerProvider> providers = new ArrayList<>();
    private final List<InMemorySpanExporter> exporters = new ArrayList<>();
    private final List<DueOutcome> dueOutcomes = new ArrayList<>();

    private SdkTracerProvider tracerProvider;
    private InMemorySpanExporter exporter;
    private OpenTelemetryStorageEventListener listener;
    private TraceRetentionHealthSystemTask task;
    private SystemHealthMaintenanceCoordinator coordinator;
    private SystemHealthProperties properties;
    private OpenTelemetryStorageEventListener priorListener;
    private InMemorySpanExporter priorExporter;
    private StorageTraceRetentionSource.RetentionObservation priorObservation;
    private int priorFinishedSpanCount;
    private boolean sequentialStartsCompleted;
    private boolean concurrentStartsCompleted;
    private boolean concurrentTerminalsCompleted;

    @After
    public void cleanup() {
        if (coordinator != null) {
            coordinator.close();
        }
        for (SdkTracerProvider provider : providers) {
            provider.close();
        }
    }

    @Given("validation mode {string} is selected for the trace-retention slice of requirement {string}")
    public void sequentialValidationMode(String mode, String requirement) {
        assertThat(mode).isEqualTo(
                "production OpenTelemetry listener, SDK tracer and in-memory exporter, real lifecycle coordinator, immutable count-only retention source, and sanitized atomic task status");
        assertThat(requirement).isEqualTo("REQ-HEALTH-003");
        initializeFreshProcess();
    }

    @Given("the listener admits at most {int} active request-parent spans while the health task receives no tracer, span, SDK, processor, or exporter object")
    public void listenerBoundAndTaskBoundary(int maximum) throws IOException {
        assertThat(maximum).isEqualTo(ACTIVE_LIMIT)
                .isEqualTo(OpenTelemetryStorageEventListener.MAXIMUM_ACTIVE_REQUEST_PARENTS);
        assertFreshObservation(listener.retentionObservation());
        assertThat(task.lastObservation()).isEmpty();
        assertThat(task.invocations()).isZero();

        String taskSource = Files.readString(reactorRoot().resolve(
                "bootstrap-application/src/main/java/com/example/magrathea/bootstrap/TraceRetentionHealthSystemTask.java"));
        assertThat(taskSource)
                .contains("source.retentionObservation()")
                .doesNotContain("import io.opentelemetry", "Tracer ", "Span ",
                        "SdkTracerProvider", "SpanProcessor", "SpanExporter",
                        ".end(", ".flush(", ".shutdown(", ".export(");
    }

    @When("{int} distinct foreground stage-start events are recorded sequentially before the first calendar due")
    public void sequentialStarts(int count) {
        for (int index = 0; index < count; index++) {
            recordStart(listener, correlation(index), index);
        }
        sequentialStartsCompleted = true;
    }

    @Then("all {int} foreground trace events complete without invoking the health task")
    public void sequentialStartsComplete(int count) {
        assertThat(count).isEqualTo(257);
        assertThat(sequentialStartsCompleted).isTrue();
        assertThat(task.invocations()).isZero();
        assertThat(task.lastObservation()).isEmpty();
    }

    @Then("exactly {int} request parents remain active, one request-parent admission is blocked, and no request span has finished")
    public void sequentialSaturation(int active) {
        var observation = listener.retentionObservation();
        assertThat(observation.activeRequestParents()).isEqualTo(active);
        assertThat(observation.maximumActiveRequestParents()).isEqualTo(ACTIVE_LIMIT);
        assertThat(observation.blockedRequestParentAdmissions()).isEqualTo(1);
        assertThat(observation.completedRequestParents()).isZero();
        assertThat(finishedSpans()).isEmpty();
    }

    @When("terminal success events arrive for admitted correlation {string} and blocked correlation {string}")
    public void terminalSuccessForAdmittedAndBlocked(String admitted, String blocked) {
        recordTerminalSuccess(listener, admitted, 1_000);
        recordTerminalSuccess(listener, blocked, 1_001);
    }

    @Then("the admitted request parent ends exactly once, the blocked correlation creates no retained request parent, both terminal stage spans finish, active retention becomes {int}, and the blocked count remains {long}")
    public void terminalReleaseEvidence(int active, long blockedCount) {
        var observation = listener.retentionObservation();
        assertThat(observation.activeRequestParents()).isEqualTo(active);
        assertThat(observation.blockedRequestParentAdmissions()).isEqualTo(blockedCount);
        assertThat(observation.completedRequestParents()).isEqualTo(1);

        List<SpanData> spans = finishedSpans();
        assertThat(spans).hasSize(3);
        assertThat(requestSpans(spans)).singleElement()
                .satisfies(span -> assertThat(correlation(span)).isEqualTo("trace-000"));
        assertThat(stageSpans(spans)).hasSize(2);
        assertThat(spanForCorrelation(stageSpans(spans), "trace-000")
                .getParentSpanContext().isValid()).isTrue();
        assertThat(spanForCorrelation(stageSpans(spans), "trace-256")
                .getParentSpanContext().isValid()).isFalse();
        assertThat(requestSpans(spans))
                .noneSatisfy(span -> assertThat(correlation(span)).isEqualTo("trace-256"));
    }

    @When("new correlation {string} starts after that terminal release")
    public void newCorrelationAfterRelease(String correlation) {
        recordStart(listener, correlation, 1_002);
    }

    @Then("it occupies the freed slot without another blocked admission and active retention returns to {int}")
    public void releasedSlotReused(int active) {
        var observation = listener.retentionObservation();
        assertThat(observation.activeRequestParents()).isEqualTo(active);
        assertThat(observation.blockedRequestParentAdmissions()).isEqualTo(1);
        assertThat(observation.completedRequestParents()).isEqualTo(1);
    }

    @When("one real independent calendar due observes trace retention")
    public void oneCalendarDue() throws Exception {
        dueOutcomes.add(runOneDue(listener, "trace-sequential"));
    }

    @Then("the task scans one atomic source, reports active {int} of {int}, one blocked admission, one completed admitted request span, zero bytes, no cursor, no failure, and a sanitized finding outcome")
    public void sequentialDueObservation(int active, int maximum) {
        DueOutcome outcome = dueOutcomes.getLast();
        var observation = outcome.observation();
        assertThat(observation.activeRequestParents()).isEqualTo(active);
        assertThat(observation.maximumActiveRequestParents()).isEqualTo(maximum);
        assertThat(observation.blockedRequestParentAdmissions()).isEqualTo(1);
        assertThat(observation.completedRequestParents()).isEqualTo(1);
        assertTaskStatus(outcome, 1, "COMPLETED_WITH_FINDINGS");
    }

    @Then("the due ends, evicts, flushes, samples, and exports no span and leaves both listener retention and finished exporter evidence unchanged")
    public void dueIsReadOnly() {
        DueOutcome outcome = dueOutcomes.getLast();
        assertThat(outcome.before()).isEqualTo(outcome.after());
        assertThat(outcome.finishedSpansBefore()).isEqualTo(outcome.finishedSpansAfter());
        assertThat(listener.retentionObservation()).isEqualTo(outcome.after());
        assertThat(finishedSpans()).hasSize(outcome.finishedSpansAfter());
    }

    @Then("status exposes no span name, attribute, trace id, span id, correlation id, request id, stage, bucket, object key, manifest, exporter endpoint, credential, or secret")
    public void statusIsSanitized() {
        for (DueOutcome outcome : dueOutcomes) {
            String rendered = taskStatus(outcome.status()).toString();
            assertThat(rendered)
                    .doesNotContain("PutObject", "magrathea.storage", "attribute",
                            "traceId", "spanId", "trace-", "correlation",
                            "request.id", "stage", "bucket", "object", "manifest",
                            "exporter", "endpoint", "credential", "secret");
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

    @Given("validation mode {string} is selected for the concurrent trace-retention slice of requirement {string}")
    public void concurrentValidationMode(String mode, String requirement) {
        assertThat(mode).isEqualTo(
                "production OpenTelemetry listener, SDK tracer and in-memory exporter, 16 concurrent callers, real lifecycle coordinator, process reconstruction, and sanitized atomic task status");
        assertThat(requirement).isEqualTo("REQ-HEALTH-003");
    }

    @Given("a fresh process-local listener has no active, blocked, or completed retained request-parent evidence")
    public void freshConcurrentProcess() {
        initializeFreshProcess();
        assertFreshObservation(listener.retentionObservation());
    }

    @When("{int} distinct stage-start events are concurrently recorded through {int} foreground callers")
    public void concurrentStarts(int eventCount, int callerCount) {
        runConcurrently(eventCount, callerCount, index ->
                recordStart(listener, correlation(index), index));
        concurrentStartsCompleted = true;
    }

    @Then("all {int} starts complete without error or maintenance invocation")
    public void concurrentStartsComplete(int count) {
        assertThat(count).isEqualTo(512);
        assertThat(concurrentStartsCompleted).isTrue();
        assertThat(task.invocations()).isZero();
        assertThat(task.lastObservation()).isEmpty();
    }

    @Then("active request-parent retention never exceeds {int} while exactly {long} admission offers are blocked")
    public void concurrentSaturation(int maximum, long blocked) {
        var observation = listener.retentionObservation();
        assertThat(observation.activeRequestParents()).isEqualTo(maximum);
        assertThat(observation.maximumActiveRequestParents()).isEqualTo(maximum);
        assertThat(observation.blockedRequestParentAdmissions()).isEqualTo(blocked);
        assertThat(observation.completedRequestParents()).isZero();
        assertThat(finishedSpans()).isEmpty();
    }

    @When("terminal cancellation events for all {int} correlations are concurrently recorded through {int} foreground callers")
    public void concurrentTerminals(int eventCount, int callerCount) {
        runConcurrently(eventCount, callerCount, index ->
                recordTerminalCancellation(listener, correlation(index), 10_000 + index));
        concurrentTerminalsCompleted = true;
    }

    @Then("all {int} terminal stage spans finish, exactly {int} admitted request parents end once, blocked correlations create no hidden parent, and active retention becomes zero")
    public void concurrentTerminalEvidence(int terminalStages, int completedParents) {
        assertThat(concurrentTerminalsCompleted).isTrue();
        var observation = listener.retentionObservation();
        assertThat(observation.activeRequestParents()).isZero();
        assertThat(observation.completedRequestParents()).isEqualTo(completedParents);
        assertThat(observation.blockedRequestParentAdmissions()).isEqualTo(256);

        List<SpanData> spans = finishedSpans();
        assertThat(stageSpans(spans)).hasSize(terminalStages);
        assertThat(requestSpans(spans)).hasSize(completedParents);
        assertThat(stageSpans(spans).stream()
                .filter(span -> span.getParentSpanContext().isValid())
                .count()).isEqualTo(completedParents);
        assertThat(stageSpans(spans).stream()
                .filter(span -> !span.getParentSpanContext().isValid())
                .count()).isEqualTo(terminalStages - completedParents);
        assertThat(requestSpans(spans).stream()
                .map(SystemHealthTraceRetentionSteps::correlation)
                .distinct().count()).isEqualTo(completedParents);
    }

    @When("{int} later correlations start after those releases")
    public void laterStarts(int count) {
        for (int index = 0; index < count; index++) {
            recordStart(listener, "later-trace-" + String.format("%03d", index), 20_000 + index);
        }
    }

    @Then("all {int} are admitted and the cumulative blocked count remains {long}")
    public void laterStartsAdmitted(int count, long blocked) {
        var observation = listener.retentionObservation();
        assertThat(observation.activeRequestParents()).isEqualTo(count);
        assertThat(observation.blockedRequestParentAdmissions()).isEqualTo(blocked);
        assertThat(observation.completedRequestParents()).isEqualTo(256);
    }

    @When("task adapter and coordinator reconstruct around that unchanged listener and one real due runs")
    public void reconstructAroundListener() throws Exception {
        dueOutcomes.add(runOneDue(listener, "trace-concurrent-retained"));
    }

    @Then("one aggregate source reports active {int} of {int}, {long} blocked admissions, {long} completed admitted request spans, and no listener or exporter mutation")
    public void retainedAggregateObservation(
            int active,
            int maximum,
            long blocked,
            long completed) {
        DueOutcome outcome = dueOutcomes.getLast();
        var observation = outcome.observation();
        assertThat(observation.activeRequestParents()).isEqualTo(active);
        assertThat(observation.maximumActiveRequestParents()).isEqualTo(maximum);
        assertThat(observation.blockedRequestParentAdmissions()).isEqualTo(blocked);
        assertThat(observation.completedRequestParents()).isEqualTo(completed);
        assertTaskStatus(outcome, blocked, "COMPLETED_WITH_FINDINGS");
        assertThat(outcome.before()).isEqualTo(outcome.after());
        assertThat(outcome.finishedSpansBefore()).isEqualTo(outcome.finishedSpansAfter());
    }

    @When("a fresh tracer, exporter, listener, task adapter, and coordinator represent a new process with no telemetry replay")
    public void reconstructFreshProcess() throws Exception {
        priorListener = listener;
        priorExporter = exporter;
        priorObservation = listener.retentionObservation();
        priorFinishedSpanCount = finishedSpans().size();
        listener = null;
        exporter = null;
        tracerProvider = null;
        task = null;
        initializeFreshProcess();
        dueOutcomes.add(runOneDue(listener, "trace-concurrent-fresh"));
    }

    @Then("its next independent due truthfully reports zero active, blocked, and completed retained request-parent evidence without a cursor or fabricated prior-process backlog")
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

    @Then("the prior listener and exporter remain unchanged and no provider-owned timer, scheduler, executor, thread, queue, subscription, retry, span expiry, exporter flush, request callback, or readiness transition exists")
    public void priorStateAndArchitectureRemainUnchanged() throws IOException {
        assertThat(priorListener.retentionObservation()).isEqualTo(priorObservation);
        assertThat(priorExporter.getFinishedSpanItems()).hasSize(priorFinishedSpanCount);
        assertThat(liveThreadNames())
                .noneMatch(name -> name.startsWith("trace-foreground-caller")
                        || name.startsWith("trace-retention-health-"));

        Path root = reactorRoot();
        String listenerSource = Files.readString(root.resolve(
                "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/observability/OpenTelemetryStorageEventListener.java"));
        String taskSource = Files.readString(root.resolve(
                "bootstrap-application/src/main/java/com/example/magrathea/bootstrap/TraceRetentionHealthSystemTask.java"));
        assertThat(listenerSource)
                .doesNotContain("Schedulers.", "ExecutorService", "ThreadPoolExecutor",
                        ".subscribe(", "Mono.delay", "Flux.interval", "@Scheduled",
                        "retryWhen", "forceFlush", "shutdown");
        assertThat(taskSource)
                .doesNotContain("Schedulers.", "ExecutorService", "ThreadPoolExecutor",
                        ".subscribe(", "Mono.delay", "Flux.interval", "@Scheduled",
                        "retryWhen", "import io.opentelemetry", "forceFlush", "shutdown",
                        "@Readiness");
    }

    private void initializeFreshProcess() {
        if (listener != null) {
            throw new IllegalStateException("trace process is already initialized");
        }
        exporter = InMemorySpanExporter.create();
        tracerProvider = SdkTracerProvider.builder()
                .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                .build();
        Tracer tracer = tracerProvider.get("magrathea-health-trace-retention-test");
        listener = new OpenTelemetryStorageEventListener(tracer);
        task = new TraceRetentionHealthSystemTask(listener);
        providers.add(tracerProvider);
        exporters.add(exporter);

        properties = new SystemHealthProperties();
        properties.setCron("*/1 * * * * *");
        properties.setJitter(Duration.ZERO);
        properties.setMaximumRecords(1);
        properties.setMaximumCycleDuration(Duration.ofSeconds(5));
        properties.setReadinessRequired(false);
    }

    private DueOutcome runOneDue(
            OpenTelemetryStorageEventListener source,
            String identity) throws Exception {
        if (coordinator != null) {
            coordinator.close();
        }
        TraceRetentionHealthSystemTask dueTask =
                new TraceRetentionHealthSystemTask(source);
        coordinator = new SystemHealthMaintenanceCoordinator(
                properties, List.of(dueTask), identity);
        StorageTraceRetentionSource.RetentionObservation before =
                source.retentionObservation();
        int spansBefore = exporterFor(source).getFinishedSpanItems().size();
        assertThat(dueTask.lastObservation()).isEmpty();
        assertThat(dueTask.invocations()).isZero();
        awaitStartWindow();
        coordinator.start();
        await(() -> cycleCount(coordinator, "cyclesCompleted")
                        + cycleCount(coordinator, "cyclesFailed") == 1,
                Duration.ofSeconds(3));
        Map<String, Object> status = coordinator.status();
        StorageTraceRetentionSource.RetentionObservation observation =
                dueTask.lastObservation().orElseThrow();
        StorageTraceRetentionSource.RetentionObservation after =
                source.retentionObservation();
        int spansAfter = exporterFor(source).getFinishedSpanItems().size();
        coordinator.stop();
        await(() -> noCoordinatorThreads(identity), Duration.ofSeconds(5));
        task = dueTask;
        return new DueOutcome(
                dueTask, coordinator, observation, before, after,
                status, spansBefore, spansAfter);
    }

    private InMemorySpanExporter exporterFor(OpenTelemetryStorageEventListener source) {
        if (source == listener) {
            return exporter;
        }
        throw new IllegalArgumentException("unknown trace-retention source");
    }

    private static void recordStart(
            OpenTelemetryStorageEventListener target,
            String correlation,
            int offset) {
        target.onEvent(new StorageEvent.StageStarted(
                StorageOperation.WRITE,
                correlation,
                "validation",
                Optional.of("trace-private-bucket"),
                Optional.of("trace/private-key-" + offset),
                Optional.empty(),
                EVENT_TIME.plusMillis(offset))).block(Duration.ofSeconds(2));
    }

    private static void recordTerminalSuccess(
            OpenTelemetryStorageEventListener target,
            String correlation,
            int offset) {
        target.onEvent(new StorageEvent.StageSucceeded(
                StorageOperation.WRITE,
                correlation,
                "object-index-persistence",
                Optional.of("trace-private-bucket"),
                Optional.of("trace/private-key-" + offset),
                Optional.of("trace-manifest-" + offset),
                EVENT_TIME.plusMillis(offset),
                Duration.ofMillis(1))).block(Duration.ofSeconds(2));
    }

    private static void recordTerminalCancellation(
            OpenTelemetryStorageEventListener target,
            String correlation,
            int offset) {
        target.onEvent(new StorageEvent.StageCancelled(
                StorageOperation.WRITE,
                correlation,
                "validation",
                Optional.of("trace-private-bucket"),
                Optional.of("trace/private-key-" + offset),
                Optional.empty(),
                EVENT_TIME.plusMillis(offset))).block(Duration.ofSeconds(2));
    }

    private static void runConcurrently(
            int eventCount,
            int callerCount,
            java.util.function.IntConsumer action) {
        ExecutorService callers = Executors.newFixedThreadPool(callerCount, runnable -> {
            Thread thread = new Thread(runnable, "trace-foreground-caller");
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

    private List<SpanData> finishedSpans() {
        return exporter.getFinishedSpanItems();
    }

    private static List<SpanData> requestSpans(List<SpanData> spans) {
        return spans.stream()
                .filter(span -> "PutObject".equals(span.getName()))
                .toList();
    }

    private static List<SpanData> stageSpans(List<SpanData> spans) {
        return spans.stream()
                .filter(span -> span.getName().startsWith("magrathea.storage."))
                .toList();
    }

    private static SpanData spanForCorrelation(
            List<SpanData> spans,
            String correlation) {
        return spans.stream()
                .filter(span -> correlation.equals(correlation(span)))
                .findFirst()
                .orElseThrow();
    }

    private static String correlation(SpanData span) {
        return span.getAttributes().get(CORRELATION_ID);
    }

    private static String correlation(int index) {
        return "trace-" + String.format("%03d", index);
    }

    private static void assertFreshObservation(
            StorageTraceRetentionSource.RetentionObservation observation) {
        assertThat(observation.sourceId()).isEqualTo("storage-opentelemetry-request-parents");
        assertThat(observation.activeRequestParents()).isZero();
        assertThat(observation.maximumActiveRequestParents()).isEqualTo(ACTIVE_LIMIT);
        assertThat(observation.blockedRequestParentAdmissions()).isZero();
        assertThat(observation.completedRequestParents()).isZero();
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
            TraceRetentionHealthSystemTask task,
            SystemHealthMaintenanceCoordinator coordinator,
            StorageTraceRetentionSource.RetentionObservation observation,
            StorageTraceRetentionSource.RetentionObservation before,
            StorageTraceRetentionSource.RetentionObservation after,
            Map<String, Object> status,
            int finishedSpansBefore,
            int finishedSpansAfter) {
    }
}
