package com.example.magrathea.bootstrap.healthlifecycle;

import com.example.magrathea.bootstrap.SystemHealthMaintenanceCoordinator;
import com.example.magrathea.bootstrap.SystemHealthProperties;
import com.example.magrathea.bootstrap.SystemHealthTask;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import reactor.core.publisher.Mono;
import reactor.core.publisher.MonoSink;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

public class SystemHealthLifecycleOwnershipSteps {

    private static final String CALENDAR_PREFIX = "system-health-calendar-";
    private static final String WORKER_PREFIX = "system-health-worker-";

    private final AtomicInteger invocations = new AtomicInteger();
    private final AtomicReference<MonoSink<SystemHealthTask.Result>> firstSink =
            new AtomicReference<>();
    private final CountDownLatch firstStarted = new CountDownLatch(1);
    private final CountDownLatch secondStarted = new CountDownLatch(1);
    private final CountDownLatch secondCancelled = new CountDownLatch(1);
    private final Set<String> invocationThreads = ConcurrentHashMap.newKeySet();

    private SystemHealthProperties properties;
    private SystemHealthMaintenanceCoordinator coordinator;
    private Set<Long> baselineThreadIds = Set.of();
    private String overlapDue;
    private Map<String, Object> shutdownStatus;

    @After
    public void closeCoordinator() {
        MonoSink<SystemHealthTask.Result> sink = firstSink.getAndSet(null);
        if (sink != null) {
            sink.success(result("CLEANUP"));
        }
        if (coordinator != null) {
            coordinator.close();
        }
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationModeSelected(String mode, String requirement) {
        assertThat(mode).isEqualTo(
                "real SmartLifecycle coordinator, compressed real UTC calendar, controlled timer-free provider, thread inspection, and atomic status");
        assertThat(requirement).isEqualTo("REQ-HEALTH-002");
    }

    @Given("production configuration retains UTC calendar {string}, deterministic per-node jitter up to {int} seconds, one timer, one worker, and one pending slot")
    public void productionDefaults(String cron, int jitterSeconds) {
        SystemHealthProperties defaults = new SystemHealthProperties();
        assertThat(defaults.getCron()).isEqualTo(cron);
        assertThat(defaults.getZone()).isEqualTo("UTC");
        assertThat(defaults.getJitter()).isEqualTo(Duration.ofSeconds(jitterSeconds));
    }

    @Given("the validation calendar is {string} with zero jitter and a ten-second maximum cycle duration")
    public void validationCalendar(String cron) {
        properties = new SystemHealthProperties();
        properties.setCron(cron);
        properties.setJitter(Duration.ZERO);
        properties.setMaximumCycleDuration(Duration.ofSeconds(10));
        properties.setReadinessRequired(false);
    }

    @Given("one controlled provider holds its first invocation until released and holds its second invocation until lifecycle cancellation")
    public void controlledProvider() {
        SystemHealthTask task = new SystemHealthTask() {
            @Override public String id() { return "lifecycle-ownership-proof"; }

            @Override
            public Mono<Result> run(Context context) {
                int invocation = invocations.incrementAndGet();
                invocationThreads.add(Thread.currentThread().getName());
                return switch (invocation) {
                    case 1 -> Mono.create(sink -> {
                        firstSink.set(sink);
                        firstStarted.countDown();
                    });
                    case 2 -> Mono.create(sink -> {
                        sink.onCancel(secondCancelled::countDown);
                        secondStarted.countDown();
                    });
                    default -> Mono.error(new AssertionError(
                            "unexpected catch-up invocation " + invocation));
                };
            }
        };
        coordinator = new SystemHealthMaintenanceCoordinator(
                properties, List.of(task), "lifecycle-ownership-proof");
    }

    @When("the coordinator starts between due instants")
    public void startBetweenDueInstants() throws InterruptedException {
        awaitStartWindow();
        baselineThreadIds = liveThreads().keySet();
        coordinator.start();
    }

    @Then("no startup invocation or maintenance worker exists before the first real due instant")
    public void noImmediateStartupWork() {
        assertThat(invocations).hasValue(0);
        assertThat(newThreadsWithPrefix(WORKER_PREFIX)).isEmpty();
        assertThat(coordinator.status())
                .containsEntry("cyclesStarted", 0L)
                .containsEntry("active", false);
    }

    @When("the first real due instant starts the controlled provider")
    public void firstDueStartsProvider() throws InterruptedException {
        assertThat(firstStarted.await(3, TimeUnit.SECONDS)).isTrue();
        await(() -> cycleCount("cyclesStarted") == 1, Duration.ofSeconds(1));
    }

    @Then("exactly one lifecycle-owned calendar thread and one maintenance worker thread exist")
    public void exactlyOneTimerAndWorker() {
        assertThat(newThreadsWithPrefix(CALENDAR_PREFIX)).hasSize(1);
        assertThat(newThreadsWithPrefix(WORKER_PREFIX)).hasSize(1);
        assertThat(invocationThreads).hasSize(1)
                .allSatisfy(name -> assertThat(name).startsWith(WORKER_PREFIX));
        assertThat(coordinator.status()).containsEntry("active", true);
    }

    @Then("the cycle deadline creates no Reactor parallel timer or task-owned timer thread")
    public void noHiddenDeadlineTimer() {
        assertThat(newThreadsWithPrefix("parallel-")).isEmpty();
        assertThat(newThreadsWithPrefix("lifecycle-ownership-proof-")).isEmpty();
    }

    @When("the next real due instant occurs while the first invocation remains active")
    public void overlappingDueOccurs() throws InterruptedException {
        await(() -> cycleCount("overlapsSkipped") >= 1, Duration.ofSeconds(3));
        overlapDue = String.valueOf(coordinator.status().get("lastDue"));
    }

    @Then("exactly one overlap is recorded while the provider remains at one invocation and no catch-up work is queued")
    public void overlapIsSkipped() throws InterruptedException {
        assertThat(coordinator.status())
                .containsEntry("overlapsSkipped", 1L)
                .containsEntry("cyclesStarted", 1L)
                .containsEntry("active", true);
        assertThat(invocations).hasValue(1);
        Thread.sleep(100);
        assertThat(invocations).hasValue(1);
    }

    @When("the first invocation is released")
    public void releaseFirstInvocation() {
        MonoSink<SystemHealthTask.Result> sink = firstSink.getAndSet(null);
        assertThat(sink).isNotNull();
        sink.success(result("COMPLETED"));
    }

    @Then("the first cycle completes exactly once and the next independent real due instant starts the second invocation")
    public void firstCompletesAndNextDueStarts() throws InterruptedException {
        await(() -> cycleCount("cyclesCompleted") == 1, Duration.ofSeconds(2));
        assertThat(coordinator.status())
                .containsEntry("cyclesStarted", 1L)
                .containsEntry("cyclesCompleted", 1L)
                .containsEntry("cyclesFailed", 0L)
                .containsEntry("active", false);
        Thread.sleep(200);
        assertThat(invocations).hasValue(1);

        assertThat(secondStarted.await(3, TimeUnit.SECONDS)).isTrue();
        await(() -> cycleCount("cyclesStarted") == 2, Duration.ofSeconds(1));
        assertThat(invocations).hasValue(2);
        assertThat(String.valueOf(coordinator.status().get("lastDue")))
                .isNotEqualTo(overlapDue);
    }

    @When("lifecycle shutdown occurs while the second invocation is active")
    public void shutdownDuringSecondInvocation() {
        assertThat(coordinator.status()).containsEntry("active", true);
        coordinator.stop();
        shutdownStatus = coordinator.status();
    }

    @Then("the provider observes cancellation and no later due instant invokes it")
    public void cancellationWithoutLaterDue() throws InterruptedException {
        assertThat(secondCancelled.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(invocations).hasValue(2);
        Thread.sleep(1200);
        assertThat(invocations).hasValue(2);
        assertThat(coordinator.isRunning()).isFalse();
    }

    @Then("shutdown records exactly one bounded terminal category {string} for the active cycle without also completing or timing it out")
    public void shutdownTerminalOutcome(String category) {
        assertThat(shutdownStatus)
                .containsEntry("cyclesStarted", 2L)
                .containsEntry("cyclesCompleted", 1L)
                .containsEntry("cyclesFailed", 1L)
                .containsEntry("cyclesTimedOut", 0L)
                .containsEntry("cyclesCancelledOnShutdown", 1L)
                .containsEntry("lastFailureCategory", category)
                .containsEntry("active", false);
    }

    @Then("the calendar thread, worker thread, scheduled deadline, next due instant, and pending slot terminate within five seconds")
    public void lifecycleResourcesTerminate() throws InterruptedException {
        await(() -> newThreadsWithPrefix(CALENDAR_PREFIX).isEmpty()
                        && newThreadsWithPrefix(WORKER_PREFIX).isEmpty(),
                Duration.ofSeconds(5));
        assertThat(shutdownStatus)
                .containsEntry("running", false)
                .containsEntry("active", false)
                .containsEntry("nextDue", "never");
        assertThat(newThreadsWithPrefix(CALENDAR_PREFIX)).isEmpty();
        assertThat(newThreadsWithPrefix(WORKER_PREFIX)).isEmpty();
    }

    private SystemHealthTask.Result result(String outcome) {
        return new SystemHealthTask.Result(
                "lifecycle-ownership-proof", outcome,
                1, 0, 0, 0, 0, 0, false, "NONE");
    }

    private long cycleCount(String name) {
        return ((Number) coordinator.status().get(name)).longValue();
    }

    private Set<String> newThreadsWithPrefix(String prefix) {
        return liveThreads().entrySet().stream()
                .filter(entry -> !baselineThreadIds.contains(entry.getKey()))
                .map(Map.Entry::getValue)
                .filter(name -> name.startsWith(prefix))
                .collect(java.util.stream.Collectors.toSet());
    }

    private static Map<Long, String> liveThreads() {
        Map<Long, String> threads = new java.util.HashMap<>();
        Thread.getAllStackTraces().keySet().stream()
                .filter(Thread::isAlive)
                .forEach(thread -> threads.put(thread.threadId(), thread.getName()));
        return Map.copyOf(threads);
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
}
