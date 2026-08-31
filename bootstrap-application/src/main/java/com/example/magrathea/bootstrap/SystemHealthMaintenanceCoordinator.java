package com.example.magrathea.bootstrap;

import org.springframework.context.SmartLifecycle;
import org.springframework.scheduling.support.CronExpression;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * The sole lifecycle owner for request-independent system-health scheduling.
 * Tasks own no timer or subscription and execute serially through one finite bulkhead.
 */
public final class SystemHealthMaintenanceCoordinator
        implements SmartLifecycle, AutoCloseable {

    private final SystemHealthProperties properties;
    private final List<SystemHealthTask> tasks;
    private final Clock clock;
    private final BooleanSupplier foregroundPressure;
    private final CronExpression calendar;
    private final long jitterSeconds;
    private final AtomicBoolean cycleActive = new AtomicBoolean();
    private final AtomicLong cyclesStarted = new AtomicLong();
    private final AtomicLong cyclesCompleted = new AtomicLong();
    private final AtomicLong cyclesFailed = new AtomicLong();
    private final AtomicLong cyclesTimedOut = new AtomicLong();
    private final AtomicLong cyclesCancelledOnShutdown = new AtomicLong();
    private final AtomicLong overlapsSkipped = new AtomicLong();
    private final AtomicLong foregroundPressureSkips = new AtomicLong();
    private final AtomicReference<CycleObservation> lastObservation =
            new AtomicReference<>(new CycleObservation(Map.of(), null));

    private volatile boolean running;
    private volatile Instant nextDue;
    private volatile Instant lastDue;
    private volatile Instant lastStarted;
    private volatile Instant lastCompleted;
    private volatile Instant lastSuccessful;
    private volatile Instant lastSuccessfulDue;
    private volatile String lastFailureCategory = "NONE";
    private volatile ScheduledThreadPoolExecutor timer;
    private volatile ThreadPoolExecutor worker;
    private volatile Scheduler maintenanceScheduler;
    private volatile Scheduler deadlineScheduler;
    private volatile ScheduledFuture<?> scheduledTick;
    private volatile Disposable activeCycle;

    public SystemHealthMaintenanceCoordinator(
            SystemHealthProperties properties,
            List<SystemHealthTask> tasks,
            String instanceIdentity) {
        this(properties, tasks, instanceIdentity, Clock.systemUTC(), () -> false);
    }

    public SystemHealthMaintenanceCoordinator(
            SystemHealthProperties properties,
            List<SystemHealthTask> tasks,
            String instanceIdentity,
            BooleanSupplier foregroundPressure) {
        this(properties, tasks, instanceIdentity, Clock.systemUTC(), foregroundPressure);
    }

    SystemHealthMaintenanceCoordinator(
            SystemHealthProperties properties,
            List<SystemHealthTask> tasks,
            String instanceIdentity,
            Clock clock) {
        this(properties, tasks, instanceIdentity, clock, () -> false);
    }

    private SystemHealthMaintenanceCoordinator(
            SystemHealthProperties properties,
            List<SystemHealthTask> tasks,
            String instanceIdentity,
            Clock clock,
            BooleanSupplier foregroundPressure) {
        this.properties = Objects.requireNonNull(properties, "properties");
        properties.validate();
        this.tasks = new ArrayList<>(Objects.requireNonNull(tasks, "tasks"));
        this.tasks.forEach(task -> Objects.requireNonNull(task,
                "system-health task must not be null"));
        this.tasks.sort(Comparator.comparingInt(SystemHealthTask::order)
                .thenComparing(SystemHealthTask::id));
        requireUniqueTaskIds(this.tasks);
        this.clock = Objects.requireNonNull(clock, "clock");
        this.foregroundPressure = Objects.requireNonNull(
                foregroundPressure, "foregroundPressure");
        this.calendar = CronExpression.parse(properties.getCron());
        long jitterBound = properties.getJitter().toSeconds();
        this.jitterSeconds = jitterBound == 0 ? 0
                : Math.floorMod(requireIdentity(instanceIdentity).hashCode(), jitterBound + 1);
    }

    @Override
    public synchronized void start() {
        if (running || !properties.isEnabled()) return;
        this.timer = new ScheduledThreadPoolExecutor(
                1, namedDaemonThreads("system-health-calendar-"));
        timer.setRemoveOnCancelPolicy(true);
        timer.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        timer.setContinueExistingPeriodicTasksAfterShutdownPolicy(false);
        this.deadlineScheduler = Schedulers.fromExecutorService(
                timer, "system-health-calendar-deadline");
        this.worker = new ThreadPoolExecutor(
                1, 1, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(1),
                namedDaemonThreads("system-health-worker-"),
                new ThreadPoolExecutor.AbortPolicy());
        this.maintenanceScheduler = Schedulers.fromExecutorService(worker);
        running = true;
        scheduleNext(clock.instant());
    }

    private synchronized void scheduleNext(Instant after) {
        if (!running) return;
        ZonedDateTime next = calendar.next(ZonedDateTime.ofInstant(
                after, properties.zoneId()));
        if (next == null) {
            running = false;
            lastFailureCategory = "CalendarExhausted";
            return;
        }
        Instant due = next.toInstant().plusSeconds(jitterSeconds);
        nextDue = due;
        long delayNanos = Math.max(0, Duration.between(clock.instant(), due).toNanos());
        scheduledTick = timer.schedule(this::onCalendarDue,
                delayNanos, TimeUnit.NANOSECONDS);
    }

    private void onCalendarDue() {
        Instant due;
        synchronized (this) {
            if (!running) return;
            due = nextDue == null ? clock.instant() : nextDue;
            lastDue = due;
            Instant schedulingReference = clock.instant();
            scheduleNext(schedulingReference.isBefore(due)
                    ? due : schedulingReference);
        }
        if (foregroundPressure.getAsBoolean()) {
            foregroundPressureSkips.incrementAndGet();
            return;
        }
        if (!cycleActive.compareAndSet(false, true)) {
            overlapsSkipped.incrementAndGet();
            return;
        }
        beginCycle(due);
    }

    private void beginCycle(Instant due) {
        Instant started = clock.instant();
        Instant deadline = started.plus(properties.getMaximumCycleDuration());
        SystemHealthCycleBudget cycleBudget =
                new SystemHealthCycleBudget(properties);
        Scheduler cycleDeadlineScheduler = deadlineScheduler;
        Scheduler cycleMaintenanceScheduler = maintenanceScheduler;
        lastStarted = started;
        cyclesStarted.incrementAndGet();
        if (cycleDeadlineScheduler == null || cycleMaintenanceScheduler == null) {
            failCycle(due, new RejectedExecutionException(
                    "system-health cycle scheduler is unavailable"));
            return;
        }
        try {
            Disposable subscription = Flux.fromIterable(tasks)
                    .concatMap(task -> runTask(
                            task, due, started, deadline, cycleBudget), 1)
                    .collectList()
                    .timeout(properties.getMaximumCycleDuration(),
                            cycleDeadlineScheduler)
                    .subscribeOn(cycleMaintenanceScheduler)
                    .subscribe(results -> completeCycle(
                                    due, results, cycleBudget.snapshot()),
                            failure -> failCycle(due, failure));
            activeCycle = subscription;
            if (!running || !cycleActive.get() || subscription.isDisposed()) {
                subscription.dispose();
                activeCycle = null;
            }
        } catch (RejectedExecutionException saturated) {
            failCycle(due, saturated);
        }
    }

    private Mono<SystemHealthTask.Result> runTask(
            SystemHealthTask task,
            Instant due,
            Instant started,
            Instant deadline,
            SystemHealthCycleBudget cycleBudget) {
        return Mono.defer(() -> {
            if (cycleBudget.exhausted()) {
                return Mono.just(SystemHealthTask.Result.deferred(
                        task.id(), cycleBudget.primaryExhaustedBudget()));
            }
            SystemHealthTask.Context context = cycleBudget.offer(
                    due,
                    started,
                    deadline,
                    maintenanceScheduler,
                    foregroundPressure);
            if (context.foregroundBusy()) {
                return Mono.just(new SystemHealthTask.Result(
                        task.id(), "PAUSED_FOR_FOREGROUND",
                        0, 0, 0, 1, 0, 0, true, "NONE",
                        "FOREGROUND_PRESSURE"));
            }
            return task.run(context)
                    .map(result -> requireTaskResult(task, result))
                    .map(result -> cycleBudget.accept(context, result));
        }).onErrorResume(failure -> Mono.just(
                SystemHealthTask.Result.failure(task.id(), failure)));
    }

    private static SystemHealthTask.Result requireTaskResult(
            SystemHealthTask task, SystemHealthTask.Result result) {
        SystemHealthTask.Result required = Objects.requireNonNull(
                result, "system-health task result");
        if (!task.id().equals(required.taskId())) {
            throw new IllegalArgumentException(
                    "system-health task result id does not match registered task");
        }
        return required;
    }

    private void completeCycle(
            Instant due,
            List<SystemHealthTask.Result> results,
            SystemHealthCycleBudget.Snapshot budget) {
        if (!claimCycleTerminal()) return;
        Map<String, SystemHealthTask.Result> byTask = new LinkedHashMap<>();
        boolean failed = false;
        for (SystemHealthTask.Result result : results) {
            byTask.put(result.taskId(), result);
            failed |= result.failed() > 0;
        }
        lastObservation.set(new CycleObservation(Map.copyOf(byTask), budget));
        Instant completed = clock.instant();
        lastCompleted = completed;
        if (failed) {
            cyclesFailed.incrementAndGet();
            lastFailureCategory = "TaskFailure";
        } else {
            cyclesCompleted.incrementAndGet();
            lastSuccessful = completed;
            lastSuccessfulDue = due;
            lastFailureCategory = "NONE";
        }
    }

    private void failCycle(Instant due, Throwable failure) {
        if (!claimCycleTerminal()) return;
        cyclesFailed.incrementAndGet();
        Throwable cause = failure == null ? null
                : reactor.core.Exceptions.unwrap(failure);
        if (cause instanceof java.util.concurrent.TimeoutException) {
            cyclesTimedOut.incrementAndGet();
        }
        lastCompleted = clock.instant();
        lastFailureCategory = cause == null ? "UnknownFailure"
                : cause.getClass().getSimpleName();
    }

    private boolean claimCycleTerminal() {
        if (!cycleActive.compareAndSet(true, false)) return false;
        activeCycle = null;
        return true;
    }

    /** Sanitized process-local status; it contains no client or filesystem identity. */
    public Map<String, Object> status() {
        CycleObservation observation = lastObservation.get();
        Map<String, SystemHealthTask.Result> observed = observation.results();
        Map<String, Object> taskStatus = new LinkedHashMap<>();
        for (SystemHealthTask task : tasks) {
            taskStatus.put(task.id(), taskStatus(task, observed.get(task.id())));
        }
        Readiness readiness = readiness();
        Map<String, Object> pressureStatus = foregroundPressureStatus();
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("enabled", properties.isEnabled());
        result.put("running", running);
        result.put("calendar", properties.getCron());
        result.put("timeZone", properties.getZone());
        result.put("maximumCycleDuration",
                properties.getMaximumCycleDuration().toString());
        result.put("nextDue", instant(nextDue));
        result.put("lastDue", instant(lastDue));
        result.put("lastStarted", instant(lastStarted));
        result.put("lastCompleted", instant(lastCompleted));
        result.put("lastSuccessful", instant(lastSuccessful));
        result.put("lastSuccessfulDue", instant(lastSuccessfulDue));
        result.put("readinessRequired", properties.isReadinessRequired());
        result.put("overdueTolerance", properties.getOverdueTolerance().toString());
        result.put("overdue", readiness.overdue());
        result.put("overdueSince", instant(readiness.overdueSince()));
        result.put("overdueReason", readiness.overdueReason());
        result.put("readiness", readiness.ready() ? "ready" : "not-ready");
        result.put("readinessReason", readiness.reason());
        result.put("active", cycleActive.get());
        result.put("cyclesStarted", cyclesStarted.get());
        result.put("cyclesCompleted", cyclesCompleted.get());
        result.put("cyclesFailed", cyclesFailed.get());
        result.put("cyclesTimedOut", cyclesTimedOut.get());
        result.put("cyclesCancelledOnShutdown",
                cyclesCancelledOnShutdown.get());
        result.put("overlapsSkipped", overlapsSkipped.get());
        result.put("foregroundPressureSkips", foregroundPressureSkips.get());
        result.put("pausedForForeground", pressureStatus.get("busy"));
        result.put("foregroundPressure", pressureStatus);
        result.put("lastFailureCategory", lastFailureCategory);
        result.put("cycleBudget", cycleBudgetStatus(observation.budget()));
        result.put("tasks", Map.copyOf(taskStatus));
        return Map.copyOf(result);
    }

    private static Map<String, Object> taskStatus(
            SystemHealthTask task, SystemHealthTask.Result observed) {
        SystemHealthTask.ProviderSnapshot provider;
        String providerStatusFailureCategory = "NONE";
        try {
            provider = Objects.requireNonNull(
                    task.providerSnapshot(), "provider snapshot");
        } catch (RuntimeException failure) {
            provider = new SystemHealthTask.ProviderSnapshot(
                    "unavailable", false, false, -1);
            providerStatusFailureCategory = failure.getClass().getSimpleName();
        }

        Map<String, Object> status = new LinkedHashMap<>();
        status.put("providerAvailability", provider.availability());
        status.put("providerStatusFailureCategory", providerStatusFailureCategory);
        status.put("cursorSupported", provider.cursorSupported());
        status.put("cursorPresent", provider.cursorPresent());
        status.put("backlogEstimate", provider.backlogEstimate() < 0
                ? "not-estimated" : provider.backlogEstimate());
        status.put("executionState", observed == null
                ? "pending-first-run"
                : "DEFERRED_BY_CYCLE_BUDGET".equals(observed.outcome())
                        ? "deferred-cycle-budget" : "observed");
        status.put("outcome", observed == null
                ? "PENDING_FIRST_RUN" : observed.outcome());
        status.put("scanned", observed == null ? 0L : observed.scanned());
        status.put("repaired", observed == null ? 0L : observed.repaired());
        status.put("deleted", observed == null ? 0L : observed.deleted());
        status.put("skipped", observed == null ? 0L : observed.skipped());
        status.put("blocked", observed == null ? 0L : observed.blocked());
        status.put("failed", observed == null ? 0L : observed.failed());
        status.put("inspectedBytes", observed == null
                ? 0L : observed.inspectedBytes());
        status.put("incomplete", observed != null && observed.incomplete());
        String failureCategory = observed == null
                ? "NONE" : observed.failureCategory();
        status.put("failureCategory", failureCategory);
        status.put("lastFailureCategory", failureCategory);
        status.put("exhaustedBudget", observed == null
                ? "NONE" : observed.exhaustedBudget());
        return Map.copyOf(status);
    }

    private Map<String, Object> foregroundPressureStatus() {
        Map<String, Object> status = new LinkedHashMap<>();
        if (foregroundPressure instanceof SystemHealthPressure pressure) {
            SystemHealthPressure.Snapshot snapshot = pressure.snapshot();
            status.put("busy", snapshot.busy());
            status.put("activeS3Requests", snapshot.activeS3Requests());
            status.put("activeS3RequestThreshold",
                    snapshot.activeS3RequestThreshold());
            status.put("activeFilesystemAioTasks",
                    snapshot.activeFilesystemAioTasks());
            status.put("activeFilesystemAioTaskThreshold",
                    snapshot.activeFilesystemAioTaskThreshold());
            status.put("queuedFilesystemAioTasks",
                    snapshot.queuedFilesystemAioTasks());
            status.put("queuedFilesystemAioTaskThreshold",
                    snapshot.queuedFilesystemAioTaskThreshold());
            status.put("reasons", snapshot.reasons());
        } else {
            boolean busy = foregroundPressure.getAsBoolean();
            status.put("busy", busy);
            status.put("activeS3Requests", "not-observed");
            status.put("activeS3RequestThreshold", "not-configured");
            status.put("activeFilesystemAioTasks", "not-observed");
            status.put("activeFilesystemAioTaskThreshold", "not-configured");
            status.put("queuedFilesystemAioTasks", "not-observed");
            status.put("queuedFilesystemAioTaskThreshold", "not-configured");
            status.put("reasons", busy
                    ? List.of("EXTERNAL_FOREGROUND_PRESSURE") : List.of());
        }
        return Map.copyOf(status);
    }

    private Map<String, Object> cycleBudgetStatus(
            SystemHealthCycleBudget.Snapshot observed) {
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("state", observed == null ? "pending-first-run" : "observed");
        status.put("maximumRecords", observed == null
                ? properties.getMaximumRecords() : observed.maximumRecords());
        status.put("consumedRecords", observed == null ? 0L : observed.consumedRecords());
        status.put("remainingRecords", observed == null
                ? properties.getMaximumRecords() : observed.remainingRecords());
        status.put("maximumInspectedBytes", observed == null
                ? properties.getMaximumInspectedBytes()
                : observed.maximumInspectedBytes());
        status.put("consumedInspectedBytes", observed == null
                ? 0L : observed.consumedInspectedBytes());
        status.put("remainingInspectedBytes", observed == null
                ? properties.getMaximumInspectedBytes()
                : observed.remainingInspectedBytes());
        status.put("maximumRepairs", observed == null
                ? properties.getMaximumRepairs() : observed.maximumRepairs());
        status.put("consumedRepairs", observed == null ? 0L : observed.consumedRepairs());
        status.put("remainingRepairs", observed == null
                ? properties.getMaximumRepairs() : observed.remainingRepairs());
        status.put("maximumDeletions", observed == null
                ? properties.getMaximumDeletions() : observed.maximumDeletions());
        status.put("consumedDeletions", observed == null
                ? 0L : observed.consumedDeletions());
        status.put("remainingDeletions", observed == null
                ? properties.getMaximumDeletions() : observed.remainingDeletions());
        status.put("incomplete", observed != null && observed.incomplete());
        status.put("exhaustedBudgets", observed == null
                ? List.of() : observed.exhaustedBudgets());
        return Map.copyOf(status);
    }

    /** Atomic-only freshness assessment; evaluating readiness never activates a task. */
    public Readiness readiness() {
        SystemHealthTimelinessPolicy.Assessment timeliness =
                timeliness(clock.instant());
        if (!properties.isReadinessRequired()) {
            return new Readiness(true, "POLICY_NOT_REQUIRED",
                    timeliness.overdue(), timeliness.overdueSince(),
                    timeliness.reason());
        }
        if (!properties.isEnabled()) {
            return new Readiness(false, "CALENDAR_DISABLED",
                    timeliness.overdue(), timeliness.overdueSince(),
                    timeliness.reason());
        }
        if (!running) {
            return new Readiness(false, "CALENDAR_NOT_RUNNING",
                    timeliness.overdue(), timeliness.overdueSince(),
                    timeliness.reason());
        }
        if (timeliness.overdue()) {
            return new Readiness(false, timeliness.reason(), true,
                    timeliness.overdueSince(), timeliness.reason());
        }
        return new Readiness(true, "CALENDAR_FRESH", false, null, "NONE");
    }

    SystemHealthTimelinessPolicy.Assessment timeliness(Instant now) {
        return SystemHealthTimelinessPolicy.assess(
                now, nextDue, lastDue, lastSuccessfulDue,
                properties.getOverdueTolerance());
    }

    private static String instant(Instant value) {
        return value == null ? "never" : value.toString();
    }

    public record Readiness(
            boolean ready,
            String reason,
            boolean overdue,
            Instant overdueSince,
            String overdueReason) {}

    private record CycleObservation(
            Map<String, SystemHealthTask.Result> results,
            SystemHealthCycleBudget.Snapshot budget) {
        private CycleObservation {
            results = Map.copyOf(results);
        }
    }

    @Override
    public synchronized void stop() {
        if (!running && timer == null && worker == null) return;
        running = false;
        nextDue = null;
        ScheduledFuture<?> tick = scheduledTick;
        scheduledTick = null;
        if (tick != null) tick.cancel(false);

        boolean cancelledActiveCycle = cycleActive.compareAndSet(true, false);
        Disposable cycle = activeCycle;
        activeCycle = null;
        if (cycle != null) cycle.dispose();
        if (cancelledActiveCycle) {
            cyclesFailed.incrementAndGet();
            cyclesCancelledOnShutdown.incrementAndGet();
            lastCompleted = clock.instant();
            lastFailureCategory = "ShutdownCancellation";
        }

        if (timer != null) timer.shutdownNow();
        timer = null;
        deadlineScheduler = null;
        if (maintenanceScheduler != null) maintenanceScheduler.dispose();
        maintenanceScheduler = null;
        if (worker != null) {
            worker.shutdownNow();
            try {
                worker.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        worker = null;
    }

    @Override
    public void stop(Runnable callback) {
        try {
            stop();
        } finally {
            callback.run();
        }
    }

    @Override public boolean isRunning() { return running; }
    @Override public boolean isAutoStartup() { return true; }
    @Override public int getPhase() { return Integer.MIN_VALUE + 200; }
    @Override public void close() { stop(); }

    private static ThreadFactory namedDaemonThreads(String prefix) {
        AtomicInteger sequence = new AtomicInteger();
        return task -> {
            Thread thread = new Thread(task, prefix + sequence.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    private static void requireUniqueTaskIds(List<SystemHealthTask> tasks) {
        java.util.Set<String> identifiers = new java.util.HashSet<>();
        for (SystemHealthTask task : tasks) {
            String id = task.id();
            if (id == null || id.isBlank()) {
                throw new IllegalArgumentException(
                        "system-health task id is required");
            }
            if (!identifiers.add(id)) {
                throw new IllegalArgumentException(
                        "duplicate system-health task id: " + id);
            }
        }
    }

    private static String requireIdentity(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("system-health instance identity is required");
        }
        return value;
    }
}
