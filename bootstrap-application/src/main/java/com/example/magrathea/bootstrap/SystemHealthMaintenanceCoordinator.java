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
    private final AtomicLong overlapsSkipped = new AtomicLong();
    private final AtomicLong foregroundPressureSkips = new AtomicLong();
    private final AtomicReference<Map<String, SystemHealthTask.Result>> lastResults =
            new AtomicReference<>(Map.of());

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
        this.tasks.sort(Comparator.comparingInt(SystemHealthTask::order)
                .thenComparing(SystemHealthTask::id));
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
        lastStarted = started;
        cyclesStarted.incrementAndGet();
        SystemHealthTask.Context context = new SystemHealthTask.Context(
                started,
                started.plus(properties.getMaximumCycleDuration()),
                maintenanceScheduler,
                properties.getMaximumRecords(),
                properties.getMaximumRepairs(),
                properties.getMaximumDeletions(),
                properties.getMaximumInspectedBytes(),
                foregroundPressure);
        try {
            Disposable subscription = Flux.fromIterable(tasks)
                    .concatMap(task -> Mono.defer(() -> context.foregroundBusy()
                                    ? Mono.just(new SystemHealthTask.Result(
                                            task.id(), "PAUSED_FOR_FOREGROUND",
                                            0, 0, 0, 1, 0, 0, true, "NONE"))
                                    : task.run(context))
                            .onErrorResume(failure -> Mono.just(
                                    SystemHealthTask.Result.failure(task.id(), failure))), 1)
                    .collectList()
                    .timeout(properties.getMaximumCycleDuration())
                    .subscribeOn(maintenanceScheduler)
                    .subscribe(results -> completeCycle(due, results),
                            failure -> failCycle(due, failure));
            activeCycle = subscription;
            if (subscription.isDisposed()) activeCycle = null;
        } catch (RejectedExecutionException saturated) {
            failCycle(due, saturated);
        }
    }

    private void completeCycle(
            Instant due, List<SystemHealthTask.Result> results) {
        Map<String, SystemHealthTask.Result> byTask = new LinkedHashMap<>();
        boolean failed = false;
        for (SystemHealthTask.Result result : results) {
            byTask.put(result.taskId(), result);
            failed |= result.failed() > 0;
        }
        lastResults.set(Map.copyOf(byTask));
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
        finishCycle();
    }

    private void failCycle(Instant due, Throwable failure) {
        cyclesFailed.incrementAndGet();
        lastCompleted = clock.instant();
        lastFailureCategory = failure == null ? "UnknownFailure"
                : failure.getClass().getSimpleName();
        finishCycle();
    }

    private void finishCycle() {
        activeCycle = null;
        cycleActive.set(false);
    }

    /** Sanitized process-local status; it contains no client or filesystem identity. */
    public Map<String, Object> status() {
        Map<String, Object> taskStatus = new LinkedHashMap<>();
        lastResults.get().forEach((id, result) -> taskStatus.put(id, Map.ofEntries(
                Map.entry("outcome", result.outcome()),
                Map.entry("scanned", result.scanned()),
                Map.entry("repaired", result.repaired()),
                Map.entry("deleted", result.deleted()),
                Map.entry("skipped", result.skipped()),
                Map.entry("blocked", result.blocked()),
                Map.entry("failed", result.failed()),
                Map.entry("incomplete", result.incomplete()),
                Map.entry("failureCategory", result.failureCategory()))));
        Readiness readiness = readiness();
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("enabled", properties.isEnabled());
        result.put("running", running);
        result.put("calendar", properties.getCron());
        result.put("timeZone", properties.getZone());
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
        result.put("overlapsSkipped", overlapsSkipped.get());
        result.put("foregroundPressureSkips", foregroundPressureSkips.get());
        result.put("pausedForForeground", foregroundPressure.getAsBoolean());
        result.put("lastFailureCategory", lastFailureCategory);
        result.put("tasks", Map.copyOf(taskStatus));
        return Map.copyOf(result);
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


    @Override
    public synchronized void stop() {
        if (!running && timer == null && worker == null) return;
        running = false;
        ScheduledFuture<?> tick = scheduledTick;
        scheduledTick = null;
        if (tick != null) tick.cancel(false);
        Disposable cycle = activeCycle;
        activeCycle = null;
        if (cycle != null) cycle.dispose();
        cycleActive.set(false);
        if (timer != null) timer.shutdownNow();
        timer = null;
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

    private static String requireIdentity(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("system-health instance identity is required");
        }
        return value;
    }
}
