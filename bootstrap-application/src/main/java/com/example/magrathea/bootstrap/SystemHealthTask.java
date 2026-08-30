package com.example.magrathea.bootstrap;

import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.time.Instant;
import java.util.Objects;
import java.util.function.BooleanSupplier;

/** Timer-free bounded work discovered from authoritative state by the system-health calendar. */
public interface SystemHealthTask {

    String id();

    default int order() { return 0; }

    /**
     * Constant or atomic-only provider evidence. Implementations must not perform I/O,
     * activate work, advance a cursor, or allocate an execution resource.
     */
    default ProviderSnapshot providerSnapshot() {
        return ProviderSnapshot.available(false, false);
    }

    Mono<Result> run(Context context);

    record Context(
            Instant cycleDueAt,
            Instant cycleStartedAt,
            Instant cycleDeadline,
            Scheduler maintenanceScheduler,
            int maximumRecords,
            int maximumRepairs,
            int maximumDeletions,
            long maximumInspectedBytes,
            BooleanSupplier foregroundPressure) {
        public Context {
            Objects.requireNonNull(cycleDueAt, "cycleDueAt");
            Objects.requireNonNull(cycleStartedAt, "cycleStartedAt");
            Objects.requireNonNull(cycleDeadline, "cycleDeadline");
            Objects.requireNonNull(maintenanceScheduler, "maintenanceScheduler");
            if (cycleDueAt.isAfter(cycleStartedAt)) {
                throw new IllegalArgumentException(
                        "system-health cycle started before its due identity");
            }
            if (cycleDeadline.isBefore(cycleStartedAt)) {
                throw new IllegalArgumentException("system-health cycle deadline precedes its start");
            }
            Objects.requireNonNull(foregroundPressure, "foregroundPressure");
            if (maximumRecords <= 0 || maximumRepairs <= 0
                    || maximumDeletions <= 0 || maximumInspectedBytes <= 0) {
                throw new IllegalArgumentException("system-health task budgets must be positive");
            }
        }

        public boolean foregroundBusy() {
            return foregroundPressure.getAsBoolean();
        }
    }

    record ProviderSnapshot(
            String availability,
            boolean cursorSupported,
            boolean cursorPresent,
            long backlogEstimate) {
        public ProviderSnapshot {
            availability = requireText(availability, "availability");
            if (!availability.equals("available")
                    && !availability.equals("unavailable")) {
                throw new IllegalArgumentException(
                        "provider availability must be available or unavailable");
            }
            if (cursorPresent && !cursorSupported) {
                throw new IllegalArgumentException(
                        "cursor cannot be present when cursor support is false");
            }
            if (backlogEstimate < -1) {
                throw new IllegalArgumentException(
                        "backlog estimate must be non-negative or -1 for not-estimated");
            }
        }

        public static ProviderSnapshot available(
                boolean cursorSupported, boolean cursorPresent) {
            return new ProviderSnapshot(
                    "available", cursorSupported, cursorPresent, -1);
        }
    }

    record Result(
            String taskId,
            String outcome,
            long scanned,
            long repaired,
            long deleted,
            long skipped,
            long blocked,
            long failed,
            long inspectedBytes,
            boolean incomplete,
            String failureCategory,
            String exhaustedBudget) {
        public Result {
            taskId = requireText(taskId, "taskId");
            outcome = requireText(outcome, "outcome");
            failureCategory = failureCategory == null ? "NONE"
                    : requireText(failureCategory, "failureCategory");
            exhaustedBudget = exhaustedBudget == null ? "NONE"
                    : requireText(exhaustedBudget, "exhaustedBudget");
            if (scanned < 0 || repaired < 0 || deleted < 0 || skipped < 0
                    || blocked < 0 || failed < 0 || inspectedBytes < 0) {
                throw new IllegalArgumentException("system-health result counters must be non-negative");
            }
            if ((incomplete && "NONE".equals(exhaustedBudget))
                    || (!incomplete && !"NONE".equals(exhaustedBudget))) {
                throw new IllegalArgumentException(
                        "incomplete result and exhausted budget must agree");
            }
            if (failed > 0 && "NONE".equals(failureCategory)) {
                throw new IllegalArgumentException(
                        "failed result requires a failure category");
            }
        }

        public Result(
                String taskId,
                String outcome,
                long scanned,
                long repaired,
                long deleted,
                long skipped,
                long blocked,
                long failed,
                boolean incomplete,
                String failureCategory,
                String exhaustedBudget) {
            this(taskId, outcome, scanned, repaired, deleted, skipped, blocked,
                    failed, 0, incomplete, failureCategory, exhaustedBudget);
        }

        public Result(
                String taskId,
                String outcome,
                long scanned,
                long repaired,
                long deleted,
                long skipped,
                long blocked,
                long failed,
                boolean incomplete,
                String failureCategory) {
            this(taskId, outcome, scanned, repaired, deleted, skipped, blocked,
                    failed, 0, incomplete, failureCategory,
                    incomplete ? "UNSPECIFIED_BOUND" : "NONE");
        }

        public static Result failure(String taskId, Throwable failure) {
            String category = failure == null ? "UnknownFailure"
                    : failure.getClass().getSimpleName();
            return new Result(taskId, "FAILED", 0, 0, 0, 0, 0, 1,
                    true, category, "FAILURE");
        }

        public static Result deferred(String taskId, String exhaustedBudget) {
            return new Result(taskId, "DEFERRED_BY_CYCLE_BUDGET",
                    0, 0, 0, 0, 0, 0, true, "NONE", exhaustedBudget);
        }
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }
}
