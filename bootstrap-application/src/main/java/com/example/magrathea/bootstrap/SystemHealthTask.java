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

    Mono<Result> run(Context context);

    record Context(
            Instant cycleStartedAt,
            Instant cycleDeadline,
            Scheduler maintenanceScheduler,
            int maximumRecords,
            int maximumRepairs,
            int maximumDeletions,
            long maximumInspectedBytes,
            BooleanSupplier foregroundPressure) {
        public Context {
            Objects.requireNonNull(cycleStartedAt, "cycleStartedAt");
            Objects.requireNonNull(cycleDeadline, "cycleDeadline");
            Objects.requireNonNull(maintenanceScheduler, "maintenanceScheduler");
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

    record Result(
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
        public Result {
            taskId = requireText(taskId, "taskId");
            outcome = requireText(outcome, "outcome");
            failureCategory = failureCategory == null ? "NONE" : failureCategory;
            if (scanned < 0 || repaired < 0 || deleted < 0 || skipped < 0
                    || blocked < 0 || failed < 0) {
                throw new IllegalArgumentException("system-health result counters must be non-negative");
            }
        }

        public static Result failure(String taskId, Throwable failure) {
            String category = failure == null ? "UnknownFailure"
                    : failure.getClass().getSimpleName();
            return new Result(taskId, "FAILED", 0, 0, 0, 0, 0, 1, true, category);
        }

        private static String requireText(String value, String name) {
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException(name + " must not be blank");
            }
            return value;
        }
    }
}
