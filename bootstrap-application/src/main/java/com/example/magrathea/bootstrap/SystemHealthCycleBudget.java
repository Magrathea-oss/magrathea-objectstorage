package com.example.magrathea.bootstrap;

import reactor.core.scheduler.Scheduler;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.BooleanSupplier;

/**
 * Mutable cycle-local accounting owned exclusively by the maintenance coordinator.
 * Tasks execute serially and receive only the quota left by previously accepted results.
 */
final class SystemHealthCycleBudget {

    static final String RECORD_LIMIT = "RECORD_LIMIT";
    static final String BYTE_LIMIT = "BYTE_LIMIT";
    static final String REPAIR_LIMIT = "REPAIR_LIMIT";
    static final String DELETION_LIMIT = "DELETION_LIMIT";

    private final int maximumRecords;
    private final int maximumRepairs;
    private final int maximumDeletions;
    private final long maximumInspectedBytes;
    private int remainingRecords;
    private int remainingRepairs;
    private int remainingDeletions;
    private long remainingInspectedBytes;
    private boolean taskIncomplete;

    SystemHealthCycleBudget(SystemHealthProperties properties) {
        Objects.requireNonNull(properties, "properties");
        this.maximumRecords = properties.getMaximumRecords();
        this.maximumRepairs = properties.getMaximumRepairs();
        this.maximumDeletions = properties.getMaximumDeletions();
        this.maximumInspectedBytes = properties.getMaximumInspectedBytes();
        this.remainingRecords = maximumRecords;
        this.remainingRepairs = maximumRepairs;
        this.remainingDeletions = maximumDeletions;
        this.remainingInspectedBytes = maximumInspectedBytes;
    }

    synchronized boolean exhausted() {
        return remainingRecords == 0
                || remainingRepairs == 0
                || remainingDeletions == 0
                || remainingInspectedBytes == 0;
    }

    synchronized String primaryExhaustedBudget() {
        List<String> exhausted = exhaustedBudgets();
        return exhausted.isEmpty() ? "NONE" : exhausted.get(0);
    }

    synchronized SystemHealthTask.Context offer(
            Instant cycleDueAt,
            Instant cycleStartedAt,
            Instant cycleDeadline,
            Scheduler maintenanceScheduler,
            BooleanSupplier foregroundPressure) {
        if (exhausted()) {
            throw new IllegalStateException(
                    "system-health cycle budget is already exhausted");
        }
        return new SystemHealthTask.Context(
                cycleDueAt,
                cycleStartedAt,
                cycleDeadline,
                maintenanceScheduler,
                remainingRecords,
                remainingRepairs,
                remainingDeletions,
                remainingInspectedBytes,
                foregroundPressure);
    }

    synchronized SystemHealthTask.Result accept(
            SystemHealthTask.Context offered,
            SystemHealthTask.Result result) {
        Objects.requireNonNull(offered, "offered");
        Objects.requireNonNull(result, "result");
        requireWithin("records", result.scanned(), offered.maximumRecords());
        requireWithin("repairs", result.repaired(), offered.maximumRepairs());
        requireWithin("deletions", result.deleted(), offered.maximumDeletions());
        requireWithin("inspected bytes", result.inspectedBytes(),
                offered.maximumInspectedBytes());

        remainingRecords -= Math.toIntExact(result.scanned());
        remainingRepairs -= Math.toIntExact(result.repaired());
        remainingDeletions -= Math.toIntExact(result.deleted());
        remainingInspectedBytes -= result.inspectedBytes();
        taskIncomplete |= result.incomplete();
        return result;
    }

    synchronized Snapshot snapshot() {
        return new Snapshot(
                maximumRecords,
                maximumRecords - remainingRecords,
                remainingRecords,
                maximumInspectedBytes,
                maximumInspectedBytes - remainingInspectedBytes,
                remainingInspectedBytes,
                maximumRepairs,
                maximumRepairs - remainingRepairs,
                remainingRepairs,
                maximumDeletions,
                maximumDeletions - remainingDeletions,
                remainingDeletions,
                taskIncomplete || exhausted(),
                exhaustedBudgets());
    }

    private List<String> exhaustedBudgets() {
        List<String> exhausted = new ArrayList<>(4);
        if (remainingRecords == 0) exhausted.add(RECORD_LIMIT);
        if (remainingInspectedBytes == 0) exhausted.add(BYTE_LIMIT);
        if (remainingRepairs == 0) exhausted.add(REPAIR_LIMIT);
        if (remainingDeletions == 0) exhausted.add(DELETION_LIMIT);
        return List.copyOf(exhausted);
    }

    private static void requireWithin(String dimension, long consumed, long offered) {
        if (consumed > offered) {
            throw new IllegalArgumentException(
                    "system-health task exceeded offered " + dimension + " budget");
        }
    }

    record Snapshot(
            int maximumRecords,
            long consumedRecords,
            int remainingRecords,
            long maximumInspectedBytes,
            long consumedInspectedBytes,
            long remainingInspectedBytes,
            int maximumRepairs,
            long consumedRepairs,
            int remainingRepairs,
            int maximumDeletions,
            long consumedDeletions,
            int remainingDeletions,
            boolean incomplete,
            List<String> exhaustedBudgets) {
        Snapshot {
            exhaustedBudgets = List.copyOf(exhaustedBudgets);
        }
    }
}
