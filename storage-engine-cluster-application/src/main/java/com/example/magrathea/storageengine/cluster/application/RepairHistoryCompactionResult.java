package com.example.magrathea.storageengine.cluster.application;

/**
 * Deterministic consensus outcome of a terminal repair history compaction command (ADR 0135).
 */
public record RepairHistoryCompactionResult(
        String commandId,
        int compactedJobs,
        int compactedCommandResults,
        int remainingTerminalJobs,
        int activeJobsUntouched) {

    public RepairHistoryCompactionResult {
        if (commandId == null || commandId.isBlank()) {
            throw new IllegalArgumentException("commandId is required");
        }
        if (compactedJobs < 0 || compactedCommandResults < 0
                || remainingTerminalJobs < 0 || activeJobsUntouched < 0) {
            throw new IllegalArgumentException("compaction counts must be non-negative");
        }
    }
}
