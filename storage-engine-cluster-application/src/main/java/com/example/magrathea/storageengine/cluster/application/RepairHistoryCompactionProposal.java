package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;
import java.util.Objects;

/**
 * Consensus proposal bounding snapshot growth by compacting terminal ({@code SUCCEEDED} and
 * {@code OBSOLETE}) repair jobs updated on or before {@code completedBefore} while leaving active
 * and blocked obligations untouched (arc42 §11 Risk #23, ADR 0135).
 */
public record RepairHistoryCompactionProposal(
        String commandId,
        Instant completedBefore,
        int maxRetainedTerminalJobs) {

    public RepairHistoryCompactionProposal {
        if (commandId == null || commandId.isBlank()) {
            throw new IllegalArgumentException("commandId is required");
        }
        Objects.requireNonNull(completedBefore, "completedBefore is required");
        if (maxRetainedTerminalJobs < 0) {
            throw new IllegalArgumentException("maxRetainedTerminalJobs must be >= 0");
        }
    }
}
