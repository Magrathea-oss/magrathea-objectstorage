package com.example.magrathea.tablestore.domain;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Immutable Apache Iceberg v2 Table Snapshot, Snapshot Ref (branch/tag), and Metadata Log Entry.
 */
public record TableSnapshot(
        long snapshotId,
        Long parentSnapshotId,
        long sequenceNumber,
        long timestampMillis,
        String manifestList,
        Map<String, String> summary,
        Integer schemaId) {

    public record TableRef(
            String name,
            long snapshotId,
            String type,
            Long maxRefAgeMs,
            Long maxSnapshotAgeMs,
            Integer minSnapshotsToKeep) {
        public TableRef {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("ref name is required");
            }
            name = name.trim();
            type = (type == null || type.isBlank()) ? "branch" : type.trim().toLowerCase();
        }

        public static TableRef mainBranch(long snapshotId) {
            return new TableRef("main", snapshotId, "branch", null, null, null);
        }
    }

    public record MetadataLogEntry(long timestampMillis, String metadataFile) {
        public MetadataLogEntry {
            if (metadataFile == null || metadataFile.isBlank()) {
                throw new IllegalArgumentException("metadataFile is required");
            }
        }
    }

    public record SnapshotLogEntry(long timestampMillis, long snapshotId) {
    }

    public TableSnapshot {
        if (manifestList == null || manifestList.isBlank()) {
            throw new IllegalArgumentException("manifestList location is required");
        }
        manifestList = manifestList.trim();
        Map<String, String> cleanSummary = new LinkedHashMap<>();
        if (summary != null) {
            cleanSummary.putAll(summary);
        }
        cleanSummary.putIfAbsent("operation", "append");
        summary = Map.copyOf(cleanSummary);
    }

    public String operation() {
        return summary.getOrDefault("operation", "append");
    }
}
