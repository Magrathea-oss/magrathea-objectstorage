package com.example.magrathea.tablestore.domain;

/**
 * Automated table-bucket maintenance policy governing Iceberg snapshot expiration and unreferenced
 * orphan file reclamation on the zero-jitter system-health calendar.
 */
public record TableMaintenancePolicy(
        boolean snapshotExpirationEnabled,
        int maxSnapshotAgeHours,
        int minSnapshotsToKeep,
        boolean orphanFileCleanupEnabled,
        int orphanMinAgeHours) {

    public TableMaintenancePolicy {
        if (maxSnapshotAgeHours <= 0) {
            throw new IllegalArgumentException("maxSnapshotAgeHours must be > 0");
        }
        if (minSnapshotsToKeep < 1) {
            throw new IllegalArgumentException("minSnapshotsToKeep must be >= 1");
        }
        if (orphanMinAgeHours <= 0) {
            throw new IllegalArgumentException("orphanMinAgeHours must be > 0");
        }
    }

    public static TableMaintenancePolicy defaults() {
        return new TableMaintenancePolicy(true, 120, 3, true, 24);
    }
}
