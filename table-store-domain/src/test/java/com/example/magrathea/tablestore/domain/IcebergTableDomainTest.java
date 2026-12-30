package com.example.magrathea.tablestore.domain;

import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableCommitConflictException;
import com.example.magrathea.tablestore.domain.TableSchema.TableField;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IcebergTableDomainTest {

    @Test
    void casCommitAdvancesSnapshotsEnforcesRequirementsAndResolvesTimeTravel() {
        TableSchema schema = new TableSchema(
            0,
            List.of(
                new TableField(1, "event_id", true, "long", "Primary event ID"),
                new TableField(2, "region", false, "string", null)),
            List.of(1));
        PartitionSpec spec = new PartitionSpec(
            0,
            List.of(new PartitionSpec.PartitionField(2, 1000, "region", "identity")));

        IcebergTable t0 = IcebergTable.createInitial(
            "analytics-lake",
            List.of("sales"),
            "orders",
            "tbl-analytics-lake",
            schema,
            spec,
            Map.of("write.format.default", "parquet"),
            1_700_000_000_000L);

        TableSnapshot s1 = new TableSnapshot(
            101L,
            null,
            1L,
            1_700_000_010_000L,
            "s3://tbl-analytics-lake/sales/orders/metadata/snap-101.avro",
            Map.of("operation", "append", "added-records", "2"),
            0);

        IcebergTable t1 = t0.applyCommit(
            List.of(
                new TableRequirement.AssertTableUuid(t0.tableUuid()),
                new TableRequirement.AssertRefSnapshotId("main", null),
                new TableRequirement.AssertCurrentSchemaId(0),
                new TableRequirement.AssertLastAssignedFieldId(2)),
            List.of(
                new TableUpdate.AddSnapshot(s1),
                new TableUpdate.SetSnapshotRef("main", 101L, "branch", null, null, null)),
            "commit-1",
            "vtok-2",
            1_700_000_010_000L);

        assertEquals(101L, t1.currentSnapshotId());
        assertEquals(1L, t1.lastSequenceNumber());
        assertEquals(2, t1.metadataRevision());

        // Competing writer asserting stale main ref (null) must fail closed with TableCommitConflictException
        assertThrows(TableCommitConflictException.class, () -> t1.applyCommit(
            List.of(new TableRequirement.AssertRefSnapshotId("main", null)),
            List.of(),
            "stale-commit",
            "vtok-stale",
            1_700_000_015_000L));

        // Second snapshot + time travel resolution
        TableSnapshot s2 = new TableSnapshot(
            202L,
            101L,
            2L,
            1_700_000_060_000L,
            "s3://tbl-analytics-lake/sales/orders/metadata/snap-202.avro",
            Map.of("operation", "append", "added-records", "5"),
            0);
        IcebergTable t2 = t1.applyCommit(
            List.of(new TableRequirement.AssertRefSnapshotId("main", 101L)),
            List.of(
                new TableUpdate.AddSnapshot(s2),
                new TableUpdate.SetSnapshotRef("main", 202L, "branch", null, null, null)),
            "commit-2",
            "vtok-3",
            1_700_000_060_000L);

        assertEquals(101L, t2.resolveTimeTravelSnapshot(101L, null).orElseThrow().snapshotId());
        assertEquals(101L, t2.resolveTimeTravelSnapshot(null, 1_700_000_030_000L).orElseThrow().snapshotId());
        assertEquals(202L, t2.resolveTimeTravelSnapshot(null, 1_700_000_090_000L).orElseThrow().snapshotId());

        // Snapshot expiration keeping minSnapshotsToKeep=1 expires s1 when past maxSnapshotAgeHours
        TableMaintenancePolicy policy = new TableMaintenancePolicy(true, 1, 1, true, 1);
        List<Long> expired = t2.selectExpiredSnapshotIds(policy, 1_700_010_000_000L);
        assertEquals(List.of(101L), expired);
        assertNotNull(t2.tableArn());
        assertTrue(t2.tableArn().startsWith(TableBucket.ARN_PREFIX));
    }
}
