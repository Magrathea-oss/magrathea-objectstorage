package com.example.magrathea.tablestore.domain;

import java.util.List;
import java.util.Map;

/**
 * Atomic metadata mutations defined by the Apache Iceberg REST Catalog v1 OpenAPI specification
 * ({@code CommitTableRequest.updates}).
 */
public sealed interface TableUpdate {

    record AssignUuid(String uuid) implements TableUpdate {}

    record UpgradeFormatVersion(int formatVersion) implements TableUpdate {}

    record AddSchema(TableSchema schema, Integer lastColumnId) implements TableUpdate {}

    record SetCurrentSchema(int schemaId) implements TableUpdate {}

    record AddPartitionSpec(PartitionSpec spec) implements TableUpdate {}

    record SetDefaultSpec(int specId) implements TableUpdate {}

    record AddSnapshot(TableSnapshot snapshot) implements TableUpdate {}

    record SetSnapshotRef(
            String refName,
            long snapshotId,
            String type,
            Long maxRefAgeMs,
            Long maxSnapshotAgeMs,
            Integer minSnapshotsToKeep) implements TableUpdate {}

    record RemoveSnapshots(List<Long> snapshotIds) implements TableUpdate {}

    record RemoveSnapshotRef(String refName) implements TableUpdate {}

    record SetLocation(String location) implements TableUpdate {}

    record SetProperties(Map<String, String> updates) implements TableUpdate {}

    record RemoveProperties(List<String> removals) implements TableUpdate {}

    record SetDefaultSortOrder(int sortOrderId) implements TableUpdate {}
}
