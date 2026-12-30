package com.example.magrathea.tablestore.domain;

/**
 * Atomic compare-and-swap (CAS) preconditions defined by the Apache Iceberg REST Catalog v1
 * OpenAPI specification ({@code CommitTableRequest.requirements}).
 */
public sealed interface TableRequirement {

    /** {@code assert-create}: table must not exist yet. */
    record AssertCreate() implements TableRequirement {}

    /** {@code assert-table-uuid}: table UUID must match {@code uuid}. */
    record AssertTableUuid(String uuid) implements TableRequirement {}

    /**
     * {@code assert-ref-snapshot-id}: named ref ({@code main} or branch/tag) must point to
     * {@code snapshotId} (or {@code null} if the ref does not exist yet).
     */
    record AssertRefSnapshotId(String ref, Long snapshotId) implements TableRequirement {}

    /** {@code assert-last-assigned-field-id}: table {@code lastColumnId} must match. */
    record AssertLastAssignedFieldId(int lastAssignedFieldId) implements TableRequirement {}

    /** {@code assert-current-schema-id}: table {@code currentSchemaId} must match. */
    record AssertCurrentSchemaId(int currentSchemaId) implements TableRequirement {}

    /** {@code assert-last-assigned-partition-id}: table {@code lastPartitionId} must match. */
    record AssertLastAssignedPartitionId(int lastAssignedPartitionId) implements TableRequirement {}

    /** {@code assert-default-spec-id}: table {@code defaultSpecId} must match. */
    record AssertDefaultSpecId(int defaultSpecId) implements TableRequirement {}

    /** {@code assert-default-sort-order-id}: table {@code defaultSortOrderId} must match. */
    record AssertDefaultSortOrderId(int defaultSortOrderId) implements TableRequirement {}
}
