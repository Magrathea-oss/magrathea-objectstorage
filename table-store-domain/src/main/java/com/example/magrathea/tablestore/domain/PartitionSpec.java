package com.example.magrathea.tablestore.domain;

import java.util.List;

/**
 * Apache Iceberg v2 Partition Specification and partition transform fields.
 */
public record PartitionSpec(
        int specId,
        List<PartitionField> fields) {

    public record PartitionField(
            int sourceId,
            int fieldId,
            String name,
            String transform) {
        public PartitionField {
            if (sourceId <= 0) {
                throw new IllegalArgumentException("sourceId must be > 0");
            }
            if (fieldId <= 0) {
                throw new IllegalArgumentException("fieldId must be > 0");
            }
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("partition field name must not be blank");
            }
            if (transform == null || transform.isBlank()) {
                throw new IllegalArgumentException("partition transform must not be blank");
            }
            name = name.trim();
            transform = transform.trim();
        }
    }

    public PartitionSpec {
        if (specId < 0) {
            throw new IllegalArgumentException("specId must be >= 0");
        }
        fields = fields == null ? List.of() : List.copyOf(fields);
    }

    public static PartitionSpec unpartitioned() {
        return new PartitionSpec(0, List.of());
    }

    public int highestPartitionFieldId() {
        int max = 999;
        for (PartitionField pf : fields) {
            if (pf.fieldId() > max) {
                max = pf.fieldId();
            }
        }
        return max;
    }

    public PartitionSpec withSpecId(int nextSpecId) {
        return new PartitionSpec(nextSpecId, fields);
    }
}
