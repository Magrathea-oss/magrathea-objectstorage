package com.example.magrathea.tablestore.domain;

import java.util.List;
import java.util.Objects;

/**
 * Apache Iceberg v2 Table Schema and strongly typed column definitions.
 */
public record TableSchema(
        int schemaId,
        List<TableField> fields,
        List<Integer> identifierFieldIds) {

    public record TableField(
            int id,
            String name,
            boolean required,
            String type,
            String doc) {
        public TableField {
            if (id <= 0) {
                throw new IllegalArgumentException("Field id must be > 0");
            }
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("Field name must not be blank");
            }
            if (type == null || type.isBlank()) {
                throw new IllegalArgumentException("Field type must not be blank");
            }
            name = name.trim();
            type = type.trim();
            doc = (doc == null || doc.isBlank()) ? null : doc.trim();
        }
    }

    public TableSchema {
        if (schemaId < 0) {
            throw new IllegalArgumentException("schemaId must be >= 0");
        }
        fields = fields == null ? List.of() : List.copyOf(fields);
        identifierFieldIds = identifierFieldIds == null ? List.of() : List.copyOf(identifierFieldIds);
    }

    public static TableSchema empty() {
        return new TableSchema(0, List.of(), List.of());
    }

    public int highestFieldId() {
        int max = 0;
        for (TableField f : fields) {
            if (f.id() > max) {
                max = f.id();
            }
        }
        return max;
    }

    public TableSchema withSchemaId(int nextId) {
        return new TableSchema(nextId, fields, identifierFieldIds);
    }

    public TableField findFieldByName(String columnName) {
        Objects.requireNonNull(columnName, "columnName");
        for (TableField f : fields) {
            if (f.name().equalsIgnoreCase(columnName)) {
                return f;
            }
        }
        return null;
    }
}
