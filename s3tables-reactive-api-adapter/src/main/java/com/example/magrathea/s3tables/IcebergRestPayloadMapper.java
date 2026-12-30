package com.example.magrathea.s3tables;

import com.example.magrathea.tablestore.application.service.ReactiveIcebergCatalogService.TableChangeSpec;
import com.example.magrathea.tablestore.domain.IcebergTable;
import com.example.magrathea.tablestore.domain.PartitionSpec;
import com.example.magrathea.tablestore.domain.PartitionSpec.PartitionField;
import com.example.magrathea.tablestore.domain.TableRequirement;
import com.example.magrathea.tablestore.domain.TableSchema;
import com.example.magrathea.tablestore.domain.TableSchema.TableField;
import com.example.magrathea.tablestore.domain.TableSnapshot;
import com.example.magrathea.tablestore.domain.TableSnapshot.TableRef;
import com.example.magrathea.tablestore.domain.TableUpdate;
import com.fasterxml.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Pure JSON payload mapper between the Apache Iceberg REST Catalog v1 OpenAPI specification (and
 * AWS S3 Tables JSON payloads) and pure {@code table-store-domain} aggregates.
 */
final class IcebergRestPayloadMapper {

    private IcebergRestPayloadMapper() {}

    static Map<String, Object> toLoadTableResult(
            IcebergTable table,
            String s3Endpoint,
            String region,
            S3TablesAuthenticationSupport.IssuedSession vendedSession) {
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("s3.endpoint", s3Endpoint);
        config.put("s3.path-style-access", "true");
        config.put("s3.region", region);
        config.put("client.region", region);
        if (vendedSession != null && vendedSession.accessKey() != null && !vendedSession.accessKey().isBlank()) {
            config.put("s3.access-key-id", vendedSession.accessKey());
            config.put("s3.secret-access-key", vendedSession.secretKey());
        }

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("metadata-location", table.metadataLocation());
        out.put("metadata", toIcebergV2MetadataMap(table));
        out.put("config", config);
        return out;
    }

    static Map<String, Object> toCommitTableResponse(IcebergTable table) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("metadata-location", table.metadataLocation());
        out.put("metadata", toIcebergV2MetadataMap(table));
        return out;
    }

    static Map<String, Object> toIcebergV2MetadataMap(IcebergTable table) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("format-version", table.formatVersion());
        m.put("table-uuid", table.tableUuid());
        m.put("location", table.location());
        m.put("last-sequence-number", table.lastSequenceNumber());
        m.put("last-updated-ms", table.lastUpdatedMillis());
        m.put("last-column-id", table.lastColumnId());
        m.put("current-schema-id", table.currentSchemaId());
        m.put("schemas", table.schemas().stream().map(IcebergRestPayloadMapper::toSchemaMap).toList());
        m.put("default-spec-id", table.defaultSpecId());
        m.put("partition-specs", table.partitionSpecs().stream().map(IcebergRestPayloadMapper::toSpecMap).toList());
        m.put("last-partition-id", table.lastPartitionId());
        m.put("default-sort-order-id", table.defaultSortOrderId());
        m.put("sort-orders", List.of(Map.of("order-id", 0, "fields", List.of())));
        m.put("properties", table.properties());
        m.put("current-snapshot-id", table.currentSnapshotId() == null ? -1L : table.currentSnapshotId());
        m.put("snapshots", table.snapshots().stream().map(IcebergRestPayloadMapper::toSnapshotMap).toList());
        m.put("snapshot-log", table.snapshotLog().stream()
            .map(e -> Map.of("timestamp-ms", e.timestampMillis(), "snapshot-id", e.snapshotId()))
            .toList());
        m.put("metadata-log", table.metadataLog().stream()
            .map(e -> Map.of("timestamp-ms", e.timestampMillis(), "metadata-file", e.metadataFile()))
            .toList());
        Map<String, Object> refsMap = new LinkedHashMap<>();
        for (Map.Entry<String, TableRef> entry : table.refs().entrySet()) {
            TableRef r = entry.getValue();
            Map<String, Object> rm = new LinkedHashMap<>();
            rm.put("snapshot-id", r.snapshotId());
            rm.put("type", r.type());
            if (r.maxRefAgeMs() != null) rm.put("max-ref-age-ms", r.maxRefAgeMs());
            if (r.maxSnapshotAgeMs() != null) rm.put("max-snapshot-age-ms", r.maxSnapshotAgeMs());
            if (r.minSnapshotsToKeep() != null) rm.put("min-snapshots-to-keep", r.minSnapshotsToKeep());
            refsMap.put(entry.getKey(), rm);
        }
        m.put("refs", refsMap);
        return m;
    }

    static Map<String, Object> toSchemaMap(TableSchema schema) {
        Map<String, Object> sm = new LinkedHashMap<>();
        sm.put("type", "struct");
        sm.put("schema-id", schema.schemaId());
        if (!schema.identifierFieldIds().isEmpty()) {
            sm.put("identifier-field-ids", schema.identifierFieldIds());
        }
        List<Map<String, Object>> fields = new ArrayList<>(schema.fields().size());
        for (TableField f : schema.fields()) {
            Map<String, Object> fm = new LinkedHashMap<>();
            fm.put("id", f.id());
            fm.put("name", f.name());
            fm.put("required", f.required());
            fm.put("type", f.type());
            if (f.doc() != null) fm.put("doc", f.doc());
            fields.add(fm);
        }
        sm.put("fields", fields);
        return sm;
    }

    static Map<String, Object> toSpecMap(PartitionSpec spec) {
        Map<String, Object> pm = new LinkedHashMap<>();
        pm.put("spec-id", spec.specId());
        List<Map<String, Object>> fields = new ArrayList<>(spec.fields().size());
        for (PartitionField pf : spec.fields()) {
            Map<String, Object> fm = new LinkedHashMap<>();
            fm.put("source-id", pf.sourceId());
            fm.put("field-id", pf.fieldId());
            fm.put("name", pf.name());
            fm.put("transform", pf.transform());
            fields.add(fm);
        }
        pm.put("fields", fields);
        return pm;
    }

    static Map<String, Object> toSnapshotMap(TableSnapshot snap) {
        Map<String, Object> sm = new LinkedHashMap<>();
        sm.put("snapshot-id", snap.snapshotId());
        if (snap.parentSnapshotId() != null) sm.put("parent-snapshot-id", snap.parentSnapshotId());
        sm.put("sequence-number", snap.sequenceNumber());
        sm.put("timestamp-ms", snap.timestampMillis());
        sm.put("manifest-list", snap.manifestList());
        sm.put("summary", snap.summary());
        if (snap.schemaId() != null) sm.put("schema-id", snap.schemaId());
        return sm;
    }

    // ── Request Parsers ──

    static TableSchema parseSchema(JsonNode sn) {
        if (sn == null || sn.isMissingNode() || sn.isNull()) {
            return TableSchema.empty();
        }
        int schemaId = sn.path("schema-id").asInt(0);
        List<Integer> idFields = new ArrayList<>();
        for (JsonNode idn : sn.path("identifier-field-ids")) {
            idFields.add(idn.asInt());
        }
        List<TableField> fields = new ArrayList<>();
        int autoId = 1;
        for (JsonNode fn : sn.path("fields")) {
            int fid = fn.hasNonNull("id") ? fn.get("id").asInt() : autoId;
            autoId = Math.max(autoId, fid) + 1;
            String typeStr = fn.path("type").isTextual()
                ? fn.path("type").asText()
                : (fn.path("type").isMissingNode() ? "string" : fn.path("type").toString());
            fields.add(new TableField(
                fid,
                fn.path("name").asText(),
                fn.path("required").asBoolean(false),
                typeStr,
                fn.hasNonNull("doc") ? fn.get("doc").asText() : null));
        }
        return new TableSchema(schemaId, fields, idFields);
    }

    static PartitionSpec parsePartitionSpec(JsonNode pn) {
        if (pn == null || pn.isMissingNode() || pn.isNull()) {
            return PartitionSpec.unpartitioned();
        }
        int specId = pn.path("spec-id").asInt(0);
        List<PartitionField> fields = new ArrayList<>();
        int autoPartId = 1000;
        for (JsonNode fn : pn.path("fields")) {
            int pfId = fn.hasNonNull("field-id") ? fn.get("field-id").asInt() : autoPartId++;
            fields.add(new PartitionField(
                fn.path("source-id").asInt(),
                pfId,
                fn.path("name").asText(),
                fn.path("transform").asText("identity")));
        }
        return new PartitionSpec(specId, fields);
    }

    static List<TableRequirement> parseRequirements(JsonNode reqsNode) {
        if (reqsNode == null || !reqsNode.isArray()) {
            return List.of();
        }
        List<TableRequirement> out = new ArrayList<>();
        for (JsonNode r : reqsNode) {
            String type = r.path("type").asText("").trim().toLowerCase(Locale.ROOT);
            switch (type) {
                case "assert-create" -> out.add(new TableRequirement.AssertCreate());
                case "assert-table-uuid" -> out.add(new TableRequirement.AssertTableUuid(
                    r.path("uuid").asText()));
                case "assert-ref-snapshot-id" -> {
                    JsonNode snapNode = r.get("snapshot-id");
                    Long snapId = (snapNode == null || snapNode.isNull()) ? null : snapNode.asLong();
                    out.add(new TableRequirement.AssertRefSnapshotId(
                        r.path("ref").asText("main"), snapId));
                }
                case "assert-last-assigned-field-id" -> out.add(
                    new TableRequirement.AssertLastAssignedFieldId(r.path("last-assigned-field-id").asInt()));
                case "assert-current-schema-id" -> out.add(
                    new TableRequirement.AssertCurrentSchemaId(r.path("current-schema-id").asInt()));
                case "assert-last-assigned-partition-id" -> out.add(
                    new TableRequirement.AssertLastAssignedPartitionId(r.path("last-assigned-partition-id").asInt()));
                case "assert-default-spec-id" -> out.add(
                    new TableRequirement.AssertDefaultSpecId(r.path("default-spec-id").asInt()));
                case "assert-default-sort-order-id" -> out.add(
                    new TableRequirement.AssertDefaultSortOrderId(r.path("default-sort-order-id").asInt()));
                default -> throw new IllegalArgumentException("Unsupported Iceberg TableRequirement: " + type);
            }
        }
        return out;
    }

    static List<TableUpdate> parseUpdates(JsonNode updatesNode) {
        if (updatesNode == null || !updatesNode.isArray()) {
            return List.of();
        }
        List<TableUpdate> out = new ArrayList<>();
        for (JsonNode u : updatesNode) {
            String action = u.path("action").asText("").trim().toLowerCase(Locale.ROOT);
            switch (action) {
                case "assign-uuid" -> out.add(new TableUpdate.AssignUuid(u.path("uuid").asText()));
                case "upgrade-format-version" -> out.add(
                    new TableUpdate.UpgradeFormatVersion(u.path("format-version").asInt(2)));
                case "add-schema" -> {
                    Integer lastCol = u.hasNonNull("last-column-id") ? u.get("last-column-id").asInt() : null;
                    out.add(new TableUpdate.AddSchema(parseSchema(u.get("schema")), lastCol));
                }
                case "set-current-schema" -> out.add(
                    new TableUpdate.SetCurrentSchema(u.path("schema-id").asInt(-1)));
                case "add-spec" -> out.add(
                    new TableUpdate.AddPartitionSpec(parsePartitionSpec(u.get("spec"))));
                case "set-default-spec" -> out.add(
                    new TableUpdate.SetDefaultSpec(u.path("spec-id").asInt(-1)));
                case "add-snapshot" -> out.add(
                    new TableUpdate.AddSnapshot(parseSnapshot(u.path("snapshot"))));
                case "set-snapshot-ref" -> out.add(new TableUpdate.SetSnapshotRef(
                    u.path("ref-name").asText("main"),
                    u.path("snapshot-id").asLong(),
                    u.path("type").asText("branch"),
                    u.hasNonNull("max-ref-age-ms") ? u.get("max-ref-age-ms").asLong() : null,
                    u.hasNonNull("max-snapshot-age-ms") ? u.get("max-snapshot-age-ms").asLong() : null,
                    u.hasNonNull("min-snapshots-to-keep") ? u.get("min-snapshots-to-keep").asInt() : null));
                case "remove-snapshots" -> {
                    List<Long> ids = new ArrayList<>();
                    for (JsonNode idn : u.path("snapshot-ids")) ids.add(idn.asLong());
                    out.add(new TableUpdate.RemoveSnapshots(ids));
                }
                case "remove-snapshot-ref" -> out.add(
                    new TableUpdate.RemoveSnapshotRef(u.path("ref-name").asText()));
                case "set-location" -> out.add(
                    new TableUpdate.SetLocation(u.path("location").asText()));
                case "set-properties" -> out.add(
                    new TableUpdate.SetProperties(parseStringMap(u.get("updates"))));
                case "remove-properties" -> out.add(
                    new TableUpdate.RemoveProperties(parseStringList(u.get("removals"))));
                case "set-default-sort-order", "add-sort-order" -> out.add(
                    new TableUpdate.SetDefaultSortOrder(u.path("sort-order-id").asInt(0)));
                default -> throw new IllegalArgumentException("Unsupported Iceberg TableUpdate action: " + action);
            }
        }
        return out;
    }

    static List<TableChangeSpec> parseTransactionChanges(JsonNode root) {
        JsonNode arr = root.path("table-changes");
        if (!arr.isArray()) {
            throw new IllegalArgumentException("table-changes array is required");
        }
        List<TableChangeSpec> changes = new ArrayList<>();
        for (JsonNode tc : arr) {
            JsonNode id = tc.path("identifier");
            List<String> ns = parseStringList(id.get("namespace"));
            String name = id.path("name").asText();
            changes.add(new TableChangeSpec(
                ns,
                name,
                parseRequirements(tc.get("requirements")),
                parseUpdates(tc.get("updates"))));
        }
        return changes;
    }

    static TableSnapshot parseSnapshot(JsonNode snapN) {
        long snapId = snapN.path("snapshot-id").asLong();
        Long parentId = snapN.hasNonNull("parent-snapshot-id")
            ? snapN.get("parent-snapshot-id").asLong() : null;
        long seq = snapN.path("sequence-number").asLong(0L);
        long ts = snapN.path("timestamp-ms").asLong(System.currentTimeMillis());
        String manifestList = snapN.path("manifest-list").asText();
        Map<String, String> summary = parseStringMap(snapN.get("summary"));
        Integer schemaId = snapN.hasNonNull("schema-id") ? snapN.get("schema-id").asInt() : null;
        return new TableSnapshot(snapId, parentId, seq, ts, manifestList, summary, schemaId);
    }

    static Map<String, String> parseStringMap(JsonNode node) {
        if (node == null || !node.isObject()) return Map.of();
        Map<String, String> out = new LinkedHashMap<>();
        Iterator<Map.Entry<String, JsonNode>> it = node.fields();
        while (it.hasNext()) {
            Map.Entry<String, JsonNode> e = it.next();
            if (!e.getValue().isNull()) out.put(e.getKey(), e.getValue().asText());
        }
        return out;
    }

    static List<String> parseStringList(JsonNode node) {
        if (node == null || !node.isArray()) return List.of();
        List<String> out = new ArrayList<>();
        for (JsonNode el : node) {
            if (!el.isNull()) out.add(el.asText());
        }
        return out;
    }
}
