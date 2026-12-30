package com.example.magrathea.tablestore.infrastructure.codec;

import com.example.magrathea.tablestore.domain.IcebergTable;
import com.example.magrathea.tablestore.domain.PartitionSpec;
import com.example.magrathea.tablestore.domain.PartitionSpec.PartitionField;
import com.example.magrathea.tablestore.domain.TableSchema;
import com.example.magrathea.tablestore.domain.TableSchema.TableField;
import com.example.magrathea.tablestore.domain.TableSnapshot;
import com.example.magrathea.tablestore.domain.TableSnapshot.MetadataLogEntry;
import com.example.magrathea.tablestore.domain.TableSnapshot.SnapshotLogEntry;
import com.example.magrathea.tablestore.domain.TableSnapshot.TableRef;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Spec-compliant **Apache Iceberg Table Format v2** ({@code vNNNNN-<uuid>.metadata.json}) JSON
 * serializer and catalog-record codec.
 */
public final class IcebergMetadataJsonCodec {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private IcebergMetadataJsonCodec() {}

    /**
     * Renders standard Apache Iceberg Table Format v2 {@code Map<String, Object>} suitable for
     * both {@code metadata.json} persistence and {@code LoadTableResult.metadata} REST responses.
     */
    public static Map<String, Object> toIcebergV2MetadataMap(IcebergTable table) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("format-version", table.formatVersion());
        m.put("table-uuid", table.tableUuid());
        m.put("location", table.location());
        m.put("last-sequence-number", table.lastSequenceNumber());
        m.put("last-updated-ms", table.lastUpdatedMillis());
        m.put("last-column-id", table.lastColumnId());
        m.put("current-schema-id", table.currentSchemaId());
        m.put("schemas", table.schemas().stream().map(IcebergMetadataJsonCodec::toSchemaMap).toList());
        m.put("default-spec-id", table.defaultSpecId());
        m.put("partition-specs", table.partitionSpecs().stream().map(IcebergMetadataJsonCodec::toSpecMap).toList());
        m.put("last-partition-id", table.lastPartitionId());
        m.put("default-sort-order-id", table.defaultSortOrderId());
        m.put("sort-orders", List.of(Map.of("order-id", 0, "fields", List.of())));
        m.put("properties", table.properties());
        m.put("current-snapshot-id", table.currentSnapshotId() == null ? -1L : table.currentSnapshotId());
        m.put("snapshots", table.snapshots().stream().map(IcebergMetadataJsonCodec::toSnapshotMap).toList());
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

    public static String toIcebergV2MetadataJson(IcebergTable table) {
        try {
            return MAPPER.writerWithDefaultPrettyPrinter()
                .writeValueAsString(toIcebergV2MetadataMap(table));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static Map<String, Object> toSchemaMap(TableSchema schema) {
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
            if (f.doc() != null) {
                fm.put("doc", f.doc());
            }
            fields.add(fm);
        }
        sm.put("fields", fields);
        return sm;
    }

    public static Map<String, Object> toSpecMap(PartitionSpec spec) {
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

    public static Map<String, Object> toSnapshotMap(TableSnapshot snap) {
        Map<String, Object> sm = new LinkedHashMap<>();
        sm.put("snapshot-id", snap.snapshotId());
        if (snap.parentSnapshotId() != null) {
            sm.put("parent-snapshot-id", snap.parentSnapshotId());
        }
        sm.put("sequence-number", snap.sequenceNumber());
        sm.put("timestamp-ms", snap.timestampMillis());
        sm.put("manifest-list", snap.manifestList());
        sm.put("summary", snap.summary());
        if (snap.schemaId() != null) {
            sm.put("schema-id", snap.schemaId());
        }
        return sm;
    }

    // ── Catalog Entry Serialization (Catalog Store envelope) ──

    public static byte[] encodeCatalogTableRecord(IcebergTable table) {
        Map<String, Object> env = new LinkedHashMap<>();
        env.put("tableBucketName", table.tableBucketName());
        env.put("namespace", table.namespace());
        env.put("name", table.name());
        env.put("metadataLocation", table.metadataLocation());
        env.put("previousMetadataLocation", table.previousMetadataLocation());
        env.put("versionToken", table.versionToken());
        env.put("metadataRevision", table.metadataRevision());
        env.put("icebergMetadata", toIcebergV2MetadataMap(table));
        try {
            return MAPPER.writeValueAsBytes(env);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static IcebergTable decodeCatalogTableRecord(byte[] bytes) {
        try {
            JsonNode env = MAPPER.readTree(bytes);
            String bucketName = env.path("tableBucketName").asText();
            List<String> ns = new ArrayList<>();
            for (JsonNode n : env.path("namespace")) {
                ns.add(n.asText());
            }
            String name = env.path("name").asText();
            String metaLoc = env.path("metadataLocation").asText();
            String prevMetaLoc = env.path("previousMetadataLocation").isNull()
                || env.path("previousMetadataLocation").isMissingNode()
                ? null : env.path("previousMetadataLocation").asText();
            String versionToken = env.path("versionToken").asText();
            int metaRev = env.path("metadataRevision").asInt(1);

            JsonNode m = env.path("icebergMetadata");
            int formatVersion = m.path("format-version").asInt(2);
            String uuid = m.path("table-uuid").asText();
            String location = m.path("location").asText();
            long lastSeq = m.path("last-sequence-number").asLong(0L);
            long lastUpdated = m.path("last-updated-ms").asLong(0L);
            int lastColId = m.path("last-column-id").asInt(0);
            int currentSchemaId = m.path("current-schema-id").asInt(0);

            List<TableSchema> schemas = new ArrayList<>();
            for (JsonNode sn : m.path("schemas")) {
                schemas.add(parseSchemaNode(sn));
            }
            int defaultSpecId = m.path("default-spec-id").asInt(0);
            List<PartitionSpec> specs = new ArrayList<>();
            for (JsonNode pn : m.path("partition-specs")) {
                specs.add(parseSpecNode(pn));
            }
            int lastPartId = m.path("last-partition-id").asInt(999);
            int sortOrderId = m.path("default-sort-order-id").asInt(0);
            Map<String, String> props = parseStringMap(m.path("properties"));

            JsonNode curSnapNode = m.path("current-snapshot-id");
            Long currentSnapId = (curSnapNode.isNull() || curSnapNode.isMissingNode() || curSnapNode.asLong(-1L) < 0L)
                ? null : curSnapNode.asLong();

            List<TableSnapshot> snapshots = new ArrayList<>();
            for (JsonNode snapN : m.path("snapshots")) {
                snapshots.add(parseSnapshotNode(snapN));
            }
            List<SnapshotLogEntry> snapLog = new ArrayList<>();
            for (JsonNode sl : m.path("snapshot-log")) {
                snapLog.add(new SnapshotLogEntry(
                    sl.path("timestamp-ms").asLong(), sl.path("snapshot-id").asLong()));
            }
            List<MetadataLogEntry> metaLog = new ArrayList<>();
            for (JsonNode ml : m.path("metadata-log")) {
                metaLog.add(new MetadataLogEntry(
                    ml.path("timestamp-ms").asLong(), ml.path("metadata-file").asText()));
            }
            Map<String, TableRef> refs = new LinkedHashMap<>();
            JsonNode refsNode = m.path("refs");
            if (refsNode.isObject()) {
                Iterator<Map.Entry<String, JsonNode>> it = refsNode.fields();
                while (it.hasNext()) {
                    Map.Entry<String, JsonNode> e = it.next();
                    JsonNode rn = e.getValue();
                    refs.put(e.getKey(), new TableRef(
                        e.getKey(),
                        rn.path("snapshot-id").asLong(),
                        rn.path("type").asText("branch"),
                        rn.hasNonNull("max-ref-age-ms") ? rn.get("max-ref-age-ms").asLong() : null,
                        rn.hasNonNull("max-snapshot-age-ms") ? rn.get("max-snapshot-age-ms").asLong() : null,
                        rn.hasNonNull("min-snapshots-to-keep") ? rn.get("min-snapshots-to-keep").asInt() : null));
                }
            }

            return new IcebergTable(
                bucketName,
                ns,
                name,
                uuid,
                formatVersion,
                location,
                metaLoc,
                prevMetaLoc,
                versionToken,
                metaRev,
                lastSeq,
                lastUpdated,
                lastColId,
                currentSchemaId,
                schemas,
                defaultSpecId,
                specs,
                lastPartId,
                sortOrderId,
                props,
                currentSnapId,
                snapshots,
                snapLog,
                metaLog,
                refs);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static TableSchema parseSchemaNode(JsonNode sn) {
        int schemaId = sn.path("schema-id").asInt(0);
        List<Integer> idFields = new ArrayList<>();
        for (JsonNode idn : sn.path("identifier-field-ids")) {
            idFields.add(idn.asInt());
        }
        List<TableField> fields = new ArrayList<>();
        for (JsonNode fn : sn.path("fields")) {
            String typeStr = fn.path("type").isTextual()
                ? fn.path("type").asText()
                : fn.path("type").toString();
            fields.add(new TableField(
                fn.path("id").asInt(),
                fn.path("name").asText(),
                fn.path("required").asBoolean(false),
                typeStr,
                fn.hasNonNull("doc") ? fn.get("doc").asText() : null));
        }
        return new TableSchema(schemaId, fields, idFields);
    }

    public static PartitionSpec parseSpecNode(JsonNode pn) {
        int specId = pn.path("spec-id").asInt(0);
        List<PartitionField> fields = new ArrayList<>();
        for (JsonNode fn : pn.path("fields")) {
            fields.add(new PartitionField(
                fn.path("source-id").asInt(),
                fn.path("field-id").asInt(1000 + fields.size()),
                fn.path("name").asText(),
                fn.path("transform").asText("identity")));
        }
        return new PartitionSpec(specId, fields);
    }

    public static TableSnapshot parseSnapshotNode(JsonNode snapN) {
        long snapId = snapN.path("snapshot-id").asLong();
        Long parentId = snapN.hasNonNull("parent-snapshot-id")
            ? snapN.get("parent-snapshot-id").asLong() : null;
        long seq = snapN.path("sequence-number").asLong(0L);
        long ts = snapN.path("timestamp-ms").asLong(0L);
        String manifestList = snapN.path("manifest-list").asText();
        Map<String, String> summary = parseStringMap(snapN.path("summary"));
        Integer schemaId = snapN.hasNonNull("schema-id") ? snapN.get("schema-id").asInt() : null;
        return new TableSnapshot(snapId, parentId, seq, ts, manifestList, summary, schemaId);
    }

    public static Map<String, String> parseStringMap(JsonNode node) {
        if (node == null || !node.isObject()) {
            return Map.of();
        }
        Map<String, String> out = new LinkedHashMap<>();
        Iterator<Map.Entry<String, JsonNode>> it = node.fields();
        while (it.hasNext()) {
            Map.Entry<String, JsonNode> e = it.next();
            if (!e.getValue().isNull()) {
                out.put(e.getKey(), e.getValue().asText());
            }
        }
        return out;
    }
}
