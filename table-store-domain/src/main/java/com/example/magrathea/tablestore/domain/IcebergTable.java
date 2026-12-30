package com.example.magrathea.tablestore.domain;

import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableCommitConflictException;
import com.example.magrathea.tablestore.domain.TableSnapshot.MetadataLogEntry;
import com.example.magrathea.tablestore.domain.TableSnapshot.SnapshotLogEntry;
import com.example.magrathea.tablestore.domain.TableSnapshot.TableRef;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Pure domain aggregate implementing **Apache Iceberg Table Format v2** and **AWS S3 Tables**
 * atomic optimistic concurrency control (CAS).
 */
public record IcebergTable(
        String tableBucketName,
        List<String> namespace,
        String name,
        String tableUuid,
        int formatVersion,
        String location,
        String metadataLocation,
        String previousMetadataLocation,
        String versionToken,
        int metadataRevision,
        long lastSequenceNumber,
        long lastUpdatedMillis,
        int lastColumnId,
        int currentSchemaId,
        List<TableSchema> schemas,
        int defaultSpecId,
        List<PartitionSpec> partitionSpecs,
        int lastPartitionId,
        int defaultSortOrderId,
        Map<String, String> properties,
        Long currentSnapshotId,
        List<TableSnapshot> snapshots,
        List<SnapshotLogEntry> snapshotLog,
        List<MetadataLogEntry> metadataLog,
        Map<String, TableRef> refs) {

    private static final Pattern TABLE_NAME_PATTERN =
        Pattern.compile("^[A-Za-z0-9_][A-Za-z0-9_-]{0,127}$");

    public IcebergTable {
        if (tableBucketName == null || tableBucketName.isBlank()) {
            throw new IllegalArgumentException("tableBucketName is required");
        }
        tableBucketName = tableBucketName.trim();
        if (namespace == null || namespace.isEmpty()) {
            throw new IllegalArgumentException("namespace is required");
        }
        namespace = List.copyOf(namespace);
        if (name == null || !TABLE_NAME_PATTERN.matcher(name.trim()).matches()) {
            throw new IllegalArgumentException("Invalid table name: '" + name + "'");
        }
        name = name.trim();
        tableUuid = (tableUuid == null || tableUuid.isBlank()) ? UUID.randomUUID().toString() : tableUuid.trim();
        if (formatVersion < 1 || formatVersion > 2) {
            throw new IllegalArgumentException("Unsupported Iceberg formatVersion: " + formatVersion);
        }
        if (location == null || location.isBlank()) {
            throw new IllegalArgumentException("Table location is required");
        }
        location = stripTrailingSlash(location.trim());
        if (metadataLocation == null || metadataLocation.isBlank()) {
            throw new IllegalArgumentException("metadataLocation is required");
        }
        metadataLocation = metadataLocation.trim();
        versionToken = (versionToken == null || versionToken.isBlank())
            ? UUID.randomUUID().toString().replace("-", "")
            : versionToken.trim();
        if (metadataRevision < 0) {
            throw new IllegalArgumentException("metadataRevision must be >= 0");
        }
        schemas = (schemas == null || schemas.isEmpty()) ? List.of(TableSchema.empty()) : List.copyOf(schemas);
        partitionSpecs = (partitionSpecs == null || partitionSpecs.isEmpty())
            ? List.of(PartitionSpec.unpartitioned())
            : List.copyOf(partitionSpecs);
        properties = properties == null ? Map.of() : Map.copyOf(new LinkedHashMap<>(properties));
        snapshots = snapshots == null ? List.of() : List.copyOf(snapshots);
        snapshotLog = snapshotLog == null ? List.of() : List.copyOf(snapshotLog);
        metadataLog = metadataLog == null ? List.of() : List.copyOf(metadataLog);
        refs = refs == null ? Map.of() : Map.copyOf(new LinkedHashMap<>(refs));
    }

    public static IcebergTable createInitial(
            String tableBucketName,
            List<String> namespace,
            String name,
            String warehouseS3Bucket,
            TableSchema initialSchema,
            PartitionSpec initialSpec,
            Map<String, String> initialProperties,
            long nowMillis) {
        String uuid = UUID.randomUUID().toString();
        String nsPath = String.join("/", namespace);
        String baseLocation = "s3://" + warehouseS3Bucket + "/" + nsPath + "/" + name;
        String metaLoc = formatMetadataLocation(baseLocation, 1, UUID.randomUUID().toString());
        TableSchema schema = initialSchema == null ? TableSchema.empty() : initialSchema;
        PartitionSpec spec = initialSpec == null ? PartitionSpec.unpartitioned() : initialSpec;
        return new IcebergTable(
            tableBucketName,
            namespace,
            name,
            uuid,
            2,
            baseLocation,
            metaLoc,
            null,
            UUID.randomUUID().toString().replace("-", ""),
            1,
            0L,
            nowMillis,
            schema.highestFieldId(),
            schema.schemaId(),
            List.of(schema),
            spec.specId(),
            List.of(spec),
            spec.highestPartitionFieldId(),
            0,
            initialProperties == null ? Map.of() : initialProperties,
            null,
            List.of(),
            List.of(),
            List.of(),
            Map.of());
    }

    public static String formatMetadataLocation(String tableLocation, int revision, String commitUuid) {
        String cleanBase = stripTrailingSlash(tableLocation);
        return String.format("%s/metadata/%05d-%s.metadata.json", cleanBase, revision, commitUuid);
    }

    public String tableArn() {
        return TableBucket.ARN_PREFIX + tableBucketName + "/table/" + tableUuid;
    }

    public String namespaceCanonical() {
        return String.join(".", namespace);
    }

    public TableSchema currentSchema() {
        for (TableSchema s : schemas) {
            if (s.schemaId() == currentSchemaId) {
                return s;
            }
        }
        return schemas.get(schemas.size() - 1);
    }

    public PartitionSpec defaultPartitionSpec() {
        for (PartitionSpec ps : partitionSpecs) {
            if (ps.specId() == defaultSpecId) {
                return ps;
            }
        }
        return partitionSpecs.get(partitionSpecs.size() - 1);
    }

    public Optional<TableSnapshot> findSnapshot(long snapshotId) {
        for (TableSnapshot s : snapshots) {
            if (s.snapshotId() == snapshotId) {
                return Optional.of(s);
            }
        }
        return Optional.empty();
    }

    /**
     * Time-travel snapshot resolution: resolves either an explicit {@code snapshotId} or the latest
     * snapshot committed at or before {@code asOfTimestampMillis}.
     */
    public Optional<TableSnapshot> resolveTimeTravelSnapshot(
            Long snapshotId, Long asOfTimestampMillis) {
        if (snapshotId != null) {
            return findSnapshot(snapshotId);
        }
        if (asOfTimestampMillis != null) {
            TableSnapshot best = null;
            for (TableSnapshot s : snapshots) {
                if (s.timestampMillis() <= asOfTimestampMillis
                        && (best == null || s.timestampMillis() >= best.timestampMillis())) {
                    best = s;
                }
            }
            return Optional.ofNullable(best);
        }
        return currentSnapshotId == null ? Optional.empty() : findSnapshot(currentSnapshotId);
    }

    /**
     * Evaluates every {@link TableRequirement} precondition atomically and applies all
     * {@link TableUpdate} operations to produce the next immutable {@link IcebergTable} revision.
     */
    public IcebergTable applyCommit(
            List<TableRequirement> requirements,
            List<TableUpdate> updates,
            String commitUuid,
            String nextVersionToken,
            long nowMillis) {
        verifyRequirements(requirements);

        String nextUuid = this.tableUuid;
        int nextFormatVersion = this.formatVersion;
        String nextLocation = this.location;
        long nextSeq = this.lastSequenceNumber;
        int nextLastColId = this.lastColumnId;
        int nextCurrentSchemaId = this.currentSchemaId;
        List<TableSchema> nextSchemas = new ArrayList<>(this.schemas);
        int nextLastAddedSchemaId = this.currentSchemaId;

        int nextDefaultSpecId = this.defaultSpecId;
        List<PartitionSpec> nextSpecs = new ArrayList<>(this.partitionSpecs);
        int nextLastAddedSpecId = this.defaultSpecId;
        int nextLastPartId = this.lastPartitionId;

        int nextSortOrderId = this.defaultSortOrderId;
        Map<String, String> nextProps = new LinkedHashMap<>(this.properties);
        Long nextCurrentSnapId = this.currentSnapshotId;
        List<TableSnapshot> nextSnapshots = new ArrayList<>(this.snapshots);
        List<SnapshotLogEntry> nextSnapshotLog = new ArrayList<>(this.snapshotLog);
        Map<String, TableRef> nextRefs = new LinkedHashMap<>(this.refs);

        if (updates != null) {
            for (TableUpdate u : updates) {
                if (u instanceof TableUpdate.AssignUuid assignUuid) {
                    if (assignUuid.uuid() != null && !assignUuid.uuid().isBlank()) {
                        nextUuid = assignUuid.uuid().trim();
                    }
                } else if (u instanceof TableUpdate.UpgradeFormatVersion upg) {
                    if (upg.formatVersion() < nextFormatVersion) {
                        throw new IllegalArgumentException("Cannot downgrade Iceberg format version");
                    }
                    nextFormatVersion = upg.formatVersion();
                } else if (u instanceof TableUpdate.AddSchema addSchema) {
                    TableSchema s = addSchema.schema();
                    nextSchemas.removeIf(existing -> existing.schemaId() == s.schemaId());
                    nextSchemas.add(s);
                    nextLastAddedSchemaId = s.schemaId();
                    int candidateMax = addSchema.lastColumnId() != null
                        ? Math.max(addSchema.lastColumnId(), s.highestFieldId())
                        : s.highestFieldId();
                    nextLastColId = Math.max(nextLastColId, candidateMax);
                } else if (u instanceof TableUpdate.SetCurrentSchema setSchema) {
                    int targetId = setSchema.schemaId() == -1 ? nextLastAddedSchemaId : setSchema.schemaId();
                    boolean exists = nextSchemas.stream().anyMatch(s -> s.schemaId() == targetId);
                    if (!exists) {
                        throw new IllegalArgumentException("Unknown schema-id: " + targetId);
                    }
                    nextCurrentSchemaId = targetId;
                } else if (u instanceof TableUpdate.AddPartitionSpec addSpec) {
                    PartitionSpec ps = addSpec.spec();
                    nextSpecs.removeIf(existing -> existing.specId() == ps.specId());
                    nextSpecs.add(ps);
                    nextLastAddedSpecId = ps.specId();
                    nextLastPartId = Math.max(nextLastPartId, ps.highestPartitionFieldId());
                } else if (u instanceof TableUpdate.SetDefaultSpec setSpec) {
                    int targetId = setSpec.specId() == -1 ? nextLastAddedSpecId : setSpec.specId();
                    boolean exists = nextSpecs.stream().anyMatch(s -> s.specId() == targetId);
                    if (!exists) {
                        throw new IllegalArgumentException("Unknown spec-id: " + targetId);
                    }
                    nextDefaultSpecId = targetId;
                } else if (u instanceof TableUpdate.AddSnapshot addSnap) {
                    TableSnapshot snap = addSnap.snapshot();
                    long seq = snap.sequenceNumber() > nextSeq ? snap.sequenceNumber() : (nextSeq + 1L);
                    nextSeq = seq;
                    TableSnapshot normalized = new TableSnapshot(
                        snap.snapshotId(),
                        snap.parentSnapshotId(),
                        seq,
                        snap.timestampMillis() > 0L ? snap.timestampMillis() : nowMillis,
                        snap.manifestList(),
                        snap.summary(),
                        snap.schemaId() != null ? snap.schemaId() : nextCurrentSchemaId);
                    nextSnapshots.removeIf(existing -> existing.snapshotId() == normalized.snapshotId());
                    nextSnapshots.add(normalized);
                } else if (u instanceof TableUpdate.SetSnapshotRef setRef) {
                    TableRef ref = new TableRef(
                        setRef.refName(),
                        setRef.snapshotId(),
                        setRef.type(),
                        setRef.maxRefAgeMs(),
                        setRef.maxSnapshotAgeMs(),
                        setRef.minSnapshotsToKeep());
                    nextRefs.put(ref.name(), ref);
                    if ("main".equals(ref.name())) {
                        nextCurrentSnapId = ref.snapshotId();
                        nextSnapshotLog.add(new SnapshotLogEntry(nowMillis, ref.snapshotId()));
                    }
                } else if (u instanceof TableUpdate.RemoveSnapshots remSnaps) {
                    if (remSnaps.snapshotIds() != null) {
                        Set<Long> toDrop = new HashSet<>(remSnaps.snapshotIds());
                        nextSnapshots.removeIf(s -> toDrop.contains(s.snapshotId()));
                        if (nextCurrentSnapId != null && toDrop.contains(nextCurrentSnapId)) {
                            nextCurrentSnapId = null;
                        }
                    }
                } else if (u instanceof TableUpdate.RemoveSnapshotRef remRef) {
                    nextRefs.remove(remRef.refName());
                    if ("main".equals(remRef.refName())) {
                        nextCurrentSnapId = null;
                    }
                } else if (u instanceof TableUpdate.SetLocation setLoc) {
                    if (setLoc.location() != null && !setLoc.location().isBlank()) {
                        nextLocation = stripTrailingSlash(setLoc.location().trim());
                    }
                } else if (u instanceof TableUpdate.SetProperties setProps) {
                    if (setProps.updates() != null) {
                        nextProps.putAll(setProps.updates());
                    }
                } else if (u instanceof TableUpdate.RemoveProperties remProps) {
                    if (remProps.removals() != null) {
                        for (String k : remProps.removals()) {
                            nextProps.remove(k);
                        }
                    }
                } else if (u instanceof TableUpdate.SetDefaultSortOrder setSort) {
                    nextSortOrderId = setSort.sortOrderId() == -1 ? 0 : setSort.sortOrderId();
                }
            }
        }

        int nextRev = this.metadataRevision + 1;
        String nextMetaLoc = formatMetadataLocation(
            nextLocation, nextRev, (commitUuid == null || commitUuid.isBlank()) ? UUID.randomUUID().toString() : commitUuid);
        List<MetadataLogEntry> nextMetaLog = new ArrayList<>(this.metadataLog);
        nextMetaLog.add(new MetadataLogEntry(this.lastUpdatedMillis, this.metadataLocation));
        if (nextMetaLog.size() > 64) {
            nextMetaLog = new ArrayList<>(nextMetaLog.subList(nextMetaLog.size() - 64, nextMetaLog.size()));
        }

        return new IcebergTable(
            tableBucketName,
            namespace,
            name,
            nextUuid,
            nextFormatVersion,
            nextLocation,
            nextMetaLoc,
            this.metadataLocation,
            nextVersionToken,
            nextRev,
            nextSeq,
            nowMillis,
            nextLastColId,
            nextCurrentSchemaId,
            nextSchemas,
            nextDefaultSpecId,
            nextSpecs,
            nextLastPartId,
            nextSortOrderId,
            nextProps,
            nextCurrentSnapId,
            nextSnapshots,
            nextSnapshotLog,
            nextMetaLog,
            nextRefs);
    }

    /**
     * AWS S3 Tables {@code UpdateTableMetadataLocation} compare-and-swap operation.
     */
    public IcebergTable applyS3TablesMetadataLocationUpdate(
            String expectedVersionToken,
            String newMetadataLocation,
            String nextVersionToken,
            long nowMillis) {
        if (expectedVersionToken == null || !this.versionToken.equals(expectedVersionToken.trim())) {
            throw new TableCommitConflictException(
                "Version token mismatch on table '" + namespaceCanonical() + "." + name
                    + "': expected '" + expectedVersionToken + "' but current is '" + versionToken + "'");
        }
        if (newMetadataLocation == null || newMetadataLocation.isBlank()) {
            throw new IllegalArgumentException("metadataLocation is required");
        }
        List<MetadataLogEntry> nextMetaLog = new ArrayList<>(this.metadataLog);
        nextMetaLog.add(new MetadataLogEntry(this.lastUpdatedMillis, this.metadataLocation));
        return new IcebergTable(
            tableBucketName,
            namespace,
            name,
            tableUuid,
            formatVersion,
            location,
            newMetadataLocation.trim(),
            this.metadataLocation,
            nextVersionToken,
            metadataRevision + 1,
            lastSequenceNumber,
            nowMillis,
            lastColumnId,
            currentSchemaId,
            schemas,
            defaultSpecId,
            partitionSpecs,
            lastPartitionId,
            defaultSortOrderId,
            properties,
            currentSnapshotId,
            snapshots,
            snapshotLog,
            nextMetaLog,
            refs);
    }

    /**
     * Computes snapshot IDs eligible for expiration under {@link TableMaintenancePolicy}, always
     * protecting {@code currentSnapshotId}, all branch/tag ref heads, and the most recent
     * {@code minSnapshotsToKeep} snapshots.
     */
    public List<Long> selectExpiredSnapshotIds(TableMaintenancePolicy policy, long nowMillis) {
        if (!policy.snapshotExpirationEnabled() || snapshots.size() <= policy.minSnapshotsToKeep()) {
            return List.of();
        }
        Set<Long> pinned = new HashSet<>();
        if (currentSnapshotId != null) {
            pinned.add(currentSnapshotId);
        }
        for (TableRef ref : refs.values()) {
            pinned.add(ref.snapshotId());
        }
        List<TableSnapshot> orderedNewestFirst = new ArrayList<>(snapshots);
        orderedNewestFirst.sort((a, b) -> Long.compare(b.timestampMillis(), a.timestampMillis()));
        for (int i = 0; i < Math.min(policy.minSnapshotsToKeep(), orderedNewestFirst.size()); i++) {
            pinned.add(orderedNewestFirst.get(i).snapshotId());
        }
        long cutoffMillis = nowMillis - (policy.maxSnapshotAgeHours() * 3_600_000L);
        List<Long> expired = new ArrayList<>();
        for (TableSnapshot s : snapshots) {
            if (!pinned.contains(s.snapshotId()) && s.timestampMillis() < cutoffMillis) {
                expired.add(s.snapshotId());
            }
        }
        return expired;
    }

    public void verifyRequirements(List<TableRequirement> requirements) {
        if (requirements == null || requirements.isEmpty()) {
            return;
        }
        for (TableRequirement req : requirements) {
            if (req instanceof TableRequirement.AssertCreate) {
                throw new TableCommitConflictException(
                    "Requirement assert-create failed: table '" + namespaceCanonical() + "." + name + "' already exists");
            } else if (req instanceof TableRequirement.AssertTableUuid r) {
                if (!Objects.equals(this.tableUuid, r.uuid())) {
                    throw new TableCommitConflictException(
                        "Requirement assert-table-uuid failed: expected " + r.uuid() + " but found " + this.tableUuid);
                }
            } else if (req instanceof TableRequirement.AssertRefSnapshotId r) {
                String refName = (r.ref() == null || r.ref().isBlank()) ? "main" : r.ref().trim();
                Long actual = "main".equals(refName) && !refs.containsKey("main")
                    ? this.currentSnapshotId
                    : Optional.ofNullable(refs.get(refName)).map(TableRef::snapshotId).orElse(null);
                if (!Objects.equals(actual, r.snapshotId())) {
                    throw new TableCommitConflictException(
                        "Requirement assert-ref-snapshot-id on '" + refName + "' failed: expected "
                            + r.snapshotId() + " but found " + actual);
                }
            } else if (req instanceof TableRequirement.AssertCurrentSchemaId r) {
                if (this.currentSchemaId != r.currentSchemaId()) {
                    throw new TableCommitConflictException(
                        "Requirement assert-current-schema-id failed: expected "
                            + r.currentSchemaId() + " but found " + this.currentSchemaId);
                }
            } else if (req instanceof TableRequirement.AssertLastAssignedFieldId r) {
                if (this.lastColumnId != r.lastAssignedFieldId()) {
                    throw new TableCommitConflictException(
                        "Requirement assert-last-assigned-field-id failed: expected "
                            + r.lastAssignedFieldId() + " but found " + this.lastColumnId);
                }
            } else if (req instanceof TableRequirement.AssertDefaultSpecId r) {
                if (this.defaultSpecId != r.defaultSpecId()) {
                    throw new TableCommitConflictException(
                        "Requirement assert-default-spec-id failed: expected "
                            + r.defaultSpecId() + " but found " + this.defaultSpecId);
                }
            } else if (req instanceof TableRequirement.AssertLastAssignedPartitionId r) {
                if (this.lastPartitionId != r.lastAssignedPartitionId()) {
                    throw new TableCommitConflictException(
                        "Requirement assert-last-assigned-partition-id failed: expected "
                            + r.lastAssignedPartitionId() + " but found " + this.lastPartitionId);
                }
            } else if (req instanceof TableRequirement.AssertDefaultSortOrderId r) {
                if (this.defaultSortOrderId != r.defaultSortOrderId()) {
                    throw new TableCommitConflictException(
                        "Requirement assert-default-sort-order-id failed: expected "
                            + r.defaultSortOrderId() + " but found " + this.defaultSortOrderId);
                }
            }
        }
    }

    private static String stripTrailingSlash(String s) {
        return s.endsWith("/") && s.length() > 1 ? s.substring(0, s.length() - 1) : s;
    }
}
