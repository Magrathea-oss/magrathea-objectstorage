package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.storageengine.application.port.DedupArtifactPinRegistry;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactKind;

import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Durable, idempotent garbage collection for typed filesystem artifacts.
 *
 * <p>The durable obsolete manifest is the routine restart record: payload/checksum deletion is
 * forced before manifest deletion. {@link #resume(Set)} retains compatibility with pending
 * markers created by older releases, while orphan-manifest reconciliation recovers current work.
 * Artifacts are deleted only when no other committed manifest references their identifier. This is deliberately a
 * manifest reachability calculation rather than a chunk counter: it preserves INV-6 by
 * treating whole objects, dedup windows, multipart parts, and EC shards as distinct typed
 * storage units.</p>
 */
public final class FileSystemArtifactGarbageCollector {

    private static final int DEFAULT_MAXIMUM_DELETIONS = 64;

    private final Path root;
    private final Path manifestsRoot;
    private final Path pendingRoot;
    private final DedupArtifactPinRegistry pinRegistry;
    private final ReentrantLock[] manifestLocks = new ReentrantLock[64];
    private final ReentrantReadWriteLock manifestLifecycle = new ReentrantReadWriteLock(true);

    public FileSystemArtifactGarbageCollector(Path root) {
        this(root, DedupArtifactPinRegistry.shared());
    }

    public FileSystemArtifactGarbageCollector(Path root, DedupArtifactPinRegistry pinRegistry) {
        this.root = java.util.Objects.requireNonNull(root, "root must not be null");
        this.pinRegistry = java.util.Objects.requireNonNull(pinRegistry, "pinRegistry must not be null");
        this.manifestsRoot = root.resolve("metadata/manifests");
        this.pendingRoot = root.resolve("metadata/gc/pending");
        for (int index = 0; index < manifestLocks.length; index++) {
            manifestLocks[index] = new ReentrantLock();
        }
        try {
            DurableFileCommit.createDirectories(manifestsRoot);
            DurableFileCommit.createDirectories(pendingRoot);
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to initialize garbage collector", error);
        }
    }

    /** Legacy compatibility hook for markers written by pre-ADR-0075 call sites and tests. */
    public void prepare(UUID manifestId) {
        writeMarker(manifestId);
    }

    /** Reclaims one obsolete manifest unless it is still an S3-visible live reference. */
    public ReclamationReport reclaim(UUID manifestId, Set<UUID> liveManifestIds) {
        return reclaim(manifestId, liveManifestIds,
                new DeletionBudget(DEFAULT_MAXIMUM_DELETIONS));
    }

    ReclamationReport reclaim(
            UUID manifestId, Set<UUID> liveManifestIds, DeletionBudget deletionBudget) {
        java.util.Objects.requireNonNull(manifestId, "manifestId");
        java.util.Objects.requireNonNull(liveManifestIds, "liveManifestIds");
        java.util.Objects.requireNonNull(deletionBudget, "deletionBudget");
        ReentrantLock manifestLock = manifestLocks[
            Math.floorMod(manifestId.hashCode(), manifestLocks.length)];
        manifestLock.lock();
        try {
            if (liveManifestIds.contains(manifestId)) {
                return ReclamationReport.notReclaimed();
            }
            Path manifest = manifestPath(manifestId);
            if (!Files.isRegularFile(manifest)) {
                EntryDeletion marker = deleteMarker(manifestId, deletionBudget);
                return new ReclamationReport(
                        0, 0, 0, 0, marker.deleted(), marker.complete());
            }
            ManifestArtifacts obsolete = readArtifacts(manifest);
            boolean uniquelyOwnedWholeObject = !obsolete.shareable()
                    && obsolete.artifacts().stream()
                            .allMatch(artifact -> artifact.kind() == StorageArtifactKind.WHOLE_OBJECT);
            var lifecycle = uniquelyOwnedWholeObject
                    ? manifestLifecycle.readLock() : manifestLifecycle.writeLock();
            lifecycle.lock();
            try {
                // The obsolete manifest itself is the durable retry record. Every successful
                // regular-file deletion consumes one shared page unit. If that budget is
                // exhausted, retain the manifest (and any legacy marker) so reconstruction can
                // safely resume the remaining representation on a later independently admitted
                // page.
                Set<UUID> referencedElsewhere = uniquelyOwnedWholeObject
                        ? Set.of()
                        : referencedArtifactsExcept(manifestId);
                // Concurrent dedup upload fence (ADR 0135): if any artifact of this obsolete
                // manifest is currently pinned by an in-flight upload whose new manifest is not
                // yet committed to disk, defer reclamation of this manifest so the obsolete
                // manifest remains the crash-safe durable anchor until the new manifest commits.
                if (!uniquelyOwnedWholeObject) {
                    for (Artifact artifact : obsolete.artifacts()) {
                        if (!referencedElsewhere.contains(artifact.id())
                                && pinRegistry.isPinned(artifact.id())) {
                            return ReclamationReport.notReclaimed();
                        }
                    }
                }
                int artifactsDeleted = 0;
                int sidecarsDeleted = 0;
                int indexEntriesDeleted = 0;
                for (Artifact artifact : obsolete.artifacts()) {
                    if (referencedElsewhere.contains(artifact.id())) {
                        continue;
                    }
                    ArtifactDeletion artifactDeletion =
                            deleteArtifact(artifact, deletionBudget);
                    artifactsDeleted += artifactDeletion.artifacts();
                    sidecarsDeleted += artifactDeletion.sidecars();
                    if (!artifactDeletion.complete()) {
                        return new ReclamationReport(
                                artifactsDeleted, sidecarsDeleted,
                                indexEntriesDeleted, 0, 0, false);
                    }
                    if (obsolete.shareable()
                            || artifact.kind() == StorageArtifactKind.DEDUP_CHUNK
                            || artifact.kind() == StorageArtifactKind.EC_DATA_SHARD
                            || artifact.kind() == StorageArtifactKind.EC_PARITY_SHARD) {
                        EntryDeletion indexDeletion =
                                deleteContentAddressEntries(artifact.id(), deletionBudget);
                        indexEntriesDeleted += indexDeletion.deleted();
                        if (!indexDeletion.complete()) {
                            return new ReclamationReport(
                                    artifactsDeleted, sidecarsDeleted,
                                    indexEntriesDeleted, 0, 0, false);
                        }
                    }
                }
                EntryDeletion manifestDeletion =
                        deleteManifestFiles(manifestId, deletionBudget);
                if (!manifestDeletion.complete()) {
                    return new ReclamationReport(
                            artifactsDeleted, sidecarsDeleted, indexEntriesDeleted,
                            manifestDeletion.deleted(), 0, false);
                }
                EntryDeletion markerDeletion = deleteMarker(manifestId, deletionBudget);
                return new ReclamationReport(
                        artifactsDeleted, sidecarsDeleted, indexEntriesDeleted,
                        manifestDeletion.deleted(), markerDeletion.deleted(),
                        markerDeletion.complete());
            } finally {
                lifecycle.unlock();
            }
        } finally {
            manifestLock.unlock();
        }
    }

    /** Completes every durable pending reclamation marker after a process restart. */
    public ReclamationReport resume(Set<UUID> liveManifestIds) {
        ReclamationReport total = ReclamationReport.empty();
        for (UUID manifestId : pendingManifestIds(Integer.MAX_VALUE)) {
            total = total.plus(reclaim(manifestId, liveManifestIds));
        }
        return total;
    }

    /** Returns at most one bounded canonical page of legacy pending-marker identities. */
    List<UUID> pendingManifestIds(int limit) {
        if (limit <= 0) {
            throw new IllegalArgumentException("pending manifest limit must be positive");
        }
        try (var paths = Files.list(pendingRoot)) {
            return paths.filter(Files::isRegularFile)
                    .map(path -> path.getFileName().toString())
                    .filter(name -> name.endsWith(".pending"))
                    .map(name -> UUID.fromString(name.substring(0, name.length() - 8)))
                    .distinct()
                    .sorted()
                    .limit(limit)
                    .toList();
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to discover pending reclamation", error);
        }
    }

    /**
     * Reclaims manifests that have no latest-reference owner even when a process stopped before
     * writing a pending marker. Startup calls this after rebuilding reference liveness; the
     * background worker uses bounded batches after a queue rejection or deferred active reader.
     */
    public ReclamationReport reconcileOrphans(
            Set<UUID> liveManifestIds, int maximumManifests) {
        if (maximumManifests <= 0) {
            throw new IllegalArgumentException("maximumManifests must be positive");
        }
        ReclamationReport total = ReclamationReport.empty();
        for (UUID manifestId : orphanManifestIds(liveManifestIds, maximumManifests)) {
            total = total.plus(reclaim(manifestId, liveManifestIds));
        }
        return total;
    }

    List<UUID> orphanManifestIds(Set<UUID> liveManifestIds, int limit) {
        try (var paths = Files.list(manifestsRoot)) {
            return paths.filter(Files::isRegularFile)
                    .filter(FileSystemArtifactGarbageCollector::isManifest)
                    .map(path -> manifestId(path.getFileName().toString()))
                    .distinct()
                    .filter(id -> !liveManifestIds.contains(id))
                    .sorted()
                    .limit(limit)
                    .toList();
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to discover unreferenced manifests", error);
        }
    }

    long pendingMarkerCount() {
        try (var paths = Files.list(pendingRoot)) {
            return paths.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(".pending"))
                    .count();
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to count pending reclamation markers", error);
        }
    }

    private static UUID manifestId(String name) {
        int suffix = name.endsWith(".properties")
                ? name.length() - ".properties".length()
                : name.length() - ".json".length();
        return UUID.fromString(name.substring(0, suffix));
    }

    private Set<UUID> referencedArtifactsExcept(UUID excludedManifestId) {
        Set<UUID> referenced = new HashSet<>();
        try (var paths = Files.list(manifestsRoot)) {
            paths.filter(Files::isRegularFile)
                    .filter(path -> isManifest(path) && !path.getFileName().toString().startsWith(excludedManifestId + "."))
                    .map(this::readArtifacts)
                    .flatMap(manifest -> manifest.artifacts().stream())
                    .map(Artifact::id)
                    .forEach(referenced::add);
            return referenced;
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to calculate manifest reachability", error);
        }
    }

    private ManifestArtifacts readArtifacts(Path path) {
        try {
            Properties properties = new Properties();
            properties.load(new StringReader(Files.readString(path)));
            int schema = Integer.parseInt(properties.getProperty("manifest.schemaVersion", "0"));
            boolean shareable = schema >= 4
                    || "ENABLED".equals(properties.getProperty("decision.0.status", ""));
            String countKey = schema >= 2 ? "artifactCount" : "chunkCount";
            int count = Integer.parseInt(properties.getProperty(countKey, "0"));
            List<Artifact> artifacts = new ArrayList<>(count);
            for (int index = 0; index < count; index++) {
                String prefix = schema >= 2 ? "artifact." + index + "." : "chunk." + index + ".";
                String idKey = schema >= 2 ? "artifactId" : "chunkId";
                StorageArtifactKind kind = schema >= 2
                        ? StorageArtifactKind.valueOf(required(properties, prefix + "kind"))
                        : StorageArtifactKind.LEGACY_CHUNK;
                artifacts.add(new Artifact(kind, UUID.fromString(required(properties, prefix + idKey))));
            }
            return new ManifestArtifacts(List.copyOf(artifacts), shareable);
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to read manifest for reclamation: " + path, error);
        }
    }

    private ArtifactDeletion deleteArtifact(
            Artifact artifact, DeletionBudget deletionBudget) {
        int deleted = 0;
        int sidecars = 0;
        String namespace = artifact.kind() == StorageArtifactKind.WHOLE_OBJECT
                ? "whole-objects" : "chunks";
        Path nodes = root.resolve("nodes");
        if (!Files.isDirectory(nodes)) {
            return new ArtifactDeletion(0, 0, true);
        }
        try (var nodePaths = Files.list(nodes)) {
            for (Path node : nodePaths.filter(Files::isDirectory).toList()) {
                Path data = node.resolve(namespace).resolve(artifact.id().toString());
                EntryDeletion dataDeletion = deleteEntry(data, deletionBudget);
                deleted += dataDeletion.deleted();
                if (!dataDeletion.complete()) {
                    return new ArtifactDeletion(deleted, sidecars, false);
                }
                EntryDeletion sidecarDeletion =
                        deleteEntry(Path.of(data + ".sha256"), deletionBudget);
                sidecars += sidecarDeletion.deleted();
                if (!sidecarDeletion.complete()) {
                    return new ArtifactDeletion(deleted, sidecars, false);
                }
            }
            return new ArtifactDeletion(deleted, sidecars, true);
        } catch (IOException error) {
            throw new UncheckedIOException(
                    "Failed to delete typed storage artifact " + artifact.id(), error);
        }
    }

    private EntryDeletion deleteContentAddressEntries(
            UUID artifactId, DeletionBudget deletionBudget) {
        Path indexRoot = root.resolve("metadata/content-address-index");
        if (!Files.isDirectory(indexRoot)) {
            return EntryDeletion.complete(0);
        }
        int deleted = 0;
        try (var paths = Files.walk(indexRoot)) {
            String targetUuid = artifactId.toString();
            for (Path entry : paths.filter(Files::isRegularFile).toList()) {
                String text = Files.readString(entry).trim();
                boolean matchesPlainEntry = text.equals(targetUuid);
                boolean matchesRecipeEntry = entry.getFileName().toString().endsWith(".properties")
                        && text.contains("artifactId=" + targetUuid);
                if (matchesPlainEntry || matchesRecipeEntry) {
                    EntryDeletion entryDeletion = deleteEntry(entry, deletionBudget);
                    deleted += entryDeletion.deleted();
                    if (!entryDeletion.complete()) {
                        return new EntryDeletion(deleted, false);
                    }
                }
            }
            return EntryDeletion.complete(deleted);
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to remove content-address entries", error);
        }
    }

    private EntryDeletion deleteManifestFiles(
            UUID manifestId, DeletionBudget deletionBudget) {
        int deleted = 0;
        try {
            for (String suffix : List.of(".properties", ".json")) {
                EntryDeletion manifestDeletion = deleteEntry(
                        manifestsRoot.resolve(manifestId + suffix), deletionBudget);
                deleted += manifestDeletion.deleted();
                if (!manifestDeletion.complete()) {
                    return new EntryDeletion(deleted, false);
                }
            }
            return EntryDeletion.complete(deleted);
        } catch (IOException error) {
            throw new UncheckedIOException(
                    "Failed to delete obsolete manifest " + manifestId, error);
        }
    }

    private Path manifestPath(UUID manifestId) {
        Path properties = manifestsRoot.resolve(manifestId + ".properties");
        return Files.exists(properties) ? properties : manifestsRoot.resolve(manifestId + ".json");
    }

    private void writeMarker(UUID manifestId) {
        Path marker = pendingRoot.resolve(manifestId + ".pending");
        if (Files.exists(marker)) {
            return;
        }
        try {
            DurableFileCommit.createDirectories(pendingRoot);
            Path temporary = Files.createTempFile(pendingRoot, manifestId + ".", ".tmp");
            try {
                Files.writeString(temporary, manifestId.toString());
                DurableFileCommit.forceFile(temporary);
                DurableFileCommit.atomicReplaceAndForceParent(temporary, marker);
            } finally {
                try {
                    Files.deleteIfExists(temporary);
                } catch (IOException ignored) {
                    // Recovery ignores temp names; preserve the primary marker outcome.
                }
            }
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to commit reclamation marker", error);
        }
    }

    private EntryDeletion deleteMarker(
            UUID manifestId, DeletionBudget deletionBudget) {
        try {
            return deleteEntry(
                    pendingRoot.resolve(manifestId + ".pending"), deletionBudget);
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to clear reclamation marker", error);
        }
    }

    private static EntryDeletion deleteEntry(
            Path entry, DeletionBudget deletionBudget) throws IOException {
        if (!Files.isRegularFile(entry)) {
            return EntryDeletion.complete(0);
        }
        if (deletionBudget.exhausted()) {
            return new EntryDeletion(0, false);
        }
        if (DurableFileCommit.deleteAndForceParent(entry)) {
            deletionBudget.charge();
            return EntryDeletion.complete(1);
        }
        return EntryDeletion.complete(0);
    }

    private static boolean isManifest(Path path) {
        String name = path.getFileName().toString();
        return name.endsWith(".properties") || name.endsWith(".json");
    }

    private static String required(Properties properties, String key) {
        String value = properties.getProperty(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Manifest is missing required property: " + key);
        }
        return value;
    }

    private record Artifact(StorageArtifactKind kind, UUID id) { }
    private record ManifestArtifacts(List<Artifact> artifacts, boolean shareable) { }
    private record ArtifactDeletion(int artifacts, int sidecars, boolean complete) { }
    private record EntryDeletion(int deleted, boolean complete) {
        private static EntryDeletion complete(int deleted) {
            return new EntryDeletion(deleted, true);
        }
    }

    static final class DeletionBudget {
        private final int maximum;
        private int charged;

        DeletionBudget(int maximum) {
            if (maximum <= 0) {
                throw new IllegalArgumentException("maximum deletions must be positive");
            }
            this.maximum = maximum;
        }

        int charged() {
            return charged;
        }

        boolean exhausted() {
            return charged >= maximum;
        }

        private void charge() {
            if (exhausted()) {
                throw new IllegalStateException("physical deletion budget exhausted");
            }
            charged++;
        }
    }

    public record ReclamationReport(
            int artifactsDeleted,
            int sidecarsDeleted,
            int contentAddressEntriesDeleted,
            int manifestsDeleted,
            int markersDeleted,
            boolean complete) {
        public static ReclamationReport empty() {
            return new ReclamationReport(0, 0, 0, 0, 0, true);
        }

        private static ReclamationReport notReclaimed() {
            return new ReclamationReport(0, 0, 0, 0, 0, false);
        }

        public ReclamationReport plus(ReclamationReport other) {
            return new ReclamationReport(
                    artifactsDeleted + other.artifactsDeleted,
                    sidecarsDeleted + other.sidecarsDeleted,
                    contentAddressEntriesDeleted + other.contentAddressEntriesDeleted,
                    manifestsDeleted + other.manifestsDeleted,
                    markersDeleted + other.markersDeleted,
                    complete && other.complete);
        }

        public int totalDeleted() {
            return artifactsDeleted + sidecarsDeleted + contentAddressEntriesDeleted
                    + manifestsDeleted + markersDeleted;
        }
    }
}
