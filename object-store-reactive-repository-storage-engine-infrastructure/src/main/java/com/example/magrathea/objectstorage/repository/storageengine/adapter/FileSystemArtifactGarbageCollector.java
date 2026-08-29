package com.example.magrathea.objectstorage.repository.storageengine.adapter;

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

    private final Path root;
    private final Path manifestsRoot;
    private final Path pendingRoot;
    private final ReentrantLock[] manifestLocks = new ReentrantLock[64];
    private final ReentrantReadWriteLock manifestLifecycle = new ReentrantReadWriteLock(true);

    public FileSystemArtifactGarbageCollector(Path root) {
        this.root = java.util.Objects.requireNonNull(root, "root must not be null");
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
        ReentrantLock manifestLock = manifestLocks[
            Math.floorMod(manifestId.hashCode(), manifestLocks.length)];
        manifestLock.lock();
        try {
            if (liveManifestIds.contains(manifestId)) {
                return ReclamationReport.empty();
            }
            Path manifest = manifestPath(manifestId);
            if (!Files.isRegularFile(manifest)) {
                deleteMarker(manifestId);
                return ReclamationReport.empty();
            }
            ManifestArtifacts obsolete = readArtifacts(manifest);
            boolean uniquelyOwnedWholeObject = obsolete.artifacts().stream()
                    .allMatch(artifact -> artifact.kind() == StorageArtifactKind.WHOLE_OBJECT);
            var lifecycle = uniquelyOwnedWholeObject
                    ? manifestLifecycle.readLock() : manifestLifecycle.writeLock();
            lifecycle.lock();
            try {
                // The obsolete manifest itself is the durable retry record. Payload and sidecar
                // deletion is forced before the manifest is deleted and forced, so a crash either
                // leaves the manifest for startup orphan reconciliation or leaves the complete
                // retirement durable. Do not publish a second pending-marker transaction here;
                // resume() retains compatibility with markers written by older releases.
                Set<UUID> referencedElsewhere = uniquelyOwnedWholeObject
                        ? Set.of()
                        : referencedArtifactsExcept(manifestId);
                int artifactsDeleted = 0;
                int sidecarsDeleted = 0;
                int indexEntriesDeleted = 0;
                for (Artifact artifact : obsolete.artifacts()) {
                    if (referencedElsewhere.contains(artifact.id())) {
                        continue;
                    }
                    DeletionCount count = deleteArtifact(artifact);
                    artifactsDeleted += count.artifacts();
                    sidecarsDeleted += count.sidecars();
                    if (artifact.kind() == StorageArtifactKind.DEDUP_CHUNK) {
                        indexEntriesDeleted += deleteContentAddressEntries(artifact.id());
                    }
                }
                int manifestsDeleted = deleteManifestFiles(manifestId);
                deleteMarker(manifestId);
                return new ReclamationReport(
                    artifactsDeleted, sidecarsDeleted, indexEntriesDeleted, manifestsDeleted);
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
            return new ManifestArtifacts(List.copyOf(artifacts));
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to read manifest for reclamation: " + path, error);
        }
    }

    private DeletionCount deleteArtifact(Artifact artifact) {
        int deleted = 0;
        int sidecars = 0;
        String namespace = artifact.kind() == StorageArtifactKind.WHOLE_OBJECT ? "whole-objects" : "chunks";
        Path nodes = root.resolve("nodes");
        if (!Files.isDirectory(nodes)) {
            return new DeletionCount(0, 0);
        }
        try (var nodePaths = Files.list(nodes)) {
            for (Path node : nodePaths.filter(Files::isDirectory).toList()) {
                Path data = node.resolve(namespace).resolve(artifact.id().toString());
                Path checksum = Path.of(data + ".sha256");
                Path directory = data.toAbsolutePath().normalize().getParent();
                if (!Files.isDirectory(directory)) {
                    continue;
                }
                DurableFileCommit.verifyDirectoryForceSupported(directory);
                boolean changed = false;
                if (Files.deleteIfExists(data)) {
                    deleted++;
                    changed = true;
                }
                if (Files.deleteIfExists(checksum)) {
                    sidecars++;
                    changed = true;
                }
                if (changed) {
                    DurableFileCommit.forceDirectoryAfterChange(directory);
                }
            }
            return new DeletionCount(deleted, sidecars);
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to delete typed storage artifact " + artifact.id(), error);
        }
    }

    private int deleteContentAddressEntries(UUID artifactId) {
        Path indexRoot = root.resolve("metadata/content-address-index");
        if (!Files.isDirectory(indexRoot)) {
            return 0;
        }
        int deleted = 0;
        try (var paths = Files.walk(indexRoot)) {
            for (Path entry : paths.filter(Files::isRegularFile).toList()) {
                if (Files.readString(entry).trim().equals(artifactId.toString())) {
                    Path directory = entry.toAbsolutePath().normalize().getParent();
                    DurableFileCommit.verifyDirectoryForceSupported(directory);
                    if (Files.deleteIfExists(entry)) {
                        DurableFileCommit.forceDirectoryAfterChange(directory);
                        deleted++;
                    }
                }
            }
            return deleted;
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to remove content-address entries", error);
        }
    }

    private int deleteManifestFiles(UUID manifestId) {
        try {
            Path directory = manifestsRoot.toAbsolutePath().normalize();
            DurableFileCommit.verifyDirectoryForceSupported(directory);
            int deleted = Files.deleteIfExists(manifestsRoot.resolve(manifestId + ".properties")) ? 1 : 0;
            if (Files.deleteIfExists(manifestsRoot.resolve(manifestId + ".json"))) {
                deleted++;
            }
            if (deleted > 0) {
                DurableFileCommit.forceDirectoryAfterChange(directory);
            }
            return deleted;
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to delete obsolete manifest " + manifestId, error);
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

    private void deleteMarker(UUID manifestId) {
        try {
            DurableFileCommit.deleteAndForceParent(
                pendingRoot.resolve(manifestId + ".pending"));
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to clear reclamation marker", error);
        }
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
    private record ManifestArtifacts(List<Artifact> artifacts) { }
    private record DeletionCount(int artifacts, int sidecars) { }

    public record ReclamationReport(int artifactsDeleted, int sidecarsDeleted,
                                    int contentAddressEntriesDeleted, int manifestsDeleted) {
        public static ReclamationReport empty() {
            return new ReclamationReport(0, 0, 0, 0);
        }

        public ReclamationReport plus(ReclamationReport other) {
            return new ReclamationReport(
                    artifactsDeleted + other.artifactsDeleted,
                    sidecarsDeleted + other.sidecarsDeleted,
                    contentAddressEntriesDeleted + other.contentAddressEntriesDeleted,
                    manifestsDeleted + other.manifestsDeleted);
        }

        public int totalDeleted() {
            return artifactsDeleted + sidecarsDeleted + contentAddressEntriesDeleted + manifestsDeleted;
        }
    }
}
