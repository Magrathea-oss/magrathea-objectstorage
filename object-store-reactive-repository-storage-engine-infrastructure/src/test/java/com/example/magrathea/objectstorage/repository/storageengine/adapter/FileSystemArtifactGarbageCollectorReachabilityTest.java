package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardWatchEventKinds;
import java.nio.file.WatchService;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FileSystemArtifactGarbageCollectorReachabilityTest {

    @TempDir
    Path tempDir;

    @Test
    void uniquelyOwnedWholeObjectReclaimsWithoutScanningUnrelatedManifests() throws Exception {
        UUID manifestId = UUID.randomUUID();
        UUID artifactId = UUID.randomUUID();
        Path artifact = writeArtifact(tempDir, "whole-objects", artifactId);
        writeManifest(tempDir, manifestId, StorageArtifactKind.WHOLE_OBJECT, artifactId);
        writeMalformedUnrelatedManifest(tempDir);

        FileSystemArtifactGarbageCollector collector =
            new FileSystemArtifactGarbageCollector(tempDir);
        FileSystemArtifactGarbageCollector.ReclamationReport report =
            collector.reclaim(manifestId, Set.of());

        assertFalse(Files.exists(artifact));
        assertFalse(Files.exists(Path.of(artifact + ".sha256")));
        assertFalse(Files.exists(manifestPath(tempDir, manifestId)));
        assertTrue(report.artifactsDeleted() == 1 && report.manifestsDeleted() == 1);
    }

    @Test
    void routineRetirementDoesNotCreateASecondPendingMarkerTransaction() throws Exception {
        Path root = tempDir.resolve("unmarked");
        UUID manifestId = UUID.randomUUID();
        UUID artifactId = UUID.randomUUID();
        Path artifact = writeArtifact(root, "whole-objects", artifactId);
        writeManifest(root, manifestId, StorageArtifactKind.WHOLE_OBJECT, artifactId);
        FileSystemArtifactGarbageCollector collector =
            new FileSystemArtifactGarbageCollector(root);
        Path pending = root.resolve("metadata/gc/pending");

        try (WatchService watcher = pending.getFileSystem().newWatchService()) {
            pending.register(watcher, StandardWatchEventKinds.ENTRY_CREATE);
            collector.reclaim(manifestId, Set.of());
            assertNull(watcher.poll(200, TimeUnit.MILLISECONDS),
                "routine orphan retirement must not create a temp or final pending marker");
        }

        assertFalse(Files.exists(artifact));
        assertFalse(Files.exists(manifestPath(root, manifestId)));
        assertEquals(0, collector.pendingMarkerCount());
    }

    @Test
    void startupReconciliationCompletesCrashAfterForcedPayloadDeletion() throws Exception {
        Path root = tempDir.resolve("interrupted-order");
        UUID manifestId = UUID.randomUUID();
        UUID artifactId = UUID.randomUUID();
        Path artifact = writeArtifact(root, "whole-objects", artifactId);
        writeManifest(root, manifestId, StorageArtifactKind.WHOLE_OBJECT, artifactId);

        Files.delete(artifact);
        Files.delete(Path.of(artifact + ".sha256"));
        assertTrue(Files.isRegularFile(manifestPath(root, manifestId)),
            "obsolete manifest is the durable retry record until retirement completes");

        FileSystemArtifactGarbageCollector restarted =
            new FileSystemArtifactGarbageCollector(root);
        restarted.reconcileOrphans(Set.of(), 1);

        assertFalse(Files.exists(manifestPath(root, manifestId)));
        assertEquals(0, restarted.pendingMarkerCount());
        assertEquals(0, restarted.reconcileOrphans(Set.of(), 1).totalDeleted());
    }

    @Test
    void restartStillResumesLegacyPendingMarker() throws Exception {
        Path root = tempDir.resolve("legacy-marker");
        UUID manifestId = UUID.randomUUID();
        UUID artifactId = UUID.randomUUID();
        Path artifact = writeArtifact(root, "whole-objects", artifactId);
        writeManifest(root, manifestId, StorageArtifactKind.WHOLE_OBJECT, artifactId);
        FileSystemArtifactGarbageCollector oldRelease =
            new FileSystemArtifactGarbageCollector(root);
        oldRelease.prepare(manifestId);
        assertEquals(1, oldRelease.pendingMarkerCount());

        FileSystemArtifactGarbageCollector restarted =
            new FileSystemArtifactGarbageCollector(root);
        restarted.resume(Set.of());

        assertFalse(Files.exists(artifact));
        assertFalse(Files.exists(manifestPath(root, manifestId)));
        assertEquals(0, restarted.pendingMarkerCount());
    }

    @Test
    void physicalDeletionBudgetChargesLegacyMarkerAfterCommittedRepresentation()
            throws Exception {
        Path root = tempDir.resolve("marker-budget");
        UUID manifestId = UUID.randomUUID();
        UUID artifactId = UUID.randomUUID();
        Path artifact = writeArtifact(root, "whole-objects", artifactId);
        Path checksum = Path.of(artifact + ".sha256");
        Path manifest = manifestPath(root, manifestId);
        writeManifest(root, manifestId, StorageArtifactKind.WHOLE_OBJECT, artifactId);
        FileSystemArtifactGarbageCollector collector =
                new FileSystemArtifactGarbageCollector(root);
        collector.prepare(manifestId);
        Path marker = root.resolve("metadata/gc/pending/" + manifestId + ".pending");

        var representationPage = collector.reclaim(
                manifestId,
                Set.of(),
                new FileSystemArtifactGarbageCollector.DeletionBudget(3));

        assertEquals(3, representationPage.totalDeleted());
        assertEquals(1, representationPage.artifactsDeleted());
        assertEquals(1, representationPage.sidecarsDeleted());
        assertEquals(1, representationPage.manifestsDeleted());
        assertEquals(0, representationPage.markersDeleted());
        assertFalse(representationPage.complete());
        assertFalse(Files.exists(artifact));
        assertFalse(Files.exists(checksum));
        assertFalse(Files.exists(manifest));
        assertTrue(Files.isRegularFile(marker));

        var markerPage = collector.reclaim(
                manifestId,
                Set.of(),
                new FileSystemArtifactGarbageCollector.DeletionBudget(1));

        assertEquals(1, markerPage.totalDeleted());
        assertEquals(1, markerPage.markersDeleted());
        assertTrue(markerPage.complete());
        assertFalse(Files.exists(marker));
    }

    @Test
    void physicalDeletionBudgetChargesContentAddressEntriesBeforeManifest()
            throws Exception {
        Path root = tempDir.resolve("content-address-budget");
        UUID manifestId = UUID.randomUUID();
        UUID artifactId = UUID.randomUUID();
        Path artifact = writeArtifact(root, "chunks", artifactId);
        Path checksum = Path.of(artifact + ".sha256");
        Path manifest = manifestPath(root, manifestId);
        writeManifest(root, manifestId, StorageArtifactKind.DEDUP_CHUNK, artifactId);
        Path indexEntry = root.resolve(
                "metadata/content-address-index/node-001/fingerprint");
        Files.createDirectories(indexEntry.getParent());
        Files.writeString(indexEntry, artifactId.toString());
        FileSystemArtifactGarbageCollector collector =
                new FileSystemArtifactGarbageCollector(root);

        var representationPage = collector.reclaim(
                manifestId,
                Set.of(),
                new FileSystemArtifactGarbageCollector.DeletionBudget(3));

        assertEquals(3, representationPage.totalDeleted());
        assertEquals(1, representationPage.artifactsDeleted());
        assertEquals(1, representationPage.sidecarsDeleted());
        assertEquals(1, representationPage.contentAddressEntriesDeleted());
        assertEquals(0, representationPage.manifestsDeleted());
        assertFalse(representationPage.complete());
        assertFalse(Files.exists(artifact));
        assertFalse(Files.exists(checksum));
        assertFalse(Files.exists(indexEntry));
        assertTrue(Files.isRegularFile(manifest));

        var manifestPage = collector.reclaim(
                manifestId,
                Set.of(),
                new FileSystemArtifactGarbageCollector.DeletionBudget(1));

        assertEquals(1, manifestPage.totalDeleted());
        assertEquals(1, manifestPage.manifestsDeleted());
        assertTrue(manifestPage.complete());
        assertFalse(Files.exists(manifest));
    }

    @Test
    void dedupArtifactRetainsCrossManifestReachabilityScan() throws Exception {
        Path root = tempDir.resolve("dedup");
        UUID manifestId = UUID.randomUUID();
        UUID artifactId = UUID.randomUUID();
        Path artifact = writeArtifact(root, "chunks", artifactId);
        writeManifest(root, manifestId, StorageArtifactKind.DEDUP_CHUNK, artifactId);
        writeMalformedUnrelatedManifest(root);

        FileSystemArtifactGarbageCollector collector =
            new FileSystemArtifactGarbageCollector(root);

        assertThrows(IllegalArgumentException.class,
            () -> collector.reclaim(manifestId, Set.of()));
        assertTrue(Files.isRegularFile(artifact),
            "shared-capable artifact must remain when reachability cannot be established");
        assertTrue(Files.isRegularFile(manifestPath(root, manifestId)));
    }

    private static Path writeArtifact(Path root, String namespace, UUID artifactId)
            throws Exception {
        Path artifact = root.resolve("nodes/node-001").resolve(namespace)
            .resolve(artifactId.toString());
        Files.createDirectories(artifact.getParent());
        Files.writeString(artifact, "artifact-bytes");
        Files.writeString(Path.of(artifact + ".sha256"), "checksum");
        return artifact;
    }

    private static void writeManifest(Path root, UUID manifestId,
                                      StorageArtifactKind kind, UUID artifactId)
            throws Exception {
        Path manifest = manifestPath(root, manifestId);
        Files.createDirectories(manifest.getParent());
        Files.writeString(manifest, """
            manifest.schemaVersion=2
            artifactCount=1
            artifact.0.kind=%s
            artifact.0.artifactId=%s
            """.formatted(kind, artifactId));
    }

    private static void writeMalformedUnrelatedManifest(Path root) throws Exception {
        Path manifest = manifestPath(root, UUID.randomUUID());
        Files.createDirectories(manifest.getParent());
        Files.writeString(manifest, """
            manifest.schemaVersion=2
            artifactCount=1
            artifact.0.kind=DEDUP_CHUNK
            """);
    }

    private static Path manifestPath(Path root, UUID manifestId) {
        return root.resolve("metadata/manifests").resolve(manifestId + ".properties");
    }
}
