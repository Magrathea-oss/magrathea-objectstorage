package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertFalse;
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
