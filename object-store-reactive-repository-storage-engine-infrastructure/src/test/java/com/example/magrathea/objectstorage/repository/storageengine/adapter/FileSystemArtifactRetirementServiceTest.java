package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FileSystemArtifactRetirementServiceTest {

    @TempDir
    Path root;

    @Test
    void disabledModeRetainsArtifactsWithoutStartingWorkers() throws Exception {
        Path fixtureRoot = root.resolve("disabled");
        UUID manifest = fixtures(fixtureRoot, 1).getFirst();
        S3ObjectManifestReferenceStore references = new S3ObjectManifestReferenceStore(
            fixtureRoot.resolve("metadata/s3-object-references"));
        FileSystemArtifactGarbageCollector collector =
            new FileSystemArtifactGarbageCollector(fixtureRoot);
        FileSystemArtifactRetirementService service =
            FileSystemArtifactRetirementService.disabled(
                references, collector, new ManifestAccessFence(), () -> true);

        service.retire(manifest);

        assertFalse(service.status().enabled());
        assertEquals(0, service.status().active());
        assertEquals(0, service.status().queued());
        assertEquals(1, service.status().retained());
        assertTrue(Files.exists(manifestPath(fixtureRoot, manifest)));
        try (var paths = Files.list(
                fixtureRoot.resolve("nodes/node-001/whole-objects"))) {
            assertEquals(2, paths.filter(Files::isRegularFile).count());
        }
        service.close();
        assertEquals(0, service.status().active());
    }

    @Test
    void saturatedQueueFallsBackToBoundedOrphanReconciliation() throws Exception {
        List<UUID> manifests = fixtures(root, 12);
        S3ObjectManifestReferenceStore references = new S3ObjectManifestReferenceStore(
            root.resolve("metadata/s3-object-references"));
        FileSystemArtifactGarbageCollector collector =
            new FileSystemArtifactGarbageCollector(root);
        ManifestAccessFence fence = new ManifestAccessFence();
        AtomicBoolean publicationIdle = new AtomicBoolean();
        FileSystemArtifactRetirementService service =
            new FileSystemArtifactRetirementService(
                references, collector, fence, 1, publicationIdle::get);
        try {
            synchronized (collector) {
                service.retire(manifests.getFirst());
                awaitWorkerActive(service, Duration.ofSeconds(2));
                manifests.stream().skip(1).forEach(id -> service.retire(ManifestId.of(id)));
                assertTrue(service.status().rejected() > 0,
                    "finite queue should reject at least one in-memory task");
            }

            Thread.sleep(500);
            assertFalse(collector.orphanManifestIds(
                references.liveManifestIdsSnapshot(), 1).isEmpty(),
                "fallback scan must not race an active manifest publication");
            publicationIdle.set(true);
            assertTrue(service.awaitQuiescence(Duration.ofSeconds(30)));
            assertTrue(collector.orphanManifestIds(
                references.liveManifestIdsSnapshot(), 1).isEmpty());
            assertTrue(service.status().completed() >= manifests.size());
        } finally {
            service.close();
        }
    }

    @Test
    void gracefulCloseDrainsAcceptedRetirements() throws Exception {
        List<UUID> manifests = fixtures(root.resolve("close"), 4);
        Path closeRoot = root.resolve("close");
        S3ObjectManifestReferenceStore references = new S3ObjectManifestReferenceStore(
            closeRoot.resolve("metadata/s3-object-references"));
        FileSystemArtifactGarbageCollector collector =
            new FileSystemArtifactGarbageCollector(closeRoot);
        FileSystemArtifactRetirementService service = new FileSystemArtifactRetirementService(
            references, collector, new ManifestAccessFence(), 8);

        manifests.forEach(id -> service.retire(ManifestId.of(id)));
        service.close();

        for (UUID manifest : manifests) {
            assertFalse(Files.exists(manifestPath(closeRoot, manifest)));
        }
    }

    private static void awaitWorkerActive(
            FileSystemArtifactRetirementService service, Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (service.status().active() == 0 && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertTrue(service.status().active() > 0, "retirement worker did not start");
    }

    private static List<UUID> fixtures(Path fixtureRoot, int count) throws Exception {
        List<UUID> manifests = new ArrayList<>();
        for (int index = 0; index < count; index++) {
            UUID manifest = UUID.randomUUID();
            UUID artifact = UUID.randomUUID();
            Path payload = fixtureRoot.resolve("nodes/node-001/whole-objects")
                .resolve(artifact.toString());
            Files.createDirectories(payload.getParent());
            Files.writeString(payload, "payload-" + index);
            Files.writeString(Path.of(payload + ".sha256"), "checksum-" + index);
            Path manifestPath = manifestPath(fixtureRoot, manifest);
            Files.createDirectories(manifestPath.getParent());
            Files.writeString(manifestPath, """
                manifest.schemaVersion=2
                artifactCount=1
                artifact.0.kind=WHOLE_OBJECT
                artifact.0.artifactId=%s
                """.formatted(artifact));
            manifests.add(manifest);
        }
        return List.copyOf(manifests);
    }

    private static Path manifestPath(Path fixtureRoot, UUID manifest) {
        return fixtureRoot.resolve("metadata/manifests")
            .resolve(manifest + ".properties");
    }
}
