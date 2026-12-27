package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.domain.valueobject.ChunkId;
import com.example.magrathea.storageengine.domain.valueobject.DurabilityProfile;
import com.example.magrathea.storageengine.domain.valueobject.StorageClassId;
import com.example.magrathea.storageengine.infrastructure.yaml.YamlStoragePolicyCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class PolicyDurabilityEnforcerTest {

    @TempDir
    Path tempDir;

    @Test
    void asyncVerifiedDefaultPerformsZeroFileOrDirectoryForces() throws Exception {
        AtomicInteger fileForces = new AtomicInteger();
        AtomicInteger dirForces = new AtomicInteger();
        PolicyDurabilityEnforcer enforcer = new PolicyDurabilityEnforcer(new PolicyDurabilityEnforcer.ForcePrimitives() {
            @Override public void forceFile(Path file, boolean metaData) { fileForces.incrementAndGet(); }
            @Override public void forceDirectory(Path directory) { dirForces.incrementAndGet(); }
        });

        Path chunks = Files.createDirectories(tempDir.resolve("chunks"));
        AtomicChunkWriteProtocol.PendingWrite pending =
            AtomicChunkWriteProtocol.prepare(chunks, ChunkId.generate());
        Files.writeString(pending.tempData(), "fast-path-payload", StandardCharsets.UTF_8);
        Files.writeString(pending.tempChecksum(), "abcd", StandardCharsets.UTF_8);

        enforcer.publishArtifactWithProfile(pending, DurabilityProfile.ASYNC_VERIFIED);

        assertTrue(Files.isRegularFile(pending.finalData()));
        assertTrue(Files.isRegularFile(pending.finalChecksum()));
        assertEquals(0, fileForces.get(), "ASYNC_VERIFIED must execute zero file force calls");
        assertEquals(0, dirForces.get(), "ASYNC_VERIFIED must execute zero directory force calls");
        assertEquals(0L, enforcer.dataOnlyFileForces());
        assertEquals(0L, enforcer.metadataFileForces());
        assertEquals(0L, enforcer.directoryForces());
    }

    @Test
    void strictFsyncForcesFilesWithMetadataAndParentDirectoriesAndFailsClosedOnDirForceFailure() throws Exception {
        List<Boolean> metaFlags = java.util.Collections.synchronizedList(new ArrayList<>());
        AtomicInteger dirForces = new AtomicInteger();
        AtomicInteger failOnDirForce = new AtomicInteger(-1);

        PolicyDurabilityEnforcer enforcer = new PolicyDurabilityEnforcer(new PolicyDurabilityEnforcer.ForcePrimitives() {
            @Override
            public void forceFile(Path file, boolean metaData) {
                assertTrue(Files.exists(file), "Forced file must exist before rename: " + file);
                metaFlags.add(metaData);
            }

            @Override
            public void forceDirectory(Path directory) throws IOException {
                int call = dirForces.incrementAndGet();
                if (call == failOnDirForce.get()) {
                    throw new IOException("simulated strict directory fsync failure");
                }
            }
        });

        Path chunks = Files.createDirectories(tempDir.resolve("strict-chunks"));
        AtomicChunkWriteProtocol.PendingWrite pending =
            AtomicChunkWriteProtocol.prepare(chunks, ChunkId.generate());
        Files.writeString(pending.tempData(), "strict-payload", StandardCharsets.UTF_8);
        Files.writeString(pending.tempChecksum(), "sha256", StandardCharsets.UTF_8);

        enforcer.publishArtifactWithProfile(pending, DurabilityProfile.STRICT_FSYNC);
        assertEquals(List.of(Boolean.TRUE, Boolean.TRUE), metaFlags);
        assertEquals(1, dirForces.get());

        Path manifests = Files.createDirectories(tempDir.resolve("strict-manifests"));
        Path tempManifest = manifests.resolve("m1.properties.tmp.1");
        Path finalManifest = manifests.resolve("m1.properties");
        Files.writeString(tempManifest, "manifest=1\n", StandardCharsets.UTF_8);
        enforcer.publishManifestWithProfile(tempManifest, finalManifest, DurabilityProfile.STRICT_FSYNC);
        assertEquals(3L, enforcer.metadataFileForces());
        assertEquals(2L, enforcer.directoryForces());

        Path refs = Files.createDirectories(tempDir.resolve("strict-refs"));
        Path refFile = refs.resolve("key.properties");
        Files.writeString(refFile, "ref=1\n", StandardCharsets.UTF_8);
        enforcer.enforceCommittedReferenceBarriers(refFile, DurabilityProfile.STRICT_FSYNC);
        assertEquals(4L, enforcer.metadataFileForces());
        assertEquals(3L, enforcer.directoryForces());

        // Inject directory force failure after atomic rename -> must throw FileSystemCommitUncertainException
        failOnDirForce.set(4);
        Path tempManifest2 = manifests.resolve("m2.properties.tmp.1");
        Path finalManifest2 = manifests.resolve("m2.properties");
        Files.writeString(tempManifest2, "manifest=2\n", StandardCharsets.UTF_8);
        assertThrows(FileSystemCommitUncertainException.class,
            () -> enforcer.publishManifestWithProfile(tempManifest2, finalManifest2, DurabilityProfile.STRICT_FSYNC));
    }

    @Test
    void groupCommitFsyncUsesFdatasyncAndCoalescesConcurrentDirectoryForces() throws Exception {
        CountDownLatch firstDirForceEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstDirForce = new CountDownLatch(1);
        AtomicInteger physicalDirForces = new AtomicInteger();

        PolicyDurabilityEnforcer enforcer = new PolicyDurabilityEnforcer(new PolicyDurabilityEnforcer.ForcePrimitives() {
            @Override
            public void forceFile(Path file, boolean metaData) {
                assertFalse(metaData, "GROUP_COMMIT_FSYNC must use data-only fdatasync (force(false))");
            }

            @Override
            public void forceDirectory(Path directory) throws IOException {
                int n = physicalDirForces.incrementAndGet();
                if (n == 1) {
                    firstDirForceEntered.countDown();
                    try {
                        assertTrue(releaseFirstDirForce.await(5, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException("interrupted", e);
                    }
                }
            }
        });

        Path sharedDir = Files.createDirectories(tempDir.resolve("group-chunks"));
        int writers = 8;
        ExecutorService pool = Executors.newFixedThreadPool(writers);
        try {
            List<Future<?>> futures = new ArrayList<>();
            // Launch writer 0 to enter generation 1
            futures.add(pool.submit(() -> {
                AtomicChunkWriteProtocol.PendingWrite p =
                    AtomicChunkWriteProtocol.prepare(sharedDir, ChunkId.generate());
                Files.writeString(p.tempData(), "w0", StandardCharsets.UTF_8);
                Files.writeString(p.tempChecksum(), "c0", StandardCharsets.UTF_8);
                enforcer.publishArtifactWithProfile(p, DurabilityProfile.GROUP_COMMIT_FSYNC);
                return null;
            }));
            assertTrue(firstDirForceEntered.await(5, TimeUnit.SECONDS));

            // Launch 7 concurrent writers while generation 1 is in flight -> all 7 coalesce into generation 2!
            CountDownLatch sevenSubmitted = new CountDownLatch(writers - 1);
            for (int i = 1; i < writers; i++) {
                final int idx = i;
                futures.add(pool.submit(() -> {
                    AtomicChunkWriteProtocol.PendingWrite p =
                        AtomicChunkWriteProtocol.prepare(sharedDir, ChunkId.generate());
                    Files.writeString(p.tempData(), "w" + idx, StandardCharsets.UTF_8);
                    Files.writeString(p.tempChecksum(), "c" + idx, StandardCharsets.UTF_8);
                    sevenSubmitted.countDown();
                    enforcer.publishArtifactWithProfile(p, DurabilityProfile.GROUP_COMMIT_FSYNC);
                    return null;
                }));
            }
            assertTrue(sevenSubmitted.await(5, TimeUnit.SECONDS));
            Thread.sleep(50);
            releaseFirstDirForce.countDown();

            for (Future<?> f : futures) {
                f.get(5, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        assertEquals(writers * 2L, enforcer.dataOnlyFileForces(), "Each writer fdatasyncs checksum + data");
        assertEquals(0L, enforcer.metadataFileForces(), "Zero metadata file forces in GROUP_COMMIT_FSYNC");
        assertEquals(writers, enforcer.batchedDirectoryRequests());
        assertEquals(2, physicalDirForces.get(),
            "8 overlapping writers (1 active + 7 queued) must coalesce into exactly 2 directory fsync generations");
    }

    @Test
    void yamlStoragePolicyCatalogParsesDurabilityProfilesAndRejectsUnknownProfileFailClosed() throws Exception {
        Path validDir = Files.createDirectories(tempDir.resolve("valid-policies"));
        Files.writeString(validDir.resolve("default.yaml"), """
            policyId: default-plain
            version: "1.0"
            storageClassId: DEFAULT_PLAIN
            replication:
              factor: 1
            """, StandardCharsets.UTF_8);
        Files.writeString(validDir.resolve("group.yaml"), """
            policyId: group-plain
            version: "1.0"
            storageClassId: GROUP_PLAIN
            durabilityProfile: GROUP_COMMIT_FSYNC
            replication:
              factor: 1
            """, StandardCharsets.UTF_8);
        Files.writeString(validDir.resolve("strict.yaml"), """
            policyId: strict-plain
            version: "1.0"
            storageClassId: STRICT_PLAIN
            durabilityProfile: STRICT_FSYNC
            replication:
              factor: 1
            """, StandardCharsets.UTF_8);

        YamlStoragePolicyCatalog catalog = new YamlStoragePolicyCatalog(validDir);
        assertEquals(DurabilityProfile.ASYNC_VERIFIED,
            catalog.findBy(StorageClassId.of("DEFAULT_PLAIN")).block().durabilityProfile());
        assertEquals(DurabilityProfile.GROUP_COMMIT_FSYNC,
            catalog.findBy(StorageClassId.of("GROUP_PLAIN")).block().durabilityProfile());
        assertEquals(DurabilityProfile.STRICT_FSYNC,
            catalog.findBy(StorageClassId.of("STRICT_PLAIN")).block().durabilityProfile());

        Path invalidDir = Files.createDirectories(tempDir.resolve("invalid-policies"));
        Files.writeString(invalidDir.resolve("bad.yaml"), """
            policyId: bad-durability
            version: "1.0"
            storageClassId: BAD_DURABILITY
            durabilityProfile: EVENTUAL_YOLO
            replication:
              factor: 1
            """, StandardCharsets.UTF_8);
        assertThrows(IllegalStateException.class, () -> new YamlStoragePolicyCatalog(invalidDir));
    }
}
