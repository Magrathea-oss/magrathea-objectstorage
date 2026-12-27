package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.domain.valueobject.DurabilityProfile;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Opt-in per-policy filesystem durability enforcer (ADR 0122, ADR 0133).
 *
 * <p>When {@link DurabilityProfile#ASYNC_VERIFIED} (the default) is active, every barrier method is
 * a zero-allocation no-op so the hot {@code PLAIN} fast-path incurs zero {@code FileChannel.force}
 * syscalls. Opt-in {@link DurabilityProfile#GROUP_COMMIT_FSYNC} forces file payloads with
 * {@code fdatasync} ({@code force(false)}) and coalesces concurrent directory {@code fsync}s into
 * ordered generations via {@link DirectoryForceBatcher}. Opt-in
 * {@link DurabilityProfile#STRICT_FSYNC} synchronously forces every file and parent directory with
 * {@code force(true)} before completion.</p>
 */
public final class PolicyDurabilityEnforcer {

    private static final PolicyDurabilityEnforcer DEFAULT_INSTANCE =
        new PolicyDurabilityEnforcer(DefaultForcePrimitives.INSTANCE);

    private final ForcePrimitives primitives;
    private final DirectoryForceBatcher directoryBatcher = new DirectoryForceBatcher();
    private final AtomicLong dataOnlyFileForces = new AtomicLong();
    private final AtomicLong metadataFileForces = new AtomicLong();
    private final AtomicLong directoryForces = new AtomicLong();
    private final AtomicLong batchedDirectoryRequests = new AtomicLong();

    public PolicyDurabilityEnforcer() {
        this(DefaultForcePrimitives.INSTANCE);
    }

    public PolicyDurabilityEnforcer(ForcePrimitives primitives) {
        this.primitives = Objects.requireNonNull(primitives, "primitives must not be null");
    }

    public static PolicyDurabilityEnforcer shared() {
        return DEFAULT_INSTANCE;
    }

    /**
     * Publishes completed temporary payload and checksum sidecar files according to the resolved
     * {@link DurabilityProfile}.
     */
    public void publishArtifactWithProfile(
            AtomicChunkWriteProtocol.PendingWrite pending,
            DurabilityProfile profile) throws IOException {
        DurabilityProfile effective = effective(profile);
        if (!effective.requiresSyncBarriers()) {
            AtomicChunkWriteProtocol.publishCompleted(pending);
            return;
        }
        boolean includeFileMetadata = effective == DurabilityProfile.STRICT_FSYNC;
        forceRegularFile(pending.tempChecksum(), includeFileMetadata);
        forceRegularFile(pending.tempData(), includeFileMetadata);
        AtomicChunkWriteProtocol.publishCompleted(pending);
        Path parent = pending.finalData().toAbsolutePath().normalize().getParent();
        if (parent != null) {
            try {
                forceParentDirectory(parent, effective);
            } catch (Exception directoryFailure) {
                throw new FileSystemCommitUncertainException(pending.finalData(), directoryFailure);
            }
        }
    }

    /**
     * Publishes a completed temporary manifest file according to the resolved
     * {@link DurabilityProfile}.
     */
    public void publishManifestWithProfile(
            Path tempPath,
            Path finalPath,
            DurabilityProfile profile) throws IOException {
        DurabilityProfile effective = effective(profile);
        if (!effective.requiresSyncBarriers()) {
            FileSystemDurability.atomicReplace(tempPath, finalPath);
            return;
        }
        boolean includeFileMetadata = effective == DurabilityProfile.STRICT_FSYNC;
        forceRegularFile(tempPath, includeFileMetadata);
        FileSystemDurability.atomicReplace(tempPath, finalPath);
        Path parent = finalPath.toAbsolutePath().normalize().getParent();
        if (parent != null) {
            try {
                forceParentDirectory(parent, effective);
            } catch (Exception directoryFailure) {
                throw new FileSystemCommitUncertainException(finalPath, directoryFailure);
            }
        }
    }

    /**
     * Enforces post-publication synchronization barriers on a committed latest-object reference
     * file and its parent directory when an opt-in {@link DurabilityProfile} is active.
     */
    public void enforceCommittedReferenceBarriers(
            Path referencePath,
            DurabilityProfile profile) throws IOException {
        DurabilityProfile effective = effective(profile);
        if (!effective.requiresSyncBarriers()) {
            return;
        }
        if (Files.isRegularFile(referencePath)) {
            boolean includeFileMetadata = effective == DurabilityProfile.STRICT_FSYNC;
            forceRegularFile(referencePath, includeFileMetadata);
        }
        Path parent = referencePath.toAbsolutePath().normalize().getParent();
        if (parent != null && Files.isDirectory(parent)) {
            forceParentDirectory(parent, effective);
        }
    }

    public long dataOnlyFileForces() {
        return dataOnlyFileForces.get();
    }

    public long metadataFileForces() {
        return metadataFileForces.get();
    }

    public long directoryForces() {
        return directoryForces.get();
    }

    public long batchedDirectoryRequests() {
        return batchedDirectoryRequests.get();
    }

    public void resetCounters() {
        dataOnlyFileForces.set(0);
        metadataFileForces.set(0);
        directoryForces.set(0);
        batchedDirectoryRequests.set(0);
    }

    private void forceRegularFile(Path file, boolean metaData) throws IOException {
        primitives.forceFile(file, metaData);
        if (metaData) {
            metadataFileForces.incrementAndGet();
        } else {
            dataOnlyFileForces.incrementAndGet();
        }
    }

    private void forceParentDirectory(Path directory, DurabilityProfile profile) throws IOException {
        if (profile == DurabilityProfile.GROUP_COMMIT_FSYNC) {
            batchedDirectoryRequests.incrementAndGet();
            directoryBatcher.force(directory, dir -> {
                primitives.forceDirectory(dir);
                directoryForces.incrementAndGet();
            });
        } else {
            primitives.forceDirectory(directory);
            directoryForces.incrementAndGet();
        }
    }

    private static DurabilityProfile effective(DurabilityProfile profile) {
        return profile == null ? DurabilityProfile.ASYNC_VERIFIED : profile;
    }

    public interface ForcePrimitives {
        void forceFile(Path file, boolean metaData) throws IOException;

        void forceDirectory(Path directory) throws IOException;
    }

    private enum DefaultForcePrimitives implements ForcePrimitives {
        INSTANCE;

        @Override
        public void forceFile(Path file, boolean metaData) throws IOException {
            try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
                channel.force(metaData);
            }
        }

        @Override
        public void forceDirectory(Path directory) throws IOException {
            FileSystemDurability.forceDirectory(directory);
        }
    }
}
