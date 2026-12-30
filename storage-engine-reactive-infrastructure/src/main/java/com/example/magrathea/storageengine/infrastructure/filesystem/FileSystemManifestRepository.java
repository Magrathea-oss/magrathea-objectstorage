package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.application.exception.ManifestIntegrityException;
import com.example.magrathea.storageengine.application.port.CommittedManifestSnapshot;
import com.example.magrathea.storageengine.application.port.DedupTransformWindowDescriptor;
import com.example.magrathea.storageengine.application.port.FramedCompressionDescriptor;
import com.example.magrathea.storageengine.application.port.EncryptionDescriptor;
import com.example.magrathea.storageengine.application.port.PolicyIdentity;
import com.example.magrathea.storageengine.application.port.ObjectManifestRepository;
import com.example.magrathea.storageengine.domain.valueobject.BucketId;
import com.example.magrathea.storageengine.domain.valueobject.BucketRef;
import com.example.magrathea.storageengine.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.ChunkId;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactKind;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactReferenceDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.CompressionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.ContentHash;
import com.example.magrathea.storageengine.domain.valueobject.DeclaredChecksum;
import com.example.magrathea.storageengine.domain.valueobject.DeviceConfigurationHash;
import com.example.magrathea.storageengine.domain.valueobject.EffectiveStoragePolicy;
import com.example.magrathea.storageengine.domain.valueobject.EcShardLayout;
import com.example.magrathea.storageengine.domain.valueobject.Fingerprint;
import com.example.magrathea.storageengine.domain.valueobject.FingerprintAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import com.example.magrathea.storageengine.domain.valueobject.NodeId;
import com.example.magrathea.storageengine.domain.valueobject.ObjectId;
import com.example.magrathea.storageengine.domain.valueobject.ObjectManifest;
import com.example.magrathea.storageengine.domain.valueobject.PartChecksumResult;
import com.example.magrathea.storageengine.domain.valueobject.PolicyDecision;
import com.example.magrathea.storageengine.domain.valueobject.PolicyDecisionReason;
import com.example.magrathea.storageengine.domain.valueobject.PolicyDecisionStatus;
import com.example.magrathea.storageengine.domain.valueobject.ReplicationConfig;
import com.example.magrathea.storageengine.domain.valueobject.StepChecksumDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.StepId;
import com.example.magrathea.storageengine.domain.valueobject.StorageClassId;
import com.example.magrathea.storageengine.domain.valueobject.UploadCompletionTrace;
import com.example.magrathea.storageengine.domain.valueobject.UploadMode;
import com.example.magrathea.storageengine.domain.valueobject.VersionId;
import com.example.magrathea.storageengine.domain.valueobject.VirtualDevice;
import reactor.core.publisher.Mono;
import reactor.core.publisher.MonoSink;
import reactor.core.publisher.SignalType;

import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousFileChannel;
import java.nio.channels.CompletionHandler;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReferenceArray;

import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.WRITE;

/**
 * Filesystem-backed manifest repository.
 * Persists complete manifest fields needed for read-after-write reconstruction.
 *
 * <h2>Atomic write protocol (REQ-FS-002)</h2>
 * Manifest content is written asynchronously to a uniquely-named temp file and atomically
 * renamed to the final committed manifest path after exact byte completion. An interrupted write
 * never leaves a partial file at the committed path. Atomic visibility and normal-restart
 * evidence are not a stable-media or power-loss durability claim.
 *
 * <h2>Manifest checksum (REQ-FS-004)</h2>
 * A SHA-256 checksum of the serialized manifest is appended as a
 * {@code manifest.checksum=<hex>} trailer line before writing. On every read the
 * checksum is verified before the manifest is parsed. A mismatch throws
 * {@link ManifestIntegrityException}.
 */
public class FileSystemManifestRepository implements ObjectManifestRepository {

    /** Windowed transform schema (DEDUP + COMPRESS/CRYPT/EC, ADR 0135 / REQ-TRANSFORM-008). */
    static final int WINDOWED_TRANSFORM_SCHEMA_VERSION = 4;
    /** Current schema with explicit EC reconstruction layout. */
    static final int CURRENT_SCHEMA_VERSION = 3;
    /** Typed artifact schema retained for non-EC writes and compatibility reads. */
    static final int TYPED_ARTIFACT_SCHEMA_VERSION = 2;
    /** Chunk-only schema written before typed storage artifacts. */
    static final int CHUNK_SCHEMA_VERSION = 1;
    /** Legacy compatibility version assigned to manifests written before schemaVersion existed. */
    static final int LEGACY_SCHEMA_VERSION = 0;
    /** Property key used for the manifest format schema version. */
    static final String SCHEMA_VERSION_KEY = "manifest.schemaVersion";
    /** Property key used for the manifest self-checksum trailer. */
    static final String CHECKSUM_KEY = "manifest.checksum";
    /** Separator that appears immediately before the checksum trailer line. */
    private static final String CHECKSUM_LINE_PREFIX = "\n" + CHECKSUM_KEY + "=";
    private static final byte[] CHECKSUM_LINE_PREFIX_BYTES =
        CHECKSUM_LINE_PREFIX.getBytes(StandardCharsets.US_ASCII);
    private static final String TMP_SUFFIX_FORMAT = ".tmp.";
    static final int VERIFIED_MANIFEST_CACHE_SIZE = 1024;

    private final Path manifestsRoot;
    private final FileSystemWriteFaultInjector faultInjector;
    private final ManifestChannelFactory manifestChannelFactory;
    private final ExecutorService asyncFileExecutor;
    private final PolicyDurabilityEnforcer durabilityEnforcer = PolicyDurabilityEnforcer.shared();
    private final AtomicReferenceArray<CachedManifestSnapshot> verifiedManifests =
        new AtomicReferenceArray<>(VERIFIED_MANIFEST_CACHE_SIZE);

    public FileSystemManifestRepository(Path manifestsRoot) {
        this(manifestsRoot, FileSystemWriteFaultInjector.disabled());
    }

    public FileSystemManifestRepository(
            Path manifestsRoot, FileSystemWriteFaultInjector faultInjector) {
        this(manifestsRoot, faultInjector,
            FileSystemManifestRepository::openAsynchronousManifestChannel, null);
    }

    public FileSystemManifestRepository(
            Path manifestsRoot,
            FileSystemWriteFaultInjector faultInjector,
            ExecutorService asyncFileExecutor) {
        this(manifestsRoot, faultInjector,
            path -> openAsynchronousManifestChannel(path, asyncFileExecutor),
            asyncFileExecutor);
    }

    FileSystemManifestRepository(
            Path manifestsRoot,
            FileSystemWriteFaultInjector faultInjector,
            ManifestChannelFactory manifestChannelFactory) {
        this(manifestsRoot, faultInjector, manifestChannelFactory, null);
    }

    private FileSystemManifestRepository(
            Path manifestsRoot,
            FileSystemWriteFaultInjector faultInjector,
            ManifestChannelFactory manifestChannelFactory,
            ExecutorService asyncFileExecutor) {
        this.manifestsRoot = java.util.Objects.requireNonNull(
            manifestsRoot, "manifestsRoot must not be null");
        this.faultInjector = java.util.Objects.requireNonNull(
            faultInjector, "faultInjector must not be null");
        this.manifestChannelFactory = java.util.Objects.requireNonNull(
            manifestChannelFactory, "manifestChannelFactory must not be null");
        this.asyncFileExecutor = asyncFileExecutor;
        try {
            FileSystemDurability.createDirectoriesDurably(manifestsRoot);
        } catch (IOException e) {
            throw new UncheckedIOException(
                "Failed to create manifests directory: " + manifestsRoot, e);
        }
    }

    public Path manifestsRoot() {
        return manifestsRoot;
    }

    @Override
    public Mono<Void> save(ObjectManifest manifest) {
        return save(manifest, Optional.empty(), Optional.empty());
    }

    @Override
    public Mono<Void> save(
            ObjectManifest manifest,
            Optional<FramedCompressionDescriptor> compressionDescriptor) {
        return save(manifest, compressionDescriptor, Optional.empty(), Optional.empty());
    }

    @Override
    public Mono<Void> save(
            ObjectManifest manifest,
            Optional<FramedCompressionDescriptor> compressionDescriptor,
            Optional<PolicyIdentity> policyIdentity) {
        return save(manifest, compressionDescriptor, Optional.empty(), policyIdentity);
    }

    @Override
    public Mono<Void> save(
            ObjectManifest manifest,
            Optional<FramedCompressionDescriptor> compressionDescriptor,
            Optional<EncryptionDescriptor> encryptionDescriptor,
            Optional<PolicyIdentity> policyIdentity) {
        return Mono.defer(() -> {
            Path finalPath = manifestsRoot.resolve(
                manifest.manifestId().value() + ".properties");
            Path tempPath = manifestsRoot.resolve(
                manifest.manifestId().value() + ".properties"
                    + TMP_SUFFIX_FORMAT + UUID.randomUUID());
            String finalContent = buildContentWithChecksum(
                serialize(manifest, compressionDescriptor, encryptionDescriptor, policyIdentity));
            byte[] finalBytes = finalContent.getBytes(StandardCharsets.UTF_8);

            return writeTemporaryManifest(tempPath, finalBytes)
                .flatMap(written -> {
                    if (written != finalBytes.length) {
                        return Mono.<Void>error(new IllegalStateException(
                            "Temporary manifest length mismatch before atomic publication"));
                    }
                    try {
                        faultInjector.afterManifestTempFileWritten(
                            new FileSystemWriteFaultInjector.ManifestWriteContext(
                                manifest.manifestId(), tempPath, finalPath,
                                finalBytes.length));
                        FileSystemDurability.atomicReplace(tempPath, finalPath);
                        cacheVerifiedSnapshot(
                            new CommittedManifestSnapshot(
                                manifest, compressionDescriptor, encryptionDescriptor),
                            storedChecksum(finalContent));
                        return Mono.<Void>empty();
                    } catch (Exception failure) {
                        return Mono.<Void>error(failure);
                    }
                })
                .onErrorResume(error -> {
                    if (!preserveTemporaryArtifacts(error)) {
                        deleteTemporaryManifest(tempPath);
                    }
                    return Mono.error(translateManifestWriteFailure(
                        error, finalBytes.length));
                })
                .doFinally(signal -> {
                    if (signal == SignalType.CANCEL) {
                        deleteTemporaryManifest(tempPath);
                    }
                });
        });
    }

    @Override
    public Mono<Void> save(
            ObjectManifest manifest,
            Optional<FramedCompressionDescriptor> compressionDescriptor,
            Optional<EncryptionDescriptor> encryptionDescriptor,
            Optional<PolicyIdentity> policyIdentity,
            com.example.magrathea.storageengine.domain.valueobject.DurabilityProfile durabilityProfile) {
        return save(manifest, compressionDescriptor, encryptionDescriptor,
            List.of(), policyIdentity, durabilityProfile);
    }

    @Override
    public Mono<Void> save(
            ObjectManifest manifest,
            Optional<FramedCompressionDescriptor> compressionDescriptor,
            Optional<EncryptionDescriptor> encryptionDescriptor,
            List<DedupTransformWindowDescriptor> dedupWindows,
            Optional<PolicyIdentity> policyIdentity,
            com.example.magrathea.storageengine.domain.valueobject.DurabilityProfile durabilityProfile) {
        List<DedupTransformWindowDescriptor> windows = dedupWindows == null ? List.of() : List.copyOf(dedupWindows);
        if (durabilityProfile == null || !durabilityProfile.requiresSyncBarriers()) {
            if (windows.isEmpty()) {
                return save(manifest, compressionDescriptor, encryptionDescriptor, policyIdentity);
            }
            return Mono.defer(() -> {
                Path finalPath = manifestsRoot.resolve(
                    manifest.manifestId().value() + ".properties");
                Path tempPath = manifestsRoot.resolve(
                    manifest.manifestId().value() + ".properties"
                        + TMP_SUFFIX_FORMAT + UUID.randomUUID());
                String finalContent = buildContentWithChecksum(
                    serialize(manifest, compressionDescriptor, encryptionDescriptor, windows, policyIdentity));
                byte[] finalBytes = finalContent.getBytes(StandardCharsets.UTF_8);

                return writeTemporaryManifest(tempPath, finalBytes)
                    .flatMap(written -> {
                        if (written != finalBytes.length) {
                            return Mono.<Void>error(new IllegalStateException(
                                "Temporary manifest length mismatch before atomic publication"));
                        }
                        try {
                            faultInjector.afterManifestTempFileWritten(
                                new FileSystemWriteFaultInjector.ManifestWriteContext(
                                    manifest.manifestId(), tempPath, finalPath,
                                    finalBytes.length));
                            FileSystemDurability.atomicReplace(tempPath, finalPath);
                            cacheVerifiedSnapshot(
                                new CommittedManifestSnapshot(
                                    manifest, compressionDescriptor, encryptionDescriptor, windows),
                                storedChecksum(finalContent));
                            return Mono.<Void>empty();
                        } catch (Exception failure) {
                            return Mono.<Void>error(failure);
                        }
                    })
                    .onErrorResume(error -> {
                        if (!preserveTemporaryArtifacts(error)) {
                            deleteTemporaryManifest(tempPath);
                        }
                        return Mono.error(translateManifestWriteFailure(
                            error, finalBytes.length));
                    })
                    .doFinally(signal -> {
                        if (signal == SignalType.CANCEL) {
                            deleteTemporaryManifest(tempPath);
                        }
                    });
            });
        }
        return Mono.defer(() -> {
            Path finalPath = manifestsRoot.resolve(
                manifest.manifestId().value() + ".properties");
            Path tempPath = manifestsRoot.resolve(
                manifest.manifestId().value() + ".properties"
                    + TMP_SUFFIX_FORMAT + UUID.randomUUID());
            String baseSerialized = serialize(
                manifest, compressionDescriptor, encryptionDescriptor, windows, policyIdentity);
            String withDurability = baseSerialized + "durability.profile=" + durabilityProfile.name() + "\n";
            String finalContent = buildContentWithChecksum(withDurability);
            byte[] finalBytes = finalContent.getBytes(StandardCharsets.UTF_8);

            return writeTemporaryManifest(tempPath, finalBytes)
                .flatMap(written -> {
                    if (written != finalBytes.length) {
                        return Mono.<Void>error(new IllegalStateException(
                            "Temporary manifest length mismatch before atomic publication"));
                    }
                    try {
                        faultInjector.afterManifestTempFileWritten(
                            new FileSystemWriteFaultInjector.ManifestWriteContext(
                                manifest.manifestId(), tempPath, finalPath,
                                finalBytes.length));
                    } catch (Exception failure) {
                        return Mono.<Void>error(failure);
                    }
                    return publishManifestWithProfile(tempPath, finalPath, durabilityProfile)
                        .doOnSuccess(ignored -> cacheVerifiedSnapshot(
                            new CommittedManifestSnapshot(
                                manifest, compressionDescriptor, encryptionDescriptor, windows),
                            storedChecksum(finalContent)));
                })
                .onErrorResume(error -> {
                    if (!preserveTemporaryArtifacts(error)) {
                        deleteTemporaryManifest(tempPath);
                    }
                    return Mono.error(translateManifestWriteFailure(
                        error, finalBytes.length));
                })
                .doFinally(signal -> {
                    if (signal == SignalType.CANCEL) {
                        deleteTemporaryManifest(tempPath);
                    }
                });
        });
    }

    private Mono<Void> publishManifestWithProfile(
            Path tempPath,
            Path finalPath,
            com.example.magrathea.storageengine.domain.valueobject.DurabilityProfile profile) {
        if (asyncFileExecutor != null) {
            return Mono.create(sink -> asyncFileExecutor.execute(() -> {
                try {
                    durabilityEnforcer.publishManifestWithProfile(tempPath, finalPath, profile);
                    sink.success();
                } catch (Throwable failure) {
                    sink.error(failure);
                }
            }));
        }
        return Mono.fromCallable(() -> {
            durabilityEnforcer.publishManifestWithProfile(tempPath, finalPath, profile);
            return Boolean.TRUE;
        }).then();
    }

    Mono<Long> writeTemporaryManifest(Path path, byte[] content) {
        return Mono.using(
            () -> manifestChannelFactory.open(path),
            channel -> Mono.create(sink -> {
                AsynchronousManifestWriter writer = new AsynchronousManifestWriter(
                    channel, ByteBuffer.wrap(content), sink);
                sink.onCancel(writer::cancel);
                writer.start();
            }),
            FileSystemManifestRepository::closeAsynchronousManifestChannel);
    }

    private RuntimeException translateManifestWriteFailure(
            Throwable error, long requestedBytes) {
        Throwable failure = reactor.core.Exceptions.unwrap(error);
        IOException io = failure instanceof UncheckedIOException unchecked
            ? unchecked.getCause()
            : failure instanceof IOException direct ? direct : null;
        if (io == null) {
            return error instanceof RuntimeException runtime
                ? runtime : new RuntimeException(error);
        }
        return FileSystemCapacityErrors.translate(
            io, manifestsRoot.getParent().getParent(), requestedBytes,
            "Atomic manifest write failed");
    }

    private static void deleteTemporaryManifest(Path tempPath) {
        try {
            Files.deleteIfExists(tempPath);
        } catch (IOException ignored) {
            // Recovery scanning retries cleanup of unpublished temporary manifests.
        }
    }

    private static AsynchronousFileChannel openAsynchronousManifestChannel(Path path) {
        try {
            return AsynchronousFileChannel.open(path, CREATE_NEW, WRITE);
        } catch (IOException failure) {
            throw new UncheckedIOException(
                "Cannot open asynchronous manifest target", failure);
        }
    }

    private static AsynchronousFileChannel openAsynchronousManifestChannel(
            Path path, ExecutorService asyncFileExecutor) {
        try {
            return AsynchronousFileChannel.open(
                path, Set.of(CREATE_NEW, WRITE), asyncFileExecutor);
        } catch (IOException failure) {
            throw new UncheckedIOException(
                "Cannot open asynchronous manifest target", failure);
        }
    }

    private static void closeAsynchronousManifestChannel(
            AsynchronousFileChannel channel) {
        try {
            channel.close();
        } catch (IOException failure) {
            throw new UncheckedIOException(
                "Cannot close asynchronous manifest channel", failure);
        }
    }

    @Override
    public Mono<CommittedManifestSnapshot> findCommittedSnapshot(ManifestId manifestId) {
        return BlockingFileSystemOperation.fromCallable(() -> {
            Path manifestFile = requireCurrentManifestFile(manifestId);
            byte[] rawContent = Files.readAllBytes(manifestFile);
            String verifiedChecksum = verifiedManifestChecksum(rawContent, manifestId);
            CommittedManifestSnapshot cached = cachedSnapshot(
                manifestId, verifiedChecksum);
            if (cached != null) {
                return cached;
            }
            Properties properties = parseProperties(
                new String(rawContent, StandardCharsets.UTF_8));
            CommittedManifestSnapshot parsed = new CommittedManifestSnapshot(
                deserialize(properties),
                readCompressionDescriptor(properties),
                readEncryptionDescriptor(properties),
                readDedupWindowDescriptors(properties));
            cacheVerifiedSnapshot(parsed, verifiedChecksum);
            return parsed;
        });
    }

    @Override
    public Mono<ObjectManifest> findBy(ManifestId manifestId) {
        return findCommittedSnapshot(manifestId)
            .map(CommittedManifestSnapshot::manifest);
    }

    @Override
    public Mono<Optional<FramedCompressionDescriptor>> findCompressionDescriptor(
            ManifestId manifestId) {
        return findCommittedSnapshot(manifestId)
            .map(CommittedManifestSnapshot::compressionDescriptor);
    }

    @Override
    public Mono<Optional<EncryptionDescriptor>> findEncryptionDescriptor(
            ManifestId manifestId) {
        return findCommittedSnapshot(manifestId)
            .map(CommittedManifestSnapshot::encryptionDescriptor);
    }

    private Path requireCurrentManifestFile(ManifestId manifestId) {
        Path manifestFile = manifestsRoot.resolve(
            manifestId.value() + ".properties");
        if (!Files.exists(manifestFile)) {
            // Backward compatibility with the previous extension during rolling upgrades.
            manifestFile = manifestsRoot.resolve(manifestId.value() + ".json");
        }
        if (!Files.exists(manifestFile)) {
            throw new java.util.NoSuchElementException(
                "Manifest not found: " + manifestId.value());
        }
        return manifestFile;
    }

    // ─────────────────────────────────────────────────────
    //  Checksum helpers
    // ─────────────────────────────────────────────────────

    /**
     * Appends a {@code manifest.checksum=<sha256hex>} trailer to the serialized manifest.
     * The checksum is computed over the serialized Properties string (without the trailer).
     */
    private static boolean preserveTemporaryArtifacts(Throwable error) {
        return error instanceof FileSystemWriteInterruptedException interrupted
                && interrupted.preserveTemporaryArtifacts();
    }

    @FunctionalInterface
    interface ManifestChannelFactory {
        AsynchronousFileChannel open(Path path);
    }

    private static final class AsynchronousManifestWriter
            implements CompletionHandler<Integer, Void> {

        private final AsynchronousFileChannel channel;
        private final ByteBuffer content;
        private final MonoSink<Long> sink;
        private final AtomicBoolean terminal = new AtomicBoolean();
        private long position;

        private AsynchronousManifestWriter(
                AsynchronousFileChannel channel,
                ByteBuffer content,
                MonoSink<Long> sink) {
            this.channel = channel;
            this.content = content;
            this.sink = sink;
        }

        private void start() {
            writeNext();
        }

        private void cancel() {
            terminal.set(true);
        }

        private void writeNext() {
            if (terminal.get()) {
                return;
            }
            try {
                channel.write(content, position, null, this);
            } catch (RuntimeException failure) {
                failed(failure, null);
            }
        }

        @Override
        public void completed(Integer written, Void ignored) {
            if (terminal.get()) {
                return;
            }
            if (written < 0) {
                failed(new IOException(
                    "Asynchronous manifest write ended before byte completion"), null);
                return;
            }
            position += written;
            if (content.hasRemaining()) {
                writeNext();
            } else if (terminal.compareAndSet(false, true)) {
                sink.success(position);
            }
        }

        @Override
        public void failed(Throwable failure, Void ignored) {
            if (terminal.compareAndSet(false, true)) {
                sink.error(failure);
            }
        }
    }

    static String buildContentWithChecksum(String serialized) {
        // Ensure the Properties output ends with exactly one newline before appending the trailer.
        String normalized = serialized.endsWith("\n") ? serialized : serialized + "\n";
        String checksumHex = sha256Hex(normalized);
        return normalized + CHECKSUM_KEY + "=" + checksumHex + "\n";
    }

    /**
     * Verifies the {@code manifest.checksum} trailer of the given raw file content.
     *
     * @throws ManifestIntegrityException if the trailer is absent or the checksum does not match.
     */
    static void verifyManifestChecksum(String rawContent, ManifestId manifestId) {
        verifiedManifestChecksum(rawContent.getBytes(StandardCharsets.UTF_8), manifestId);
    }

    private static String verifiedManifestChecksum(
            byte[] rawContent, ManifestId manifestId) {
        int idx = lastIndexOf(rawContent, CHECKSUM_LINE_PREFIX_BYTES);
        if (idx < 0) {
            // The manifest may be a legacy file written without a checksum — treat as missing.
            throw new ManifestIntegrityException(
                    "Manifest checksum trailer missing for manifest: " + manifestId.value());
        }
        int checksumStart = idx + CHECKSUM_LINE_PREFIX_BYTES.length;
        int checksumEnd = rawContent.length;
        while (checksumEnd > checksumStart
                && (rawContent[checksumEnd - 1] & 0xff) <= ' ') {
            checksumEnd--;
        }
        String storedHex = new String(rawContent, checksumStart,
            checksumEnd - checksumStart, StandardCharsets.US_ASCII);
        String computedHex = sha256Hex(rawContent, 0, idx + 1);
        if (!computedHex.equals(storedHex)) {
            throw new ManifestIntegrityException(
                    "Manifest checksum mismatch for manifest: " + manifestId.value()
                    + " — stored=" + storedHex + " computed=" + computedHex);
        }
        return storedHex;
    }

    private static int lastIndexOf(byte[] value, byte[] target) {
        for (int offset = value.length - target.length; offset >= 0; offset--) {
            int index = 0;
            while (index < target.length && value[offset + index] == target[index]) {
                index++;
            }
            if (index == target.length) {
                return offset;
            }
        }
        return -1;
    }

    private static String storedChecksum(String rawContent) {
        int idx = rawContent.lastIndexOf(CHECKSUM_LINE_PREFIX);
        if (idx < 0) {
            throw new IllegalArgumentException("Manifest content has no checksum trailer");
        }
        return rawContent.substring(idx + CHECKSUM_LINE_PREFIX.length()).trim();
    }

    private CommittedManifestSnapshot cachedSnapshot(
            ManifestId manifestId, String checksum) {
        CachedManifestSnapshot cached = verifiedManifests.get(cacheSlot(manifestId));
        return cached != null && cached.manifestId().equals(manifestId)
                && cached.checksum().equals(checksum) ? cached.snapshot() : null;
    }

    private void cacheVerifiedSnapshot(
            CommittedManifestSnapshot snapshot, String checksum) {
        ManifestId manifestId = snapshot.manifest().manifestId();
        verifiedManifests.set(cacheSlot(manifestId),
            new CachedManifestSnapshot(manifestId, checksum, snapshot));
    }

    int cachedSnapshotCount() {
        int count = 0;
        for (int index = 0; index < verifiedManifests.length(); index++) {
            if (verifiedManifests.get(index) != null) {
                count++;
            }
        }
        return count;
    }

    private static int cacheSlot(ManifestId manifestId) {
        return manifestId.value().hashCode() & (VERIFIED_MANIFEST_CACHE_SIZE - 1);
    }

    private record CachedManifestSnapshot(
            ManifestId manifestId,
            String checksum,
            CommittedManifestSnapshot snapshot) {
    }

    static String sha256Hex(String content) {
        return sha256Hex(content.getBytes(StandardCharsets.UTF_8));
    }

    static String sha256Hex(byte[] data) {
        return sha256Hex(data, 0, data.length);
    }

    private static final ThreadLocal<MessageDigest> THREAD_LOCAL_SHA256 =
        ThreadLocal.withInitial(() -> {
            try {
                return MessageDigest.getInstance("SHA-256");
            } catch (NoSuchAlgorithmException e) {
                throw new RuntimeException("SHA-256 not available", e);
            }
        });

    private static String sha256Hex(byte[] data, int offset, int length) {
        MessageDigest md = THREAD_LOCAL_SHA256.get();
        md.reset();
        md.update(data, offset, length);
        return HexFormat.of().formatHex(md.digest());
    }

    // ─────────────────────────────────────────────────────
    //  Serialization
    // ─────────────────────────────────────────────────────

    private String serialize(
            ObjectManifest manifest,
            Optional<FramedCompressionDescriptor> compressionDescriptor,
            Optional<EncryptionDescriptor> encryptionDescriptor,
            List<DedupTransformWindowDescriptor> dedupWindows,
            Optional<PolicyIdentity> policyIdentity) {
        Properties properties = new Properties();
        int schemaVersion = !dedupWindows.isEmpty()
            ? WINDOWED_TRANSFORM_SCHEMA_VERSION
            : schemaVersionFor(manifest);
        properties.setProperty(SCHEMA_VERSION_KEY, Integer.toString(schemaVersion));
        properties.setProperty("manifestId", manifest.manifestId().value().toString());
        properties.setProperty("objectId", manifest.objectId().value());
        properties.setProperty("versionId", manifest.versionId().value());
        properties.setProperty("storageClassId", manifest.storageClassId().value());
        properties.setProperty("deviceHash", manifest.deviceHash().value());
        // Declared policy identity/version (REQ-TRANSFORM-001): distinct from the storage-class id
        // and from the derived configuration fingerprint (deviceHash).
        policyIdentity.ifPresent(identity -> {
            properties.setProperty("policyId", identity.policyId());
            properties.setProperty("policyVersion", identity.version());
        });
        properties.setProperty("artifactCount", Integer.toString(manifest.artifactCount()));
        properties.setProperty("totalOriginalSize", Long.toString(manifest.totalOriginalSize()));
        properties.setProperty("totalStoredSize", Long.toString(manifest.totalStoredSize()));

        UploadCompletionTrace uploadTrace = manifest.uploadTrace();
        properties.setProperty("upload.mode", uploadTrace.uploadMode().name());
        uploadTrace.declaredChecksum().ifPresent(declaredChecksum -> {
            properties.setProperty("upload.declaredChecksum.present", "true");
            properties.setProperty("upload.declaredChecksum.algorithm", declaredChecksum.algorithm().name());
            properties.setProperty("upload.declaredChecksum.value", declaredChecksum.value());
        });
        properties.setProperty("upload.consolidatedChecksum.algorithm", uploadTrace.consolidatedChecksum().algorithm().name());
        properties.setProperty("upload.consolidatedChecksum.value", uploadTrace.consolidatedChecksum().value());
        properties.setProperty("upload.verificationPassed", Boolean.toString(uploadTrace.verificationPassed()));
        properties.setProperty("upload.totalObjectSize", Long.toString(uploadTrace.totalObjectSize()));
        properties.setProperty("upload.metadataValidated", Boolean.toString(uploadTrace.metadataValidated()));
        uploadTrace.partChecksumResults().ifPresent(partResults -> {
            properties.setProperty("upload.partChecksumResults.present", "true");
            properties.setProperty("upload.partChecksumResults.count", Integer.toString(partResults.size()));
            for (int i = 0; i < partResults.size(); i++) {
                PartChecksumResult partResult = partResults.get(i);
                String prefix = "upload.partChecksumResult." + i + ".";
                properties.setProperty(prefix + "partNumber", Integer.toString(partResult.partNumber()));
                properties.setProperty(prefix + "partSize", Long.toString(partResult.partSize()));
                partResult.declaredChecksum().ifPresent(declaredChecksum -> {
                    properties.setProperty(prefix + "declaredChecksum.present", "true");
                    properties.setProperty(prefix + "declaredChecksum.algorithm", declaredChecksum.algorithm().name());
                    properties.setProperty(prefix + "declaredChecksum.value", declaredChecksum.value());
                });
                properties.setProperty(prefix + "calculatedChecksum.algorithm", partResult.calculatedChecksum().algorithm().name());
                properties.setProperty(prefix + "calculatedChecksum.value", partResult.calculatedChecksum().value());
                properties.setProperty(prefix + "matched", Boolean.toString(partResult.matched()));
            }
        });

        properties.setProperty("policyDecisionCount", Integer.toString(manifest.policyDecisions().size()));
        for (int i = 0; i < manifest.policyDecisions().size(); i++) {
            PolicyDecision decision = manifest.policyDecisions().get(i);
            String prefix = "policyDecision." + i + ".";
            properties.setProperty(prefix + "feature", decision.feature().name());
            properties.setProperty(prefix + "status", decision.status().name());
            properties.setProperty(prefix + "reason.code", decision.reason().code());
            properties.setProperty(prefix + "reason.description", decision.reason().description());
        }

        compressionDescriptor.ifPresent(descriptor -> {
            properties.setProperty("compression.present", "true");
            properties.setProperty("compression.algorithm", descriptor.algorithm().name());
            properties.setProperty("compression.level", Integer.toString(descriptor.level()));
            properties.setProperty("compression.frameDecodedLimit",
                    Long.toString(descriptor.frameDecodedLimit()));
            properties.setProperty("compression.maxExpansionBytes",
                    Long.toString(descriptor.maxExpansionBytes()));
            properties.setProperty("compression.decodedLength",
                    Long.toString(descriptor.decodedLength()));
            properties.setProperty("compression.encodedLength",
                    Long.toString(descriptor.encodedLength()));
            properties.setProperty("compression.decodedChecksum.algorithm",
                    descriptor.decodedChecksum().algorithm().name());
            properties.setProperty("compression.decodedChecksum.value",
                    descriptor.decodedChecksum().value());
            properties.setProperty("compression.encodedChecksum.algorithm",
                    descriptor.encodedChecksum().algorithm().name());
            properties.setProperty("compression.encodedChecksum.value",
                    descriptor.encodedChecksum().value());
            properties.setProperty("compression.frameCount",
                    Integer.toString(descriptor.frameCount()));
        });

        // Non-secret CRYPT boundary evidence (ADR 0095 §5): algorithm, envelope version, tag
        // size, framing, non-secret key identity/generation, lengths, and checksums. Key
        // material never enters the manifest.
        encryptionDescriptor.ifPresent(descriptor -> {
            properties.setProperty("encryption.present", "true");
            properties.setProperty("encryption.keyId", descriptor.keyId());
            properties.setProperty("encryption.generation", Integer.toString(descriptor.generation()));
            properties.setProperty("encryption.algorithm", descriptor.algorithm());
            properties.setProperty("encryption.envelopeVersion",
                    Integer.toString(descriptor.envelopeVersion()));
            properties.setProperty("encryption.tagSize", Integer.toString(descriptor.tagSize()));
            properties.setProperty("encryption.framing", descriptor.framing());
            properties.setProperty("encryption.binding", descriptor.binding());
            properties.setProperty("encryption.frameDecodedLimit",
                    Long.toString(descriptor.frameDecodedLimit()));
            properties.setProperty("encryption.decodedLength",
                    Long.toString(descriptor.decodedLength()));
            properties.setProperty("encryption.encodedLength",
                    Long.toString(descriptor.encodedLength()));
            properties.setProperty("encryption.decodedChecksum.algorithm",
                    descriptor.decodedChecksum().algorithm().name());
            properties.setProperty("encryption.decodedChecksum.value",
                    descriptor.decodedChecksum().value());
            properties.setProperty("encryption.encodedChecksum.algorithm",
                    descriptor.encodedChecksum().algorithm().name());
            properties.setProperty("encryption.encodedChecksum.value",
                    descriptor.encodedChecksum().value());
            properties.setProperty("encryption.frameCount",
                    Integer.toString(descriptor.frameCount()));
        });

        for (int i = 0; i < manifest.artifacts().size(); i++) {
            StorageArtifactReferenceDescriptor artifact = manifest.artifacts().get(i);
            String prefix = "artifact." + i + ".";
            properties.setProperty(prefix + "kind", artifact.artifactKind().name());
            properties.setProperty(prefix + "artifactId", artifact.chunkId().value().toString());
            properties.setProperty(prefix + "fingerprint.algorithm", artifact.fingerprint().algorithm().name());
            properties.setProperty(prefix + "fingerprint.value", artifact.fingerprint().value());
            properties.setProperty(prefix + "originalSize", Long.toString(artifact.originalSize()));
            properties.setProperty(prefix + "storedSize", Long.toString(artifact.storedSize()));
            properties.setProperty(prefix + "finalChecksum.algorithm", artifact.finalChecksum().algorithm().name());
            properties.setProperty(prefix + "finalChecksum.value", artifact.finalChecksum().value());
            properties.setProperty(prefix + "locations", joinLocations(artifact.locations()));
            if (schemaVersion >= CURRENT_SCHEMA_VERSION) {
                properties.setProperty(prefix + "ecLayout.present",
                        Boolean.toString(artifact.ecShardLayout().isPresent()));
                artifact.ecShardLayout().ifPresent(layout -> {
                    properties.setProperty(prefix + "ecLayout.stripeIndex",
                            Long.toString(layout.stripeIndex()));
                    properties.setProperty(prefix + "ecLayout.shardIndex",
                            Integer.toString(layout.shardIndex()));
                    properties.setProperty(prefix + "ecLayout.dataBlocks",
                            Integer.toString(layout.dataBlocks()));
                    properties.setProperty(prefix + "ecLayout.parityBlocks",
                            Integer.toString(layout.parityBlocks()));
                    properties.setProperty(prefix + "ecLayout.parity",
                            Boolean.toString(layout.parity()));
                    properties.setProperty(prefix + "ecLayout.stripeLogicalLength",
                            Long.toString(layout.stripeLogicalLength()));
                });
            }
            properties.setProperty(prefix + "stepChecksumCount", Integer.toString(artifact.stepChecksums().size()));
            for (int j = 0; j < artifact.stepChecksums().size(); j++) {
                StepChecksumDescriptor checksum = artifact.stepChecksums().get(j);
                String stepPrefix = prefix + "stepChecksum." + j + ".";
                properties.setProperty(stepPrefix + "stepId", checksum.stepId().name());
                properties.setProperty(stepPrefix + "input.algorithm", checksum.inputChecksum().algorithm().name());
                properties.setProperty(stepPrefix + "input.value", checksum.inputChecksum().value());
                properties.setProperty(stepPrefix + "output.algorithm", checksum.outputChecksum().algorithm().name());
                properties.setProperty(stepPrefix + "output.value", checksum.outputChecksum().value());
            }
        }

        if (!dedupWindows.isEmpty()) {
            properties.setProperty("dedupWindowCount", Integer.toString(dedupWindows.size()));
            for (int w = 0; w < dedupWindows.size(); w++) {
                DedupTransformWindowDescriptor win = dedupWindows.get(w);
                String wp = "dedupWindow." + w + ".";
                properties.setProperty(wp + "ordinal", Integer.toString(win.windowOrdinal()));
                properties.setProperty(wp + "fingerprint.algorithm", win.plaintextFingerprint().algorithm().name());
                properties.setProperty(wp + "fingerprint.value", win.plaintextFingerprint().value());
                properties.setProperty(wp + "logicalLength", Long.toString(win.logicalLength()));
                properties.setProperty(wp + "workflowCompatibilityKey", win.workflowCompatibilityKey());
                properties.setProperty(wp + "artifactStartOrdinal", Integer.toString(win.artifactStartOrdinal()));
                properties.setProperty(wp + "artifactCount", Integer.toString(win.artifactCount()));
                FileSystemContentAddressIndex.writeCompression(properties, wp, win.compressionDescriptor());
                FileSystemContentAddressIndex.writeEncryption(properties, wp, win.encryptionDescriptor());
            }
        }

        return DeterministicProperties.serialize(properties);
    }

    private String serialize(
            ObjectManifest manifest,
            Optional<FramedCompressionDescriptor> compressionDescriptor,
            Optional<EncryptionDescriptor> encryptionDescriptor,
            Optional<PolicyIdentity> policyIdentity) {
        return serialize(
            manifest, compressionDescriptor, encryptionDescriptor, List.of(), policyIdentity);
    }

    private static int schemaVersionFor(ObjectManifest manifest) {
        boolean hasExplicitEcLayout = manifest.artifacts().stream()
                .anyMatch(artifact -> artifact.ecShardLayout().isPresent());
        if (!hasExplicitEcLayout) {
            // REQ-PIPELINE-014 plain and historical typed outputs remain schema 2.
            return TYPED_ARTIFACT_SCHEMA_VERSION;
        }
        boolean incompleteEcLayout = manifest.artifacts().stream()
                .filter(artifact -> artifact.artifactKind() == StorageArtifactKind.EC_DATA_SHARD
                        || artifact.artifactKind() == StorageArtifactKind.EC_PARITY_SHARD)
                .anyMatch(artifact -> artifact.ecShardLayout().isEmpty());
        if (incompleteEcLayout) {
            throw new IllegalArgumentException(
                    "Schema-3 EC manifests require explicit layout for every EC shard");
        }
        return CURRENT_SCHEMA_VERSION;
    }

    private static Properties parseProperties(String manifestData) {
        Properties properties = new Properties();
        try {
            properties.load(new StringReader(manifestData));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to parse manifest", e);
        }
        return properties;
    }

    private ObjectManifest deserialize(Properties properties) {
        ManifestId manifestId = ManifestId.of(UUID.fromString(required(properties, "manifestId")));
        int schemaVersion = readSchemaVersion(properties, manifestId);
        ObjectId objectId = ObjectId.of(required(properties, "objectId"));
        VersionId versionId = VersionId.of(required(properties, "versionId"));
        StorageClassId storageClassId = StorageClassId.of(required(properties, "storageClassId"));
        DeviceConfigurationHash deviceHash = DeviceConfigurationHash.of(required(properties, "deviceHash"));
        int artifactCount = Integer.parseInt(required(properties,
                schemaVersion >= TYPED_ARTIFACT_SCHEMA_VERSION ? "artifactCount" : "chunkCount"));
        long totalOriginalSize = Long.parseLong(required(properties, "totalOriginalSize"));
        long totalStoredSize = Long.parseLong(required(properties, "totalStoredSize"));

        UploadCompletionTrace uploadTrace = new UploadCompletionTrace(
                UploadMode.valueOf(required(properties, "upload.mode")),
                readOptionalDeclaredChecksum(properties, "upload.declaredChecksum."),
                ContentHash.of(
                        ChecksumAlgorithm.valueOf(required(properties, "upload.consolidatedChecksum.algorithm")),
                        required(properties, "upload.consolidatedChecksum.value")),
                Boolean.parseBoolean(required(properties, "upload.verificationPassed")),
                Long.parseLong(required(properties, "upload.totalObjectSize")),
                Boolean.parseBoolean(required(properties, "upload.metadataValidated")),
                readOptionalPartChecksumResults(properties));

        List<PolicyDecision> policyDecisions = new ArrayList<>();
        int policyDecisionCount = Integer.parseInt(properties.getProperty("policyDecisionCount", "0"));
        for (int i = 0; i < policyDecisionCount; i++) {
            String prefix = "policyDecision." + i + ".";
            policyDecisions.add(PolicyDecision.of(
                    StepId.valueOf(required(properties, prefix + "feature")),
                    PolicyDecisionStatus.valueOf(required(properties, prefix + "status")),
                    PolicyDecisionReason.of(
                            required(properties, prefix + "reason.code"),
                            required(properties, prefix + "reason.description"))));
        }

        List<StorageArtifactReferenceDescriptor> artifacts = new ArrayList<>();
        for (int i = 0; i < artifactCount; i++) {
            boolean typed = schemaVersion >= TYPED_ARTIFACT_SCHEMA_VERSION;
            String prefix = (typed ? "artifact." : "chunk.") + i + ".";
            StorageArtifactKind artifactKind = typed
                    ? StorageArtifactKind.valueOf(required(properties, prefix + "kind"))
                    : StorageArtifactKind.LEGACY_CHUNK;
            List<StepChecksumDescriptor> stepChecksums = readStepChecksums(properties, prefix);
            artifacts.add(new StorageArtifactReferenceDescriptor(
                    artifactKind,
                    ChunkId.of(UUID.fromString(required(properties, prefix + (typed ? "artifactId" : "chunkId")))),
                    Fingerprint.of(
                            FingerprintAlgorithm.valueOf(required(properties, prefix + "fingerprint.algorithm")),
                            required(properties, prefix + "fingerprint.value")),
                    Long.parseLong(required(properties, prefix + "originalSize")),
                    Long.parseLong(required(properties, prefix + "storedSize")),
                    stepChecksums,
                    ContentHash.of(
                            ChecksumAlgorithm.valueOf(required(properties, prefix + "finalChecksum.algorithm")),
                            required(properties, prefix + "finalChecksum.value")),
                    splitLocations(properties.getProperty(prefix + "locations", "")),
                    readEcShardLayout(properties, prefix, schemaVersion, artifactKind)));
        }

        return new ObjectManifest(
                manifestId,
                objectId,
                versionId,
                storageClassId,
                reconstructTargetDevice(objectId, storageClassId, properties),
                deviceHash,
                uploadTrace,
                policyDecisions,
                artifactCount,
                totalOriginalSize,
                totalStoredSize,
                artifacts);
    }

    private Optional<FramedCompressionDescriptor> readCompressionDescriptor(
            Properties properties) {
        if (!Boolean.parseBoolean(properties.getProperty("compression.present", "false"))) {
            return Optional.empty();
        }
        return Optional.of(new FramedCompressionDescriptor(
                CompressionAlgorithm.valueOf(required(properties, "compression.algorithm")),
                Integer.parseInt(required(properties, "compression.level")),
                Long.parseLong(required(properties, "compression.frameDecodedLimit")),
                Long.parseLong(required(properties, "compression.maxExpansionBytes")),
                Long.parseLong(required(properties, "compression.decodedLength")),
                Long.parseLong(required(properties, "compression.encodedLength")),
                ContentHash.of(
                        ChecksumAlgorithm.valueOf(
                                required(properties, "compression.decodedChecksum.algorithm")),
                        required(properties, "compression.decodedChecksum.value")),
                ContentHash.of(
                        ChecksumAlgorithm.valueOf(
                                required(properties, "compression.encodedChecksum.algorithm")),
                        required(properties, "compression.encodedChecksum.value")),
                Integer.parseInt(required(properties, "compression.frameCount"))));
    }

    private Optional<EncryptionDescriptor> readEncryptionDescriptor(
            Properties properties) {
        if (!Boolean.parseBoolean(properties.getProperty("encryption.present", "false"))) {
            return Optional.empty();
        }
        return Optional.of(new EncryptionDescriptor(
                required(properties, "encryption.keyId"),
                Integer.parseInt(required(properties, "encryption.generation")),
                required(properties, "encryption.algorithm"),
                Integer.parseInt(required(properties, "encryption.envelopeVersion")),
                Integer.parseInt(required(properties, "encryption.tagSize")),
                required(properties, "encryption.framing"),
                required(properties, "encryption.binding"),
                Long.parseLong(required(properties, "encryption.frameDecodedLimit")),
                Long.parseLong(required(properties, "encryption.decodedLength")),
                Long.parseLong(required(properties, "encryption.encodedLength")),
                ContentHash.of(
                        ChecksumAlgorithm.valueOf(
                                required(properties, "encryption.decodedChecksum.algorithm")),
                        required(properties, "encryption.decodedChecksum.value")),
                ContentHash.of(
                        ChecksumAlgorithm.valueOf(
                                required(properties, "encryption.encodedChecksum.algorithm")),
                        required(properties, "encryption.encodedChecksum.value")),
                Integer.parseInt(required(properties, "encryption.frameCount"))));
    }

    private List<DedupTransformWindowDescriptor> readDedupWindowDescriptors(Properties properties) {
        int count = Integer.parseInt(properties.getProperty("dedupWindowCount", "0"));
        if (count <= 0) {
            return List.of();
        }
        List<DedupTransformWindowDescriptor> windows = new ArrayList<>(count);
        for (int w = 0; w < count; w++) {
            String wp = "dedupWindow." + w + ".";
            windows.add(new DedupTransformWindowDescriptor(
                Integer.parseInt(required(properties, wp + "ordinal")),
                Fingerprint.of(
                    FingerprintAlgorithm.valueOf(required(properties, wp + "fingerprint.algorithm")),
                    required(properties, wp + "fingerprint.value")),
                Long.parseLong(required(properties, wp + "logicalLength")),
                required(properties, wp + "workflowCompatibilityKey"),
                Integer.parseInt(required(properties, wp + "artifactStartOrdinal")),
                Integer.parseInt(required(properties, wp + "artifactCount")),
                FileSystemContentAddressIndex.readCompression(properties, wp),
                FileSystemContentAddressIndex.readEncryption(properties, wp)));
        }
        return List.copyOf(windows);
    }

    private Optional<DeclaredChecksum> readOptionalDeclaredChecksum(Properties properties, String prefix) {
        if (!Boolean.parseBoolean(properties.getProperty(prefix + "present", "false"))) {
            return Optional.empty();
        }
        return Optional.of(DeclaredChecksum.of(
                ChecksumAlgorithm.valueOf(required(properties, prefix + "algorithm")),
                required(properties, prefix + "value")));
    }

    private Optional<List<PartChecksumResult>> readOptionalPartChecksumResults(Properties properties) {
        if (!Boolean.parseBoolean(properties.getProperty("upload.partChecksumResults.present", "false"))) {
            return Optional.empty();
        }
        int count = Integer.parseInt(properties.getProperty("upload.partChecksumResults.count", "0"));
        List<PartChecksumResult> results = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String prefix = "upload.partChecksumResult." + i + ".";
            results.add(PartChecksumResult.of(
                    Integer.parseInt(required(properties, prefix + "partNumber")),
                    Long.parseLong(required(properties, prefix + "partSize")),
                    readOptionalDeclaredChecksum(properties, prefix + "declaredChecksum."),
                    ContentHash.of(
                            ChecksumAlgorithm.valueOf(required(properties, prefix + "calculatedChecksum.algorithm")),
                            required(properties, prefix + "calculatedChecksum.value")),
                    Boolean.parseBoolean(required(properties, prefix + "matched"))));
        }
        return Optional.of(List.copyOf(results));
    }

    private List<StepChecksumDescriptor> readStepChecksums(Properties properties, String prefix) {
        int count = Integer.parseInt(properties.getProperty(prefix + "stepChecksumCount", "0"));
        List<StepChecksumDescriptor> checksums = new ArrayList<>();
        for (int j = 0; j < count; j++) {
            String stepPrefix = prefix + "stepChecksum." + j + ".";
            checksums.add(StepChecksumDescriptor.of(
                    StepId.valueOf(required(properties, stepPrefix + "stepId")),
                    ContentHash.of(
                            ChecksumAlgorithm.valueOf(required(properties, stepPrefix + "input.algorithm")),
                            required(properties, stepPrefix + "input.value")),
                    ContentHash.of(
                            ChecksumAlgorithm.valueOf(required(properties, stepPrefix + "output.algorithm")),
                            required(properties, stepPrefix + "output.value"))));
        }
        return checksums;
    }

    private Optional<EcShardLayout> readEcShardLayout(
            Properties properties,
            String prefix,
            int schemaVersion,
            StorageArtifactKind artifactKind) {
        if (schemaVersion < CURRENT_SCHEMA_VERSION) {
            return Optional.empty();
        }
        boolean present = Boolean.parseBoolean(
                properties.getProperty(prefix + "ecLayout.present", "false"));
        boolean ecShard = artifactKind == StorageArtifactKind.EC_DATA_SHARD
                || artifactKind == StorageArtifactKind.EC_PARITY_SHARD;
        if (ecShard && !present) {
            throw new IllegalArgumentException(
                    "Schema-3 EC artifact is missing required layout: " + prefix);
        }
        if (!present) {
            return Optional.empty();
        }
        return Optional.of(new EcShardLayout(
                Long.parseLong(required(properties, prefix + "ecLayout.stripeIndex")),
                Integer.parseInt(required(properties, prefix + "ecLayout.shardIndex")),
                Integer.parseInt(required(properties, prefix + "ecLayout.dataBlocks")),
                Integer.parseInt(required(properties, prefix + "ecLayout.parityBlocks")),
                Boolean.parseBoolean(required(properties, prefix + "ecLayout.parity")),
                Long.parseLong(required(properties, prefix + "ecLayout.stripeLogicalLength"))));
    }

    private VirtualDevice reconstructTargetDevice(
            ObjectId objectId, StorageClassId storageClassId, Properties properties) {
        String objectValue = objectId.value();
        String bucketName = objectValue.contains("/") ? objectValue.substring(0, objectValue.indexOf('/')) : "restored";
        BucketRef bucketRef = BucketRef.of(BucketId.of(bucketName), bucketName);
        Optional<com.example.magrathea.storageengine.domain.valueobject.EncryptionPolicy> restoredEncryption =
                reconstructCommittedEncryptionPolicy(properties);
        EffectiveStoragePolicy policy = EffectiveStoragePolicy.of(
                storageClassId,
                bucketRef,
                Optional.empty(),
                Optional.empty(),
                restoredEncryption,
                Optional.empty(),
                ReplicationConfig.of(1));
        return new VirtualDevice.BucketDevice(bucketRef, policy);
    }

    private Optional<com.example.magrathea.storageengine.domain.valueobject.EncryptionPolicy>
            reconstructCommittedEncryptionPolicy(Properties properties) {
        String prefix = "";
        if (Boolean.parseBoolean(properties.getProperty("encryption.present", "false"))) {
            prefix = "encryption.";
        } else if (Boolean.parseBoolean(properties.getProperty("dedupWindow.0.encryption.present", "false"))) {
            prefix = "dedupWindow.0.encryption.";
        } else {
            return Optional.empty();
        }
        String rawAlgorithm = required(properties, prefix + "algorithm");
        String keyId = required(properties, prefix + "keyId");
        com.example.magrathea.storageengine.domain.valueobject.EncryptionAlgorithm alg =
                com.example.magrathea.storageengine.domain.valueobject.EncryptionAlgorithm.valueOf(rawAlgorithm);
        return Optional.of(com.example.magrathea.storageengine.domain.valueobject.EncryptionPolicy.of(
                alg, Optional.of(com.example.magrathea.storageengine.domain.valueobject.KeyReference.of(keyId))));
    }

    private int readSchemaVersion(Properties properties, ManifestId manifestId) {
        String rawVersion = properties.getProperty(SCHEMA_VERSION_KEY);
        if (rawVersion == null || rawVersion.isBlank()) {
            // Compatibility mode for manifests written before EP-5 schema versioning.
            return LEGACY_SCHEMA_VERSION;
        }
        int version;
        try {
            version = Integer.parseInt(rawVersion.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "Invalid manifest schema version '" + rawVersion + "' for manifest: " + manifestId.value(), e);
        }
        if (version != LEGACY_SCHEMA_VERSION
                && version != CHUNK_SCHEMA_VERSION
                && version != TYPED_ARTIFACT_SCHEMA_VERSION
                && version != CURRENT_SCHEMA_VERSION
                && version != WINDOWED_TRANSFORM_SCHEMA_VERSION) {
            throw new IllegalArgumentException(
                    "Unsupported manifest schema version " + version
                            + " for manifest: " + manifestId.value()
                            + "; supported versions are " + LEGACY_SCHEMA_VERSION + ", "
                            + CHUNK_SCHEMA_VERSION + ", " + TYPED_ARTIFACT_SCHEMA_VERSION
                            + ", " + CURRENT_SCHEMA_VERSION + " and "
                            + WINDOWED_TRANSFORM_SCHEMA_VERSION);
        }
        return version;
    }

    private String required(Properties properties, String key) {
        String value = properties.getProperty(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Manifest is missing required property: " + key);
        }
        return value;
    }

    private String joinLocations(List<NodeId> locations) {
        return locations.stream()
                .map(NodeId::value)
                .collect(java.util.stream.Collectors.joining(","));
    }

    private List<NodeId> splitLocations(String value) {
        if (value == null || value.isBlank()) {
            return List.of();
        }
        return java.util.Arrays.stream(value.split(","))
                .filter(item -> !item.isBlank())
                .map(NodeId::of)
                .toList();
    }
}
