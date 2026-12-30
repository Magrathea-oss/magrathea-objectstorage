package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.application.port.FramedCompressionDescriptor;
import com.example.magrathea.storageengine.application.port.EncryptionDescriptor;
import com.example.magrathea.storageengine.application.pipeline.EncryptionEncode;
import com.example.magrathea.storageengine.application.pipeline.StorePort;
import com.example.magrathea.storageengine.application.pipeline.StorageTrace;
import com.example.magrathea.storageengine.application.pipeline.StorageUnit;
import com.example.magrathea.storageengine.application.pipeline.TransformBoundaryEvidence;
import com.example.magrathea.storageengine.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.ContentHash;
import com.example.magrathea.storageengine.domain.valueobject.ChunkId;
import com.example.magrathea.storageengine.domain.valueobject.DurabilityProfile;
import com.example.magrathea.storageengine.domain.valueobject.EcShardLayout;
import com.example.magrathea.storageengine.domain.valueobject.Fingerprint;
import com.example.magrathea.storageengine.domain.valueobject.FingerprintAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.NodeId;
import com.example.magrathea.storageengine.infrastructure.filesystem.AtomicChunkWriteProtocol;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemCapacityErrors;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemWriteFaultInjector;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemWriteInterruptedException;
import com.example.magrathea.storageengine.infrastructure.filesystem.PolicyDurabilityEnforcer;
import com.example.magrathea.storageengine.fault.application.FaultInjectionException;
import com.example.magrathea.storageengine.fault.application.LocalFaultOutcomeV1;
import com.example.magrathea.storageengine.fault.application.StorageFaultInjectionPort;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.MonoSink;
import reactor.core.publisher.SignalType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousFileChannel;
import java.nio.channels.CompletionHandler;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

/**
 * Infrastructure implementation of StorePort using the filesystem.
 *
 * Streams Flux<DataBuffer> directly to disk without materialising the full object in memory.
 * Computes SHA-256 incrementally via doOnNext while DataBufferUtils.write() streams the
 * same buffers. DataBuffer.asByteBuffer() returns a read-only view — does not advance
 * the DataBuffer read position, so both the digest and the write see the full bytes.
 *
 * After streaming, atomically renames temp → final path named by SHA-256.
 * Spring write completion is not a power-loss durability claim; stronger stable-media
 * barriers remain a separately validated storage mode rather than being inferred here.
 *
 * Unit type dispatch (single instanceof point in the pipeline):
 *   FileUnit     → directObjectsRoot / &lt;uuid&gt; (with &lt;uuid&gt;.sha256 sidecar)
 *   ChunkUnit    → chunksRoot / &lt;uuid&gt; (with &lt;uuid&gt;.sha256 sidecar)
 *   ECStripeUnit/ECShardUnit → chunksRoot / &lt;uuid&gt; with a committed node identity
 *   PartUnit     → chunksRoot / &lt;uuid&gt; (zero-copy linked or streamed multipart part)
 *
 * FileUnit naming convention: the file is stored as &lt;uuid&gt; in the dedicated
 * whole-object namespace. The schema-2 manifest labels it {@code WHOLE_OBJECT}; typed
 * reads use that kind to select the namespace. The SHA-256 sidecar preserves the same
 * atomic publication and integrity protocol used by segmented artifacts. Mid-pipeline
 * error and cancellation rollback deletes uncommitted artifacts via {@link #deleteUncommitted}.
 */
public class FileSystemStorePort implements StorePort, AutoCloseable {

    private static final NodeId DEFAULT_NODE_ID = NodeId.of("node-001");
    private static final int VERIFICATION_BUFFER_SIZE = 64 * 1024;
    private static final int WRITE_COALESCE_BYTES = 512 * 1024;
    private static final DefaultDataBufferFactory CHECKSUM_BUFFER_FACTORY =
            new DefaultDataBufferFactory();

    private final Path directObjectsRoot;
    private final Path chunksRoot;
    private final FileSystemWriteFaultInjector faultInjector;
    private final NodeId nodeId;
    private final LocalPipelineFaultAdapter localFaultAdapter;
    private final ExecutorService asyncFileExecutor;
    private final PolicyDurabilityEnforcer durabilityEnforcer;
    private final AtomicBoolean activeWriteClaimed = new AtomicBoolean();

    /** No-fault-injection constructor (unit tests and non-reliability integration paths). */
    public FileSystemStorePort(Path directObjectsRoot, Path chunksRoot) {
        this(directObjectsRoot, chunksRoot, FileSystemWriteFaultInjector.disabled(),
                DEFAULT_NODE_ID);
    }

    /** Compatibility constructor using the local filesystem node identity. */
    public FileSystemStorePort(
            Path directObjectsRoot,
            Path chunksRoot,
            FileSystemWriteFaultInjector faultInjector) {
        this(directObjectsRoot, chunksRoot, faultInjector, DEFAULT_NODE_ID);
    }

    /** Full constructor for production wiring with fault injection and explicit identity. */
    public FileSystemStorePort(
            Path directObjectsRoot,
            Path chunksRoot,
            FileSystemWriteFaultInjector faultInjector,
            NodeId nodeId) {
        this(directObjectsRoot, chunksRoot, faultInjector, nodeId,
                (LocalPipelineFaultAdapter) null, (ExecutorService) null);
    }

    /** Production constructor using the lifecycle-owned asynchronous-file worker budget. */
    public FileSystemStorePort(
            Path directObjectsRoot,
            Path chunksRoot,
            FileSystemWriteFaultInjector faultInjector,
            NodeId nodeId,
            ExecutorService asyncFileExecutor) {
        this(directObjectsRoot, chunksRoot, faultInjector, nodeId, null,
                java.util.Objects.requireNonNull(
                    asyncFileExecutor, "asyncFileExecutor must not be null"));
    }

    /** Active local experiment constructor with coordinator-supplied opaque identities. */
    public FileSystemStorePort(
            Path directObjectsRoot,
            Path chunksRoot,
            FileSystemWriteFaultInjector faultInjector,
            NodeId nodeId,
            StorageFaultInjectionPort faultPort,
            LocalFaultOperationBinding binding) {
        this(directObjectsRoot, chunksRoot, faultInjector, nodeId, faultPort, binding,
                LocalFaultBufferObserver.noOp());
    }

    /** Active local experiment constructor with a non-retaining infrastructure observer. */
    public FileSystemStorePort(
            Path directObjectsRoot,
            Path chunksRoot,
            FileSystemWriteFaultInjector faultInjector,
            NodeId nodeId,
            StorageFaultInjectionPort faultPort,
            LocalFaultOperationBinding binding,
            LocalFaultBufferObserver bufferObserver) {
        this(directObjectsRoot, chunksRoot, faultInjector, nodeId,
                new LocalPipelineFaultAdapter(
                        java.util.Objects.requireNonNull(faultPort, "faultPort"),
                        java.util.Objects.requireNonNull(binding, "binding"),
                        new BoundedLocalFaultExecutor(),
                        java.util.Objects.requireNonNull(bufferObserver, "bufferObserver")),
                null);
    }

    private FileSystemStorePort(
            Path directObjectsRoot,
            Path chunksRoot,
            FileSystemWriteFaultInjector faultInjector,
            NodeId nodeId,
            LocalPipelineFaultAdapter localFaultAdapter,
            ExecutorService asyncFileExecutor) {
        this.directObjectsRoot = java.util.Objects.requireNonNull(
                directObjectsRoot, "directObjectsRoot must not be null");
        this.chunksRoot = java.util.Objects.requireNonNull(
                chunksRoot, "chunksRoot must not be null");
        this.faultInjector = java.util.Objects.requireNonNull(faultInjector,
                "faultInjector must not be null");
        this.nodeId = java.util.Objects.requireNonNull(nodeId,
                "nodeId must not be null");
        this.localFaultAdapter = localFaultAdapter;
        this.asyncFileExecutor = asyncFileExecutor;
        this.durabilityEnforcer = PolicyDurabilityEnforcer.shared();
        createWriteRoots();
    }

    @Override
    public Mono<StorageTrace> write(StorageUnit unit) {
        return write(unit, new TransformBoundaryEvidence());
    }

    @Override
    public Mono<StorageTrace> write(
            StorageUnit unit, TransformBoundaryEvidence evidence) {
        java.util.Objects.requireNonNull(unit, "unit must not be null");
        java.util.Objects.requireNonNull(evidence, "evidence must not be null");
        if (localFaultAdapter == null) return writeBoundUnit(unit, evidence);
        return Mono.defer(() -> {
            if (!activeWriteClaimed.compareAndSet(false, true)) {
                return Mono.error(new FaultInjectionException(
                        FaultInjectionException.Code.EVENT_ID_CONFLICT,
                        "active local operation binding already consumed by one write"));
            }
            return writeBoundUnit(unit, evidence);
        });
    }

    private Mono<StorageTrace> writeBoundUnit(
            StorageUnit unit, TransformBoundaryEvidence evidence) {
        return switch (unit) {
            case StorageUnit.FileUnit f          -> streamFileUnitToWholeObjectsDir(f);
            case StorageUnit.CompressedFileUnit c -> streamCompressedFileUnitToWholeObjectsDir(c, evidence);
            case StorageUnit.EncryptedFileUnit e  -> streamEncryptedFileUnitToWholeObjectsDir(e, evidence);
            case StorageUnit.ChunkUnit c         -> {
                // Deduplicated chunks carry the deduplicatedReuse flag set by DeduplicationStep.
                // When true, no data is written — we emit a reuse trace directly.
                if (c.deduplicatedReuse()) {
                    Fingerprint fp = c.fingerprint()
                            .orElseThrow(() -> new IllegalStateException(
                                    "ChunkUnit with deduplicatedReuse must have a fingerprint"));
                    yield Mono.just(new StorageTrace(
                            c.info(), "chunk",
                            Optional.of(fp),
                            Optional.empty(),
                            true,
                            0L,
                            0L));
                }
                // Non-empty chunk: stream to store
                yield streamToStore(c, chunksRoot, "chunk")
                        .map(t -> new StorageTrace(
                            t.info(), t.unitKind(),
                            c.fingerprint(),
                            t.storageRef(),
                            t.deduplicatedReuse(),
                            t.originalSize(), t.storedSize(), t.locations()));
            }
            case StorageUnit.ECStripeUnit stripe -> streamToStore(stripe, chunksRoot, "ec-stripe");
            case StorageUnit.ECShardUnit shard    -> {
                EcShardLayout layout = explicitEcShardLayout(shard);
                yield streamToStore(
                        shard, chunksRoot,
                        shard.parity() ? "ec-parity-shard" : "ec-data-shard")
                        .map(trace -> new StorageTrace(
                                trace.info(), trace.unitKind(), trace.fingerprint(),
                                trace.storageRef(), false, shard.logicalSize(),
                                trace.storedSize(), trace.locations(), Optional.of(layout),
                                evidence.compressionDescriptor(), evidence.encryptionDescriptor()));
            }
            case StorageUnit.PartUnit partUnit    -> streamToStore(partUnit, chunksRoot, "part");
        };
    }

    @Override
    public Mono<Optional<StorageTrace>> linkPrepersistedPart(
            com.example.magrathea.storageengine.domain.valueobject.StorageUnitInfo info,
            PrepersistedPart part) {
        java.util.Objects.requireNonNull(info, "info must not be null");
        java.util.Objects.requireNonNull(part, "part must not be null");
        if (localFaultAdapter != null) {
            return Mono.just(Optional.empty());
        }
        if (asyncFileExecutor != null) {
            return Mono.create(sink -> asyncFileExecutor.execute(() -> {
                try {
                    sink.success(Optional.of(linkPartToChunksSync(info, part)));
                } catch (Throwable failure) {
                    sink.error(failure);
                }
            }));
        }
        return Mono.fromCallable(() -> Optional.of(linkPartToChunksSync(info, part)));
    }

    private StorageTrace linkPartToChunksSync(
            com.example.magrathea.storageengine.domain.valueobject.StorageUnitInfo info,
            PrepersistedPart part) throws IOException {
        ChunkId chunkId = ChunkId.generate();
        AtomicChunkWriteProtocol.PendingWrite pending =
            AtomicChunkWriteProtocol.prepare(chunksRoot, chunkId);
        try {
            try {
                Files.createLink(pending.tempData(), part.sourceFile());
            } catch (IOException | UnsupportedOperationException crossDeviceOrUnsupported) {
                copyBoundedBlocks(part.sourceFile(), pending.tempData());
            }
            long actualSize = Files.size(pending.tempData());
            if (actualSize != part.size()) {
                throw new IOException("Stitched multipart part size mismatch: expected "
                    + part.size() + " but found " + actualSize);
            }
            DurabilityProfile profile = info.durabilityProfile();
            if (!profile.requiresSyncBarriers()) {
                AtomicChunkWriteProtocol.commit(pending, part.sha256Hex());
            } else {
                Files.write(pending.tempChecksum(),
                    part.sha256Hex().getBytes(java.nio.charset.StandardCharsets.US_ASCII),
                    CREATE_NEW, WRITE);
                durabilityEnforcer.publishArtifactWithProfile(pending, profile);
            }
            Fingerprint fingerprint = Fingerprint.of(FingerprintAlgorithm.SHA256, part.sha256Hex());
            return new StorageTrace(
                info,
                "part",
                Optional.of(fingerprint),
                Optional.of(chunkId.value().toString()),
                false,
                part.size(),
                part.size(),
                List.of(nodeId));
        } catch (IOException | RuntimeException failure) {
            AtomicChunkWriteProtocol.cleanupUncommitted(pending, false);
            throw failure;
        }
    }

    private static void copyBoundedBlocks(Path source, Path destination) throws IOException {
        try (java.nio.channels.FileChannel in = java.nio.channels.FileChannel.open(source, READ);
             java.nio.channels.FileChannel out = java.nio.channels.FileChannel.open(
                 destination, CREATE_NEW, WRITE)) {
            long size = in.size();
            long pos = 0;
            while (pos < size) {
                long transferred = in.transferTo(pos, Math.min(VERIFICATION_BUFFER_SIZE, size - pos), out);
                if (transferred <= 0) {
                    ByteBuffer buf = ByteBuffer.allocate(VERIFICATION_BUFFER_SIZE);
                    int r = in.read(buf, pos);
                    if (r <= 0) {
                        break;
                    }
                    buf.flip();
                    while (buf.hasRemaining()) {
                        pos += out.write(buf);
                    }
                } else {
                    pos += transferred;
                }
            }
        }
    }

    /** Stores a FileUnit in the dedicated whole-object namespace. */
    private Mono<StorageTrace> streamFileUnitToWholeObjectsDir(StorageUnit.FileUnit unit) {
        return streamToStore(unit, directObjectsRoot, "whole-object");
    }

    /**
     * Stores a physically compressed whole-object unit and reads the COMPLETE COMPRESS inverse
     * descriptor computed by the codec step at its forward boundary from the per-write
     * {@link TransformBoundaryEvidence} accumulator (no store-side reconstruction).
     */
    private Mono<StorageTrace> streamCompressedFileUnitToWholeObjectsDir(
            StorageUnit.CompressedFileUnit unit, TransformBoundaryEvidence evidence) {
        return streamToStore(unit, directObjectsRoot, "whole-object")
                .map(trace -> completedCompressedTrace(unit, trace, evidence));
    }

    /**
     * Stores a physically authenticated-encrypted whole-object unit. Completes the CRYPT
     * descriptor's encoded side from the ciphertext bytes written and reads the already-complete
     * COMPRESS descriptor from the accumulator — no implicit reconstruction
     * ("CRYPT decoded == COMPRESS encoded" is never assumed). Adapter is thin.
     */
    private Mono<StorageTrace> streamEncryptedFileUnitToWholeObjectsDir(
            StorageUnit.EncryptedFileUnit unit, TransformBoundaryEvidence evidence) {
        return streamToStore(unit, directObjectsRoot, "whole-object")
                .map(trace -> completedEncryptedTrace(unit, trace, evidence));
    }

    private static StorageTrace completedEncryptedTrace(
            StorageUnit.EncryptedFileUnit unit,
            StorageTrace trace,
            TransformBoundaryEvidence evidence) {
        EncryptionDescriptor descriptor = evidence.encryptionDescriptor()
                .orElseThrow(() -> new IllegalStateException(
                        "Encrypted whole-object trace is missing the CRYPT boundary descriptor"));
        Fingerprint fingerprint = trace.fingerprint().orElseThrow(() ->
                new IllegalStateException(
                        "Encrypted whole-object trace is missing its stored fingerprint"));
        // Thin adapter: the CRYPT step completed the non-secret descriptor at its forward
        // boundary from the ciphertext stream it emitted. Confirm the encoded side it measured
        // matches the bytes actually written (integrity check, not reconstruction).
        if (descriptor.encodedLength() != trace.storedSize()) {
            throw new IllegalStateException(
                    "Encrypted whole-object encoded length differs from stored length");
        }
        if (!descriptor.encodedChecksum().value().equals(fingerprint.value())) {
            throw new IllegalStateException(
                    "Encrypted whole-object encoded checksum differs from the stored fingerprint");
        }
        // The CRYPT boundary's decoded side is the CRYPT input (for a combined COMPRESS+CRYPT
        // artifact that is the compressed framed intermediate, measured by CRYPT itself). The
        // already-complete COMPRESS descriptor is read from the accumulator — never reconstructed
        // from the assumption "CRYPT decoded == COMPRESS encoded".
        Optional<FramedCompressionDescriptor> compressionDescriptor =
                evidence.compressionDescriptor();
        // The artifact's logical (decoded) length is the CRYPT input length, not the
        // ciphertext-envelope bytes written; storedSize carries the encoded length.
        return new StorageTrace(
                trace.info(),
                trace.unitKind(),
                trace.fingerprint(),
                trace.storageRef(),
                false,
                descriptor.decodedLength(),
                trace.storedSize(),
                trace.locations(),
                Optional.empty(),
                compressionDescriptor,
                Optional.of(descriptor));
    }

    private static StorageTrace completedCompressedTrace(
            StorageUnit.CompressedFileUnit unit,
            StorageTrace trace,
            TransformBoundaryEvidence evidence) {
        FramedCompressionDescriptor descriptor = evidence.compressionDescriptor()
                .orElseThrow(() -> new IllegalStateException(
                        "Compressed whole-object trace is missing the COMPRESS boundary descriptor"));
        Fingerprint fingerprint = trace.fingerprint().orElseThrow(() ->
                new IllegalStateException(
                        "Compressed whole-object trace is missing its stored fingerprint"));
        // Thin adapter: the codec step computed the complete descriptor at its forward boundary.
        // Confirm the encoded side it measured matches the bytes actually written (integrity
        // check, not reconstruction).
        if (descriptor.encodedLength() != trace.storedSize()) {
            throw new IllegalStateException(
                    "Compressed whole-object encoded length differs from stored length");
        }
        if (!descriptor.encodedChecksum().value().equals(fingerprint.value())) {
            throw new IllegalStateException(
                    "Compressed whole-object encoded checksum differs from the stored fingerprint");
        }
        // The artifact's logical (decoded) length is the COMPRESS input length, not the
        // framed bytes written; storedSize carries the encoded length.
        return new StorageTrace(
                trace.info(),
                trace.unitKind(),
                trace.fingerprint(),
                trace.storageRef(),
                false,
                descriptor.decodedLength(),
                trace.storedSize(),
                trace.locations(),
                Optional.empty(),
                Optional.of(descriptor),
                Optional.empty());
    }

    /**
     * Streams one unit into the shared atomic chunk protocol. Both FileUnit and ChunkUnit
     * therefore use UUID references, completed and verified temporary data, a completed
     * checksum sidecar, sidecar-first atomic renames, and the same error/cancellation cleanup
     * behavior as FileSystemStorageNode. This baseline does not force payload publication.
     */
    private Mono<StorageTrace> streamToStore(StorageUnit unit, Path root, String kind) {
        return Mono.defer(() -> {
                    AtomicChunkWriteProtocol.PendingWrite pending =
                            AtomicChunkWriteProtocol.prepare(root, ChunkId.generate());
                    long declaredLength = unit.info().contentLengthHint();
                    if (localFaultAdapter != null && declaredLength < 0) {
                        return Mono.error(new IllegalArgumentException(
                                "active local fault binding requires a finite representation length"));
                    }
                    MessageDigest digest = sha256();
                    AtomicLong size = new AtomicLong(0);
                    AtomicLong frameOffset = new AtomicLong(0);
                    AtomicBoolean cancelled = new AtomicBoolean();

                    Flux<DataBuffer> tracked = Flux.from(unit.data())
                            .doOnNext(buffer -> {
                                size.addAndGet(buffer.readableByteCount());
                                updateDigest(digest, buffer);
                            })
                            .map(buffer -> {
                                long start = frameOffset.getAndAdd(buffer.readableByteCount());
                                return localFaultAdapter == null ? buffer
                                        : localFaultAdapter.afterSourceChecksum(
                                                buffer, start, declaredLength);
                            })
                            .doOnDiscard(DataBuffer.class, DataBufferUtils::release);
                    Flux<DataBuffer> writeSource = localFaultAdapter == null
                            ? coalesceWriteFrames(tracked, WRITE_COALESCE_BYTES)
                            : tracked;

                    Mono<Long> completedTemporaryWrite = writePayloadWithSpring(
                            writeSource, pending.tempData())
                            .doOnSuccess(stored -> {
                                if (localFaultAdapter != null) {
                                    localFaultAdapter.copiedFramesReleasedAfterWrite();
                                }
                                if (localFaultAdapter != null && stored != declaredLength) {
                                    throw new IllegalStateException(
                                            "active local representation length differs from binding");
                                }
                                faultInjector.afterChunkTempFileWritten(
                                        new FileSystemWriteFaultInjector.ChunkWriteContext(
                                                nodeId, pending.chunkId(),
                                                pending.tempData(), pending.finalData(), stored));
                            });

                    Mono<StorageTrace> write = completedTemporaryWrite
                            .flatMap(stored -> localFaultAdapter == null ? Mono.just(stored)
                                    : localFaultAdapter.afterTemporaryWrite(pending.tempData(), stored)
                                            .thenReturn(stored))
                            .flatMap(stored -> verifyTemporaryWrite(
                                    pending.tempData(), stored, digest))
                            .flatMap(verified -> {
                                if (!verified.sourceChecksum().equals(
                                        verified.persistedChecksum())) {
                                    Mono<Void> evidence = Mono.empty();
                                    if (localFaultAdapter != null) {
                                        localFaultAdapter.recordRejectedFaults();
                                        evidence = localFaultAdapter.persistRequiredEvidence();
                                    }
                                    return evidence.then(Mono.error(new IllegalStateException(
                                            "Persisted temporary artifact checksum mismatch before commit")));
                                }
                                return writeChecksumAndPublish(
                                            pending, verified, unit, kind, size, cancelled)
                                        .flatMap(trace -> {
                                            if (localFaultAdapter == null) return Mono.just(trace);
                                            localFaultAdapter.recordTerminal(
                                                    LocalFaultOutcomeV1.PipelineOutcome.COMMITTED);
                                            return localFaultAdapter.persistRequiredEvidence()
                                                    .thenReturn(trace);
                                        });
                            })
                            .onErrorResume(error -> {
                                boolean preserve = error instanceof FileSystemWriteInterruptedException interrupted
                                        && interrupted.preserveTemporaryArtifacts();
                                Throwable failure = reactor.core.Exceptions.unwrap(error);
                                java.io.IOException io = failure instanceof java.io.UncheckedIOException unchecked
                                        ? unchecked.getCause()
                                        : failure instanceof java.io.IOException direct ? direct : null;
                                Throwable mapped = io == null ? error : FileSystemCapacityErrors.translate(
                                        io, root.getParent().getParent().getParent(), size.get(),
                                        "Atomic storage artifact write failed");
                                return Mono.fromRunnable(() ->
                                                AtomicChunkWriteProtocol.cleanupUncommitted(pending, preserve))
                                        .then(Mono.error(mapped));
                            });

                    return write.doFinally(signal -> {
                        if (signal == SignalType.CANCEL) {
                            cancelled.set(true);
                            cleanupCancelledWrite(pending);
                            if (localFaultAdapter != null) {
                                localFaultAdapter.recordTerminal(
                                        LocalFaultOutcomeV1.PipelineOutcome.CANCELLED);
                            }
                        }
                    });
                });
    }

    private Mono<VerifiedTemporaryWrite> verifyTemporaryWrite(
            Path path, long stored, MessageDigest sourceDigest) {
        String sourceHex = HexFormat.of().formatHex(sourceDigest.digest());
        if (localFaultAdapter == null && faultInjector.isNoOp()) {
            return Mono.just(new VerifiedTemporaryWrite(stored, sourceHex, sourceHex));
        }
        return readTemporaryChecksum(path)
                .map(persisted -> {
                    if (persisted.bytes() != stored) {
                        throw new IllegalStateException(
                                "Persisted temporary artifact length mismatch before commit");
                    }
                    return new VerifiedTemporaryWrite(
                            stored,
                            sourceHex,
                            persisted.checksum());
                });
    }

    private Mono<ReadVerification> readTemporaryChecksum(Path path) {
        return readTemporaryChecksum(() -> openAsynchronousReadChannel(path));
    }

    static Mono<ReadVerification> readTemporaryChecksum(
            Supplier<AsynchronousFileChannel> channelSupplier) {
        return Mono.using(
                channelSupplier::get,
                channel -> Mono.create(sink -> {
                    AsynchronousChecksumReader reader =
                            new AsynchronousChecksumReader(channel, sink);
                    sink.onCancel(reader::cancel);
                    reader.start();
                }),
                FileSystemStorePort::closeAsynchronousFileChannel);
    }

    private Mono<StorageTrace> writeChecksumAndPublish(
            AtomicChunkWriteProtocol.PendingWrite pending,
            VerifiedTemporaryWrite verified,
            StorageUnit unit,
            String kind,
            AtomicLong size,
            AtomicBoolean cancelled) {
        byte[] checksumBytes = verified.sourceChecksum()
                .getBytes(java.nio.charset.StandardCharsets.US_ASCII);
        Flux<DataBuffer> checksum = Flux.just(CHECKSUM_BUFFER_FACTORY.wrap(checksumBytes));
        return writePayloadWithSpring(checksum, pending.tempChecksum())
                .flatMap(writtenChecksumBytes -> Mono.defer(() -> {
                    if (writtenChecksumBytes != checksumBytes.length) {
                        return Mono.error(new IllegalStateException(
                                "Temporary checksum sidecar length mismatch before commit"));
                    }
                    if (cancelled.get()) {
                        cleanupCancelledWrite(pending);
                        return Mono.error(new CancellationException(
                                "chunk write cancelled before commit"));
                    }
                    DurabilityProfile profile = unit.info().durabilityProfile();
                    return publishPendingArtifact(pending, profile)
                            .flatMap(ignored -> {
                                if (cancelled.get()) {
                                    cleanupCancelledWrite(pending);
                                    return Mono.error(new CancellationException(
                                            "chunk write cancelled during commit"));
                                }
                                return Mono.just(new StorageTrace(
                                        unit.info(), kind,
                                        Optional.of(Fingerprint.of(
                                                FingerprintAlgorithm.SHA256,
                                                verified.sourceChecksum())),
                                        Optional.of(pending.chunkId().value().toString()),
                                        false, size.get(), verified.stored(),
                                        List.of(nodeId)));
                            });
                }));
    }

    private Mono<Boolean> publishPendingArtifact(
            AtomicChunkWriteProtocol.PendingWrite pending,
            DurabilityProfile profile) {
        if (profile == null || !profile.requiresSyncBarriers()) {
            try {
                AtomicChunkWriteProtocol.publishCompleted(pending);
                return Mono.just(Boolean.TRUE);
            } catch (IOException failure) {
                return Mono.error(failure);
            }
        }
        if (asyncFileExecutor != null) {
            return Mono.create(sink -> asyncFileExecutor.execute(() -> {
                try {
                    durabilityEnforcer.publishArtifactWithProfile(pending, profile);
                    sink.success(Boolean.TRUE);
                } catch (Throwable failure) {
                    sink.error(failure);
                }
            }));
        }
        return Mono.fromCallable(() -> {
            durabilityEnforcer.publishArtifactWithProfile(pending, profile);
            return Boolean.TRUE;
        });
    }

    static Flux<DataBuffer> coalesceWriteFrames(Flux<DataBuffer> upstream, int targetBytes) {
        return Flux.defer(() -> {
            java.util.concurrent.atomic.AtomicReference<DataBuffer> pendingFirstRef =
                    new java.util.concurrent.atomic.AtomicReference<>();
            java.util.concurrent.atomic.AtomicReference<DataBuffer> accRef =
                    new java.util.concurrent.atomic.AtomicReference<>();
            return upstream.<DataBuffer>concatMapIterable(buffer -> {
                        int readable = buffer.readableByteCount();
                        if (readable <= 0) {
                            DataBufferUtils.release(buffer);
                            return List.of();
                        }
                        DataBuffer acc = accRef.get();
                        DataBuffer pendingFirst = pendingFirstRef.get();
                        if (acc == null && pendingFirst == null) {
                            if (readable >= targetBytes) {
                                return List.of(buffer);
                            }
                            pendingFirstRef.set(buffer);
                            return List.of();
                        }
                        if (acc == null && pendingFirst != null) {
                            pendingFirstRef.set(null);
                            if (readable >= targetBytes) {
                                return List.of(pendingFirst, buffer);
                            }
                            acc = buffer.factory().allocateBuffer(targetBytes);
                            accRef.set(acc);
                            try {
                                acc.write(pendingFirst);
                            } finally {
                                DataBufferUtils.release(pendingFirst);
                            }
                        }
                        List<DataBuffer> ready = null;
                        try {
                            while (buffer.readableByteCount() > 0) {
                                if (acc == null) {
                                    if (buffer.readableByteCount() >= targetBytes) {
                                        DataBuffer passthrough = buffer;
                                        buffer = null;
                                        if (ready == null) ready = new java.util.ArrayList<>(2);
                                        ready.add(passthrough);
                                        break;
                                    }
                                    acc = buffer.factory().allocateBuffer(targetBytes);
                                    accRef.set(acc);
                                }
                                int space = targetBytes - acc.readableByteCount();
                                int rem = buffer.readableByteCount();
                                if (rem <= space) {
                                    acc.write(buffer);
                                    if (acc.readableByteCount() >= targetBytes) {
                                        accRef.set(null);
                                        if (ready == null) ready = new java.util.ArrayList<>(2);
                                        ready.add(acc);
                                        acc = null;
                                    }
                                    break;
                                } else {
                                    DataBuffer slice = buffer.split(space);
                                    try {
                                        acc.write(slice);
                                    } finally {
                                        DataBufferUtils.release(slice);
                                    }
                                    accRef.set(null);
                                    if (ready == null) ready = new java.util.ArrayList<>(2);
                                    ready.add(acc);
                                    acc = null;
                                }
                            }
                        } finally {
                            if (buffer != null) {
                                DataBufferUtils.release(buffer);
                            }
                        }
                        return ready == null ? List.of() : ready;
                    })
                    .concatWith(Mono.defer(() -> {
                        DataBuffer first = pendingFirstRef.getAndSet(null);
                        if (first != null && first.readableByteCount() > 0) {
                            return Mono.just(first);
                        }
                        if (first != null) {
                            DataBufferUtils.release(first);
                        }
                        DataBuffer tail = accRef.getAndSet(null);
                        if (tail != null && tail.readableByteCount() > 0) {
                            return Mono.just(tail);
                        }
                        if (tail != null) {
                            DataBufferUtils.release(tail);
                        }
                        return Mono.empty();
                    }))
                    .doFinally(signal -> {
                        DataBuffer leftoverFirst = pendingFirstRef.getAndSet(null);
                        if (leftoverFirst != null) {
                            DataBufferUtils.release(leftoverFirst);
                        }
                        DataBuffer leftover = accRef.getAndSet(null);
                        if (leftover != null) {
                            DataBufferUtils.release(leftover);
                        }
                    });
        });
    }

    private Mono<Long> writePayloadWithSpring(Flux<DataBuffer> source, Path path) {
        AtomicLong writtenBytes = new AtomicLong();
        return Flux.using(
                    () -> openAsynchronousWriteChannel(path),
                    channel -> DataBufferUtils.write(source, channel)
                            .doOnNext(buffer -> {
                                writtenBytes.addAndGet(buffer.readableByteCount());
                                DataBufferUtils.release(buffer);
                            })
                            .doOnDiscard(DataBuffer.class, DataBufferUtils::release),
                    FileSystemStorePort::closeAsynchronousFileChannel)
                .then(Mono.fromSupplier(writtenBytes::get));
    }

    private AsynchronousFileChannel openAsynchronousWriteChannel(Path path) {
        try {
            return asyncFileExecutor == null
                ? AsynchronousFileChannel.open(path, CREATE_NEW, WRITE)
                : AsynchronousFileChannel.open(
                    path, Set.of(CREATE_NEW, WRITE), asyncFileExecutor);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot open asynchronous payload target", failure);
        }
    }

    private AsynchronousFileChannel openAsynchronousReadChannel(Path path) {
        try {
            return asyncFileExecutor == null
                ? AsynchronousFileChannel.open(path, READ)
                : AsynchronousFileChannel.open(
                    path, Set.of(READ), asyncFileExecutor);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot open asynchronous verification source", failure);
        }
    }

    private static void closeAsynchronousFileChannel(AsynchronousFileChannel channel) {
        try {
            channel.close();
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot close asynchronous file channel", failure);
        }
    }

    private record VerifiedTemporaryWrite(
            long stored, String sourceChecksum, String persistedChecksum) { }

    record ReadVerification(long bytes, String checksum) { }

    private static final class AsynchronousChecksumReader
            implements CompletionHandler<Integer, Void> {

        private final AsynchronousFileChannel channel;
        private final MonoSink<ReadVerification> sink;
        private final ByteBuffer buffer = ByteBuffer.allocate(VERIFICATION_BUFFER_SIZE);
        private final MessageDigest digest = sha256();
        private final AtomicBoolean terminal = new AtomicBoolean();
        private long position;

        private AsynchronousChecksumReader(
                AsynchronousFileChannel channel, MonoSink<ReadVerification> sink) {
            this.channel = channel;
            this.sink = sink;
        }

        private void start() {
            readNext();
        }

        private void cancel() {
            terminal.set(true);
        }

        private void readNext() {
            if (terminal.get()) {
                return;
            }
            try {
                channel.read(buffer, position, null, this);
            } catch (RuntimeException failure) {
                failed(failure, null);
            }
        }

        @Override
        public void completed(Integer read, Void ignored) {
            if (terminal.get()) {
                return;
            }
            if (read < 0) {
                if (terminal.compareAndSet(false, true)) {
                    sink.success(new ReadVerification(
                            position, HexFormat.of().formatHex(digest.digest())));
                }
                return;
            }
            if (read > 0) {
                buffer.flip();
                digest.update(buffer);
                position += read;
                buffer.clear();
            }
            readNext();
        }

        @Override
        public void failed(Throwable failure, Void ignored) {
            if (terminal.compareAndSet(false, true)) {
                sink.error(failure);
            }
        }
    }

    private void createWriteRoots() {
        try {
            Files.createDirectories(directObjectsRoot);
            Files.createDirectories(chunksRoot);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot create local payload roots", failure);
        }
    }

    private static void updateDigest(MessageDigest digest, DataBuffer buffer) {
        try (DataBuffer.ByteBufferIterator iterator = buffer.readableByteBuffers()) {
            while (iterator.hasNext()) {
                digest.update(iterator.next());
            }
        }
    }

    private static EcShardLayout explicitEcShardLayout(StorageUnit.ECShardUnit shard) {
        if (shard.stripeLogicalLength() < 0) {
            throw new IllegalStateException(
                    "EC shard storage requires explicit stripe logical length; emission order is not inferred");
        }
        try {
            return new EcShardLayout(
                    shard.stripeIndex(),
                    shard.shardIndex(),
                    shard.dataBlocks(),
                    shard.parityBlocks(),
                    shard.parity(),
                    shard.stripeLogicalLength());
        } catch (IllegalArgumentException error) {
            throw new IllegalStateException(
                    "EC shard storage received contradictory explicit layout", error);
        }
    }

    private static void cleanupCancelledWrite(AtomicChunkWriteProtocol.PendingWrite pending) {
        AtomicChunkWriteProtocol.cleanupUncommitted(pending, false);
        try {
            Files.deleteIfExists(pending.finalChecksum());
            Files.deleteIfExists(pending.finalData());
        } catch (java.io.IOException ignored) {
            // Cancellation cleanup is best-effort here; pipeline cleanup retries by chunk id.
        }
    }

    public Optional<LocalPipelineFaultAdapter> localFaultAdapter() {
        return Optional.ofNullable(localFaultAdapter);
    }

    @Override
    public Mono<Void> deleteUncommitted(StorageTrace trace) {
        if (trace == null || trace.deduplicatedReuse() || trace.storageRef().isEmpty()) {
            return Mono.empty();
        }
        return Mono.fromRunnable(() -> {
            String ref = trace.storageRef().get();
            Path dir = ("file".equals(trace.unitKind()) || "whole-object".equals(trace.unitKind()))
                ? directObjectsRoot
                : chunksRoot;
            Path payload = dir.resolve(ref);
            Path sidecar = dir.resolve(ref + ".sha256");
            try {
                Files.deleteIfExists(sidecar);
                Files.deleteIfExists(payload);
            } catch (IOException ignored) {
                // Best-effort uncommitted cleanup; orphan reconciliation handles crash residue.
            }
        });
    }

    @Override
    public void close() {
        if (localFaultAdapter != null) localFaultAdapter.close();
    }

    private static final ThreadLocal<MessageDigest> THREAD_LOCAL_SHA256 = ThreadLocal.withInitial(() -> {
        try { return MessageDigest.getInstance("SHA-256"); }
        catch (NoSuchAlgorithmException e) { throw new IllegalStateException("SHA-256 unavailable", e); }
    });

    private static MessageDigest sha256() {
        try {
            return (MessageDigest) THREAD_LOCAL_SHA256.get().clone();
        } catch (CloneNotSupportedException fallback) {
            try { return MessageDigest.getInstance("SHA-256"); }
            catch (NoSuchAlgorithmException e) { throw new IllegalStateException("SHA-256 unavailable", e); }
        }
    }
}
