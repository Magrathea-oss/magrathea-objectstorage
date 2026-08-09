package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.application.pipeline.StorePort;
import com.example.magrathea.storageengine.application.pipeline.StorageTrace;
import com.example.magrathea.storageengine.application.pipeline.StorageUnit;
import com.example.magrathea.storageengine.domain.valueobject.ChunkId;
import com.example.magrathea.storageengine.domain.valueobject.EcShardLayout;
import com.example.magrathea.storageengine.domain.valueobject.Fingerprint;
import com.example.magrathea.storageengine.domain.valueobject.FingerprintAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.NodeId;
import com.example.magrathea.storageengine.infrastructure.filesystem.AtomicChunkWriteProtocol;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemCapacityErrors;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemDurability;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemWriteFaultInjector;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemWriteInterruptedException;
import com.example.magrathea.storageengine.fault.application.FaultInjectionException;
import com.example.magrathea.storageengine.fault.application.LocalFaultOutcomeV1;
import com.example.magrathea.storageengine.fault.application.StorageFaultInjectionPort;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;
import reactor.core.scheduler.Schedulers;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static java.nio.file.StandardOpenOption.CREATE_NEW;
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
 *
 * Unit type dispatch (single instanceof point in the pipeline):
 *   FileUnit     → directObjectsRoot / &lt;uuid&gt; (with &lt;uuid&gt;.sha256 sidecar)
 *   ChunkUnit    → chunksRoot / &lt;uuid&gt; (with &lt;uuid&gt;.sha256 sidecar)
 *   ECStripeUnit/ECShardUnit → chunksRoot / &lt;uuid&gt; with a committed node identity
 *   PartUnit     → NOT YET IMPLEMENTED (future multipart support)
 *
 * FileUnit naming convention: the file is stored as &lt;uuid&gt; in the dedicated
 * whole-object namespace. The schema-2 manifest labels it {@code WHOLE_OBJECT}; typed
 * reads use that kind to select the namespace. The SHA-256 sidecar preserves the same
 * atomic publication and integrity protocol used by segmented artifacts.
 *
 * TODO (criticality 3): PartUnit storage remains a later multipart slice.
 * TODO (criticality 4): Temp-file cleanup on mid-pipeline failure is per-call only
 *   (handled by onErrorResume below). Cross-cutting cleanup port not yet added.
 */
public class FileSystemStorePort implements StorePort, AutoCloseable {

    private static final NodeId DEFAULT_NODE_ID = NodeId.of("node-001");

    private final Path directObjectsRoot;
    private final Path chunksRoot;
    private final FileSystemWriteFaultInjector faultInjector;
    private final NodeId nodeId;
    private final LocalPipelineFaultAdapter localFaultAdapter;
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
        this(directObjectsRoot, chunksRoot, faultInjector, nodeId, null);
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
                        java.util.Objects.requireNonNull(bufferObserver, "bufferObserver")));
    }

    private FileSystemStorePort(
            Path directObjectsRoot,
            Path chunksRoot,
            FileSystemWriteFaultInjector faultInjector,
            NodeId nodeId,
            LocalPipelineFaultAdapter localFaultAdapter) {
        this.directObjectsRoot = java.util.Objects.requireNonNull(
                directObjectsRoot, "directObjectsRoot must not be null");
        this.chunksRoot = java.util.Objects.requireNonNull(
                chunksRoot, "chunksRoot must not be null");
        this.faultInjector = java.util.Objects.requireNonNull(faultInjector,
                "faultInjector must not be null");
        this.nodeId = java.util.Objects.requireNonNull(nodeId,
                "nodeId must not be null");
        this.localFaultAdapter = localFaultAdapter;
    }

    @Override
    public Mono<StorageTrace> write(StorageUnit unit) {
        java.util.Objects.requireNonNull(unit, "unit must not be null");
        if (localFaultAdapter == null) return writeBoundUnit(unit);
        return Mono.defer(() -> {
            if (!activeWriteClaimed.compareAndSet(false, true)) {
                return Mono.error(new FaultInjectionException(
                        FaultInjectionException.Code.EVENT_ID_CONFLICT,
                        "active local operation binding already consumed by one write"));
            }
            return writeBoundUnit(unit);
        });
    }

    private Mono<StorageTrace> writeBoundUnit(StorageUnit unit) {
        return switch (unit) {
            case StorageUnit.FileUnit f          -> streamFileUnitToWholeObjectsDir(f);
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
                                trace.storedSize(), trace.locations(), Optional.of(layout)));
            }
            case StorageUnit.PartUnit ignored     -> Mono.error(
                new UnsupportedOperationException(
                    "PartUnit storage not yet implemented — future multipart support"));
        };
    }

    /** Stores a FileUnit in the dedicated whole-object namespace. */
    private Mono<StorageTrace> streamFileUnitToWholeObjectsDir(StorageUnit.FileUnit unit) {
        return streamToStore(unit, directObjectsRoot, "whole-object");
    }

    /**
     * Streams one unit into the shared atomic chunk protocol. Both FileUnit and ChunkUnit
     * therefore use UUID references, forced temp data/checksum files, sidecar-first atomic
     * renames, and the same error/cancellation cleanup behavior as FileSystemStorageNode.
     */
    private Mono<StorageTrace> streamToStore(StorageUnit unit, Path root, String kind) {
        return Mono.fromCallable(() -> {
                    FileSystemDurability.createDirectoriesDurably(root);
                    return AtomicChunkWriteProtocol.prepare(root, ChunkId.generate());
                })
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(pending -> {
                    long declaredLength = unit.info().contentLengthHint();
                    if (localFaultAdapter != null && declaredLength < 0) {
                        return Mono.error(new IllegalArgumentException(
                                "active local fault binding requires a finite representation length"));
                    }
                    AtomicReference<MessageDigest> digest = new AtomicReference<>(sha256());
                    AtomicLong size = new AtomicLong(0);
                    AtomicLong frameOffset = new AtomicLong(0);
                    AtomicBoolean cancelled = new AtomicBoolean();

                    Flux<DataBuffer> tracked = Flux.from(unit.data())
                            .doOnNext(buffer -> {
                                size.addAndGet(buffer.readableByteCount());
                                try (DataBuffer.ByteBufferIterator iterator = buffer.readableByteBuffers()) {
                                    while (iterator.hasNext()) {
                                        digest.get().update(iterator.next());
                                    }
                                }
                            })
                            .map(buffer -> {
                                long start = frameOffset.getAndAdd(buffer.readableByteCount());
                                return localFaultAdapter == null ? buffer
                                        : localFaultAdapter.afterSourceChecksum(
                                                buffer, start, declaredLength);
                            })
                            .doOnDiscard(DataBuffer.class, DataBufferUtils::release);

                    Mono<Long> completedTemporaryWrite = DataBufferUtils.write(
                                    tracked, pending.tempData(), CREATE_NEW, WRITE)
                            .then(Mono.fromRunnable(() -> {
                                if (localFaultAdapter != null) {
                                    localFaultAdapter.copiedFramesReleasedAfterWrite();
                                }
                            }))
                            .then(Mono.fromCallable(() -> {
                                AtomicChunkWriteProtocol.force(pending.tempData());
                                long stored = Files.size(pending.tempData());
                                if (localFaultAdapter != null && stored != declaredLength) {
                                    throw new IllegalStateException(
                                            "active local representation length differs from binding");
                                }
                                faultInjector.afterChunkTempFileWritten(
                                        new FileSystemWriteFaultInjector.ChunkWriteContext(
                                                nodeId, pending.chunkId(),
                                                pending.tempData(), pending.finalData(), stored));
                                return stored;
                            }).subscribeOn(Schedulers.boundedElastic()));

                    Mono<StorageTrace> write = completedTemporaryWrite
                            .flatMap(stored -> localFaultAdapter == null ? Mono.just(stored)
                                    : localFaultAdapter.afterTemporaryWrite(pending.tempData(), stored)
                                            .thenReturn(stored))
                            .flatMap(stored -> Mono.fromCallable(() -> new VerifiedTemporaryWrite(
                                            stored,
                                            HexFormat.of().formatHex(digest.get().digest()),
                                            sha256(pending.tempData())))
                                    .subscribeOn(Schedulers.boundedElastic()))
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
                                return Mono.fromCallable(() -> {
                                            if (cancelled.get()) {
                                                cleanupCancelledWrite(pending);
                                                throw new CancellationException(
                                                        "chunk write cancelled before commit");
                                            }
                                            AtomicChunkWriteProtocol.commit(
                                                    pending, verified.sourceChecksum());
                                            if (cancelled.get()) {
                                                cleanupCancelledWrite(pending);
                                                throw new CancellationException(
                                                        "chunk write cancelled during commit");
                                            }
                                            return new StorageTrace(
                                                    unit.info(), kind,
                                                    Optional.of(Fingerprint.of(
                                                            FingerprintAlgorithm.SHA256,
                                                            verified.sourceChecksum())),
                                                    Optional.of(pending.chunkId().value().toString()),
                                                    false, size.get(), verified.stored(),
                                                    List.of(nodeId));
                                        }).subscribeOn(Schedulers.boundedElastic())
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

    private record VerifiedTemporaryWrite(
            long stored, String sourceChecksum, String persistedChecksum) { }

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

    private static String sha256(Path path) throws java.io.IOException {
        MessageDigest digest = sha256();
        try (var input = Files.newInputStream(path)) {
            byte[] block = new byte[64 * 1024];
            int read;
            while ((read = input.read(block)) >= 0) {
                digest.update(block, 0, read);
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    public Optional<LocalPipelineFaultAdapter> localFaultAdapter() {
        return Optional.ofNullable(localFaultAdapter);
    }

    @Override
    public void close() {
        if (localFaultAdapter != null) localFaultAdapter.close();
    }

    private static MessageDigest sha256() {
        try { return MessageDigest.getInstance("SHA-256"); }
        catch (NoSuchAlgorithmException e) { throw new IllegalStateException("SHA-256 unavailable", e); }
    }
}
