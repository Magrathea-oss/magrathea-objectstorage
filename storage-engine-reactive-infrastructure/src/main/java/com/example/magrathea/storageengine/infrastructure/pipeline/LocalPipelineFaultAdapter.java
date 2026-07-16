package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.fault.application.FaultInjectionException;
import com.example.magrathea.storageengine.fault.application.LocalFaultDecisionV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultEventV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultOutcomeV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultPointV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultRepresentationV1;
import com.example.magrathea.storageengine.fault.application.StorageFaultInjectionPort;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.PooledDataBuffer;
import reactor.core.publisher.Mono;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Owning reactive-infrastructure adapter for schema-1 local pipeline faults.
 * It performs only extract -&gt; delegate -&gt; response; all selection is delegated to the
 * transport-neutral application port.
 */
public final class LocalPipelineFaultAdapter implements AutoCloseable {
    private final StorageFaultInjectionPort port;
    private final LocalFaultOperationBinding binding;
    private final BoundedLocalFaultExecutor blockingWorker;
    private final LocalFaultBufferObserver bufferObserver;
    private final AtomicReference<LocalFaultDecisionV1> sourceDecision = new AtomicReference<>();
    private final AtomicReference<LocalFaultDecisionV1> temporaryDecision = new AtomicReference<>();
    private final Map<String, LocalFaultOutcomeV1> recordedOutcomes = new LinkedHashMap<>();
    private final Map<String, String> persistedEvidence = new LinkedHashMap<>();
    private final AtomicLong copiedFrames = new AtomicLong();
    private final AtomicLong releasedOriginals = new AtomicLong();
    private final AtomicLong releasedCopies = new AtomicLong();
    private final AtomicLong temporaryMutations = new AtomicLong();

    public LocalPipelineFaultAdapter(
            StorageFaultInjectionPort port, LocalFaultOperationBinding binding) {
        this(port, binding, new BoundedLocalFaultExecutor(), LocalFaultBufferObserver.noOp());
    }

    public LocalPipelineFaultAdapter(
            StorageFaultInjectionPort port,
            LocalFaultOperationBinding binding,
            BoundedLocalFaultExecutor blockingWorker) {
        this(port, binding, blockingWorker, LocalFaultBufferObserver.noOp());
    }

    public LocalPipelineFaultAdapter(
            StorageFaultInjectionPort port,
            LocalFaultOperationBinding binding,
            BoundedLocalFaultExecutor blockingWorker,
            LocalFaultBufferObserver bufferObserver) {
        this.port = java.util.Objects.requireNonNull(port, "port");
        if (!port.active()) {
            throw new IllegalArgumentException("active local adapter requires an active port");
        }
        this.binding = java.util.Objects.requireNonNull(binding, "binding");
        this.blockingWorker = java.util.Objects.requireNonNull(blockingWorker, "blockingWorker");
        this.bufferObserver = java.util.Objects.requireNonNull(bufferObserver, "bufferObserver");
    }

    /** Called only after the original frame has contributed to the incremental digest. */
    public DataBuffer afterSourceChecksum(
            DataBuffer original, long frameStartOffset, long representationLength) {
        LocalFaultDecisionV1 decision;
        try {
            decision = sourceDecision.updateAndGet(prior -> prior != null ? prior
                    : port.evaluate(new LocalFaultEventV1(binding.sourceEventId(),
                            binding.operationId(), binding.retryAttempt(),
                            binding.sourceOccurrence(),
                            LocalFaultPointV1.AFTER_SOURCE_CHECKSUM_BEFORE_PERSISTENCE,
                            LocalFaultRepresentationV1.LOGICAL_SOURCE_BYTES,
                            binding.targetId(), representationLength)));
        } catch (RuntimeException failure) {
            DataBufferUtils.release(original);
            throw failure;
        }
        if (!(decision instanceof LocalFaultDecisionV1.Fire fire)
                || fire.absoluteOffset() < frameStartOffset
                || fire.absoluteOffset() >= frameStartOffset + original.readableByteCount()) {
            return original;
        }

        int readable = original.readableByteCount();
        byte[] exclusive = new byte[readable];
        ByteBuffer view = original.toByteBuffer(original.readPosition(), readable);
        view.get(exclusive);
        int inFrame = Math.toIntExact(fire.absoluteOffset() - frameStartOffset);
        exclusive[inFrame] = (byte) (exclusive[inFrame] ^ (1 << fire.bitIndex()));
        DataBuffer copy = original.factory().allocateBuffer(readable);
        copy.write(exclusive);
        boolean released = DataBufferUtils.release(original);
        if (original instanceof PooledDataBuffer && !released) {
            DataBufferUtils.release(copy);
            throw new FaultInjectionException(FaultInjectionException.Code.ACTION_FAILED,
                    "selected pooled source frame did not transfer exclusive ownership");
        }
        releasedOriginals.incrementAndGet();
        copiedFrames.incrementAndGet();
        try {
            bufferObserver.copiedFrameCreated(copy);
        } catch (RuntimeException observerFailure) {
            DataBufferUtils.release(copy);
            throw observerFailure;
        }
        return copy;
    }

    /** Reports release only after the filesystem writer has consumed its copied frame. */
    public void copiedFramesReleasedAfterWrite() {
        long copies = copiedFrames.get();
        if (copies == 0) return;
        if (copies != 1 || !releasedCopies.compareAndSet(0, 1)) {
            throw new FaultInjectionException(FaultInjectionException.Code.ACTION_FAILED,
                    "copied source frame release was not observed exactly once");
        }
        bufferObserver.copiedFrameReleasedAfterWrite();
    }

    /** Evaluates and, when fired, durably mutates exactly one unpublished temporary byte. */
    public Mono<Void> afterTemporaryWrite(Path temporary, long representationLength) {
        LocalFaultDecisionV1 decision = temporaryDecision.updateAndGet(prior -> prior != null ? prior
                : port.evaluate(new LocalFaultEventV1(binding.temporaryEventId(), binding.operationId(),
                        binding.retryAttempt(), binding.temporaryOccurrence(),
                        LocalFaultPointV1.AFTER_TEMP_WRITE_BEFORE_PERSISTED_BYTE_VERIFICATION,
                        LocalFaultRepresentationV1.UNPUBLISHED_TEMP_BYTES, binding.targetId(),
                        representationLength)));
        if (!(decision instanceof LocalFaultDecisionV1.Fire fire)) {
            return Mono.empty();
        }
        CompletableFuture<Void> future = blockingWorker.submit(() -> {
            try (FileChannel channel = FileChannel.open(temporary,
                    StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                ByteBuffer one = ByteBuffer.allocate(1);
                int read = channel.read(one, fire.absoluteOffset());
                if (read != 1) {
                    throw new FaultInjectionException(FaultInjectionException.Code.ACTION_FAILED,
                            "temporary coordinate became unavailable");
                }
                one.flip();
                one.put(0, (byte) (one.get(0) ^ fire.xorMask()));
                int written = channel.write(one, fire.absoluteOffset());
                if (written != 1) {
                    throw new FaultInjectionException(FaultInjectionException.Code.ACTION_FAILED,
                            "temporary mutation was not an exact one-byte write");
                }
                channel.force(true);
                temporaryMutations.incrementAndGet();
            }
        });
        return Mono.fromFuture(future).doOnCancel(() -> future.cancel(false));
    }

    /**
     * Enqueues and awaits canonical evidence persistence on the same finite blocking worker.
     * The source callback itself only updates bounded application memory and never blocks.
     */
    public Mono<Void> persistRequiredEvidence() {
        var snapshot = port.localEvidence();
        CompletableFuture<Void> future;
        try {
            future = blockingWorker.submit(() -> {
                synchronized (persistedEvidence) {
                    for (var evidence : snapshot) {
                        String key = evidence.decisionId() + '|' + evidence.phase();
                        String canonical = evidence.canonicalForm();
                        String prior = persistedEvidence.putIfAbsent(key, canonical);
                        if (prior != null && !prior.equals(canonical)) {
                            throw new FaultInjectionException(
                                    FaultInjectionException.Code.EVIDENCE_CONFLICT,
                                    "canonical evidence persistence conflict");
                        }
                    }
                }
            });
        } catch (RuntimeException unavailable) {
            return Mono.error(requiredEvidenceUnavailable(unavailable));
        }
        return Mono.fromFuture(future)
                .onErrorMap(failure -> requiredEvidenceUnavailable(failure));
    }

    private static FaultInjectionException requiredEvidenceUnavailable(Throwable cause) {
        return new FaultInjectionException(
                FaultInjectionException.Code.REQUIRED_EVIDENCE_UNAVAILABLE,
                "REQUIRED_EVIDENCE_UNAVAILABLE", cause);
    }

    public synchronized void recordRejectedFaults() {
        recordTerminal(sourceDecision.get(), LocalFaultOutcomeV1.PipelineOutcome.REJECTED);
        recordTerminal(temporaryDecision.get(), LocalFaultOutcomeV1.PipelineOutcome.REJECTED);
    }

    public synchronized void recordTerminal(LocalFaultOutcomeV1.PipelineOutcome outcome) {
        recordTerminal(sourceDecision.get(), outcome);
        recordTerminal(temporaryDecision.get(), outcome);
    }

    private void recordTerminal(LocalFaultDecisionV1 decision,
            LocalFaultOutcomeV1.PipelineOutcome outcome) {
        if (decision == null || recordedOutcomes.containsKey(decision.decisionId())) return;
        LocalFaultOutcomeV1.ActionOutcome action = decision instanceof LocalFaultDecisionV1.Fire
                ? LocalFaultOutcomeV1.ActionOutcome.APPLIED
                : LocalFaultOutcomeV1.ActionOutcome.SKIPPED;
        record(decision, action, outcome);
    }

    private void record(LocalFaultDecisionV1 decision,
            LocalFaultOutcomeV1.ActionOutcome action,
            LocalFaultOutcomeV1.PipelineOutcome pipeline) {
        if (decision == null || decision instanceof LocalFaultDecisionV1.NoFault) return;
        LocalFaultOutcomeV1 outcome = new LocalFaultOutcomeV1(
                decision.decisionId(), action, pipeline);
        LocalFaultOutcomeV1 prior = recordedOutcomes.putIfAbsent(decision.decisionId(), outcome);
        if (prior == null) port.recordOutcome(outcome);
        else if (!prior.equals(outcome)) {
            throw new FaultInjectionException(FaultInjectionException.Code.EVIDENCE_CONFLICT,
                    "one local decision cannot have conflicting terminal outcomes");
        }
    }

    public BoundedLocalFaultExecutor blockingWorker() { return blockingWorker; }
    public long copiedFrameCount() { return copiedFrames.get(); }
    public long releasedOriginalCount() { return releasedOriginals.get(); }
    public long releasedCopyCount() { return releasedCopies.get(); }
    public long temporaryMutationCount() { return temporaryMutations.get(); }
    public int persistedEvidenceCount() {
        synchronized (persistedEvidence) { return persistedEvidence.size(); }
    }
    public LocalFaultDecisionV1 sourceDecision() { return sourceDecision.get(); }
    public LocalFaultDecisionV1 temporaryDecision() { return temporaryDecision.get(); }

    @Override public void close() { blockingWorker.close(); }
}
