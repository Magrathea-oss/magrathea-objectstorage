package com.example.magrathea.cluster.data.grpc;

import com.example.magrathea.storageengine.cluster.application.TransferRequest;
import com.example.magrathea.storageengine.fault.application.FaultInjectionException;
import com.example.magrathea.storageengine.fault.application.LocalFaultActionV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultDecisionV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultEventV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultOutcomeV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultPointV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultRepresentationV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultRuleV1;
import com.example.magrathea.storageengine.fault.application.StorageFaultInjectionPort;
import com.example.magrathea.storageengine.fault.application.StorageFaultInjectionPort.LocalFaultStreamCompletionV1;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Transport adapter for the single schema-1 replica-frame mutation point.
 *
 * <p>The application port sees only payload-free logical coordinates. Protobuf bytes remain
 * immutable. An ordinary decision passes a read-only view of the accepted frame; a fired decision
 * creates one exclusive, bounded byte array and mutates exactly its selected bit before the sink.
 */
public final class ReplicaFrameFaultAdapter implements AutoCloseable {
    public static final int MAX_FRAME_BYTES = 65_536;
    private static final ReplicaFrameFaultAdapter DISABLED =
            new ReplicaFrameFaultAdapter(StorageFaultInjectionPort.disabled(), false);

    private final StorageFaultInjectionPort port;
    private final boolean lifecycleOwner;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicInteger ownedFrames = new AtomicInteger();
    private final AtomicInteger copiedFrames = new AtomicInteger();
    private final AtomicInteger terminalEvidenceFailures = new AtomicInteger();
    private final AtomicReference<Throwable> terminalEvidenceFailure = new AtomicReference<>();

    public ReplicaFrameFaultAdapter(StorageFaultInjectionPort port) {
        this(port, true);
        if (!port.active()) {
            throw new IllegalArgumentException("active replica-frame adapter requires an active port");
        }
    }

    private ReplicaFrameFaultAdapter(StorageFaultInjectionPort port, boolean lifecycleOwner) {
        this.port = Objects.requireNonNull(port, "port");
        this.lifecycleOwner = lifecycleOwner;
    }

    public static ReplicaFrameFaultAdapter disabled() {
        return DISABLED;
    }

    public OwnedFrame map(
            TransferRequest request,
            long retryAttempt,
            long frameOccurrence,
            long frameOffset,
            ByteBuffer acceptedFrame) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(acceptedFrame, "acceptedFrame");
        if (closed.get()) {
            throw new IllegalStateException("replica-frame fault adapter is closed");
        }
        ByteBuffer ordinary = acceptedFrame.asReadOnlyBuffer();
        int frameLength = ordinary.remaining();
        if (frameLength > MAX_FRAME_BYTES) {
            throw rejected(FaultInjectionException.Code.REJECTED_OVERSIZE_FRAME,
                    "REJECTED_OVERSIZE_FRAME");
        }
        long frameEnd;
        try {
            frameEnd = Math.addExact(frameOffset, frameLength);
        } catch (ArithmeticException overflow) {
            throw rejected(FaultInjectionException.Code.REJECTED_INVALID_RANGE,
                    "REJECTED_INVALID_RANGE");
        }
        if (frameOffset < 0 || retryAttempt < 1 || frameOccurrence < 1) {
            throw rejected(FaultInjectionException.Code.REJECTED_INVALID_RANGE,
                    "REJECTED_INVALID_RANGE");
        }
        if (!port.active()) {
            return own(ordinary, null, false);
        }

        String target = request.targetNode().toString();
        LocalFaultEventV1 event = new LocalFaultEventV1(
                eventId(request.operationId(), target, retryAttempt,
                        frameOccurrence, frameOffset),
                request.operationId(), retryAttempt, frameOccurrence,
                LocalFaultPointV1.AFTER_REPLICA_FRAME_RECEIVE_BEFORE_SINK_VERIFICATION,
                LocalFaultRepresentationV1.REPLICA_FRAME_BYTES, target, frameEnd);
        LocalFaultDecisionV1 decision;
        try {
            decision = port.evaluate(event);
        } catch (FaultInjectionException failure) {
            if (failure.code() == FaultInjectionException.Code.REQUIRED_EVIDENCE_UNAVAILABLE) {
                recordEvidenceFailure(failure);
            }
            throw failure;
        }
        if (!(decision instanceof LocalFaultDecisionV1.Fire fire)) {
            return own(ordinary, decision, false);
        }
        if (fire.action() != LocalFaultActionV1.MUTATE_REPLICA_FRAME_BYTE) {
            throw rejected(FaultInjectionException.Code.REJECTED_POINT_ACTION_COMBINATION,
                    "REJECTED_POINT_ACTION_COMBINATION");
        }
        if (!fire.targetId().equals(target)) {
            throw rejected(FaultInjectionException.Code.REJECTED_TARGET_MISMATCH,
                    "REJECTED_TARGET_MISMATCH");
        }
        int selectedOffset = LocalFaultRuleV1.inFrameOffset(
                fire.occurrence(), fire.absoluteOffset());
        long expectedFrameStart;
        try {
            expectedFrameStart = Math.multiplyExact(fire.occurrence() - 1, (long) MAX_FRAME_BYTES);
        } catch (ArithmeticException overflow) {
            throw rejected(FaultInjectionException.Code.REJECTED_INVALID_RANGE,
                    "REJECTED_INVALID_RANGE");
        }
        if (frameOccurrence != fire.occurrence() || frameOffset != expectedFrameStart
                || selectedOffset >= frameLength
                || fire.absoluteOffset() != frameOffset + selectedOffset) {
            throw rejected(FaultInjectionException.Code.REJECTED_COORDINATE_MISMATCH,
                    "REJECTED_COORDINATE_MISMATCH");
        }
        if (fire.bitIndex() < 0 || fire.bitIndex() > 7
                || fire.xorMask() != (1 << fire.bitIndex())) {
            throw rejected(FaultInjectionException.Code.REJECTED_INVALID_BIT_MUTATION,
                    "REJECTED_INVALID_BIT_MUTATION");
        }
        byte[] exclusive = new byte[frameLength];
        ordinary.get(exclusive);
        exclusive[selectedOffset] ^= (byte) fire.xorMask();
        copiedFrames.incrementAndGet();
        return own(ByteBuffer.wrap(exclusive), decision, true);
    }

    public List<LocalFaultDecisionV1> complete(
            TransferRequest request,
            long retryAttempt,
            long completedOccurrences,
            long representationLength) {
        Objects.requireNonNull(request, "request");
        if (closed.get()) {
            throw new IllegalStateException("replica-frame fault adapter is closed");
        }
        if (!port.active()) return List.of();
        String target = request.targetNode().toString();
        try {
            return port.complete(new LocalFaultStreamCompletionV1(
                    completionEventId(request.operationId(), target, retryAttempt),
                    request.operationId(), retryAttempt,
                    LocalFaultPointV1.AFTER_REPLICA_FRAME_RECEIVE_BEFORE_SINK_VERIFICATION,
                    LocalFaultRepresentationV1.REPLICA_FRAME_BYTES, target,
                    completedOccurrences, representationLength));
        } catch (FaultInjectionException failure) {
            if (failure.code() == FaultInjectionException.Code.REQUIRED_EVIDENCE_UNAVAILABLE) {
                recordEvidenceFailure(failure);
            }
            throw failure;
        }
    }

    public void recordTerminal(
            LocalFaultDecisionV1 decision,
            LocalFaultOutcomeV1.PipelineOutcome pipelineOutcome) {
        if (decision instanceof LocalFaultDecisionV1.NoFault || decision == null) return;
        LocalFaultOutcomeV1.ActionOutcome action =
                decision instanceof LocalFaultDecisionV1.Fire
                        ? LocalFaultOutcomeV1.ActionOutcome.APPLIED
                        : LocalFaultOutcomeV1.ActionOutcome.SKIPPED;
        try {
            port.recordOutcome(new LocalFaultOutcomeV1(
                    decision.decisionId(), action, pipelineOutcome));
        } catch (RuntimeException failure) {
            recordEvidenceFailure(failure);
            throw failure;
        }
    }

    public int ownedFrameCount() {
        return ownedFrames.get();
    }

    public int copiedFrameCount() {
        return copiedFrames.get();
    }

    public int terminalEvidenceFailureCount() {
        return terminalEvidenceFailures.get();
    }

    public String terminalEvidenceStatus() {
        return terminalEvidenceFailure.get() == null
                ? "AVAILABLE" : "REQUIRED_EVIDENCE_UNAVAILABLE";
    }

    private void recordEvidenceFailure(Throwable failure) {
        terminalEvidenceFailures.incrementAndGet();
        terminalEvidenceFailure.compareAndSet(null, failure);
    }

    private OwnedFrame own(ByteBuffer bytes, LocalFaultDecisionV1 decision, boolean copied) {
        ownedFrames.incrementAndGet();
        return new OwnedFrame(bytes, decision, copied, ownedFrames);
    }

    static String eventId(
            String operationId, String targetUuid, long retryAttempt,
            long frameOccurrence, long frameOffset) {
        String coordinate = "frame|" + operationId + '|' + targetUuid + '|' + retryAttempt
                + '|' + frameOccurrence + '|' + frameOffset;
        return hash(coordinate);
    }

    static String completionEventId(
            String operationId, String targetUuid, long retryAttempt) {
        return hash("completion|" + operationId + '|' + targetUuid + '|' + retryAttempt);
    }

    private static String hash(String coordinate) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(coordinate.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    private static FaultInjectionException rejected(
            FaultInjectionException.Code code, String message) {
        return new FaultInjectionException(code, message);
    }

    @Override
    public void close() {
        if (lifecycleOwner) closed.set(true);
    }

    /** Exactly-once ownership token for either an ordinary view or one exclusive mutation copy. */
    public static final class OwnedFrame implements AutoCloseable {
        private final ByteBuffer bytes;
        private final LocalFaultDecisionV1 decision;
        private final boolean copied;
        private final AtomicInteger ownerCount;
        private final AtomicBoolean closed = new AtomicBoolean();

        private OwnedFrame(
                ByteBuffer bytes,
                LocalFaultDecisionV1 decision,
                boolean copied,
                AtomicInteger ownerCount) {
            this.bytes = bytes;
            this.decision = decision;
            this.copied = copied;
            this.ownerCount = ownerCount;
        }

        public ByteBuffer bytes() { return bytes; }
        public LocalFaultDecisionV1 decision() { return decision; }
        public boolean copied() { return copied; }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) ownerCount.decrementAndGet();
        }
    }
}
