package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Resolves and reconstructs one exact current bounded EC stripe for S3 reads.
 * Implements application orchestration for REQ-CLUSTER-030 and REQ-CLUSTER-036.
 */
public final class ClusterEcObjectReader {
    private final NodeIdentity localNode;
    private final ClusterControlPlanePort controlPlane;
    private final LocalArtifactPort localArtifacts;
    private final ReplicaReadPort replicaReads;
    private final ClusterEcShardReconstructionPort fixedReconstruction;
    private final ClusterEcShardReconstructionPort parameterizedReconstruction;
    private final Duration readDeadline;
    private final ClusterEcReadMetrics metrics;
    private final ClusterEcReadCheckpoint checkpoint;

    public ClusterEcObjectReader(
            NodeIdentity localNode,
            ClusterControlPlanePort controlPlane,
            LocalArtifactPort localArtifacts,
            ReplicaReadPort replicaReads,
            ClusterEcShardReconstructionPort reconstruction,
            Duration readDeadline,
            ClusterEcReadMetrics metrics) {
        this(localNode, controlPlane, localArtifacts, replicaReads, reconstruction,
                reconstruction, readDeadline, metrics, ClusterEcReadCheckpoint.none());
    }

    public ClusterEcObjectReader(
            NodeIdentity localNode,
            ClusterControlPlanePort controlPlane,
            LocalArtifactPort localArtifacts,
            ReplicaReadPort replicaReads,
            ClusterEcShardReconstructionPort fixedReconstruction,
            ClusterEcShardReconstructionPort parameterizedReconstruction,
            Duration readDeadline,
            ClusterEcReadMetrics metrics,
            ClusterEcReadCheckpoint checkpoint) {
        this.localNode = Objects.requireNonNull(localNode, "localNode");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        this.localArtifacts = Objects.requireNonNull(localArtifacts, "localArtifacts");
        this.replicaReads = Objects.requireNonNull(replicaReads, "replicaReads");
        this.fixedReconstruction = Objects.requireNonNull(
                fixedReconstruction, "fixedReconstruction");
        this.parameterizedReconstruction = Objects.requireNonNull(
                parameterizedReconstruction, "parameterizedReconstruction");
        if (readDeadline == null || readDeadline.isZero() || readDeadline.isNegative()) {
            throw new IllegalArgumentException("read deadline must be positive");
        }
        this.readDeadline = readDeadline;
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        this.checkpoint = Objects.requireNonNull(checkpoint, "checkpoint");
    }

    public Mono<ReadResult> read(ObjectReferenceGeneration observed) {
        Objects.requireNonNull(observed, "observed");
        if (!supportedReadShape(observed)) {
            return Mono.error(new IllegalArgumentException(
                    "clustered EC reads require one bounded schema-3 EC 4+2 or EC 3+4 stripe"));
        }
        metrics.read();
        int required = observed.ecGeometry().dataShards();
        List<ClusterEcShardReconstructionPort.Survivor> accepted =
                new ArrayList<>(required);
        return exactCurrent(observed)
                .then(checkpoint.await(
                        ClusterEcReadCheckpoint.Point.BEFORE_SURVIVOR_COLLECTION,
                        observed, null))
                .then(exactCurrent(observed))
                .then(collect(observed, 0, accepted))
                .flatMap(survivors -> checkpoint.await(
                                ClusterEcReadCheckpoint.Point.BEFORE_RECONSTRUCTION,
                                observed, null)
                        .then(exactCurrent(observed))
                        .then(reconstruction(observed)
                                .reconstructLogicalStripe(observed, survivors))
                        .doOnNext(ignored -> metrics.reconstruction())
                        .flatMap(bytes -> checkpoint.await(
                                        ClusterEcReadCheckpoint.Point.BEFORE_RESULT_RELEASE,
                                        observed, null)
                                .then(exactCurrent(observed))
                                .thenReturn(new ReadResult(
                                        observed, survivors, bytes))))
                .onErrorMap(failure -> {
                    if (failure instanceof ClusterEcReadException) return failure;
                    metrics.failure();
                    return new ClusterEcReadException(
                            ClusterEcReadException.Reason.RECONSTRUCTION_FAILED,
                            "bounded authoritative EC reconstruction failed closed", failure);
                });
    }

    private Mono<List<ClusterEcShardReconstructionPort.Survivor>> collect(
            ObjectReferenceGeneration reference,
            int index,
            List<ClusterEcShardReconstructionPort.Survivor> accepted) {
        int required = reference.ecGeometry().dataShards();
        if (accepted.size() == required) {
            return Mono.just(List.copyOf(accepted));
        }
        List<EcShardReference> candidates = reference.ecShards().stream().sorted().toList();
        if (index >= candidates.size()) {
            metrics.insufficient();
            return Mono.error(new ClusterEcReadException(
                    ClusterEcReadException.Reason.INSUFFICIENT_SURVIVORS,
                    "fewer than committed k checksum-valid EC survivors"));
        }
        EcShardReference candidate = candidates.get(index);
        Mono<ClusterEcShardReconstructionPort.Survivor> currentCandidate =
                exactCurrent(reference)
                        .then(checkpoint.await(
                                ClusterEcReadCheckpoint.Point.BEFORE_CANDIDATE_READ,
                                reference, candidate))
                        .then(readSurvivor(reference, candidate))
                        .flatMap(bytes -> checkpoint.await(
                                        ClusterEcReadCheckpoint.Point.AFTER_CANDIDATE_READ,
                                        reference, candidate)
                                .then(exactCurrent(reference))
                                .then(checkpoint.evidence(reference, candidate))
                                .flatMap(evidence -> exactCurrent(reference)
                                        .then(validEvidence(candidate, evidence, accepted)
                                                ? Mono.fromRunnable(() -> recordAccepted(candidate))
                                                        .thenReturn(new ClusterEcShardReconstructionPort.Survivor(
                                                                evidence, bytes))
                                                : Mono.error(new IllegalArgumentException(
                                                        "candidate evidence differs from committed identity")))))
                        .doOnNext(accepted::add)
                        .onErrorResume(failure -> failure instanceof ClusterEcReadException ec
                                        && ec.reason() == ClusterEcReadException.Reason
                                                .CURRENT_REFERENCE_CHANGED
                                ? Mono.error(failure) : Mono.empty());
        return currentCandidate.then(Mono.defer(() ->
                collect(reference, index + 1, accepted)));
    }

    private Mono<byte[]> readSurvivor(
            ObjectReferenceGeneration reference,
            EcShardReference shard) {
        if (shard.location().equals(localNode)) {
            return Mono.fromCallable(() -> readLocal(shard))
                    .subscribeOn(Schedulers.boundedElastic());
        }
        return controlPlane.membership().flatMap(membership -> {
            ClusterMember source = membership.member(shard.location());
            TransferRequest request = request(reference, shard);
            InMemoryRepairSink sink = new InMemoryRepairSink(request, localNode);
            return Mono.fromCompletionStage(replicaReads.fetch(source, request, sink))
                    .then(Mono.fromCallable(sink::bytes));
        });
    }

    private byte[] readLocal(EcShardReference shard) throws IOException {
        byte[] bytes = new byte[Math.toIntExact(shard.storedLength())];
        int offset = 0;
        try (LocalArtifactPort.Source source = localArtifacts.openPublished(shard.artifactId())) {
            while (offset < bytes.length) {
                ByteBuffer target = ByteBuffer.wrap(bytes, offset, bytes.length - offset);
                int read = source.read(target);
                if (read < 0) break;
                offset += read;
            }
        }
        if (offset != bytes.length || !sha256(bytes).equals(shard.sha256())) {
            throw new IOException("local EC survivor failed committed length or SHA-256");
        }
        return bytes;
    }

    private Mono<ObjectReferenceGeneration> exactCurrent(ObjectReferenceGeneration expected) {
        return controlPlane.objectReference(expected.bucket(), expected.objectKey())
                .filter(expected::equals)
                .switchIfEmpty(Mono.defer(() -> {
                    metrics.changedReference();
                    return Mono.error(new ClusterEcReadException(
                            ClusterEcReadException.Reason.CURRENT_REFERENCE_CHANGED,
                            "current EC reference changed during survivor collection"));
                }));
    }

    private TransferRequest request(
            ObjectReferenceGeneration reference,
            EcShardReference shard) {
        return new TransferRequest("ec-read-" + UUID.randomUUID(), shard.artifactId(),
                localNode, shard.storedLength(), HexFormat.of().parseHex(shard.sha256()),
                reference.topologyEpoch(), reference.policyEpoch(), readDeadline);
    }

    public record ReadResult(
            ObjectReferenceGeneration reference,
            List<ClusterEcShardReconstructionPort.Survivor> survivors,
            byte[] logicalBytes) {
        public ReadResult {
            Objects.requireNonNull(reference, "reference");
            survivors = List.copyOf(survivors);
            logicalBytes = Arrays.copyOf(logicalBytes, logicalBytes.length);
            if (survivors.size() != reference.ecGeometry().dataShards()) {
                throw new IllegalArgumentException(
                        "exactly committed k survivors are required");
            }
        }
        @Override public byte[] logicalBytes() {
            return Arrays.copyOf(logicalBytes, logicalBytes.length);
        }
        public int logicalLength() { return logicalBytes.length; }
        public byte[] frame(int offset, int length) {
            if (offset < 0 || length < 0 || offset + length > logicalBytes.length) {
                throw new IllegalArgumentException("logical EC frame range is invalid");
            }
            return Arrays.copyOfRange(logicalBytes, offset, offset + length);
        }
    }

    private void recordAccepted(EcShardReference candidate) {
        if (candidate.location().equals(localNode)) metrics.localSurvivor();
        else metrics.remoteSurvivor();
    }

    private static boolean validEvidence(
            EcShardReference candidate,
            EcShardReference evidence,
            List<ClusterEcShardReconstructionPort.Survivor> accepted) {
        return candidate.equals(evidence)
                && accepted.stream().noneMatch(survivor ->
                        survivor.reference().stripeIndex() == evidence.stripeIndex()
                                && survivor.reference().shardIndex()
                                        == evidence.shardIndex());
    }

    private ClusterEcShardReconstructionPort reconstruction(
            ObjectReferenceGeneration reference) {
        return reference.fixedEc42()
                ? fixedReconstruction : parameterizedReconstruction;
    }

    private static boolean supportedReadShape(ObjectReferenceGeneration reference) {
        if (!reference.erasureCoded() || reference.length() < 1) return false;
        ClusterEcGeometry geometry = reference.ecGeometry();
        boolean supported = reference.fixedEc42()
                ? geometry.fixedEc42()
                : reference.storageLayout() == ClusterStorageLayout.EC_PARAMETERIZED
                        && geometry.dataShards() == 3
                        && geometry.parityShards() == 4;
        if (!supported || reference.length() > geometry.stripeBytes()
                || reference.ecShards().size() != geometry.totalShards()) return false;
        List<EcShardReference> ordered = reference.ecShards().stream().sorted().toList();
        for (int index = 0; index < ordered.size(); index++) {
            EcShardReference shard = ordered.get(index);
            if (shard.stripeIndex() != 0 || shard.shardIndex() != index
                    || !shard.geometry().equals(geometry)) return false;
        }
        return true;
    }

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }

    private static final class InMemoryRepairSink implements LocalArtifactPort.RepairSink {
        private final TransferRequest request;
        private final NodeIdentity localNode;
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private long nextOffset;

        private InMemoryRepairSink(TransferRequest request, NodeIdentity localNode) {
            this.request = request;
            this.localNode = localNode;
        }

        @Override public void accept(long offset, ByteBuffer source) throws IOException {
            if (offset != nextOffset) throw new IOException("non-contiguous EC survivor frame");
            int count = source.remaining();
            if (nextOffset + count > request.expectedLength()) {
                throw new IOException("EC survivor exceeds committed length");
            }
            byte[] frame = new byte[count];
            source.get(frame);
            bytes.write(frame);
            nextOffset += count;
        }

        @Override public TransferResult verify() throws IOException {
            byte[] value = bytes();
            if (value.length != request.expectedLength()
                    || !Arrays.equals(HexFormat.of().parseHex(sha256(value)),
                            request.expectedSha256())) {
                throw new IOException("remote EC survivor failed committed length or SHA-256");
            }
            return new TransferResult(request.operationId(), request.artifactId(), localNode,
                    value.length, request.expectedSha256(), request.topologyEpoch(),
                    request.policyEpoch(), false);
        }

        byte[] bytes() { return bytes.toByteArray(); }
        @Override public TransferResult publishVerified() throws IOException { return verify(); }
        @Override public void abort() { bytes.reset(); nextOffset = 0; }
        @Override public void close() { }
    }
}
