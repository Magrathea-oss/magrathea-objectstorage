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

/** Resolves and reconstructs one exact current fixed EC 4+2 stripe for S3 reads. */
public final class ClusterEcObjectReader {
    private final NodeIdentity localNode;
    private final ClusterControlPlanePort controlPlane;
    private final LocalArtifactPort localArtifacts;
    private final ReplicaReadPort replicaReads;
    private final ClusterEcShardReconstructionPort reconstruction;
    private final Duration readDeadline;
    private final ClusterEcReadMetrics metrics;

    public ClusterEcObjectReader(
            NodeIdentity localNode,
            ClusterControlPlanePort controlPlane,
            LocalArtifactPort localArtifacts,
            ReplicaReadPort replicaReads,
            ClusterEcShardReconstructionPort reconstruction,
            Duration readDeadline,
            ClusterEcReadMetrics metrics) {
        this.localNode = Objects.requireNonNull(localNode, "localNode");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        this.localArtifacts = Objects.requireNonNull(localArtifacts, "localArtifacts");
        this.replicaReads = Objects.requireNonNull(replicaReads, "replicaReads");
        this.reconstruction = Objects.requireNonNull(reconstruction, "reconstruction");
        if (readDeadline == null || readDeadline.isZero() || readDeadline.isNegative()) {
            throw new IllegalArgumentException("read deadline must be positive");
        }
        this.readDeadline = readDeadline;
        this.metrics = Objects.requireNonNull(metrics, "metrics");
    }

    public Mono<ReadResult> read(ObjectReferenceGeneration observed) {
        Objects.requireNonNull(observed, "observed");
        if (!observed.erasureCoded()
                || observed.ecShards().size() != EcShardReference.TOTAL_SHARDS
                || observed.length() < 1
                || observed.length() > EcShardReference.STRIPE_BYTES) {
            return Mono.error(new IllegalArgumentException(
                    "clustered EC reads require one fixed schema-3 EC 4+2 stripe"));
        }
        metrics.read();
        List<ClusterEcShardReconstructionPort.Survivor> accepted = new ArrayList<>(4);
        return exactCurrent(observed)
                .then(collect(observed, 0, accepted))
                .flatMap(survivors -> exactCurrent(observed)
                        .then(reconstruction.reconstructLogicalStripe(observed, survivors))
                        .doOnNext(ignored -> metrics.reconstruction())
                        .flatMap(bytes -> exactCurrent(observed)
                                .thenReturn(new ReadResult(observed, survivors, bytes))))
                .onErrorMap(failure -> {
                    if (failure instanceof ClusterEcReadException) return failure;
                    metrics.failure();
                    return new ClusterEcReadException(
                            ClusterEcReadException.Reason.RECONSTRUCTION_FAILED,
                            "fixed EC 4+2 reconstruction failed closed", failure);
                });
    }

    private Mono<List<ClusterEcShardReconstructionPort.Survivor>> collect(
            ObjectReferenceGeneration reference,
            int index,
            List<ClusterEcShardReconstructionPort.Survivor> accepted) {
        if (accepted.size() == EcShardReference.DATA_SHARDS) {
            return Mono.just(List.copyOf(accepted));
        }
        List<EcShardReference> candidates = reference.ecShards().stream().sorted().toList();
        if (index >= candidates.size()) {
            metrics.insufficient();
            return Mono.error(new ClusterEcReadException(
                    ClusterEcReadException.Reason.INSUFFICIENT_SURVIVORS,
                    "fewer than four committed checksum-valid EC survivors"));
        }
        EcShardReference candidate = candidates.get(index);
        Mono<ClusterEcShardReconstructionPort.Survivor> currentCandidate =
                exactCurrent(reference)
                        .then(readSurvivor(reference, candidate))
                        .flatMap(bytes -> exactCurrent(reference).thenReturn(
                                new ClusterEcShardReconstructionPort.Survivor(candidate, bytes)))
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
                    .subscribeOn(Schedulers.boundedElastic())
                    .doOnNext(ignored -> metrics.localSurvivor());
        }
        return controlPlane.membership().flatMap(membership -> {
            ClusterMember source = membership.member(shard.location());
            TransferRequest request = request(reference, shard);
            InMemoryRepairSink sink = new InMemoryRepairSink(request, localNode);
            return Mono.fromCompletionStage(replicaReads.fetch(source, request, sink))
                    .then(Mono.fromCallable(sink::bytes))
                    .doOnNext(ignored -> metrics.remoteSurvivor());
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
            if (survivors.size() != EcShardReference.DATA_SHARDS) {
                throw new IllegalArgumentException("exactly four survivors are required");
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
