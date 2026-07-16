package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Flux;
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
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletionStage;

/**
 * Executes verified-copy placement transitions for fixed REQ-CLUSTER-031 and the
 * representative parameterized EC 3+4 slice in REQ-CLUSTER-037.
 */
public final class ClusterEcRebalanceCoordinator {
    private static final int FRAME_BYTES = 65_536;

    private final NodeIdentity coordinator;
    private final ClusterControlPlanePort controlPlane;
    private final LocalArtifactPort localArtifacts;
    private final ReplicaReadPort replicaReads;
    private final ReplicaTransferPort replicaTransfers;
    private final EcRebalancePublicationService publicationService;
    private final EcRebalanceExecutionGate executionGate;
    private final Duration transferDeadline;
    private final EcRebalanceMetrics metrics;

    public ClusterEcRebalanceCoordinator(
            NodeIdentity coordinator,
            ClusterControlPlanePort controlPlane,
            LocalArtifactPort localArtifacts,
            ReplicaReadPort replicaReads,
            ReplicaTransferPort replicaTransfers,
            Duration transferDeadline,
            EcRebalanceMetrics metrics) {
        this(coordinator, controlPlane, localArtifacts, replicaReads, replicaTransfers,
                new EcRebalancePublicationService(controlPlane),
                EcRebalanceExecutionGate.open(), transferDeadline, metrics);
    }

    public ClusterEcRebalanceCoordinator(
            NodeIdentity coordinator,
            ClusterControlPlanePort controlPlane,
            LocalArtifactPort localArtifacts,
            ReplicaReadPort replicaReads,
            ReplicaTransferPort replicaTransfers,
            EcRebalancePublicationService publicationService,
            EcRebalanceExecutionGate executionGate,
            Duration transferDeadline,
            EcRebalanceMetrics metrics) {
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        this.localArtifacts = Objects.requireNonNull(localArtifacts, "localArtifacts");
        this.replicaReads = Objects.requireNonNull(replicaReads, "replicaReads");
        this.replicaTransfers = Objects.requireNonNull(replicaTransfers, "replicaTransfers");
        this.publicationService = Objects.requireNonNull(publicationService, "publicationService");
        this.executionGate = Objects.requireNonNull(executionGate, "executionGate");
        if (transferDeadline == null || transferDeadline.isZero()
                || transferDeadline.isNegative()) {
            throw new IllegalArgumentException("transfer deadline must be positive");
        }
        this.transferDeadline = transferDeadline;
        this.metrics = Objects.requireNonNull(metrics, "metrics");
    }

    public Mono<ObjectReferenceGeneration> rebalance(EcRebalanceRequest request) {
        Objects.requireNonNull(request, "request");
        return current(request).flatMap(current -> {
                    if (isCommittedReplay(current, request)) {
                        metrics.replay();
                        return Mono.just(current);
                    }
                    if (!current.equals(request.observed())) {
                        return stale("current EC reference changed before rebalance");
                    }
                    return prepareAgainst(request, current).flatMap(this::publishPrepared);
                })
                .doOnError(this::recordFailure);
    }

    public Mono<PreparedRebalance> prepare(EcRebalanceRequest request) {
        Objects.requireNonNull(request, "request");
        return current(request).flatMap(current -> {
                    if (!current.equals(request.observed())) {
                        return stale("current EC reference changed before rebalance preparation");
                    }
                    return prepareAgainst(request, current);
                })
                .doOnError(this::recordFailure);
    }

    public Mono<ObjectReferenceGeneration> publish(PreparedRebalance prepared) {
        Objects.requireNonNull(prepared, "prepared");
        return publishPrepared(prepared).doOnError(this::recordFailure);
    }

    private Mono<ObjectReferenceGeneration> publishPrepared(PreparedRebalance prepared) {
        return current(prepared.request())
                .filter(prepared.observed()::equals)
                .switchIfEmpty(stale("current EC reference changed after shard copy"))
                .then(controlPlane.membership())
                .flatMap(latest -> {
                    if (!latest.equals(prepared.membership())) {
                        return stale("membership or epoch changed after shard copy");
                    }
                    return executionGate.await(
                                    EcRebalanceExecutionGate.Checkpoint
                                            .BEFORE_REFERENCE_PUBLICATION,
                                    prepared.proposal())
                            .then(publicationService.publish(prepared.proposal()))
                            .doOnNext(ignored -> metrics.publication())
                            .flatMap(committed -> executionGate.await(
                                            EcRebalanceExecutionGate.Checkpoint
                                                    .REFERENCE_COMMITTED_BEFORE_ACKNOWLEDGEMENT,
                                            prepared.proposal())
                                    .thenReturn(committed));
                });
    }

    private Mono<PreparedRebalance> prepareAgainst(
            EcRebalanceRequest request,
            ObjectReferenceGeneration current) {
        return controlPlane.membership().flatMap(membership -> {
            validateRequest(request, current, membership);
            metrics.validation();
            Map<Integer, EcShardReference> sourceByIndex = new LinkedHashMap<>();
            current.ecShards().forEach(shard -> sourceByIndex.put(shard.shardIndex(), shard));
            return Flux.fromIterable(request.targetShards())
                    .concatMap(target -> obligation(request.operationId(), membership,
                            sourceByIndex.get(target.shardIndex()), target))
                    .collectList()
                    .map(acknowledgements -> new EcRebalanceProposal(
                            current.bucket(), current.objectKey(), current.generation(),
                            request.operationId(), current.length(), current.sha256(),
                            current.topologyEpoch(), current.policyEpoch(), current,
                            request.targetShards(), acknowledgements, current.metadata()))
                    .map(EcRebalancePublicationService::validate)
                    .flatMap(proposal -> executionGate.await(
                                    EcRebalanceExecutionGate.Checkpoint
                                            .MOVED_SHARDS_DURABLE_BEFORE_PUBLICATION,
                                    proposal)
                            .thenReturn(new PreparedRebalance(
                                    request, current, membership, proposal)));
        });
    }

    private Mono<ReplicaAcknowledgement> obligation(
            String operationId,
            MembershipSnapshot membership,
            EcShardReference source,
            EcShardReference target) {
        return readVerified(operationId, membership, source)
                .flatMap(snapshot -> {
                    if (source.location().equals(target.location())) {
                        metrics.unchanged();
                        return Mono.just(ack(operationId, membership, target));
                    }
                    return stageMoved(operationId, membership, target, snapshot.bytes())
                            .doOnNext(ignored -> metrics.movedCopy());
                });
    }

    private Mono<ShardSnapshot> readVerified(
            String operationId,
            MembershipSnapshot membership,
            EcShardReference source) {
        if (source.location().equals(coordinator)) {
            return Mono.fromCallable(() -> new ShardSnapshot(source, readLocal(source)))
                    .subscribeOn(Schedulers.boundedElastic());
        }
        ClusterMember member = membership.member(source.location());
        TransferRequest request = transferRequest(
                operationId + "-read-" + source.shardIndex(), source, coordinator,
                membership);
        InMemorySink sink = new InMemorySink(request, coordinator);
        return Mono.fromCompletionStage(replicaReads.fetch(member, request, sink))
                .then(Mono.fromCallable(() -> new ShardSnapshot(source, sink.bytes())));
    }

    private Mono<ReplicaAcknowledgement> stageMoved(
            String operationId,
            MembershipSnapshot membership,
            EcShardReference target,
            byte[] bytes) {
        if (target.location().equals(coordinator)) {
            return Mono.fromCallable(() -> {
                        try (LocalArtifactPort.IncomingSink sink = localArtifacts.beginIncoming(
                                operationId, target.artifactId())) {
                            for (int offset = 0; offset < bytes.length; offset += FRAME_BYTES) {
                                int count = Math.min(FRAME_BYTES, bytes.length - offset);
                                sink.accept(ByteBuffer.wrap(bytes, offset, count));
                            }
                            LocalArtifactPort.IncomingArtifact incoming = sink.publish();
                            PreparedArtifact artifact = incoming.artifact();
                            if (!artifact.localNode().equals(target.location())
                                    || artifact.length() != target.storedLength()
                                    || !artifact.sha256().equals(target.sha256())) {
                                throw new TransferException(TransferError.CHECKSUM_MISMATCH,
                                        "local moved shard differs from target obligation");
                            }
                            return ack(operationId, membership, target);
                        }
                    })
                    .subscribeOn(Schedulers.boundedElastic());
        }
        ClusterMember member = membership.member(target.location());
        TransferRequest request = transferRequest(
                operationId, target, target.location(), membership);
        ByteArraySource source = new ByteArraySource(bytes);
        CompletionStage<TransferResult> transfer;
        try {
            transfer = replicaTransfers.stage(member, request, source);
        } catch (Throwable failure) {
            source.closeQuietly();
            return Mono.error(failure);
        }
        return Mono.fromCompletionStage(transfer)
                .flatMap(result -> validResult(request, result)
                        ? Mono.just(ack(operationId, membership, target))
                        : Mono.error(new TransferException(TransferError.CHECKSUM_MISMATCH,
                                "remote moved shard acknowledgement is invalid")))
                .doFinally(ignored -> source.closeQuietly());
    }

    private byte[] readLocal(EcShardReference source) throws IOException {
        byte[] bytes = new byte[Math.toIntExact(source.storedLength())];
        int offset = 0;
        try (LocalArtifactPort.Source published = localArtifacts.openPublished(
                source.artifactId())) {
            while (offset < bytes.length) {
                ByteBuffer target = ByteBuffer.wrap(bytes, offset, bytes.length - offset);
                int count = published.read(target);
                if (count < 0) break;
                offset += count;
            }
        }
        if (offset != bytes.length || !sha256(bytes).equals(source.sha256())) {
            throw new IOException("local rebalance source failed committed integrity");
        }
        return bytes;
    }

    private Mono<ObjectReferenceGeneration> current(EcRebalanceRequest request) {
        return controlPlane.objectReference(
                request.observed().bucket(), request.observed().objectKey());
    }

    private static void validateRequest(
            EcRebalanceRequest request,
            ObjectReferenceGeneration current,
            MembershipSnapshot membership) {
        if (request.operationId().equals(current.operationId())) {
            throw new ControlPlaneException(ControlPlaneException.Code.INVALID_ACKNOWLEDGEMENT,
                    "rebalance operation must differ from current publication");
        }
        if (!current.topologyEpoch().equals(membership.topologyEpoch())) {
            throw new ControlPlaneException(ControlPlaneException.Code.STALE_TOPOLOGY_EPOCH,
                    "topology epoch changed before rebalance");
        }
        if (!current.policyEpoch().equals(membership.policyEpoch())) {
            throw new ControlPlaneException(ControlPlaneException.Code.STALE_POLICY_EPOCH,
                    "policy epoch changed before rebalance");
        }
        if (current.fixedEc42()) {
            validateFixedEc42(current, request.targetShards(), membership);
            return;
        }
        if (current.storageLayout() != ClusterStorageLayout.EC_PARAMETERIZED
                || !current.ecGeometry().equals(ClusterEcGeometry.of(3, 4))) {
            throw new ControlPlaneException(ControlPlaneException.Code.UNSUPPORTED_EC_GEOMETRY,
                    "bounded parameterized rebalance accepts only EC 3+4");
        }
        if (!membership.voterIdentities().equals(Set.copyOf(current.replicas()))
                || !exactParameterizedEc34Transition(current, request.targetShards())) {
            throw new ControlPlaneException(ControlPlaneException.Code.INVALID_ACKNOWLEDGEMENT,
                    "parameterized rebalance requires the exact A/B shard-0/shard-1 swap");
        }
    }

    private static void validateFixedEc42(
            ObjectReferenceGeneration current,
            List<EcShardReference> targets,
            MembershipSnapshot membership) {
        if (current.ecShards().size() != EcShardReference.TOTAL_SHARDS
                || targets.size() != EcShardReference.TOTAL_SHARDS) {
            throw new ControlPlaneException(ControlPlaneException.Code.INVALID_ACKNOWLEDGEMENT,
                    "fixed rebalance requires one complete EC 4+2 stripe");
        }
        Map<Integer, EcShardReference> sources = new HashMap<>();
        current.ecShards().forEach(source -> sources.put(source.shardIndex(), source));
        Set<String> artifacts = new HashSet<>();
        Map<NodeIdentity, Integer> perNode = new HashMap<>();
        int moved = 0;
        for (EcShardReference target : targets) {
            EcShardReference source = sources.get(target.shardIndex());
            if (source == null || !sameIdentityExceptLocation(source, target)
                    || !artifacts.add(target.artifactId())
                    || !membership.voterIdentities().contains(target.location())) {
                throw new ControlPlaneException(ControlPlaneException.Code.INVALID_ACKNOWLEDGEMENT,
                        "rebalance target differs from its committed shard identity");
            }
            perNode.merge(target.location(), 1, Integer::sum);
            if (!source.location().equals(target.location())) moved++;
        }
        if (moved != 2 || perNode.size() != 3
                || perNode.values().stream().anyMatch(count -> count != 2)) {
            throw new ControlPlaneException(ControlPlaneException.Code.INVALID_ACKNOWLEDGEMENT,
                    "bounded fixed rebalance requires two moved shards and two per domain");
        }
    }

    /** Exact representative EC 3+4 source and shard-0/shard-1 A/B target boundary. */
    public static boolean exactParameterizedEc34Transition(
            ObjectReferenceGeneration observed,
            List<EcShardReference> targets) {
        if (observed == null
                || observed.storageLayout() != ClusterStorageLayout.EC_PARAMETERIZED
                || !observed.ecGeometry().equals(ClusterEcGeometry.of(3, 4))
                || observed.ecShards().size() != 7 || targets.size() != 7
                || observed.replicas().size() != 3) {
            return false;
        }
        List<NodeIdentity> voters = observed.replicas().stream().sorted().toList();
        Map<Integer, EcShardReference> sources = new HashMap<>();
        observed.ecShards().forEach(source -> sources.put(source.shardIndex(), source));
        Set<String> artifacts = new HashSet<>();
        for (int index = 0; index < 7; index++) {
            EcShardReference source = sources.get(index);
            EcShardReference target = targets.get(index);
            NodeIdentity expectedSource = voters.get(index % 3);
            NodeIdentity expectedTarget = switch (index) {
                case 0 -> voters.get(1);
                case 1 -> voters.get(0);
                default -> expectedSource;
            };
            if (source == null || source.shardIndex() != index
                    || !source.location().equals(expectedSource)
                    || target.shardIndex() != index
                    || !target.location().equals(expectedTarget)
                    || !sameIdentityExceptLocation(source, target)
                    || !artifacts.add(target.artifactId())) {
                return false;
            }
        }
        return true;
    }

    public static boolean sameIdentityExceptLocation(
            EcShardReference source,
            EcShardReference target) {
        return source.stripeIndex() == target.stripeIndex()
                && source.shardIndex() == target.shardIndex()
                && source.dataShards() == target.dataShards()
                && source.parityShards() == target.parityShards()
                && source.parity() == target.parity()
                && source.stripeLogicalLength() == target.stripeLogicalLength()
                && source.logicalDataLength() == target.logicalDataLength()
                && source.artifactId().equals(target.artifactId())
                && source.storedLength() == target.storedLength()
                && source.sha256().equals(target.sha256());
    }

    private static boolean isCommittedReplay(
            ObjectReferenceGeneration current,
            EcRebalanceRequest request) {
        boolean exactTransition = request.observed().fixedEc42()
                || exactParameterizedEc34Transition(
                        request.observed(), request.targetShards());
        return exactTransition
                && current.generation() == request.observed().generation() + 1
                && current.operationId().equals(request.operationId())
                && current.length() == request.observed().length()
                && current.sha256().equals(request.observed().sha256())
                && current.topologyEpoch().equals(request.observed().topologyEpoch())
                && current.policyEpoch().equals(request.observed().policyEpoch())
                && current.metadata().equals(request.observed().metadata())
                && current.ecShards().equals(request.targetShards());
    }

    private <T> Mono<T> stale(String message) {
        return Mono.error(new ControlPlaneException(
                ControlPlaneException.Code.STALE_GENERATION, message));
    }

    private void recordFailure(Throwable failure) {
        metrics.failure();
        if (failure instanceof ControlPlaneException exception
                && (exception.code() == ControlPlaneException.Code.STALE_GENERATION
                || exception.code() == ControlPlaneException.Code.STALE_TOPOLOGY_EPOCH
                || exception.code() == ControlPlaneException.Code.STALE_POLICY_EPOCH)) {
            metrics.fenced();
        }
    }

    private TransferRequest transferRequest(
            String operationId,
            EcShardReference shard,
            NodeIdentity target,
            MembershipSnapshot membership) {
        return new TransferRequest(operationId, shard.artifactId(), target,
                shard.storedLength(), HexFormat.of().parseHex(shard.sha256()),
                membership.topologyEpoch(), membership.policyEpoch(), transferDeadline);
    }

    private static ReplicaAcknowledgement ack(
            String operationId,
            MembershipSnapshot membership,
            EcShardReference target) {
        return new ReplicaAcknowledgement(operationId, target.artifactId(), target.location(),
                target.storedLength(), target.sha256(), membership.topologyEpoch(),
                membership.policyEpoch(), true);
    }

    private static boolean validResult(TransferRequest request, TransferResult result) {
        return result != null
                && request.operationId().equals(result.operationId())
                && request.artifactId().equals(result.artifactId())
                && request.targetNode().equals(result.node())
                && request.expectedLength() == result.durableLength()
                && MessageDigest.isEqual(request.expectedSha256(), result.durableSha256())
                && request.topologyEpoch().equals(result.topologyEpoch())
                && request.policyEpoch().equals(result.policyEpoch());
    }

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }

    public record PreparedRebalance(
            EcRebalanceRequest request,
            ObjectReferenceGeneration observed,
            MembershipSnapshot membership,
            EcRebalanceProposal proposal) {
        public PreparedRebalance {
            Objects.requireNonNull(request, "request");
            Objects.requireNonNull(observed, "observed");
            Objects.requireNonNull(membership, "membership");
            Objects.requireNonNull(proposal, "proposal");
        }
    }

    private record ShardSnapshot(EcShardReference reference, byte[] bytes) {
        private ShardSnapshot {
            Objects.requireNonNull(reference, "reference");
            bytes = Arrays.copyOf(bytes, bytes.length);
        }
        @Override public byte[] bytes() { return Arrays.copyOf(bytes, bytes.length); }
    }

    private static final class ByteArraySource implements LocalArtifactPort.Source {
        private final byte[] bytes;
        private int offset;
        private boolean closed;

        private ByteArraySource(byte[] bytes) { this.bytes = Arrays.copyOf(bytes, bytes.length); }
        @Override public int read(ByteBuffer target) throws IOException {
            if (closed) throw new IOException("rebalance source is closed");
            if (offset >= bytes.length) return -1;
            int count = Math.min(target.remaining(), bytes.length - offset);
            target.put(bytes, offset, count);
            offset += count;
            return count;
        }
        @Override public long length() { return bytes.length; }
        @Override public void close() { closed = true; }
        private void closeQuietly() { closed = true; }
    }

    private static final class InMemorySink implements LocalArtifactPort.RepairSink {
        private final TransferRequest request;
        private final NodeIdentity localNode;
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private long nextOffset;

        private InMemorySink(TransferRequest request, NodeIdentity localNode) {
            this.request = request;
            this.localNode = localNode;
        }
        @Override public void accept(long offset, ByteBuffer source) throws IOException {
            if (offset != nextOffset) throw new IOException("non-contiguous rebalance frame");
            int count = source.remaining();
            if (nextOffset + count > request.expectedLength()) {
                throw new IOException("rebalance source exceeds committed length");
            }
            byte[] frame = new byte[count];
            source.get(frame);
            bytes.write(frame);
            nextOffset += count;
        }
        @Override public TransferResult verify() throws IOException {
            byte[] value = bytes();
            if (value.length != request.expectedLength()
                    || !MessageDigest.isEqual(request.expectedSha256(),
                            HexFormat.of().parseHex(sha256(value)))) {
                throw new IOException("rebalance source failed committed integrity");
            }
            return new TransferResult(request.operationId(), request.artifactId(), localNode,
                    value.length, request.expectedSha256(), request.topologyEpoch(),
                    request.policyEpoch(), false);
        }
        private byte[] bytes() { return bytes.toByteArray(); }
        @Override public TransferResult publishVerified() throws IOException { return verify(); }
        @Override public void abort() { bytes.reset(); nextOffset = 0; }
        @Override public void close() { }
    }
}
