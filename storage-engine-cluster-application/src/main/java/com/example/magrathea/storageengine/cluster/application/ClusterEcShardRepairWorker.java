package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

/** Executes one fenced geometry-bound EC shard-repair claim outside consensus payload state. */
public final class ClusterEcShardRepairWorker {
    private final NodeIdentity localNode;
    private final String processSession;
    private final ClusterControlPlanePort controlPlane;
    private final LocalArtifactPort localArtifacts;
    private final ReplicaReadPort replicaReads;
    private final ClusterEcShardReconstructionPort reconstruction;
    private final Duration readDeadline;
    private final RepairExecutionGate executionGate;
    private final ClusterEcShardHealingMetrics metrics;
    private final Clock clock;

    public ClusterEcShardRepairWorker(
            NodeIdentity localNode, String processSession,
            ClusterControlPlanePort controlPlane, LocalArtifactPort localArtifacts,
            ReplicaReadPort replicaReads, ClusterEcShardReconstructionPort reconstruction,
            Duration readDeadline, RepairExecutionGate executionGate,
            ClusterEcShardHealingMetrics metrics, Clock clock) {
        this.localNode = Objects.requireNonNull(localNode, "localNode");
        this.processSession = requireText(processSession, "process session");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        this.localArtifacts = Objects.requireNonNull(localArtifacts, "localArtifacts");
        this.replicaReads = Objects.requireNonNull(replicaReads, "replicaReads");
        this.reconstruction = Objects.requireNonNull(reconstruction, "reconstruction");
        this.readDeadline = positive(readDeadline, "read deadline");
        this.executionGate = Objects.requireNonNull(executionGate, "executionGate");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    public Mono<RepairJob> claimAndRepair(RepairJobId jobId) {
        return claimAndRepair(jobId, Schedulers.boundedElastic());
    }

    public Mono<RepairJob> claimAndRepair(
            RepairJobId jobId, Scheduler maintenanceScheduler) {
        Objects.requireNonNull(maintenanceScheduler, "maintenanceScheduler");
        return controlPlane.repairJob(jobId).flatMap(job -> {
            RepairSpecification spec = job.specification();
            if (EcShardRepairIdentity.parse(spec.artifactId()).isEmpty()
                    || !spec.target().equals(localNode) || terminal(job.state())) return Mono.just(job);
            return exactCurrent(spec).flatMap(current -> {
                Instant now = clock.instant();
                NodeIdentity hint = current.reference().ecShards().stream()
                        .filter(shard -> !shard.location().equals(localNode))
                        .map(EcShardReference::location).findFirst().orElse(null);
                RepairCommands.Claim claim = new RepairCommands.Claim(commandId("claim"), jobId,
                        localNode, processSession, now,
                        now.plus(spec.retryPolicy().maximumClaimDuration()), hint);
                return executionGate.await(RepairExecutionGate.Checkpoint.BEFORE_CLAIM_PROPOSED,
                                new RepairExecutionGate.Observation(jobId, job.claimGeneration(), 0))
                        .then(controlPlane.claimRepair(claim)).flatMap(result -> {
                            if (!result.accepted() || result.state() != RepairState.CLAIMED) {
                                return controlPlane.repairJob(jobId);
                            }
                            metrics.claim();
                            return executionGate.await(
                                            RepairExecutionGate.Checkpoint.CLAIM_COMMITTED_BEFORE_TRANSFER,
                                            new RepairExecutionGate.Observation(
                                                    jobId, result.claimGeneration(), 0))
                                    .then(controlPlane.repairJob(jobId))
                                    .flatMap(claimedJob -> executeClaim(
                                            claimedJob, maintenanceScheduler));
                        });
            });
        });
    }

    private Mono<RepairJob> executeClaim(
            RepairJob job, Scheduler maintenanceScheduler) {
        RepairSpecification spec = job.specification();
        return exactCurrent(spec).flatMap(current -> probe(
                current.target(), maintenanceScheduler).flatMap(probe -> {
                    if (probe.exact()) return succeed(job, "exact durable EC shard already valid");
                    return collectSurvivors(
                            job, current, 0, new ArrayList<>(), maintenanceScheduler)
                            .flatMap(survivors -> reconstruction.reconstruct(
                                            current.reference(), current.target(), survivors)
                                    .doOnNext(ignored -> metrics.reconstruction()))
                            .flatMap(bytes -> replace(
                                    job, current, bytes, maintenanceScheduler));
                }))
                .onErrorResume(StaleEcReference.class,
                        ignored -> obsolete(job, "bound EC shard reference changed"))
                .onErrorResume(InsufficientSurvivors.class,
                        failure -> block(job, "fewer than " + failure.required()
                                + " committed checksum-valid survivors"))
                .onErrorResume(failure -> retry(job, compactReason(failure)))
                .then(controlPlane.repairJob(spec.jobId()));
    }

    private Mono<List<ClusterEcShardReconstructionPort.Survivor>> collectSurvivors(
            RepairJob job,
            CurrentShard current,
            int index,
            List<ClusterEcShardReconstructionPort.Survivor> accepted,
            Scheduler maintenanceScheduler) {
        int required = current.reference().ecGeometry().dataShards();
        if (accepted.size() == required) return Mono.just(List.copyOf(accepted));
        List<EcShardReference> candidates = current.reference().ecShards().stream()
                .filter(shard -> shard.stripeIndex() == current.target().stripeIndex())
                .filter(shard -> shard.shardIndex() != current.target().shardIndex())
                .sorted().toList();
        if (index >= candidates.size()) return Mono.error(new InsufficientSurvivors(required));
        EcShardReference candidate = candidates.get(index);
        return readSurvivor(
                job, current.reference(), candidate, maintenanceScheduler)
                .doOnNext(ignored -> metrics.survivorRead())
                .map(bytes -> new ClusterEcShardReconstructionPort.Survivor(candidate, bytes))
                .doOnNext(accepted::add)
                .onErrorResume(StaleEcReference.class, Mono::error)
                .onErrorResume(failure -> Mono.empty())
                .then(Mono.defer(() -> collectSurvivors(
                        job, current, index + 1, accepted, maintenanceScheduler)));
    }

    private Mono<byte[]> readSurvivor(
            RepairJob job,
            ObjectReferenceGeneration reference,
            EcShardReference shard,
            Scheduler maintenanceScheduler) {
        if (shard.location().equals(localNode)) {
            return Mono.fromCallable(() -> readLocal(shard))
                    .subscribeOn(maintenanceScheduler);
        }
        return controlPlane.membership().flatMap(membership -> {
            ClusterMember source = membership.member(shard.location());
            TransferRequest request = transferRequest(reference, shard, "survivor");
            InMemoryRepairSink sink = new InMemoryRepairSink(request, localNode,
                    executionGate, new RepairExecutionGate.Observation(
                            job.jobId(), job.claimGeneration(), 0));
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
            throw new IOException("local survivor failed exact length or SHA-256 validation");
        }
        return bytes;
    }

    private Mono<RepairCommandResult> replace(
            RepairJob job,
            CurrentShard current,
            byte[] bytes,
            Scheduler maintenanceScheduler) {
        if (bytes.length != current.target().storedLength()
                || !sha256(bytes).equals(current.target().sha256())) {
            return Mono.error(new IOException("reconstructed shard failed committed checksum"));
        }
        RepairSpecification spec = job.specification();
        TransferRequest request = transferRequest(current.reference(), current.target(), "replacement");
        LocalArtifactPort.RepairToken token = new LocalArtifactPort.RepairToken(
                job.jobId(), job.claimGeneration());
        return exactCurrent(spec).then(Mono.usingWhen(
                Mono.fromCallable(() -> localArtifacts.beginRepair(request, token))
                        .subscribeOn(maintenanceScheduler),
                sink -> Mono.fromCallable(() -> {
                            for (int offset = 0; offset < bytes.length; offset += 65_536) {
                                int count = Math.min(65_536, bytes.length - offset);
                                sink.accept(offset, ByteBuffer.wrap(bytes, offset, count));
                            }
                            return sink.verify();
                        }).subscribeOn(maintenanceScheduler)
                        .flatMap(staged -> executionGate.await(
                                        RepairExecutionGate.Checkpoint.PAYLOAD_BYTES_STAGED,
                                        new RepairExecutionGate.Observation(
                                                job.jobId(), job.claimGeneration(), staged.durableLength()))
                                .then(exactCurrent(spec))
                                .then(executionGate.await(
                                        RepairExecutionGate.Checkpoint.BEFORE_TARGET_PUBLICATION,
                                        new RepairExecutionGate.Observation(
                                                job.jobId(), job.claimGeneration(), staged.durableLength())))
                                .then(Mono.fromCallable(sink::publishVerified)
                                        .subscribeOn(maintenanceScheduler))
                                .doOnNext(ignored -> metrics.replacement())
                                .flatMap(published -> executionGate.await(
                                                RepairExecutionGate.Checkpoint.TARGET_DURABLY_PUBLISHED_BEFORE_COMPLETION,
                                                new RepairExecutionGate.Observation(
                                                        job.jobId(), job.claimGeneration(),
                                                        published.durableLength()))
                                        .then(exactCurrent(spec)).then(succeed(job,
                                                "verified EC shard replacement published")))),
                sink -> Mono.fromRunnable(() -> close(sink))
                        .subscribeOn(maintenanceScheduler),
                (sink, failure) -> Mono.fromRunnable(() -> abortAndClose(sink))
                        .subscribeOn(maintenanceScheduler),
                sink -> Mono.fromRunnable(() -> abortAndClose(sink))
                        .subscribeOn(maintenanceScheduler)));
    }

    private Mono<CurrentShard> exactCurrent(RepairSpecification spec) {
        EcShardRepairIdentity identity = EcShardRepairIdentity.parse(spec.artifactId())
                .orElseThrow(() -> new IllegalArgumentException("EC shard repair identity required"));
        return controlPlane.objectReference(spec.bucket(), spec.objectKey()).flatMap(reference -> {
            if (reference.generation() != spec.referenceGeneration()
                    || !reference.topologyEpoch().equals(spec.topologyEpoch())
                    || !reference.policyEpoch().equals(spec.policyEpoch())
                    || !reference.erasureCoded()) return Mono.error(new StaleEcReference());
            EcShardReference target = reference.ecShards().stream().filter(shard ->
                            shard.geometry().equals(identity.geometry())
                                    && shard.stripeIndex() == identity.stripeIndex()
                                    && shard.shardIndex() == identity.shardIndex()
                                    && shard.artifactId().equals(identity.artifactId())
                                    && shard.location().equals(spec.target())
                                    && shard.storedLength() == spec.length()
                                    && shard.sha256().equals(spec.sha256()))
                    .findFirst().orElse(null);
            return target == null ? Mono.error(new StaleEcReference())
                    : Mono.just(new CurrentShard(reference, target));
        }).switchIfEmpty(Mono.error(new StaleEcReference()));
    }

    private Mono<LocalArtifactPort.ArtifactProbe> probe(
            EcShardReference target,
            Scheduler maintenanceScheduler) {
        return Mono.fromCallable(() -> localArtifacts.probePublished(
                        target.artifactId(), target.storedLength(), target.sha256()))
                .subscribeOn(maintenanceScheduler);
    }

    private Mono<RepairCommandResult> succeed(RepairJob job, String reason) {
        return controlPlane.succeedRepair(new RepairCommands.Succeed(commandId("succeed"),
                        job.jobId(), job.claimGeneration(), localNode, processSession,
                        clock.instant(), job.specification().length(),
                        job.specification().sha256(), reason))
                .doOnNext(result -> { if (result.accepted()) metrics.succeeded(); })
                .flatMap(result -> executionGate.await(
                                RepairExecutionGate.Checkpoint
                                        .COMPLETION_COMMITTED_BEFORE_ACKNOWLEDGEMENT,
                                new RepairExecutionGate.Observation(
                                        job.jobId(), job.claimGeneration(),
                                        job.specification().length()))
                        .thenReturn(result));
    }

    private Mono<RepairCommandResult> retry(RepairJob job, String reason) {
        return controlPlane.retryRepair(new RepairCommands.Retry(commandId("retry"), job.jobId(),
                        job.claimGeneration(), localNode, processSession, clock.instant(), reason))
                .doOnNext(result -> { if (result.accepted()) metrics.retry(); });
    }

    private Mono<RepairCommandResult> block(RepairJob job, String reason) {
        return controlPlane.blockRepair(new RepairCommands.Block(commandId("block"), job.jobId(),
                        job.claimGeneration(), localNode, processSession, clock.instant(), reason))
                .doOnNext(result -> { if (result.accepted()) metrics.blocked(); });
    }

    private Mono<RepairCommandResult> obsolete(RepairJob job, String reason) {
        return controlPlane.obsoleteRepair(new RepairCommands.Obsolete(commandId("obsolete"),
                        job.jobId(), job.claimGeneration(), localNode, processSession,
                        clock.instant(), reason))
                .doOnNext(result -> { if (result.accepted()) metrics.obsolete(); });
    }

    private TransferRequest transferRequest(
            ObjectReferenceGeneration reference, EcShardReference shard, String purpose) {
        return new TransferRequest(commandId(purpose), shard.artifactId(), localNode,
                shard.storedLength(), HexFormat.of().parseHex(shard.sha256()),
                reference.topologyEpoch(), reference.policyEpoch(), readDeadline);
    }

    private static boolean terminal(RepairState state) {
        return state == RepairState.SUCCEEDED || state == RepairState.BLOCKED
                || state == RepairState.OBSOLETE;
    }

    private static String commandId(String action) {
        return "ec-shard-repair-" + action + '-' + UUID.randomUUID();
    }

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }

    private static String compactReason(Throwable failure) {
        Throwable current = failure;
        while (current.getCause() != null) current = current.getCause();
        String message = current.getMessage();
        return current.getClass().getSimpleName() + (message == null ? "" : ": " + message);
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(name + " is required");
        return value;
    }

    private static Duration positive(Duration value, String name) {
        if (value == null || value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    private static void close(LocalArtifactPort.RepairSink sink) {
        try { sink.close(); } catch (IOException failure) { throw new RuntimeException(failure); }
    }

    private static void abortAndClose(LocalArtifactPort.RepairSink sink) {
        sink.abort();
        close(sink);
    }

    private record CurrentShard(ObjectReferenceGeneration reference, EcShardReference target) { }
    private static final class StaleEcReference extends IllegalStateException { }
    private static final class InsufficientSurvivors extends IllegalStateException {
        private final int required;
        private InsufficientSurvivors(int required) { this.required = required; }
        private int required() { return required; }
    }

    private static final class InMemoryRepairSink implements LocalArtifactPort.RepairSink {
        private final TransferRequest request;
        private final NodeIdentity localNode;
        private final RepairExecutionGate executionGate;
        private final RepairExecutionGate.Observation observation;
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private long nextOffset;

        private InMemoryRepairSink(
                TransferRequest request, NodeIdentity localNode,
                RepairExecutionGate executionGate,
                RepairExecutionGate.Observation observation) {
            this.request = request;
            this.localNode = localNode;
            this.executionGate = executionGate;
            this.observation = observation;
        }

        @Override public void accept(long offset, ByteBuffer source) throws IOException {
            if (offset != nextOffset) throw new IOException("non-contiguous survivor frame");
            if (nextOffset == 0) {
                executionGate.awaitSynchronously(
                        RepairExecutionGate.Checkpoint
                                .SURVIVOR_BYTES_ACCEPTED_DURING_TRANSFER,
                        observation);
            }
            int count = source.remaining();
            if (nextOffset + count > request.expectedLength()) {
                throw new IOException("survivor exceeds committed length");
            }
            byte[] frame = new byte[count];
            source.get(frame);
            bytes.write(frame);
            nextOffset += count;
        }

        @Override public TransferResult verify() throws IOException {
            byte[] value = bytes();
            if (value.length != request.expectedLength()
                    || !Arrays.equals(HexFormat.of().parseHex(sha256(value)), request.expectedSha256())) {
                throw new IOException("remote survivor failed exact length or SHA-256 validation");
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
