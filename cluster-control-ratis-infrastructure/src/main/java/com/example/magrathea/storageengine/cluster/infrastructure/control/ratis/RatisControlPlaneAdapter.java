package com.example.magrathea.storageengine.cluster.infrastructure.control.ratis;

import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.conf.Parameters;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.util.TimeDuration;
import com.example.magrathea.storageengine.cluster.application.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/** Leader-mediated Ratis adapter. Every blocking client operation runs on a pre-warmed finite pool. */
public final class RatisControlPlaneAdapter implements ClusterControlPlanePort {
    private static final int CLIENT_IO_THREADS = 12;
    private static final Scheduler RATIS_CLIENT_SCHEDULER = createPrewarmedClientScheduler();

    private static Scheduler createPrewarmedClientScheduler() {
        ThreadPoolExecutor executor = new ThreadPoolExecutor(
                CLIENT_IO_THREADS,
                CLIENT_IO_THREADS,
                0L,
                TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(),
                runnable -> {
                    Thread thread = Thread.ofPlatform().daemon().unstarted(runnable);
                    thread.setName("ratis-control-client-io");
                    return thread;
                });
        executor.prestartAllCoreThreads();
        return Schedulers.fromExecutorService(executor, "ratis-control-client-io");
    }

    private final RaftGroup group;
    private final RaftProperties properties;
    private final Parameters parameters;
    private final Object clientMonitor = new Object();
    private RaftClient sharedClient;
    private volatile boolean closed;

    RatisControlPlaneAdapter(RaftGroup group, RaftProperties properties, Parameters parameters) {
        this.group = group; this.properties = properties; this.parameters = parameters;
    }

    private RaftClient acquireClient() {
        synchronized (clientMonitor) {
            if (closed || sharedClient == null) {
                return RaftClient.newBuilder()
                        .setRaftGroup(group)
                        .setProperties(properties)
                        .setParameters(parameters)
                        .setRetryPolicy(RetryPolicies.retryUpToMaximumCountWithFixedSleep(30, TimeDuration.valueOf(100, TimeUnit.MILLISECONDS)))
                        .build();
            }
            return sharedClient;
        }
    }

    private void cacheOrCloseClient(RaftClient candidate, boolean healthy) {
        RaftClient toClose = null;
        synchronized (clientMonitor) {
            if (!healthy || closed) {
                if (sharedClient == candidate) {
                    sharedClient = null;
                }
                toClose = candidate;
            } else if (sharedClient == null) {
                sharedClient = candidate;
            } else if (sharedClient != candidate) {
                toClose = candidate;
            }
        }
        if (toClose != null) {
            try {
                toClose.close();
            } catch (IOException ignored) {
                // Best-effort teardown of evicted or temporary RaftClient.
            }
        }
    }

    void closeSharedClient() {
        RaftClient closing;
        synchronized (clientMonitor) {
            closed = true;
            closing = sharedClient;
            sharedClient = null;
        }
        if (closing != null) {
            try {
                closing.close();
            } catch (IOException ignored) {
                // Best-effort shutdown.
            }
        }
    }

    void reopenSharedClientPool() {
        synchronized (clientMonitor) {
            closed = false;
        }
    }

    @Override public Mono<MembershipSnapshot> membership() {
        return query(ControlPlaneCodec.queryMembership()).map(this::membershipResult);
    }
    @Override public Mono<BucketNamespace> createBucket(String bucket) {
        return write(ControlPlaneCodec.createBucket(bucket)).map(this::bucketResult);
    }
    @Override public Mono<BucketNamespace> saveBucket(String bucket, String configJson) {
        return write(ControlPlaneCodec.saveBucket(bucket, configJson)).map(this::bucketResult);
    }
    @Override public Mono<BucketNamespace> deleteBucket(String bucket) {
        return write(ControlPlaneCodec.deleteBucket(bucket)).map(this::bucketResult);
    }
    @Override public Mono<BucketNamespace> bucket(String bucket) {
        return query(ControlPlaneCodec.queryBucket(bucket)).map(this::bucketResult);
    }
    @Override public Flux<BucketNamespace> buckets() {
        return query(ControlPlaneCodec.queryBuckets()).flatMapMany(result ->
                Flux.fromIterable(ControlPlaneCodec.decodeBuckets(success(result, "L"))));
    }
    @Override public Mono<ObjectReferenceGeneration> compareAndPublish(PublicationProposal proposal) {
        return Mono.defer(() -> write(ControlPlaneCodec.publish(proposal)).map(this::referenceResult));
    }
    @Override public Mono<ClusterVersionedPublishResult> compareAndPublishVersioned(
            PublicationProposal proposal,
            ClusterWritePrecondition precondition,
            boolean bucketVersioningEnabled,
            String assignedVersionId) {
        return Mono.defer(() -> write(ControlPlaneCodec.publishVersioned(
                        proposal, precondition, bucketVersioningEnabled, assignedVersionId))
                .map(result -> ControlPlaneCodec.decodeVersionedPublishResult(
                        success(result, "VR"))));
    }
    @Override public Mono<ObjectReferenceGeneration> updateObjectMetadata(
            String bucket,
            String objectKey,
            long expectedGeneration,
            String operationId,
            ClusterObjectMetadata metadata) {
        return Mono.defer(() -> write(ControlPlaneCodec.updateObjectMetadata(
                        bucket, objectKey, expectedGeneration, operationId, metadata))
                .map(this::referenceResult));
    }
    @Override public Mono<ObjectReferenceGeneration> renameObject(
            String bucket,
            String oldKey,
            String newKey,
            String operationId,
            Instant renamedAt) {
        return Mono.defer(() -> write(ControlPlaneCodec.renameObject(
                        bucket, oldKey, newKey, operationId, renamedAt))
                .map(this::referenceResult));
    }
    @Override public Mono<ClusterDeleteVersionResult> createDeleteMarker(
            String bucket,
            String objectKey,
            String versionId,
            boolean bucketVersioningEnabled,
            Instant deletedAt) {
        return Mono.defer(() -> write(ControlPlaneCodec.createDeleteMarker(
                        bucket, objectKey, versionId, bucketVersioningEnabled, deletedAt))
                .map(result -> ControlPlaneCodec.decodeDeleteVersionResult(
                        success(result, "VD"))));
    }
    @Override public Mono<ClusterDeleteVersionResult> deleteObjectVersion(
            String bucket,
            String objectKey,
            String versionId,
            Instant deletedAt) {
        return Mono.defer(() -> write(ControlPlaneCodec.deleteObjectVersion(
                        bucket, objectKey, versionId, deletedAt))
                .map(result -> ControlPlaneCodec.decodeDeleteVersionResult(
                        success(result, "VD"))));
    }
    @Override public Mono<String> updateObjectVersionTags(
            String bucket,
            String objectKey,
            String versionId,
            Map<String, String> tags) {
        return Mono.defer(() -> write(ControlPlaneCodec.updateObjectVersionTags(
                        bucket, objectKey, versionId, tags))
                .map(result -> success(result, "VT")));
    }
    @Override public Mono<ClusterObjectVersionRecord> latestObjectVersion(
            String bucket, String objectKey) {
        return query(ControlPlaneCodec.queryLatestObjectVersion(bucket, objectKey))
                .map(result -> ControlPlaneCodec.decodeObjectVersionRecord(
                        success(result, "VV")));
    }
    @Override public Mono<ClusterObjectVersionRecord> objectVersion(
            String bucket, String objectKey, String versionId) {
        return query(ControlPlaneCodec.queryObjectVersion(bucket, objectKey, versionId))
                .map(result -> ControlPlaneCodec.decodeObjectVersionRecord(
                        success(result, "VV")));
    }
    @Override public Mono<List<ClusterObjectVersionRecord>> listObjectVersions(
            String bucket, String prefix) {
        return query(ControlPlaneCodec.queryObjectVersions(bucket, prefix))
                .map(result -> ControlPlaneCodec.decodeObjectVersionRecords(
                        success(result, "VL")));
    }
    @Override public Mono<MembershipSnapshot> proposeMembershipChange(
            MembershipChangeProposal proposal) {
        return Mono.defer(() -> write(ControlPlaneCodec.proposeMembershipChange(proposal))
                .map(result -> ControlPlaneCodec.decodeMembershipSnapshot(
                        success(result, "MC"))));
    }
    @Override public Mono<RepairHistoryCompactionResult> compactRepairHistory(
            RepairHistoryCompactionProposal proposal) {
        return Mono.defer(() -> write(ControlPlaneCodec.compactRepairHistory(proposal))
                .map(result -> ControlPlaneCodec.decodeRepairCompactionResult(
                        success(result, "RC"))));
    }
    @Override public Mono<ObjectReferenceGeneration> compareAndPublishEc(EcPublicationProposal proposal) {
        return Mono.defer(() -> write(ControlPlaneCodec.publishEc(proposal)).map(this::referenceResult));
    }
    @Override public Mono<ObjectReferenceGeneration> compareAndRebalanceEc(
            EcRebalanceProposal proposal) {
        return Mono.defer(() -> write(ControlPlaneCodec.rebalanceEc(proposal))
                .map(this::referenceResult));
    }
    @Override public Mono<ObjectReferenceGeneration> objectReference(String bucket, String objectKey) {
        return query(ControlPlaneCodec.queryReference(bucket, objectKey)).map(this::referenceResult);
    }
    @Override public Mono<Long> objectGeneration(String bucket, String objectKey) {
        return query(ControlPlaneCodec.queryObjectGeneration(bucket, objectKey))
                .map(result -> Long.parseLong(success(result, "G")));
    }
    @Override public Mono<ObjectDeletionTombstone> deleteObject(ObjectDeleteProposal proposal) {
        return write(ControlPlaneCodec.deleteObject(proposal))
                .map(result -> ControlPlaneCodec.decodeTombstone(success(result, "D")));
    }
    @Override public Mono<ObjectDeletionTombstone> objectTombstone(String bucket, String objectKey) {
        return query(ControlPlaneCodec.queryTombstone(bucket, objectKey))
                .map(result -> ControlPlaneCodec.decodeTombstone(success(result, "D")));
    }
    @Override public Mono<ClusterMultipartUploadState> saveMultipart(
            MultipartStateProposal proposal) {
        return write(ControlPlaneCodec.saveMultipart(proposal))
                .map(result -> ControlPlaneCodec.decodeMultipart(success(result, "U")));
    }
    @Override public Mono<ClusterMultipartUploadState> multipart(String uploadId) {
        return query(ControlPlaneCodec.queryMultipart(uploadId))
                .map(result -> ControlPlaneCodec.decodeMultipart(success(result, "U")));
    }
    @Override public Flux<ClusterMultipartUploadState> multiparts(String bucketId) {
        return query(ControlPlaneCodec.queryMultiparts(bucketId)).flatMapMany(result ->
                Flux.fromIterable(ControlPlaneCodec.decodeMultiparts(success(result, "V"))));
    }
    @Override public Flux<ClusterMultipartUploadState> multipartUploads() {
        return query(ControlPlaneCodec.queryMultipartUploads()).flatMapMany(result ->
                Flux.fromIterable(ControlPlaneCodec.decodeMultiparts(success(result, "V"))));
    }
    @Override public Mono<MultipartUploadPage> multipartUploadPage(
            MultipartUploadPageQuery query) {
        return query(ControlPlaneCodec.queryMultipartUploadPage(query))
                .map(result -> ControlPlaneCodec.decodeMultipartUploadPage(
                        success(result, "W")));
    }
    @Override public Mono<ClusterMultipartUploadSummary> multipartSummary(String uploadId) {
        return query(ControlPlaneCodec.queryMultipartSummary(uploadId))
                .map(result -> ControlPlaneCodec.decodeMultipartSummary(
                        success(result, "Z")));
    }
    @Override public Mono<MultipartPartPage> multipartPartPage(MultipartPartPageQuery query) {
        return query(ControlPlaneCodec.queryMultipartPartPage(query))
                .map(result -> ControlPlaneCodec.decodeMultipartPartPage(
                        success(result, "Y")));
    }
    @Override public Mono<MultipartExpiryCommandResult> expireMultipart(
            MultipartExpiryCommands.Expire command) {
        return write(ControlPlaneCodec.multipartExpiry(command))
                .map(result -> ControlPlaneCodec.decodeMultipartExpiryResult(
                        success(result, "X")));
    }
    @Override public Mono<MultipartExpiryCommandResult> expireMultipartV2(
            MultipartExpiryCommands.ExpireV2 command) {
        return write(ControlPlaneCodec.multipartExpiryV2(command))
                .map(result -> ControlPlaneCodec.decodeMultipartExpiryResult(
                        success(result, "X")));
    }
    @Override public Mono<MultipartExpiryPolicyCommitResult> commitMultipartExpiryPolicy(
            MultipartExpiryPolicyCommit commit) {
        return write(ControlPlaneCodec.commitMultipartExpiryPolicy(commit))
                .map(result -> ControlPlaneCodec
                        .decodeMultipartExpiryPolicyCommitResult(
                                success(result, "X")));
    }
    @Override public Mono<Optional<MultipartExpiryPolicy>> committedMultipartExpiryPolicy() {
        return query(ControlPlaneCodec.queryMultipartExpiryPolicy())
                .map(result -> ControlPlaneCodec
                        .decodeMultipartExpiryPolicyQuery(success(result, "Q")));
    }
    @Override public Mono<MultipartExpiryCommandResult> multipartExpiry(
            String uploadId) {
        return query(ControlPlaneCodec.queryMultipartExpiry(uploadId))
                .map(result -> ControlPlaneCodec.decodeMultipartExpiryResult(
                        success(result, "X")));
    }
    @Override public Mono<EcCleanupJob> retireEcArtifact(EcCleanupCommands.Retire command) {
        return cleanup(command);
    }
    @Override public Mono<EcCleanupJob> claimEcCleanup(EcCleanupCommands.Claim command) {
        return cleanup(command);
    }
    @Override public Mono<EcCleanupJob> authorizeEcCleanup(
            EcCleanupCommands.AuthorizeDeletion command) { return cleanup(command); }
    @Override public Mono<EcCleanupJob> completeEcCleanup(EcCleanupCommands.Complete command) {
        return cleanup(command);
    }
    @Override public Mono<EcCleanupJob> blockEcCleanup(EcCleanupCommands.Block command) {
        return cleanup(command);
    }
    @Override public Mono<EcCleanupJob> ecCleanupJob(EcArtifactRetirementId jobId) {
        return ecCleanupJob(jobId,
                EcArtifactRetirement.FIXED_REPRESENTATION_VERSION);
    }
    @Override public Mono<EcCleanupJob> ecCleanupJob(
            EcArtifactRetirementId jobId, int representationVersion) {
        return query(ControlPlaneCodec.queryCleanup(jobId, representationVersion))
                .map(result -> ControlPlaneCodec.decodeCleanupJob(success(result, "C")));
    }
    @Override public Flux<EcCleanupJob> ecCleanupJobs(EcCleanupJobQuery filter) {
        return query(ControlPlaneCodec.queryCleanups(filter)).flatMapMany(result ->
                Flux.fromIterable(ControlPlaneCodec.decodeCleanupJobs(success(result, "Y"))));
    }
    @Override public Mono<ReferencePage> currentReferences(ReferencePageQuery pageQuery) {
        return query(ControlPlaneCodec.queryReferences(pageQuery)).map(result ->
                ControlPlaneCodec.decodeReferencePage(success(result, "P")));
    }
    @Override public Mono<MaintenanceCycleCommandResult> acquireMaintenanceCycle(
            MaintenanceCycleCommands.Acquire command) {
        return maintenanceCycle(command);
    }
    @Override public Mono<MaintenanceCycleCommandResult> recoverExpiredMaintenanceCycle(
            MaintenanceCycleCommands.RecoverExpired command) {
        return maintenanceCycle(command);
    }
    @Override public Mono<MaintenanceCycleCommandResult> completeMaintenanceCycle(
            MaintenanceCycleCommands.Complete command) {
        return maintenanceCycle(command);
    }
    @Override public Mono<MaintenanceCycleLease> maintenanceCycleLease(String taskId) {
        return query(ControlPlaneCodec.queryMaintenanceCycle(taskId))
                .map(result -> ControlPlaneCodec.decodeMaintenanceCycleLease(
                        success(result, "I")));
    }
    @Override public Mono<RepairCommandResult> ensureRepair(RepairCommands.Ensure command) { return repair(command); }
    @Override public Mono<RepairCommandResult> claimRepair(RepairCommands.Claim command) { return repair(command); }
    @Override public Mono<RepairCommandResult> renewRepair(RepairCommands.Renew command) { return repair(command); }
    @Override public Mono<RepairCommandResult> retryRepair(RepairCommands.Retry command) { return repair(command); }
    @Override public Mono<RepairCommandResult> blockRepair(RepairCommands.Block command) { return repair(command); }
    @Override public Mono<RepairCommandResult> succeedRepair(RepairCommands.Succeed command) { return repair(command); }
    @Override public Mono<RepairCommandResult> obsoleteRepair(RepairCommands.Obsolete command) { return repair(command); }
    @Override public Mono<RepairCommandResult> reevaluateRepair(RepairCommands.Reevaluate command) { return repair(command); }
    @Override public Mono<RepairJob> repairJob(RepairJobId jobId) {
        return query(ControlPlaneCodec.queryRepair(jobId)).map(result -> ControlPlaneCodec.decodeRepairJob(success(result, "W")));
    }
    @Override public Flux<RepairJob> repairJobs(RepairJobQuery filter) {
        return query(ControlPlaneCodec.queryRepairs(filter)).flatMapMany(result ->
                Flux.fromIterable(ControlPlaneCodec.decodeRepairJobs(success(result, "X"))));
    }

    private Mono<MaintenanceCycleCommandResult> maintenanceCycle(
            MaintenanceCycleCommands.Command command) {
        return write(ControlPlaneCodec.maintenanceCycle(command))
                .map(result -> ControlPlaneCodec.decodeMaintenanceCycleResult(
                        success(result, "H")));
    }
    private Mono<EcCleanupJob> cleanup(EcCleanupCommands.Command command) {
        return write(ControlPlaneCodec.cleanup(command))
                .map(result -> ControlPlaneCodec.decodeCleanupJob(success(result, "C")));
    }
    private Mono<RepairCommandResult> repair(RepairCommands.Command command) {
        return write(ControlPlaneCodec.repair(command)).map(result -> ControlPlaneCodec.decodeRepairResult(success(result, "J")));
    }
    private Mono<String> write(byte[] command) { return invoke(command, false); }
    private Mono<String> query(byte[] command) { return invoke(command, true); }

    private Mono<String> invoke(byte[] command, boolean readOnly) {
        return Mono.fromCallable(() -> {
            RaftClient client = acquireClient();
            boolean healthy = false;
            try {
                RaftClientReply reply = readOnly
                        ? client.io().sendReadOnly(Message.valueOf(org.apache.ratis.thirdparty.com.google.protobuf.ByteString.copyFrom(command)))
                        : client.io().send(Message.valueOf(org.apache.ratis.thirdparty.com.google.protobuf.ByteString.copyFrom(command)));
                if (!reply.isSuccess()) throw new IOException(String.valueOf(reply.getException()));
                healthy = true;
                return reply.getMessage().getContent().toStringUtf8();
            } catch (IOException | RuntimeException failure) {
                if (failure instanceof ControlPlaneException exception) throw exception;
                throw new ControlPlaneException(ControlPlaneException.Code.QUORUM_UNAVAILABLE,
                        "Ratis leader/quorum operation failed", failure);
            } finally {
                cacheOrCloseClient(client, healthy);
            }
        }).subscribeOn(RATIS_CLIENT_SCHEDULER);
    }

    private BucketNamespace bucketResult(String result) { String payload = success(result, "B"); return ControlPlaneCodec.decodeBucket(payload); }
    private ObjectReferenceGeneration referenceResult(String result) { return ControlPlaneCodec.decodeReference(success(result, "R")); }
    private MembershipSnapshot membershipResult(String result) {
        String payload = success(result, "M"); String[] fields = payload.split("\\t", 4);
        List<ClusterMember> voters = Arrays.stream(fields[2].split(";")).map(member -> {
            String[] f = member.split(",", -1);
            if (f.length == 4) {
                return new ClusterMember(f[0], NodeIdentity.parse(f[1]), f[2], Integer.parseInt(f[3]));
            }
            if (f.length == 8) {
                return new ClusterMember(f[0], NodeIdentity.parse(f[1]), f[2], Integer.parseInt(f[3]),
                        f[4], Integer.parseInt(f[5]), f[6], Integer.parseInt(f[7]));
            }
            if (f.length != 7) {
                throw new ControlPlaneException(ControlPlaneException.Code.INTERNAL_FAILURE,
                        "invalid committed member declaration");
            }
            return new ClusterMember(f[0], NodeIdentity.parse(f[1]), f[2], Integer.parseInt(f[3]),
                    f[4], Integer.parseInt(f[5]), f[6]);
        }).toList();
        Set<NodeIdentity> decommissioning = fields.length >= 4 && !fields[3].isBlank()
                ? Arrays.stream(fields[3].split(","))
                        .map(NodeIdentity::parse)
                        .collect(Collectors.toUnmodifiableSet())
                : Set.of();
        return new MembershipSnapshot(voters, fields[0], fields[1], decommissioning);
    }
    private static String success(String result, String expectedType) {
        String[] fields = result.split("\\t", 3);
        if (fields[0].equals("ERR")) throw new ControlPlaneException(ControlPlaneException.Code.valueOf(fields[1]), fields.length > 2 ? fields[2] : fields[1]);
        if (fields.length < 3 || !fields[0].equals("OK") || !fields[1].equals(expectedType)) throw new ControlPlaneException(ControlPlaneException.Code.INTERNAL_FAILURE, "unexpected Ratis response");
        return fields[2];
    }
}
