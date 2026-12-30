package com.example.magrathea.storageengine.cluster.infrastructure.control.ratis;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import com.example.magrathea.storageengine.cluster.application.*;

final class ControlPlaneCodec {
    private static final int REPAIR_COMMAND_VERSION = 1;
    private static final int FENCED_REPAIR_ENSURE_VERSION = 2;
    private static final int LEGACY_MAINTENANCE_CYCLE_COMMAND_VERSION = 1;
    private static final int MAINTENANCE_CYCLE_COMMAND_VERSION = 2;
    private static final int CLEANUP_COMMAND_VERSION = 1;
    private static final int PARAMETERIZED_CLEANUP_COMMAND_VERSION = 2;
    private static final int PARAMETERIZED_CLEANUP_JOB_MAGIC = 0x45524332;
    private static final int PARAMETERIZED_EC_COMMAND_VERSION = 1;
    private static final int PARAMETERIZED_EC_REBALANCE_COMMAND_VERSION = 1;
    private static final int PARAMETERIZED_EC_REFERENCE_VERSION = 1;

    private ControlPlaneCodec() {}

    static byte[] createBucket(String bucket) { return write(out -> { out.writeByte(1); out.writeUTF(bucket); }); }
    static byte[] saveBucket(String bucket, String configJson) {
        return write(out -> {
            out.writeByte(80);
            out.writeUTF(bucket);
            out.writeUTF(configJson == null ? "" : configJson);
        });
    }
    static byte[] deleteBucket(String bucket) {
        return write(out -> { out.writeByte(81); out.writeUTF(bucket); });
    }
    static byte[] publishVersioned(
            PublicationProposal proposal,
            ClusterWritePrecondition precondition,
            boolean bucketVersioningEnabled,
            String assignedVersionId) {
        PublicationProposal p = ReferencePublicationService.validate(proposal);
        ClusterWritePrecondition cond = precondition == null
                ? ClusterWritePrecondition.UNCONDITIONAL : precondition;
        return write(out -> {
            out.writeByte(82);
            out.writeUTF(p.bucket());
            out.writeUTF(p.objectKey());
            out.writeLong(p.priorGeneration());
            out.writeUTF(p.operationId());
            out.writeUTF(p.artifactId());
            out.writeLong(p.length());
            out.writeUTF(p.sha256());
            out.writeUTF(p.topologyEpoch());
            out.writeUTF(p.policyEpoch());
            List<NodeIdentity> replicas = p.acknowledgements().stream()
                    .map(ReplicaAcknowledgement::node).distinct().sorted().toList();
            out.writeInt(replicas.size());
            for (NodeIdentity replica : replicas) out.writeUTF(replica.toString());
            writeMetadata(out, p.metadata());
            out.writeUTF(p.metadata().objectConfigJson());
            writeNullableText(out, cond.ifMatch());
            writeNullableText(out, cond.ifNoneMatch());
            out.writeBoolean(bucketVersioningEnabled);
            writeNullableText(out, assignedVersionId);
        });
    }
    static byte[] updateObjectMetadata(
            String bucket,
            String objectKey,
            long expectedGeneration,
            String operationId,
            ClusterObjectMetadata metadata) {
        return write(out -> {
            out.writeByte(83);
            out.writeUTF(bucket);
            out.writeUTF(objectKey);
            out.writeLong(expectedGeneration);
            out.writeUTF(operationId);
            ClusterObjectMetadata m = metadata == null ? ClusterObjectMetadata.EMPTY : metadata;
            writeMetadata(out, m);
            out.writeUTF(m.objectConfigJson());
        });
    }
    static byte[] renameObject(
            String bucket,
            String oldKey,
            String newKey,
            String operationId,
            Instant renamedAt) {
        return write(out -> {
            out.writeByte(84);
            out.writeUTF(bucket);
            out.writeUTF(oldKey);
            out.writeUTF(newKey);
            out.writeUTF(operationId);
            writeInstant(out, renamedAt);
        });
    }
    static byte[] createDeleteMarker(
            String bucket,
            String objectKey,
            String versionId,
            boolean bucketVersioningEnabled,
            Instant deletedAt) {
        return write(out -> {
            out.writeByte(85);
            out.writeUTF(bucket);
            out.writeUTF(objectKey);
            writeNullableText(out, versionId);
            out.writeBoolean(bucketVersioningEnabled);
            writeInstant(out, deletedAt);
        });
    }
    static byte[] deleteObjectVersion(
            String bucket,
            String objectKey,
            String versionId,
            Instant deletedAt) {
        return write(out -> {
            out.writeByte(86);
            out.writeUTF(bucket);
            out.writeUTF(objectKey);
            out.writeUTF(versionId);
            writeInstant(out, deletedAt);
        });
    }
    static byte[] updateObjectVersionTags(
            String bucket,
            String objectKey,
            String versionId,
            Map<String, String> tags) {
        return write(out -> {
            out.writeByte(87);
            out.writeUTF(bucket);
            out.writeUTF(objectKey);
            out.writeUTF(versionId);
            writeMap(out, tags == null ? Map.of() : tags);
        });
    }
    static byte[] queryLatestObjectVersion(String bucket, String objectKey) {
        return write(out -> {
            out.writeByte(88);
            out.writeUTF(bucket);
            out.writeUTF(objectKey);
        });
    }
    static byte[] queryObjectVersion(String bucket, String objectKey, String versionId) {
        return write(out -> {
            out.writeByte(89);
            out.writeUTF(bucket);
            out.writeUTF(objectKey);
            out.writeUTF(versionId);
        });
    }
    static byte[] queryObjectVersions(String bucket, String prefix) {
        return write(out -> {
            out.writeByte(90);
            out.writeUTF(bucket);
            out.writeUTF(prefix == null ? "" : prefix);
        });
    }
    static byte[] proposeMembershipChange(MembershipChangeProposal proposal) {
        return write(out -> {
            out.writeByte(91);
            out.writeUTF(proposal.commandId());
            out.writeUTF(proposal.action().name());
            out.writeBoolean(proposal.member() != null);
            if (proposal.member() != null) {
                writeWeightedClusterMember(out, proposal.member());
            }
            writeNullableIdentity(out, proposal.targetIdentity());
            out.writeUTF(proposal.expectedTopologyEpoch());
            out.writeUTF(proposal.nextTopologyEpoch());
            out.writeInt(proposal.newCapacityWeight() == null ? -1 : proposal.newCapacityWeight());
        });
    }
    static byte[] compactRepairHistory(RepairHistoryCompactionProposal proposal) {
        return write(out -> {
            out.writeByte(92);
            out.writeUTF(proposal.commandId());
            writeInstant(out, proposal.completedBefore());
            out.writeInt(proposal.maxRetainedTerminalJobs());
        });
    }
    static byte[] publish(PublicationProposal proposal) {
        PublicationProposal p = ReferencePublicationService.validate(proposal);
        return write(out -> {
        out.writeByte(2); out.writeUTF(p.bucket()); out.writeUTF(p.objectKey()); out.writeLong(p.priorGeneration());
        out.writeUTF(p.operationId()); out.writeUTF(p.artifactId()); out.writeLong(p.length()); out.writeUTF(p.sha256());
        out.writeUTF(p.topologyEpoch()); out.writeUTF(p.policyEpoch());
        List<NodeIdentity> replicas = p.acknowledgements().stream().map(ReplicaAcknowledgement::node).distinct().sorted().toList();
        out.writeInt(replicas.size()); for (NodeIdentity replica : replicas) out.writeUTF(replica.toString());
        writeMetadata(out, p.metadata());
    });
    }
    static byte[] publishEc(EcPublicationProposal proposal) {
        EcPublicationProposal p = EcReferencePublicationService.validate(proposal);
        ClusterEcGeometry geometry = p.shards().get(0).geometry();
        return write(out -> {
            out.writeByte(geometry.fixedEc42() ? 3 : 5);
            if (!geometry.fixedEc42()) {
                out.writeInt(PARAMETERIZED_EC_COMMAND_VERSION);
            }
            out.writeUTF(p.bucket()); out.writeUTF(p.objectKey());
            out.writeLong(p.priorGeneration()); out.writeUTF(p.operationId());
            out.writeLong(p.objectLength()); out.writeUTF(p.objectSha256());
            out.writeUTF(p.topologyEpoch()); out.writeUTF(p.policyEpoch());
            if (!geometry.fixedEc42()) {
                out.writeInt(geometry.dataShards()); out.writeInt(geometry.parityShards());
            }
            out.writeInt(p.shards().size());
            for (EcShardReference shard : p.shards()) {
                if (geometry.fixedEc42()) writeEcShard(out, shard);
                else writeParameterizedEcShard(out, shard, geometry);
            }
            writeMetadata(out, p.metadata());
        });
    }
    static byte[] rebalanceEc(EcRebalanceProposal proposal) {
        EcRebalanceProposal p = EcRebalancePublicationService.validate(proposal);
        boolean fixed = p.targetShards().stream().allMatch(EcShardReference::fixedEc42);
        if (fixed) {
            return write(out -> {
                out.writeByte(4); out.writeUTF(p.bucket()); out.writeUTF(p.objectKey());
                out.writeLong(p.priorGeneration()); out.writeUTF(p.operationId());
                out.writeLong(p.objectLength()); out.writeUTF(p.objectSha256());
                out.writeUTF(p.topologyEpoch()); out.writeUTF(p.policyEpoch());
                out.writeInt(p.targetShards().size());
                for (EcShardReference shard : p.targetShards()) writeEcShard(out, shard);
                writeMetadata(out, p.metadata());
            });
        }
        return write(out -> {
            out.writeByte(6);
            out.writeInt(PARAMETERIZED_EC_REBALANCE_COMMAND_VERSION);
            out.writeUTF(p.operationId());
            out.writeUTF(encode(p.observedReference()));
            ClusterEcGeometry geometry = p.observedReference().ecGeometry();
            out.writeInt(geometry.dataShards()); out.writeInt(geometry.parityShards());
            out.writeInt(p.targetShards().size());
            for (EcShardReference shard : p.targetShards()) {
                writeParameterizedEcShard(out, shard, geometry);
            }
        });
    }
    static byte[] deleteObject(ObjectDeleteProposal proposal) {
        return write(out -> {
            out.writeByte(7);
            out.writeUTF(proposal.bucket()); out.writeUTF(proposal.objectKey());
            out.writeLong(proposal.priorGeneration()); out.writeUTF(proposal.operationId());
            writeInstant(out, proposal.deletedAt());
        });
    }
    static byte[] saveMultipart(MultipartStateProposal proposal) {
        return write(out -> {
            out.writeByte(9); out.writeLong(proposal.expectedRevision());
            out.writeUTF(proposal.operationId());
            out.writeUTF(encode(proposal.desiredState()));
        });
    }
    static byte[] queryMembership() { return new byte[]{11}; }
    static byte[] queryBucket(String bucket) { return write(out -> { out.writeByte(12); out.writeUTF(bucket); }); }
    static byte[] queryReference(String bucket, String key) { return write(out -> { out.writeByte(13); out.writeUTF(bucket); out.writeUTF(key); }); }
    static byte[] queryBuckets() { return new byte[]{14}; }
    static byte[] queryReferences(ReferencePageQuery query) {
        if (query == null) throw new IllegalArgumentException("reference page query is required");
        return write(out -> {
            out.writeByte(15);
            out.writeBoolean(query.exclusiveAfter() != null);
            if (query.exclusiveAfter() != null) writeCursor(out, query.exclusiveAfter());
            out.writeInt(query.limit());
        });
    }
    static byte[] queryObjectGeneration(String bucket, String key) {
        return write(out -> { out.writeByte(16); out.writeUTF(bucket); out.writeUTF(key); });
    }
    static byte[] queryTombstone(String bucket, String key) {
        return write(out -> { out.writeByte(17); out.writeUTF(bucket); out.writeUTF(key); });
    }
    static byte[] queryMultipart(String uploadId) {
        return write(out -> { out.writeByte(18); out.writeUTF(uploadId); });
    }
    static byte[] queryMultiparts(String bucketId) {
        return write(out -> { out.writeByte(19); out.writeUTF(bucketId); });
    }
    static byte[] queryMultipartUploads() {
        return write(out -> { out.writeByte(68); });
    }
    static byte[] queryMultipartUploadPage(MultipartUploadPageQuery query) {
        if (query == null) throw new IllegalArgumentException("multipart page query is required");
        return write(out -> {
            out.writeByte(72);
            out.writeBoolean(query.exclusiveAfter() != null);
            if (query.exclusiveAfter() != null) out.writeUTF(query.exclusiveAfter());
            out.writeInt(query.limit());
        });
    }
    static byte[] queryMultipartSummary(String uploadId) {
        return write(out -> { out.writeByte(73); out.writeUTF(uploadId); });
    }
    static byte[] queryMultipartPartPage(MultipartPartPageQuery query) {
        if (query == null) throw new IllegalArgumentException("multipart part-page query is required");
        return write(out -> {
            out.writeByte(74);
            out.writeUTF(query.uploadId());
            out.writeBoolean(query.exclusiveAfterPartNumber() != null);
            if (query.exclusiveAfterPartNumber() != null) {
                out.writeInt(query.exclusiveAfterPartNumber());
            }
            out.writeInt(query.limit());
        });
    }

    static byte[] repair(RepairCommands.Command command) {
        return write(out -> {
            out.writeByte(switch (command) {
                case RepairCommands.Ensure ignored -> 21;
                case RepairCommands.Claim ignored -> 22;
                case RepairCommands.Renew ignored -> 23;
                case RepairCommands.Retry ignored -> 24;
                case RepairCommands.Block ignored -> 25;
                case RepairCommands.Succeed ignored -> 26;
                case RepairCommands.Obsolete ignored -> 27;
                case RepairCommands.Reevaluate ignored -> 28;
            });
            int version = command instanceof RepairCommands.Ensure ensure
                    && ensure.maintenanceFence() != null
                    ? FENCED_REPAIR_ENSURE_VERSION : REPAIR_COMMAND_VERSION;
            out.writeInt(version);
            writeCommandHeader(out, command);
            switch (command) {
                case RepairCommands.Ensure ensure -> {
                    writeSpecification(out, ensure.specification());
                    writeNullableIdentity(out, ensure.sourceHint());
                    if (version == FENCED_REPAIR_ENSURE_VERSION) {
                        writeMaintenanceFence(out, ensure.maintenanceFence());
                    }
                }
                case RepairCommands.Claim claim -> {
                    out.writeUTF(claim.owner().toString()); out.writeUTF(claim.processSession());
                    writeInstant(out, claim.deadline()); writeNullableIdentity(out, claim.sourceHint());
                }
                case RepairCommands.Renew renew -> {
                    writeFence(out, renew.claimGeneration(), renew.owner(), renew.processSession());
                    writeInstant(out, renew.deadline());
                }
                case RepairCommands.Retry retry -> {
                    writeFence(out, retry.claimGeneration(), retry.owner(), retry.processSession()); out.writeUTF(retry.reason());
                }
                case RepairCommands.Block block -> {
                    writeFence(out, block.claimGeneration(), block.owner(), block.processSession()); out.writeUTF(block.reason());
                }
                case RepairCommands.Succeed succeed -> {
                    writeFence(out, succeed.claimGeneration(), succeed.owner(), succeed.processSession());
                    out.writeLong(succeed.durableLength()); out.writeUTF(succeed.durableSha256()); out.writeUTF(succeed.reason());
                }
                case RepairCommands.Obsolete obsolete -> {
                    out.writeLong(obsolete.claimGeneration()); writeNullableIdentity(out, obsolete.owner());
                    writeNullableText(out, obsolete.processSession()); out.writeUTF(obsolete.reason());
                }
                case RepairCommands.Reevaluate reevaluate -> {
                    out.writeUTF(reevaluate.reason()); writeNullableIdentity(out, reevaluate.sourceHint());
                }
            }
        });
    }

    static byte[] queryRepair(RepairJobId jobId) {
        return write(out -> { out.writeByte(31); out.writeInt(REPAIR_COMMAND_VERSION); out.writeUTF(jobId.value()); });
    }

    static byte[] queryRepairs(RepairJobQuery query) {
        return write(out -> {
            out.writeByte(32); out.writeInt(REPAIR_COMMAND_VERSION);
            List<RepairState> states = query.states().stream().sorted().toList();
            out.writeInt(states.size()); for (RepairState state : states) out.writeUTF(state.name());
            writeNullableInstant(out, query.eligibleAt());
        });
    }

    static byte[] cleanup(EcCleanupCommands.Command command) {
        return write(out -> {
            out.writeByte(switch (command) {
                case EcCleanupCommands.Retire ignored -> 41;
                case EcCleanupCommands.Claim ignored -> 42;
                case EcCleanupCommands.AuthorizeDeletion ignored -> 43;
                case EcCleanupCommands.Complete ignored -> 44;
                case EcCleanupCommands.Block ignored -> 45;
            });
            out.writeInt(command.representationVersion());
            out.writeUTF(command.commandId());
            out.writeUTF(command.jobId().value());
            writeInstant(out, command.occurredAt());
            switch (command) {
                case EcCleanupCommands.Retire retire -> {
                    if (retire.retirement().parameterized()) {
                        writeParameterizedRetirement(out, retire.retirement());
                    } else {
                        writeRetirement(out, retire.retirement());
                    }
                }
                case EcCleanupCommands.Claim claim -> {
                    out.writeUTF(claim.owner().toString());
                    out.writeUTF(claim.processSession());
                    writeInstant(out, claim.deadline());
                    if (claim.representationVersion()
                            == PARAMETERIZED_CLEANUP_COMMAND_VERSION) {
                        out.writeLong(claim.claimGeneration());
                    }
                }
                case EcCleanupCommands.AuthorizeDeletion authorize -> {
                    out.writeLong(authorize.claimGeneration());
                    out.writeUTF(authorize.owner().toString());
                    out.writeUTF(authorize.processSession());
                    out.writeUTF(authorize.deletionToken());
                    if (authorize.representationVersion()
                            == PARAMETERIZED_CLEANUP_COMMAND_VERSION) {
                        out.writeUTF(authorize.probeStatus().name());
                    }
                }
                case EcCleanupCommands.Complete complete -> {
                    out.writeUTF(complete.deletionToken()); out.writeUTF(complete.reason());
                }
                case EcCleanupCommands.Block block -> {
                    out.writeLong(block.claimGeneration());
                    out.writeUTF(block.owner().toString());
                    out.writeUTF(block.processSession());
                    out.writeUTF(block.reason());
                }
            }
        });
    }

    static byte[] maintenanceCycle(MaintenanceCycleCommands.Command command) {
        return write(out -> {
            out.writeByte(switch (command) {
                case MaintenanceCycleCommands.Acquire ignored -> 61;
                case MaintenanceCycleCommands.Complete ignored -> 62;
                case MaintenanceCycleCommands.RecoverExpired ignored -> 64;
            });
            int version = switch (command) {
                case MaintenanceCycleCommands.Acquire acquire ->
                        acquire.timeProof().signed()
                                ? MAINTENANCE_CYCLE_COMMAND_VERSION
                                : LEGACY_MAINTENANCE_CYCLE_COMMAND_VERSION;
                case MaintenanceCycleCommands.RecoverExpired recover ->
                        recover.timeProof().signed()
                                ? MAINTENANCE_CYCLE_COMMAND_VERSION
                                : LEGACY_MAINTENANCE_CYCLE_COMMAND_VERSION;
                case MaintenanceCycleCommands.Complete ignored ->
                        LEGACY_MAINTENANCE_CYCLE_COMMAND_VERSION;
            };
            out.writeInt(version);
            out.writeUTF(command.commandId());
            out.writeUTF(command.taskId());
            writeInstant(out, command.occurredAt());
            switch (command) {
                case MaintenanceCycleCommands.Acquire acquire -> {
                    writeInstant(out, acquire.cycleDue());
                    out.writeUTF(acquire.owner().toString());
                    out.writeUTF(acquire.processSession());
                    out.writeLong(acquire.leaderTerm());
                    writeInstant(out, acquire.deadline());
                    if (version == MAINTENANCE_CYCLE_COMMAND_VERSION) {
                        writeMaintenanceTimeProof(out, acquire.timeProof());
                    }
                }
                case MaintenanceCycleCommands.RecoverExpired recover -> {
                    writeInstant(out, recover.cycleDue());
                    out.writeUTF(recover.owner().toString());
                    out.writeUTF(recover.processSession());
                    out.writeLong(recover.leaderTerm());
                    out.writeLong(recover.expiredFencingToken());
                    writeInstant(out, recover.deadline());
                    if (version == MAINTENANCE_CYCLE_COMMAND_VERSION) {
                        writeMaintenanceTimeProof(out, recover.timeProof());
                    }
                }
                case MaintenanceCycleCommands.Complete complete -> {
                    writeInstant(out, complete.cycleDue());
                    out.writeUTF(complete.owner().toString());
                    out.writeUTF(complete.processSession());
                    out.writeLong(complete.leaderTerm());
                    out.writeLong(complete.fencingToken());
                }
            }
        });
    }

    static byte[] multipartExpiry(MultipartExpiryCommands.Expire command) {
        return write(out -> {
            out.writeByte(66);
            out.writeInt(MAINTENANCE_CYCLE_COMMAND_VERSION);
            out.writeUTF(command.commandId());
            out.writeUTF(command.uploadId());
            out.writeUTF(command.taskId());
            writeInstant(out, command.occurredAt());
            out.writeUTF(command.owner().toString());
            out.writeUTF(command.processSession());
            out.writeLong(command.leaderTerm());
            writeInstant(out, command.deadline());
            out.writeLong(command.fencingToken());
            out.writeLong(command.expectedRevision());
            writeInstant(out, command.latestActivity());
            writeMaintenanceTimeProof(out, command.timeProof());
        });
    }

    static byte[] multipartExpiryV2(MultipartExpiryCommands.ExpireV2 command) {
        return write(out -> {
            out.writeByte(69);
            out.writeInt(MAINTENANCE_CYCLE_COMMAND_VERSION);
            out.writeUTF(command.commandId());
            out.writeUTF(command.uploadId());
            out.writeUTF(command.taskId());
            writeInstant(out, command.occurredAt());
            out.writeUTF(command.owner().toString());
            out.writeUTF(command.processSession());
            out.writeLong(command.leaderTerm());
            writeInstant(out, command.deadline());
            out.writeLong(command.fencingToken());
            out.writeLong(command.expectedRevision());
            out.writeInt(command.policyVersion());
            out.writeInt(command.policyDigest().length);
            out.write(command.policyDigest());
            writeMaintenanceTimeProofV2(out, command.timeProof());
        });
    }

    static byte[] commitMultipartExpiryPolicy(
            MultipartExpiryPolicyCommit commit) {
        return write(out -> {
            out.writeByte(70);
            out.writeInt(MAINTENANCE_CYCLE_COMMAND_VERSION);
            out.writeUTF(commit.commandId());
            out.writeUTF(commit.owner().toString());
            out.writeUTF(commit.processSession());
            out.writeLong(commit.leaderTerm());
            writeMultipartExpiryPolicy(out, commit.policy());
        });
    }

    static byte[] queryMultipartExpiry(String uploadId) {
        if (uploadId == null || uploadId.isBlank()) {
            throw new IllegalArgumentException("multipart upload ID is required");
        }
        return write(out -> { out.writeByte(67); out.writeUTF(uploadId); });
    }

    static byte[] queryMultipartExpiryPolicy() { return new byte[]{71}; }


    static byte[] queryMaintenanceCycle(String taskId) {
        if (taskId == null || taskId.isBlank()) {
            throw new IllegalArgumentException("maintenance task ID is required");
        }
        return write(out -> {
            out.writeByte(63);
            out.writeInt(MAINTENANCE_CYCLE_COMMAND_VERSION);
            out.writeUTF(taskId);
        });
    }

    static byte[] queryCleanup(EcArtifactRetirementId jobId) {
        return queryCleanup(jobId, CLEANUP_COMMAND_VERSION);
    }

    static byte[] queryCleanup(EcArtifactRetirementId jobId, int representationVersion) {
        requireSupportedCleanupVersion(representationVersion);
        return write(out -> { out.writeByte(51); out.writeInt(representationVersion); out.writeUTF(jobId.value()); });
    }

    static byte[] queryCleanups(EcCleanupJobQuery query) {
        return write(out -> {
            out.writeByte(52); out.writeInt(query.representationVersion());
            out.writeUTF(query.target().toString());
            List<EcCleanupState> states = query.states().stream().sorted().toList();
            out.writeInt(states.size());
            for (EcCleanupState state : states) out.writeUTF(state.name());
            writeInstant(out, query.eligibleAt()); out.writeInt(query.limit());
        });
    }

    static Command readCommand(byte[] bytes) {
        if (bytes == null) throw new IllegalArgumentException("control command is required");
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes))) {
            try {
                int type = in.readUnsignedByte();
            if (type == 1) return new CreateBucket(in.readUTF());
            if (type == 2) {
                String bucket = in.readUTF(), key = in.readUTF(); long prior = in.readLong();
                String operation = in.readUTF(), artifact = in.readUTF(); long length = in.readLong();
                String sha = in.readUTF(), topology = in.readUTF(), policy = in.readUTF();
                int count = in.readInt(); List<NodeIdentity> replicas = new ArrayList<>();
                for (int i = 0; i < count; i++) replicas.add(NodeIdentity.parse(in.readUTF()));
                ClusterObjectMetadata metadata = in.available() == 0
                        ? ClusterObjectMetadata.EMPTY : readMetadata(in);
                return new Publish(bucket, key, prior, operation, artifact, length, sha,
                        topology, policy, replicas, metadata);
            }
            if (type == 7) {
                return new DeleteObject(new ObjectDeleteProposal(
                        in.readUTF(), in.readUTF(), in.readLong(), in.readUTF(),
                        readInstant(in)));
            }
            if (type == 9) {
                long expectedRevision = in.readLong();
                String operationId = in.readUTF();
                return new SaveMultipart(new MultipartStateProposal(expectedRevision,
                        operationId, decodeMultipart(in.readUTF())));
            }
            if (type == 6) {
                requireParameterizedEcRebalanceCommandVersion(in);
                String operation = in.readUTF();
                ObjectReferenceGeneration observed = decodeReference(in.readUTF());
                ClusterEcGeometry geometry = ClusterEcGeometry.of(
                        in.readInt(), in.readInt());
                if (!observed.ecGeometry().equals(geometry)) {
                    throw new IOException(
                            "parameterized rebalance geometry contradicts observed reference");
                }
                int count = readCount(in, "parameterized rebalance target");
                List<EcShardReference> targets = new ArrayList<>();
                for (int index = 0; index < count; index++) {
                    targets.add(readParameterizedEcShard(in, geometry));
                }
                return new RebalanceEcParameterized(operation, observed, targets);
            }
            if (type == 3 || type == 4 || type == 5) {
                if (type == 5) requireParameterizedEcCommandVersion(in);
                String bucket = in.readUTF(), key = in.readUTF(); long prior = in.readLong();
                String operation = in.readUTF(); long objectLength = in.readLong();
                String objectSha = in.readUTF(), topology = in.readUTF(), policy = in.readUTF();
                ClusterEcGeometry geometry = type == 5
                        ? ClusterEcGeometry.of(in.readInt(), in.readInt()) : null;
                int count = readCount(in, "EC shard"); List<EcShardReference> shards = new ArrayList<>();
                for (int index = 0; index < count; index++) {
                    shards.add(type == 5
                            ? readParameterizedEcShard(in, geometry) : readEcShard(in));
                }
                ClusterObjectMetadata metadata = readMetadata(in);
                if (type == 3) {
                    return new PublishEc(bucket, key, prior, operation, objectLength,
                            objectSha, topology, policy, shards, metadata);
                }
                if (type == 5) {
                    return new PublishEcParameterized(bucket, key, prior, operation,
                            objectLength, objectSha, topology, policy, shards, metadata);
                }
                return new RebalanceEc(bucket, key, prior, operation, objectLength,
                        objectSha, topology, policy, shards, metadata);
            }
            if (type == 11) return new QueryMembership();
            if (type == 12) return new QueryBucket(in.readUTF());
            if (type == 13) return new QueryReference(in.readUTF(), in.readUTF());
            if (type == 14) return new QueryBuckets();
            if (type == 15) {
                ReferencePageQuery.Cursor cursor = in.readBoolean() ? readCursor(in) : null;
                return new QueryReferences(new ReferencePageQuery(cursor, in.readInt()));
            }
            if (type == 16) return new QueryObjectGeneration(in.readUTF(), in.readUTF());
            if (type == 17) return new QueryTombstone(in.readUTF(), in.readUTF());
            if (type == 18) return new QueryMultipart(in.readUTF());
            if (type == 19) return new QueryMultiparts(in.readUTF());
            if (type == 68) return new QueryMultipartUploads();
            if (type == 72) {
                String cursor = in.readBoolean() ? in.readUTF() : null;
                return new QueryMultipartUploadPage(
                        new MultipartUploadPageQuery(cursor, in.readInt()));
            }
            if (type == 73) return new QueryMultipartSummary(in.readUTF());
            if (type == 74) {
                String uploadId = in.readUTF();
                Integer cursor = in.readBoolean() ? in.readInt() : null;
                return new QueryMultipartPartPage(new MultipartPartPageQuery(
                        uploadId, cursor, in.readInt()));
            }
            if (type >= 21 && type <= 28) {
                int repairVersion = readRepairVersion(in, type);
                String commandId = in.readUTF(); RepairJobId jobId = new RepairJobId(in.readUTF()); Instant at = readInstant(in);
                RepairCommands.Command command = switch (type) {
                    case 21 -> {
                        RepairSpecification specification = readSpecification(in);
                        if (!specification.jobId().equals(jobId)) throw new IOException("repair command job ID mismatch");
                        NodeIdentity sourceHint = readNullableIdentity(in);
                        MaintenanceCycleFence fence = repairVersion
                                == FENCED_REPAIR_ENSURE_VERSION
                                ? readMaintenanceFence(in) : null;
                        yield new RepairCommands.Ensure(commandId, specification, at,
                                sourceHint, fence);
                    }
                    case 22 -> new RepairCommands.Claim(commandId, jobId, NodeIdentity.parse(in.readUTF()), in.readUTF(), at,
                            readInstant(in), readNullableIdentity(in));
                    case 23 -> new RepairCommands.Renew(commandId, jobId, in.readLong(), NodeIdentity.parse(in.readUTF()),
                            in.readUTF(), at, readInstant(in));
                    case 24 -> new RepairCommands.Retry(commandId, jobId, in.readLong(), NodeIdentity.parse(in.readUTF()),
                            in.readUTF(), at, in.readUTF());
                    case 25 -> new RepairCommands.Block(commandId, jobId, in.readLong(), NodeIdentity.parse(in.readUTF()),
                            in.readUTF(), at, in.readUTF());
                    case 26 -> new RepairCommands.Succeed(commandId, jobId, in.readLong(), NodeIdentity.parse(in.readUTF()),
                            in.readUTF(), at, in.readLong(), in.readUTF(), in.readUTF());
                    case 27 -> new RepairCommands.Obsolete(commandId, jobId, in.readLong(), readNullableIdentity(in),
                            readNullableText(in), at, in.readUTF());
                    case 28 -> new RepairCommands.Reevaluate(commandId, jobId, at, in.readUTF(), readNullableIdentity(in));
                    default -> throw new IOException("unknown repair command " + type);
                };
                return new RepairWrite(command);
            }
            if (type == 31) { requireRepairVersion(in); return new QueryRepair(new RepairJobId(in.readUTF())); }
            if (type == 32) {
                requireRepairVersion(in); int count = in.readInt(); java.util.Set<RepairState> states = new java.util.HashSet<>();
                for (int i = 0; i < count; i++) states.add(RepairState.valueOf(in.readUTF()));
                return new QueryRepairs(new RepairJobQuery(states, readNullableInstant(in)));
            }
            if (type >= 41 && type <= 45) {
                int cleanupVersion = readCleanupVersion(in, type);
                String commandId = in.readUTF();
                EcArtifactRetirementId jobId = new EcArtifactRetirementId(in.readUTF());
                Instant at = readInstant(in);
                EcCleanupCommands.Command cleanup = switch (type) {
                    case 41 -> {
                        EcArtifactRetirement retirement = cleanupVersion
                                == PARAMETERIZED_CLEANUP_COMMAND_VERSION
                                ? readParameterizedRetirement(in)
                                : readRetirement(in);
                        if (!retirement.retirementId().equals(jobId)) throw new IOException("cleanup retirement ID mismatch");
                        yield new EcCleanupCommands.Retire(commandId, retirement, at);
                    }
                    case 42 -> {
                        NodeIdentity owner = NodeIdentity.parse(in.readUTF());
                        String session = in.readUTF(); Instant deadline = readInstant(in);
                        long generation = cleanupVersion
                                == PARAMETERIZED_CLEANUP_COMMAND_VERSION
                                ? in.readLong() : 0;
                        yield new EcCleanupCommands.Claim(commandId, jobId, owner,
                                session, at, deadline, generation, cleanupVersion);
                    }
                    case 43 -> {
                        long generation = in.readLong();
                        NodeIdentity owner = NodeIdentity.parse(in.readUTF());
                        String session = in.readUTF(); String token = in.readUTF();
                        LocalArtifactPort.ArtifactProbe.Status probe = cleanupVersion
                                == PARAMETERIZED_CLEANUP_COMMAND_VERSION
                                ? LocalArtifactPort.ArtifactProbe.Status.valueOf(in.readUTF())
                                : null;
                        yield new EcCleanupCommands.AuthorizeDeletion(commandId, jobId,
                                generation, owner, session, at, token, probe,
                                cleanupVersion);
                    }
                    case 44 -> new EcCleanupCommands.Complete(commandId, jobId,
                            in.readUTF(), at, in.readUTF(), cleanupVersion);
                    case 45 -> new EcCleanupCommands.Block(commandId, jobId,
                            in.readLong(), NodeIdentity.parse(in.readUTF()), in.readUTF(), at,
                            in.readUTF(), cleanupVersion);
                    default -> throw new IOException("unknown cleanup command " + type);
                };
                return new CleanupWrite(cleanup);
            }
            if (type == 51) {
                int cleanupVersion = readCleanupQueryVersion(in);
                return new QueryCleanup(new EcArtifactRetirementId(in.readUTF()),
                        cleanupVersion);
            }
            if (type == 61 || type == 62 || type == 64) {
                int version = readMaintenanceCycleVersion(in);
                String commandId = in.readUTF();
                String taskId = in.readUTF();
                Instant occurredAt = readInstant(in);
                if (type == 61) {
                    Instant cycleDue = readInstant(in);
                    NodeIdentity owner = NodeIdentity.parse(in.readUTF());
                    String processSession = in.readUTF();
                    long leaderTerm = in.readLong();
                    Instant deadline = readInstant(in);
                    MaintenanceTimeChallenge challenge =
                            new MaintenanceTimeChallenge(
                                    MaintenanceTimeChallenge.Action.ACQUIRE,
                                    commandId, taskId, cycleDue, owner,
                                    processSession, leaderTerm, 0, deadline);
                    MaintenanceTimeProof proof = version
                            == MAINTENANCE_CYCLE_COMMAND_VERSION
                            ? readMaintenanceTimeProof(in, challenge)
                            : MaintenanceTimeProof.unsigned(challenge);
                    return new MaintenanceCycleWrite(
                            new MaintenanceCycleCommands.Acquire(
                                    commandId, taskId, cycleDue, owner,
                                    processSession, leaderTerm, occurredAt,
                                    deadline, proof));
                }
                if (type == 64) {
                    Instant cycleDue = readInstant(in);
                    NodeIdentity owner = NodeIdentity.parse(in.readUTF());
                    String processSession = in.readUTF();
                    long leaderTerm = in.readLong();
                    long expiredToken = in.readLong();
                    Instant deadline = readInstant(in);
                    MaintenanceTimeChallenge challenge =
                            new MaintenanceTimeChallenge(
                                    MaintenanceTimeChallenge.Action
                                            .RECOVER_EXPIRED,
                                    commandId, taskId, cycleDue, owner,
                                    processSession, leaderTerm, expiredToken,
                                    deadline);
                    MaintenanceTimeProof proof = version
                            == MAINTENANCE_CYCLE_COMMAND_VERSION
                            ? readMaintenanceTimeProof(in, challenge)
                            : MaintenanceTimeProof.unsigned(challenge);
                    return new MaintenanceCycleWrite(
                            new MaintenanceCycleCommands.RecoverExpired(
                                    commandId, taskId, cycleDue, owner,
                                    processSession, leaderTerm, expiredToken,
                                    occurredAt, deadline, proof));
                }
                return new MaintenanceCycleWrite(
                        new MaintenanceCycleCommands.Complete(
                                commandId, taskId, readInstant(in),
                                NodeIdentity.parse(in.readUTF()), in.readUTF(),
                                in.readLong(), in.readLong(), occurredAt));
            }
            if (type == 63) {
                readMaintenanceCycleVersion(in);
                return new QueryMaintenanceCycle(in.readUTF());
            }
            if (type == 66) {
                int version = readMaintenanceCycleVersion(in);
                String commandId = in.readUTF();
                String uploadId = in.readUTF();
                String taskId = in.readUTF();
                Instant occurredAt = readInstant(in);
                NodeIdentity owner = NodeIdentity.parse(in.readUTF());
                String processSession = in.readUTF();
                long leaderTerm = in.readLong();
                Instant deadline = readInstant(in);
                long fencingToken = in.readLong();
                long expectedRevision = in.readLong();
                Instant latestActivity = readInstant(in);
                MaintenanceTimeChallenge challenge =
                        new MaintenanceTimeChallenge(
                                MaintenanceTimeChallenge.Action.EXPIRE,
                                commandId, taskId, occurredAt, owner,
                                processSession, leaderTerm, fencingToken,
                                deadline);
                MaintenanceTimeProof proof = version
                        == MAINTENANCE_CYCLE_COMMAND_VERSION
                        ? readMaintenanceTimeProof(in, challenge)
                        : MaintenanceTimeProof.unsigned(challenge);
                return new MultipartExpiryWrite(
                        new MultipartExpiryCommands.Expire(
                                commandId, uploadId, taskId, owner,
                                processSession, leaderTerm, occurredAt,
                                deadline, fencingToken, expectedRevision,
                                latestActivity, proof));
            }
            if (type == 69) {
                readMaintenanceCycleVersion(in);
                String commandId = in.readUTF();
                String uploadId = in.readUTF();
                String taskId = in.readUTF();
                Instant occurredAt = readInstant(in);
                NodeIdentity owner = NodeIdentity.parse(in.readUTF());
                String processSession = in.readUTF();
                long leaderTerm = in.readLong();
                Instant deadline = readInstant(in);
                long fencingToken = in.readLong();
                long expectedRevision = in.readLong();
                int policyVersion = in.readInt();
                byte[] policyDigest = in.readNBytes(in.readInt());
                MaintenanceTimeChallengeV2 challenge =
                        new MaintenanceTimeChallengeV2(
                                commandId, taskId, uploadId, owner,
                                processSession, leaderTerm, fencingToken,
                                occurredAt, deadline, expectedRevision,
                                policyVersion, policyDigest);
                MaintenanceTimeProofV2 proof =
                        readMaintenanceTimeProofV2(in, challenge);
                return new MultipartExpiryWriteV2(
                        new MultipartExpiryCommands.ExpireV2(
                                commandId, uploadId, taskId, owner,
                                processSession, leaderTerm, occurredAt,
                                deadline, fencingToken, expectedRevision,
                                policyVersion, policyDigest, proof));
            }
            if (type == 70) {
                readMaintenanceCycleVersion(in);
                return new CommitMultipartExpiryPolicy(
                        new MultipartExpiryPolicyCommit(
                                in.readUTF(),
                                NodeIdentity.parse(in.readUTF()),
                                in.readUTF(),
                                in.readLong(),
                                readMultipartExpiryPolicy(in)));
            }
            if (type == 67) {
                readMaintenanceCycleVersion(in);
                return new QueryMultipartExpiry(in.readUTF());
            }
            if (type == 71) {
                return new QueryMultipartExpiryPolicy();
            }
            if (type == 80) {
                return new SaveBucket(in.readUTF(), in.readUTF());
            }
            if (type == 81) {
                return new DeleteBucket(in.readUTF());
            }
            if (type == 82) {
                String bucket = in.readUTF(), key = in.readUTF();
                long prior = in.readLong();
                String operation = in.readUTF(), artifact = in.readUTF();
                long length = in.readLong();
                String sha = in.readUTF(), topology = in.readUTF(), policy = in.readUTF();
                int count = readCount(in, "replica");
                List<NodeIdentity> replicas = new ArrayList<>(count);
                for (int i = 0; i < count; i++) replicas.add(NodeIdentity.parse(in.readUTF()));
                ClusterObjectMetadata metadata = readMetadata(in).withObjectConfigJson(in.readUTF());
                ClusterWritePrecondition precondition = new ClusterWritePrecondition(
                        readNullableText(in), readNullableText(in));
                boolean versioningEnabled = in.readBoolean();
                String versionId = readNullableText(in);
                return new PublishVersioned(bucket, key, prior, operation, artifact, length,
                        sha, topology, policy, replicas, metadata, precondition,
                        versioningEnabled, versionId);
            }
            if (type == 83) {
                String bucket = in.readUTF(), key = in.readUTF();
                long expectedGen = in.readLong();
                String operationId = in.readUTF();
                ClusterObjectMetadata metadata = readMetadata(in).withObjectConfigJson(in.readUTF());
                return new UpdateObjectMetadata(bucket, key, expectedGen, operationId, metadata);
            }
            if (type == 84) {
                return new RenameObject(in.readUTF(), in.readUTF(), in.readUTF(),
                        in.readUTF(), readInstant(in));
            }
            if (type == 85) {
                return new CreateDeleteMarker(in.readUTF(), in.readUTF(),
                        readNullableText(in), in.readBoolean(), readInstant(in));
            }
            if (type == 86) {
                return new DeleteObjectVersion(in.readUTF(), in.readUTF(),
                        in.readUTF(), readInstant(in));
            }
            if (type == 87) {
                return new UpdateObjectVersionTags(in.readUTF(), in.readUTF(),
                        in.readUTF(), readMap(in));
            }
            if (type == 88) {
                return new QueryLatestObjectVersion(in.readUTF(), in.readUTF());
            }
            if (type == 89) {
                return new QueryObjectVersion(in.readUTF(), in.readUTF(), in.readUTF());
            }
            if (type == 90) {
                return new QueryObjectVersions(in.readUTF(), in.readUTF());
            }
            if (type == 91) {
                String cmdId = in.readUTF();
                MembershipChangeProposal.Action action =
                        MembershipChangeProposal.Action.valueOf(in.readUTF());
                ClusterMember member = in.readBoolean() ? readWeightedClusterMember(in) : null;
                NodeIdentity target = readNullableIdentity(in);
                String expectedEpoch = in.readUTF();
                String nextEpoch = in.readUTF();
                int rawWeight = in.available() >= 4 ? in.readInt() : -1;
                Integer newWeight = rawWeight > 0 ? rawWeight : null;
                return new ProposeMembershipChange(new MembershipChangeProposal(
                        cmdId, action, member, target, expectedEpoch, nextEpoch, newWeight));
            }
            if (type == 92) {
                return new CompactRepairHistory(new RepairHistoryCompactionProposal(
                        in.readUTF(), readInstant(in), in.readInt()));
            }
            if (type == 52) {
                int cleanupVersion = readCleanupQueryVersion(in);
                NodeIdentity target = NodeIdentity.parse(in.readUTF());
                int count = readCount(in, "cleanup state");
                java.util.Set<EcCleanupState> states = new java.util.HashSet<>();
                for (int i = 0; i < count; i++) states.add(EcCleanupState.valueOf(in.readUTF()));
                return new QueryCleanups(new EcCleanupJobQuery(target, states,
                        readInstant(in), in.readInt(), cleanupVersion));
            }
                throw new IOException("unknown command " + type);
            } finally {
                if (in.available() != 0) {
                    throw new IOException("trailing control command data");
                }
            }
        } catch (IOException | IllegalArgumentException failure) {
            throw new IllegalArgumentException("invalid control command", failure);
        }
    }

    static byte[] result(String value) { return value.getBytes(StandardCharsets.UTF_8); }
    static String text(byte[] bytes) { return new String(bytes, StandardCharsets.UTF_8); }
    static String encode(BucketNamespace b) {
        if (b.configJson().isEmpty()) {
            return b.bucket() + "\t" + b.generation();
        }
        return b.bucket() + "\t" + b.generation() + "\t"
                + Base64.getUrlEncoder().withoutPadding().encodeToString(
                        b.configJson().getBytes(StandardCharsets.UTF_8));
    }

    static String encode(MaintenanceCycleLease lease) {
        return encodeBinary(out -> {
            out.writeUTF(lease.taskId());
            writeInstant(out, lease.cycleDue());
            out.writeUTF(lease.owner().toString());
            out.writeUTF(lease.processSession());
            out.writeLong(lease.leaderTerm());
            out.writeLong(lease.fencingToken());
            writeInstant(out, lease.acquiredAt());
            writeInstant(out, lease.deadline());
            out.writeUTF(lease.state().name());
            out.writeUTF(lease.acquisitionOutcome().name());
            writeInstant(out, lease.updatedAt());
            writeNullableInstant(out, lease.completedAt());
            out.writeUTF(lease.timeEvidence().mode().name());
            writeInstant(out, lease.timeEvidence().authoritativeAt());
            out.writeInt(lease.timeEvidence().signers().size());
            for (NodeIdentity signer : lease.timeEvidence().signers()) {
                out.writeUTF(signer.toString());
            }
            out.writeInt(lease.timeEvidence().presentedAttestations());
            out.writeLong(lease.timeEvidence().selectedSkewMillis());
        });
    }

    static MaintenanceCycleLease decodeMaintenanceCycleLease(String encoded) {
        return decodeBinary(encoded, in -> {
            String taskId = in.readUTF();
            Instant cycleDue = readInstant(in);
            NodeIdentity owner = NodeIdentity.parse(in.readUTF());
            String processSession = in.readUTF();
            long leaderTerm = in.readLong();
            long fencingToken = in.readLong();
            Instant acquiredAt = readInstant(in);
            Instant deadline = readInstant(in);
            MaintenanceCycleLease.State state =
                    MaintenanceCycleLease.State.valueOf(in.readUTF());
            MaintenanceCycleLease.AcquisitionOutcome outcome =
                    MaintenanceCycleLease.AcquisitionOutcome.valueOf(
                            in.readUTF());
            Instant updatedAt = readInstant(in);
            Instant completedAt = readNullableInstant(in);
            MaintenanceTimeEvidence evidence;
            if (in.available() == 0) {
                evidence = MaintenanceTimeEvidence.callerLocal(acquiredAt);
            } else {
                MaintenanceTimeEvidence.Mode mode =
                        MaintenanceTimeEvidence.Mode.valueOf(in.readUTF());
                Instant authoritativeAt = readInstant(in);
                int signerCount = in.readInt();
                if (signerCount < 0
                        || signerCount > MaintenanceTimeProof.MAXIMUM_ATTESTATIONS) {
                    throw new IOException(
                            "maintenance time evidence signer count is invalid");
                }
                List<NodeIdentity> signers = new ArrayList<>(signerCount);
                for (int index = 0; index < signerCount; index++) {
                    signers.add(NodeIdentity.parse(in.readUTF()));
                }
                evidence = new MaintenanceTimeEvidence(
                        mode, authoritativeAt, signers, in.readInt(),
                        in.readLong());
            }
            return new MaintenanceCycleLease(
                    taskId, cycleDue, owner, processSession, leaderTerm,
                    fencingToken, acquiredAt, deadline, state, outcome,
                    updatedAt, completedAt, evidence);
        });
    }

    static String encode(MaintenanceCycleCommandResult result) {
        return encodeBinary(out -> {
            out.writeUTF(result.commandId());
            out.writeUTF(result.taskId());
            out.writeBoolean(result.accepted());
            out.writeUTF(result.code().name());
            out.writeBoolean(result.lease() != null);
            if (result.lease() != null) out.writeUTF(encode(result.lease()));
            writeInstant(out, result.occurredAt());
            out.writeUTF(result.reason());
        });
    }

    static MaintenanceCycleCommandResult decodeMaintenanceCycleResult(
            String encoded) {
        return decodeBinary(encoded, in -> {
            String commandId = in.readUTF();
            String taskId = in.readUTF();
            boolean accepted = in.readBoolean();
            MaintenanceCycleCommandResult.Code code =
                    MaintenanceCycleCommandResult.Code.valueOf(in.readUTF());
            MaintenanceCycleLease lease = in.readBoolean()
                    ? decodeMaintenanceCycleLease(in.readUTF()) : null;
            return new MaintenanceCycleCommandResult(
                    commandId, taskId, accepted, code, lease,
                    readInstant(in), in.readUTF());
        });
    }

    static String encode(MultipartExpiryCommandResult result) {
        return encodeBinary(out -> {
            out.writeUTF(result.commandId());
            out.writeUTF(result.uploadId());
            out.writeBoolean(result.accepted());
            out.writeUTF(result.code().name());
            out.writeLong(result.revision());
            out.writeLong(result.fencingToken());
            out.writeBoolean(result.timeEvidence() != null);
            if (result.timeEvidence() != null) {
                writeMaintenanceTimeEvidence(out, result.timeEvidence());
            }
            writeInstant(out, result.occurredAt());
            out.writeUTF(result.reason());
        });
    }

    static String encode(MultipartExpiryPolicyCommitResult result) {
        return encodeBinary(out -> {
            out.writeUTF(result.commandId());
            out.writeBoolean(result.applied());
            out.writeInt(result.policyVersion());
            out.writeLong(result.idleAgeSeconds());
            out.writeUTF(result.reason());
        });
    }

    static MultipartExpiryPolicyCommitResult decodeMultipartExpiryPolicyCommitResult(
            String encoded) {
        return decodeBinary(encoded, in -> new MultipartExpiryPolicyCommitResult(
                in.readUTF(), in.readBoolean(), in.readInt(), in.readLong(),
                in.readUTF()));
    }

    static MultipartExpiryCommandResult decodeMultipartExpiryResult(
            String encoded) {
        return decodeBinary(encoded, in -> {
            String commandId = in.readUTF();
            String uploadId = in.readUTF();
            boolean accepted = in.readBoolean();
            MultipartExpiryCommandResult.Code code =
                    MultipartExpiryCommandResult.Code.valueOf(in.readUTF());
            long revision = in.readLong();
            long fencingToken = in.readLong();
            MaintenanceTimeEvidence evidence = in.readBoolean()
                    ? readMaintenanceTimeEvidence(in) : null;
            return new MultipartExpiryCommandResult(
                    commandId, uploadId, accepted, code, revision,
                    fencingToken, evidence, readInstant(in), in.readUTF());
        });
    }
    static BucketNamespace decodeBucket(String value) {
        String[] f = value.split("\\t", -1);
        String configJson = f.length > 2 && !f[2].isEmpty()
                ? new String(Base64.getUrlDecoder().decode(f[2]), StandardCharsets.UTF_8)
                : "";
        return new BucketNamespace(f[0], Long.parseLong(f[1]), configJson);
    }
    static String encodeBuckets(List<BucketNamespace> buckets) {
        return buckets.stream().map(ControlPlaneCodec::encode).reduce((left, right) -> left + "\\n" + right).orElse("");
    }
    static List<BucketNamespace> decodeBuckets(String value) {
        if (value.isEmpty()) return List.of();
        return java.util.Arrays.stream(value.split("\\n", -1)).map(ControlPlaneCodec::decodeBucket).toList();
    }
    static String encode(ObjectReferenceGeneration r) {
        String base = String.join("\t", r.bucket(), r.objectKey(), Long.toString(r.generation()), r.operationId(), r.artifactId(),
                Long.toString(r.length()), r.sha256(), r.topologyEpoch(), r.policyEpoch(),
                r.replicas().stream().sorted().map(NodeIdentity::toString).reduce((a,b) -> a + "," + b).orElse(""),
                encodeMetadata(r.metadata()), r.storageLayout().name(),
                encodeEcShards(r.ecShards(), r.storageLayout()));
        if (r.metadata().objectConfigJson().isEmpty()) {
            return base;
        }
        return base + "\t" + Base64.getUrlEncoder().withoutPadding().encodeToString(
                r.metadata().objectConfigJson().getBytes(StandardCharsets.UTF_8));
    }
    static ObjectReferenceGeneration decodeReference(String value) {
        String[] f = value.split("\\t", -1);
        List<NodeIdentity> replicas = f[9].isEmpty() ? List.of() : java.util.Arrays.stream(f[9].split(",")).map(NodeIdentity::parse).toList();
        ClusterObjectMetadata metadata = f.length > 10
                ? decodeMetadata(f[10]) : ClusterObjectMetadata.EMPTY;
        ClusterStorageLayout layout = f.length > 11
                ? ClusterStorageLayout.valueOf(f[11]) : ClusterStorageLayout.WHOLE_OBJECT_REPLICATED;
        List<EcShardReference> ecShards = f.length > 12
                ? decodeEcShards(f[12], layout) : List.of();
        if (f.length > 13 && !f[13].isEmpty()) {
            metadata = metadata.withObjectConfigJson(
                    new String(Base64.getUrlDecoder().decode(f[13]), StandardCharsets.UTF_8));
        }
        return new ObjectReferenceGeneration(f[0], f[1], Long.parseLong(f[2]), f[3], f[4],
                Long.parseLong(f[5]), f[6], f[7], f[8], replicas, metadata, layout, ecShards);
    }

    static String encodeVersionedPublishResult(ClusterVersionedPublishResult result) {
        return encodeBinary(out -> {
            out.writeUTF(encode(result.reference()));
            writeNullableText(out, result.versionId());
        });
    }

    static ClusterVersionedPublishResult decodeVersionedPublishResult(String encoded) {
        return decodeBinary(encoded, in -> new ClusterVersionedPublishResult(
                decodeReference(in.readUTF()), readNullableText(in)));
    }

    static String encodeDeleteVersionResult(ClusterDeleteVersionResult result) {
        return encodeBinary(out -> {
            out.writeUTF(result.bucket());
            out.writeUTF(result.objectKey());
            writeNullableText(out, result.versionId());
            out.writeBoolean(result.deleteMarker());
            writeNullableText(out, result.deleteMarkerVersionId());
        });
    }

    static ClusterDeleteVersionResult decodeDeleteVersionResult(String encoded) {
        return decodeBinary(encoded, in -> new ClusterDeleteVersionResult(
                in.readUTF(), in.readUTF(), readNullableText(in),
                in.readBoolean(), readNullableText(in)));
    }

    static void writeObjectVersionRecord(
            DataOutputStream out, ClusterObjectVersionRecord record) throws IOException {
        out.writeUTF(record.bucket());
        out.writeUTF(record.objectKey());
        out.writeUTF(record.versionId());
        out.writeBoolean(record.deleteMarker());
        out.writeBoolean(record.latest());
        writeInstant(out, record.lastModified());
        out.writeBoolean(record.reference() != null);
        if (record.reference() != null) {
            out.writeUTF(encode(record.reference()));
        }
        writeMap(out, record.versionTags());
    }

    static ClusterObjectVersionRecord readObjectVersionRecord(
            DataInputStream in) throws IOException {
        String bucket = in.readUTF();
        String key = in.readUTF();
        String versionId = in.readUTF();
        boolean deleteMarker = in.readBoolean();
        boolean latest = in.readBoolean();
        Instant lastModified = readInstant(in);
        ObjectReferenceGeneration ref = in.readBoolean() ? decodeReference(in.readUTF()) : null;
        Map<String, String> tags = readMap(in);
        return new ClusterObjectVersionRecord(
                bucket, key, versionId, deleteMarker, latest, lastModified, ref, tags);
    }

    static String encodeObjectVersionRecord(ClusterObjectVersionRecord record) {
        return encodeBinary(out -> writeObjectVersionRecord(out, record));
    }

    static ClusterObjectVersionRecord decodeObjectVersionRecord(String encoded) {
        return decodeBinary(encoded, ControlPlaneCodec::readObjectVersionRecord);
    }

    static String encodeObjectVersionRecords(List<ClusterObjectVersionRecord> records) {
        return encodeBinary(out -> {
            out.writeInt(records.size());
            for (ClusterObjectVersionRecord record : records) {
                writeObjectVersionRecord(out, record);
            }
        });
    }

    static List<ClusterObjectVersionRecord> decodeObjectVersionRecords(String encoded) {
        return decodeBinary(encoded, in -> {
            int count = readCount(in, "object version record");
            List<ClusterObjectVersionRecord> list = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                list.add(readObjectVersionRecord(in));
            }
            return List.copyOf(list);
        });
    }

    static void writeClusterMember(DataOutputStream out, ClusterMember member) throws IOException {
        out.writeUTF(member.name());
        out.writeUTF(member.identity().toString());
        out.writeUTF(member.host());
        out.writeInt(member.controlPort());
        out.writeUTF(member.dataHost());
        out.writeInt(member.dataPort());
        out.writeUTF(member.failureDomain());
    }

    static ClusterMember readClusterMember(DataInputStream in) throws IOException {
        return new ClusterMember(
                in.readUTF(),
                NodeIdentity.parse(in.readUTF()),
                in.readUTF(),
                in.readInt(),
                in.readUTF(),
                in.readInt(),
                in.readUTF());
    }

    static void writeWeightedClusterMember(DataOutputStream out, ClusterMember member) throws IOException {
        writeClusterMember(out, member);
        out.writeInt(member.capacityWeight());
    }

    static ClusterMember readWeightedClusterMember(DataInputStream in) throws IOException {
        ClusterMember base = readClusterMember(in);
        int weight = in.readInt();
        return base.withCapacityWeight(weight);
    }

    static void writeMembershipSnapshot(
            DataOutputStream out, MembershipSnapshot snapshot) throws IOException {
        out.writeUTF(snapshot.topologyEpoch());
        out.writeUTF(snapshot.policyEpoch());
        out.writeInt(snapshot.voters().size());
        for (ClusterMember member : snapshot.voters()) {
            writeClusterMember(out, member);
        }
        List<NodeIdentity> decom = snapshot.decommissioningVoters().stream().sorted().toList();
        out.writeInt(decom.size());
        for (NodeIdentity id : decom) {
            out.writeUTF(id.toString());
        }
    }

    static void writeWeightedMembershipSnapshot(
            DataOutputStream out, MembershipSnapshot snapshot) throws IOException {
        out.writeUTF(snapshot.topologyEpoch());
        out.writeUTF(snapshot.policyEpoch());
        out.writeInt(snapshot.voters().size());
        for (ClusterMember member : snapshot.voters()) {
            writeWeightedClusterMember(out, member);
        }
        List<NodeIdentity> decom = snapshot.decommissioningVoters().stream().sorted().toList();
        out.writeInt(decom.size());
        for (NodeIdentity id : decom) {
            out.writeUTF(id.toString());
        }
    }

    static MembershipSnapshot readMembershipSnapshot(DataInputStream in) throws IOException {
        String topologyEpoch = in.readUTF();
        String policyEpoch = in.readUTF();
        int voterCount = readCount(in, "voter");
        List<ClusterMember> voters = new ArrayList<>(voterCount);
        for (int i = 0; i < voterCount; i++) {
            voters.add(readClusterMember(in));
        }
        int decomCount = readCount(in, "decommissioning voter");
        java.util.Set<NodeIdentity> decom = new java.util.LinkedHashSet<>();
        for (int i = 0; i < decomCount; i++) {
            decom.add(NodeIdentity.parse(in.readUTF()));
        }
        return new MembershipSnapshot(voters, topologyEpoch, policyEpoch, decom);
    }

    static MembershipSnapshot readWeightedMembershipSnapshot(DataInputStream in) throws IOException {
        String topologyEpoch = in.readUTF();
        String policyEpoch = in.readUTF();
        int voterCount = readCount(in, "voter");
        List<ClusterMember> voters = new ArrayList<>(voterCount);
        for (int i = 0; i < voterCount; i++) {
            voters.add(readWeightedClusterMember(in));
        }
        int decomCount = readCount(in, "decommissioning voter");
        java.util.Set<NodeIdentity> decom = new java.util.LinkedHashSet<>();
        for (int i = 0; i < decomCount; i++) {
            decom.add(NodeIdentity.parse(in.readUTF()));
        }
        return new MembershipSnapshot(voters, topologyEpoch, policyEpoch, decom);
    }

    static String encodeMembershipSnapshot(MembershipSnapshot snapshot) {
        return encodeBinary(out -> writeWeightedMembershipSnapshot(out, snapshot));
    }

    static MembershipSnapshot decodeMembershipSnapshot(String encoded) {
        return decodeBinary(encoded, ControlPlaneCodec::readWeightedMembershipSnapshot);
    }

    static void writeRepairCompactionResult(
            DataOutputStream out, RepairHistoryCompactionResult result) throws IOException {
        out.writeUTF(result.commandId());
        out.writeInt(result.compactedJobs());
        out.writeInt(result.compactedCommandResults());
        out.writeInt(result.remainingTerminalJobs());
        out.writeInt(result.activeJobsUntouched());
    }

    static RepairHistoryCompactionResult readRepairCompactionResult(
            DataInputStream in) throws IOException {
        return new RepairHistoryCompactionResult(
                in.readUTF(), in.readInt(), in.readInt(), in.readInt(), in.readInt());
    }

    static String encodeRepairCompactionResult(RepairHistoryCompactionResult result) {
        return encodeBinary(out -> writeRepairCompactionResult(out, result));
    }

    static RepairHistoryCompactionResult decodeRepairCompactionResult(String encoded) {
        return decodeBinary(encoded, ControlPlaneCodec::readRepairCompactionResult);
    }
    static String encode(ObjectDeletionTombstone tombstone) {
        return encodeBinary(out -> {
            out.writeUTF(tombstone.bucket()); out.writeUTF(tombstone.objectKey());
            out.writeLong(tombstone.generation()); out.writeUTF(tombstone.operationId());
            out.writeUTF(tombstone.deletedArtifactId()); out.writeLong(tombstone.deletedLength());
            out.writeUTF(tombstone.deletedSha256()); writeInstant(out, tombstone.deletedAt());
        });
    }
    static ObjectDeletionTombstone decodeTombstone(String encoded) {
        return decodeBinary(encoded, in -> new ObjectDeletionTombstone(
                in.readUTF(), in.readUTF(), in.readLong(), in.readUTF(),
                in.readUTF(), in.readLong(), in.readUTF(), readInstant(in)));
    }
    static String encode(ClusterMultipartUploadState state) {
        return encodeBinary(out -> {
            out.writeUTF(state.aggregateId()); out.writeUTF(state.bucketId());
            out.writeUTF(state.bucket()); out.writeUTF(state.objectKey());
            out.writeUTF(state.uploadId()); writeInstant(out, state.initiated());
            out.writeInt(state.parts().size());
            for (ClusterMultipartPart part : state.parts()) {
                out.writeInt(part.partNumber()); out.writeUTF(part.etag());
                out.writeLong(part.size()); writeInstant(out, part.lastModified());
            }
            out.writeBoolean(state.completed()); out.writeBoolean(state.aborted());
            out.writeLong(state.revision());
        });
    }
    static ClusterMultipartUploadState decodeMultipart(String encoded) {
        return decodeBinary(encoded, in -> {
            String aggregateId = in.readUTF(); String bucketId = in.readUTF();
            String bucket = in.readUTF(); String key = in.readUTF();
            String uploadId = in.readUTF(); Instant initiated = readInstant(in);
            int count = readCount(in, "multipart part");
            List<ClusterMultipartPart> parts = new ArrayList<>();
            for (int index = 0; index < count; index++) {
                parts.add(new ClusterMultipartPart(in.readInt(), in.readUTF(),
                        in.readLong(), readInstant(in)));
            }
            return new ClusterMultipartUploadState(aggregateId, bucketId, bucket, key,
                    uploadId, initiated, parts, in.readBoolean(), in.readBoolean(),
                    in.readLong());
        });
    }
    private static void writeMultipartSummary(
            DataOutputStream out, ClusterMultipartUploadSummary summary) throws IOException {
        out.writeUTF(summary.bucketId());
        out.writeUTF(summary.bucket());
        out.writeUTF(summary.objectKey());
        out.writeUTF(summary.uploadId());
        writeInstant(out, summary.initiated());
        writeInstant(out, summary.latestCommittedActivity());
        out.writeInt(summary.partCount());
        out.writeBoolean(summary.completed());
        out.writeBoolean(summary.aborted());
        out.writeLong(summary.revision());
    }
    private static ClusterMultipartUploadSummary readMultipartSummary(
            DataInputStream in) throws IOException {
        return new ClusterMultipartUploadSummary(
                in.readUTF(), in.readUTF(), in.readUTF(), in.readUTF(),
                readInstant(in), readInstant(in), in.readInt(),
                in.readBoolean(), in.readBoolean(), in.readLong());
    }
    static String encodeMultiparts(List<ClusterMultipartUploadState> uploads) {
        return encodeBinary(out -> {
            out.writeInt(uploads.size());
            for (ClusterMultipartUploadState upload : uploads) {
                out.writeUTF(encode(upload));
            }
        });
    }
    static List<ClusterMultipartUploadState> decodeMultiparts(String encoded) {
        return decodeBinary(encoded, in -> {
            int count = readCount(in, "multipart upload");
            List<ClusterMultipartUploadState> uploads = new ArrayList<>();
            for (int index = 0; index < count; index++) {
                uploads.add(decodeMultipart(in.readUTF()));
            }
            return List.copyOf(uploads);
        });
    }
    static String encodeMultipartSummary(ClusterMultipartUploadSummary summary) {
        return encodeBinary(out -> writeMultipartSummary(out, summary));
    }
    static ClusterMultipartUploadSummary decodeMultipartSummary(String encoded) {
        return decodeBinary(encoded, ControlPlaneCodec::readMultipartSummary);
    }
    static String encodeMultipartUploadPage(MultipartUploadPage page) {
        return encodeBinary(out -> {
            out.writeInt(page.uploads().size());
            for (ClusterMultipartUploadSummary upload : page.uploads()) {
                out.writeUTF(encodeMultipartSummary(upload));
            }
            out.writeBoolean(page.terminal());
            out.writeBoolean(page.nextExclusiveCursor() != null);
            if (page.nextExclusiveCursor() != null) {
                out.writeUTF(page.nextExclusiveCursor());
            }
        });
    }
    static MultipartUploadPage decodeMultipartUploadPage(String encoded) {
        return decodeBinary(encoded, in -> {
            int count = readCount(in, "multipart upload page");
            if (count > MultipartUploadPageQuery.MAXIMUM_LIMIT) {
                throw new IOException("multipart upload page exceeds hard limit");
            }
            List<ClusterMultipartUploadSummary> uploads = new ArrayList<>();
            for (int index = 0; index < count; index++) {
                uploads.add(decodeMultipartSummary(in.readUTF()));
            }
            boolean terminal = in.readBoolean();
            String cursor = in.readBoolean() ? in.readUTF() : null;
            return new MultipartUploadPage(
                    uploads, cursor, terminal, encoded.length() + 5L);
        });
    }
    static String encodeMultipartPartPage(MultipartPartPage page) {
        return encodeBinary(out -> {
            out.writeUTF(page.uploadId());
            out.writeInt(page.parts().size());
            for (ClusterMultipartPart part : page.parts()) {
                out.writeInt(part.partNumber());
                out.writeUTF(part.etag());
                out.writeLong(part.size());
                writeInstant(out, part.lastModified());
            }
            out.writeBoolean(page.terminal());
            out.writeBoolean(page.nextExclusiveCursor() != null);
            if (page.nextExclusiveCursor() != null) {
                out.writeInt(page.nextExclusiveCursor());
            }
        });
    }
    static MultipartPartPage decodeMultipartPartPage(String encoded) {
        return decodeBinary(encoded, in -> {
            String uploadId = in.readUTF();
            int count = readCount(in, "multipart part page");
            if (count > MultipartPartPageQuery.MAXIMUM_LIMIT) {
                throw new IOException("multipart part page exceeds hard limit");
            }
            List<ClusterMultipartPart> parts = new ArrayList<>();
            for (int index = 0; index < count; index++) {
                parts.add(new ClusterMultipartPart(in.readInt(), in.readUTF(),
                        in.readLong(), readInstant(in)));
            }
            boolean terminal = in.readBoolean();
            Integer cursor = in.readBoolean() ? in.readInt() : null;
            return new MultipartPartPage(
                    uploadId, parts, cursor, terminal, encoded.length() + 5L);
        });
    }

    private static String encodeEcShards(
            List<EcShardReference> shards, ClusterStorageLayout layout) {
        return encodeBinary(out -> {
            if (layout == ClusterStorageLayout.EC_PARAMETERIZED) {
                if (shards.isEmpty()) throw new IOException("parameterized EC shards are required");
                ClusterEcGeometry geometry = shards.get(0).geometry();
                out.writeInt(PARAMETERIZED_EC_REFERENCE_VERSION);
                out.writeInt(geometry.dataShards()); out.writeInt(geometry.parityShards());
                out.writeInt(shards.size());
                for (EcShardReference shard : shards) {
                    writeParameterizedEcShard(out, shard, geometry);
                }
            } else {
                out.writeInt(shards.size());
                for (EcShardReference shard : shards) writeEcShard(out, shard);
            }
        });
    }

    private static List<EcShardReference> decodeEcShards(
            String encoded, ClusterStorageLayout layout) {
        return decodeBinary(encoded, in -> {
            ClusterEcGeometry geometry = null;
            if (layout == ClusterStorageLayout.EC_PARAMETERIZED) {
                int version = in.readInt();
                if (version != PARAMETERIZED_EC_REFERENCE_VERSION) {
                    throw new IOException(
                            "unsupported parameterized EC reference version " + version);
                }
                geometry = ClusterEcGeometry.of(in.readInt(), in.readInt());
            }
            int count = readCount(in, "EC shard reference");
            List<EcShardReference> shards = new ArrayList<>();
            for (int index = 0; index < count; index++) {
                shards.add(layout == ClusterStorageLayout.EC_PARAMETERIZED
                        ? readParameterizedEcShard(in, geometry) : readEcShard(in));
            }
            return List.copyOf(shards);
        });
    }

    private static void writeEcShard(DataOutputStream out, EcShardReference shard) throws IOException {
        out.writeLong(shard.stripeIndex()); out.writeInt(shard.shardIndex());
        out.writeBoolean(shard.parity()); out.writeLong(shard.stripeLogicalLength());
        out.writeLong(shard.logicalDataLength()); out.writeUTF(shard.artifactId());
        out.writeLong(shard.storedLength()); out.writeUTF(shard.sha256());
        out.writeUTF(shard.location().toString());
    }

    private static EcShardReference readEcShard(DataInputStream in) throws IOException {
        return new EcShardReference(in.readLong(), in.readInt(), in.readBoolean(),
                in.readLong(), in.readLong(), in.readUTF(), in.readLong(), in.readUTF(),
                NodeIdentity.parse(in.readUTF()));
    }

    private static void writeParameterizedEcShard(
            DataOutputStream out,
            EcShardReference shard,
            ClusterEcGeometry geometry) throws IOException {
        if (!geometry.equals(shard.geometry())) {
            throw new IOException("parameterized EC shard geometry mismatch");
        }
        out.writeLong(shard.stripeIndex()); out.writeInt(shard.shardIndex());
        out.writeBoolean(shard.parity()); out.writeLong(shard.stripeLogicalLength());
        out.writeLong(shard.logicalDataLength()); out.writeUTF(shard.artifactId());
        out.writeLong(shard.storedLength()); out.writeUTF(shard.sha256());
        out.writeUTF(shard.location().toString());
    }

    private static EcShardReference readParameterizedEcShard(
            DataInputStream in, ClusterEcGeometry geometry) throws IOException {
        if (geometry == null || geometry.fixedEc42()) {
            throw new IOException("parameterized EC geometry is required");
        }
        return new EcShardReference(in.readLong(), in.readInt(),
                geometry.dataShards(), geometry.parityShards(), in.readBoolean(),
                in.readLong(), in.readLong(), in.readUTF(), in.readLong(), in.readUTF(),
                NodeIdentity.parse(in.readUTF()));
    }

    static String encodeReferencePage(ReferencePage page) {
        return encodeBinary(out -> {
            out.writeInt(page.references().size());
            for (ObjectReferenceGeneration reference : page.references()) {
                out.writeUTF(encode(reference));
            }
            out.writeBoolean(page.terminal());
            out.writeBoolean(page.nextExclusiveCursor() != null);
            if (page.nextExclusiveCursor() != null) {
                writeCursor(out, page.nextExclusiveCursor());
            }
        });
    }

    static ReferencePage decodeReferencePage(String encoded) {
        return decodeBinary(encoded, in -> {
            int count = readCount(in, "reference page");
            if (count > ReferencePageQuery.MAXIMUM_LIMIT) {
                throw new IOException("reference page exceeds hard limit");
            }
            List<ObjectReferenceGeneration> references = new ArrayList<>();
            for (int index = 0; index < count; index++) {
                references.add(decodeReference(in.readUTF()));
            }
            boolean terminal = in.readBoolean();
            ReferencePageQuery.Cursor cursor = in.readBoolean() ? readCursor(in) : null;
            return new ReferencePage(references, cursor, terminal);
        });
    }

    static String encode(RepairCommandResult result) { return encodeBinary(out -> writeRepairResult(out, result)); }
    static RepairCommandResult decodeRepairResult(String encoded) { return decodeBinary(encoded, ControlPlaneCodec::readRepairResult); }
    static String encode(RepairJob job) { return encodeBinary(out -> writeRepairJob(out, job)); }
    static RepairJob decodeRepairJob(String encoded) { return decodeBinary(encoded, ControlPlaneCodec::readRepairJob); }
    static String encodeRepairJobs(List<RepairJob> jobs) { return jobs.stream().map(ControlPlaneCodec::encode).reduce((a,b) -> a + "\n" + b).orElse(""); }
    static List<RepairJob> decodeRepairJobs(String encoded) {
        if (encoded.isEmpty()) return List.of();
        return java.util.Arrays.stream(encoded.split("\n", -1)).map(ControlPlaneCodec::decodeRepairJob).toList();
    }

    static void writeRepairJob(DataOutputStream out, RepairJob job) throws IOException {
        writeSpecification(out, job.specification()); out.writeUTF(job.state().name());
        out.writeLong(job.attemptNumber()); out.writeLong(job.claimGeneration());
        out.writeBoolean(job.claim() != null);
        if (job.claim() != null) {
            out.writeUTF(job.claim().owner().toString()); out.writeUTF(job.claim().processSession());
            writeInstant(out, job.claim().deadline()); out.writeLong(job.claim().attemptNumber()); out.writeLong(job.claim().claimGeneration());
        }
        writeNullableInstant(out, job.nextEligibleAt()); out.writeUTF(job.reason());
        writeInstant(out, job.createdAt()); writeInstant(out, job.updatedAt());
        out.writeInt(job.history().size()); for (RepairHistoryEntry entry : job.history()) writeHistory(out, entry);
        out.writeInt(job.commandResults().size()); for (RepairCommandResult result : job.commandResults()) writeRepairResult(out, result);
    }

    static RepairJob readRepairJob(DataInputStream in) throws IOException {
        RepairSpecification specification = readSpecification(in); RepairState state = RepairState.valueOf(in.readUTF());
        long attempt = in.readLong(), generation = in.readLong(); RepairClaim claim = null;
        if (in.readBoolean()) claim = new RepairClaim(NodeIdentity.parse(in.readUTF()), in.readUTF(), readInstant(in), in.readLong(), in.readLong());
        Instant eligible = readNullableInstant(in); String reason = in.readUTF(); Instant created = readInstant(in), updated = readInstant(in);
        int historyCount = readCount(in, "repair history"); List<RepairHistoryEntry> history = new ArrayList<>();
        for (int i = 0; i < historyCount; i++) history.add(readHistory(in));
        int resultCount = readCount(in, "repair results"); List<RepairCommandResult> results = new ArrayList<>();
        for (int i = 0; i < resultCount; i++) results.add(readRepairResult(in));
        return new RepairJob(specification, state, attempt, generation, claim, eligible, reason, created, updated, history, results);
    }

    static String encode(EcCleanupJob job) {
        return encodeBinary(out -> {
            if (job.retirement().parameterized()) {
                out.writeInt(PARAMETERIZED_CLEANUP_JOB_MAGIC);
                out.writeInt(EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION);
                writeParameterizedCleanupJob(out, job);
            } else {
                writeCleanupJob(out, job);
            }
        });
    }
    static EcCleanupJob decodeCleanupJob(String encoded) {
        return decodeBinary(encoded, ControlPlaneCodec::readCleanupJobEnvelope);
    }
    static String encodeCleanupJobs(List<EcCleanupJob> jobs) {
        return jobs.stream().map(ControlPlaneCodec::encode)
                .reduce((left, right) -> left + "\n" + right).orElse("");
    }
    static List<EcCleanupJob> decodeCleanupJobs(String encoded) {
        if (encoded.isEmpty()) return List.of();
        return java.util.Arrays.stream(encoded.split("\n", -1))
                .map(ControlPlaneCodec::decodeCleanupJob).toList();
    }

    static void writeCleanupJob(DataOutputStream out, EcCleanupJob job) throws IOException {
        if (!job.retirement().fixed()) {
            throw new IOException("historical cleanup encoding accepts only fixed retirement");
        }
        writeRetirement(out, job.retirement());
        writeCleanupJobState(out, job);
    }

    static void writeParameterizedCleanupJob(
            DataOutputStream out, EcCleanupJob job) throws IOException {
        if (!job.retirement().parameterized()) {
            throw new IOException("parameterized cleanup encoding requires version 2");
        }
        writeParameterizedRetirement(out, job.retirement());
        writeCleanupJobState(out, job);
    }

    private static void writeCleanupJobState(
            DataOutputStream out, EcCleanupJob job) throws IOException {
        out.writeUTF(job.state().name()); out.writeLong(job.attemptNumber());
        out.writeLong(job.claimGeneration()); out.writeBoolean(job.claim() != null);
        if (job.claim() != null) {
            out.writeUTF(job.claim().owner().toString());
            out.writeUTF(job.claim().processSession());
            out.writeLong(job.claim().claimGeneration());
            writeInstant(out, job.claim().deadline());
        }
        out.writeUTF(job.deletionToken()); out.writeUTF(job.reason());
        writeInstant(out, job.createdAt()); writeInstant(out, job.updatedAt());
        out.writeInt(job.events().size());
        for (EcCleanupEvent event : job.events()) {
            out.writeLong(event.sequence()); out.writeUTF(event.commandId());
            out.writeUTF(event.action()); writeNullableText(out,
                    event.from() == null ? null : event.from().name());
            out.writeUTF(event.to().name()); out.writeLong(event.claimGeneration());
            writeInstant(out, event.occurredAt()); out.writeUTF(event.reason());
        }
    }

    static EcCleanupJob readCleanupJob(DataInputStream in) throws IOException {
        return readCleanupJobState(in, readRetirement(in));
    }

    static EcCleanupJob readParameterizedCleanupJob(DataInputStream in) throws IOException {
        return readCleanupJobState(in, readParameterizedRetirement(in));
    }

    private static EcCleanupJob readCleanupJobEnvelope(DataInputStream in) throws IOException {
        if (!in.markSupported()) {
            throw new IOException("versioned cleanup envelope requires mark support");
        }
        in.mark(8);
        int marker = in.readInt();
        if (marker == PARAMETERIZED_CLEANUP_JOB_MAGIC) {
            int version = in.readInt();
            if (version != EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION) {
                throw new IOException("unsupported embedded retirement version " + version);
            }
            return readParameterizedCleanupJob(in);
        }
        in.reset();
        return readCleanupJob(in);
    }

    private static EcCleanupJob readCleanupJobState(
            DataInputStream in, EcArtifactRetirement retirement) throws IOException {
        EcCleanupState state = EcCleanupState.valueOf(in.readUTF());
        long attempt = in.readLong(), generation = in.readLong();
        EcCleanupClaim claim = null;
        if (in.readBoolean()) claim = new EcCleanupClaim(NodeIdentity.parse(in.readUTF()),
                in.readUTF(), in.readLong(), readInstant(in));
        String deletionToken = in.readUTF(), reason = in.readUTF();
        Instant created = readInstant(in), updated = readInstant(in);
        int eventCount = readCount(in, "cleanup event");
        List<EcCleanupEvent> events = new ArrayList<>();
        for (int i = 0; i < eventCount; i++) {
            long sequence = in.readLong(); String commandId = in.readUTF();
            String action = in.readUTF(); String from = readNullableText(in);
            events.add(new EcCleanupEvent(sequence, commandId, action,
                    from == null ? null : EcCleanupState.valueOf(from),
                    EcCleanupState.valueOf(in.readUTF()), in.readLong(),
                    readInstant(in), in.readUTF()));
        }
        return new EcCleanupJob(retirement, state, attempt, generation, claim,
                deletionToken, reason, created, updated, events);
    }

    private static void writeRetirement(
            DataOutputStream out, EcArtifactRetirement retirement) throws IOException {
        if (!retirement.fixed()) {
            throw new IOException("historical retirement encoding accepts only version 1");
        }
        out.writeUTF(retirement.retirementId().value()); out.writeUTF(retirement.bucket());
        out.writeUTF(retirement.objectKey()); out.writeLong(retirement.replacementGeneration());
        out.writeUTF(retirement.replacementOperationId());
        writeEcShard(out, retirement.retiredShard());
        out.writeUTF(retirement.topologyEpoch()); out.writeUTF(retirement.policyEpoch());
    }

    private static EcArtifactRetirement readRetirement(DataInputStream in) throws IOException {
        return new EcArtifactRetirement(new EcArtifactRetirementId(in.readUTF()),
                in.readUTF(), in.readUTF(), in.readLong(), in.readUTF(),
                readEcShard(in), in.readUTF(), in.readUTF());
    }

    private static void writeParameterizedRetirement(
            DataOutputStream out, EcArtifactRetirement retirement) throws IOException {
        if (!retirement.parameterized()) {
            throw new IOException("parameterized retirement encoding requires version 2");
        }
        out.writeInt(EcArtifactRetirementId.PARAMETERIZED_IDENTITY_VERSION);
        out.writeUTF(retirement.retirementId().value());
        out.writeUTF(ControlPlaneCodec.encode(retirement.replacementReference()));
        out.writeUTF(retirement.bucket()); out.writeUTF(retirement.objectKey());
        out.writeLong(retirement.replacementGeneration());
        out.writeUTF(retirement.replacementOperationId());
        ClusterEcGeometry geometry = retirement.retiredShard().geometry();
        out.writeInt(geometry.dataShards()); out.writeInt(geometry.parityShards());
        writeParameterizedEcShard(out, retirement.retiredShard(), geometry);
        out.writeUTF(retirement.topologyEpoch()); out.writeUTF(retirement.policyEpoch());
    }

    private static EcArtifactRetirement readParameterizedRetirement(
            DataInputStream in) throws IOException {
        int identityVersion = in.readInt();
        if (identityVersion != EcArtifactRetirementId.PARAMETERIZED_IDENTITY_VERSION) {
            throw new IOException("unsupported EC retirement identity version "
                    + identityVersion);
        }
        EcArtifactRetirementId id = new EcArtifactRetirementId(in.readUTF());
        ObjectReferenceGeneration replacement = decodeReference(in.readUTF());
        String bucket = in.readUTF(); String key = in.readUTF();
        long generation = in.readLong(); String operation = in.readUTF();
        ClusterEcGeometry geometry = ClusterEcGeometry.of(in.readInt(), in.readInt());
        EcShardReference retired = readParameterizedEcShard(in, geometry);
        return new EcArtifactRetirement(id, bucket, key, generation, operation,
                retired, in.readUTF(), in.readUTF(),
                EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION,
                replacement);
    }

    static void writeRepairResult(DataOutputStream out, RepairCommandResult result) throws IOException {
        out.writeUTF(result.commandId()); out.writeUTF(result.jobId().value()); out.writeBoolean(result.accepted());
        out.writeUTF(result.code().name()); writeNullableText(out, result.state() == null ? null : result.state().name());
        out.writeLong(result.attemptNumber()); out.writeLong(result.claimGeneration()); writeInstant(out, result.occurredAt()); out.writeUTF(result.reason());
    }

    static RepairCommandResult readRepairResult(DataInputStream in) throws IOException {
        String commandId = in.readUTF(); RepairJobId jobId = new RepairJobId(in.readUTF()); boolean accepted = in.readBoolean();
        RepairCommandResult.Code code = RepairCommandResult.Code.valueOf(in.readUTF()); String stateName = readNullableText(in);
        return new RepairCommandResult(commandId, jobId, accepted, code, stateName == null ? null : RepairState.valueOf(stateName),
                in.readLong(), in.readLong(), readInstant(in), in.readUTF());
    }

    private static String encodeMetadata(ClusterObjectMetadata metadata) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(write(out -> writeMetadata(out, metadata)));
    }

    private static ClusterObjectMetadata decodeMetadata(String encoded) {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(
                Base64.getUrlDecoder().decode(encoded)))) {
            return readMetadata(in);
        } catch (IOException failure) {
            throw new IllegalArgumentException("invalid committed object metadata", failure);
        }
    }

    private static void writeMetadata(DataOutputStream out, ClusterObjectMetadata metadata) throws IOException {
        out.writeUTF(metadata.storageClass());
        out.writeUTF(metadata.etag());
        out.writeLong(metadata.createdAt().toEpochMilli());
        writeMap(out, metadata.userMetadata());
        writeMap(out, metadata.objectTags());
    }

    private static ClusterObjectMetadata readMetadata(DataInputStream in) throws IOException {
        String storageClass = in.readUTF();
        String etag = in.readUTF();
        Instant createdAt = Instant.ofEpochMilli(in.readLong());
        return new ClusterObjectMetadata(storageClass, readMap(in), readMap(in), etag, createdAt);
    }

    private static void writeMap(DataOutputStream out, Map<String, String> values) throws IOException {
        Map<String, String> sorted = new TreeMap<>(values);
        out.writeInt(sorted.size());
        for (Map.Entry<String, String> entry : sorted.entrySet()) {
            out.writeUTF(entry.getKey());
            out.writeUTF(entry.getValue());
        }
    }

    private static Map<String, String> readMap(DataInputStream in) throws IOException {
        int count = readCount(in, "map");
        Map<String, String> values = new TreeMap<>();
        for (int index = 0; index < count; index++) values.put(in.readUTF(), in.readUTF());
        return values;
    }

    private static void writeCommandHeader(DataOutputStream out, RepairCommands.Command command) throws IOException {
        out.writeUTF(command.commandId()); out.writeUTF(command.jobId().value()); writeInstant(out, command.occurredAt());
    }

    private static void writeCursor(
            DataOutputStream out, ReferencePageQuery.Cursor cursor) throws IOException {
        out.writeUTF(cursor.bucket());
        out.writeUTF(cursor.objectKey());
        out.writeLong(cursor.generation());
    }

    private static ReferencePageQuery.Cursor readCursor(DataInputStream in) throws IOException {
        return new ReferencePageQuery.Cursor(in.readUTF(), in.readUTF(), in.readLong());
    }

    private static void writeFence(DataOutputStream out, long generation, NodeIdentity owner, String session) throws IOException {
        out.writeLong(generation); out.writeUTF(owner.toString()); out.writeUTF(session);
    }

    private static void writeSpecification(DataOutputStream out, RepairSpecification specification) throws IOException {
        out.writeUTF(specification.jobId().value()); out.writeUTF(specification.bucket()); out.writeUTF(specification.objectKey());
        out.writeLong(specification.referenceGeneration()); out.writeUTF(specification.artifactId()); out.writeUTF(specification.target().toString());
        out.writeLong(specification.length()); out.writeUTF(specification.sha256()); out.writeUTF(specification.topologyEpoch());
        out.writeUTF(specification.policyEpoch()); RepairRetryPolicy retry = specification.retryPolicy();
        out.writeInt(retry.maximumAttempts()); out.writeLong(retry.initialBackoff().toMillis());
        out.writeLong(retry.maximumBackoff().toMillis()); out.writeLong(retry.maximumClaimDuration().toMillis());
    }

    private static RepairSpecification readSpecification(DataInputStream in) throws IOException {
        RepairJobId id = new RepairJobId(in.readUTF()); String bucket = in.readUTF(), key = in.readUTF(); long generation = in.readLong();
        String artifact = in.readUTF(); NodeIdentity target = NodeIdentity.parse(in.readUTF()); long length = in.readLong();
        String sha = in.readUTF(), topology = in.readUTF(), policy = in.readUTF();
        RepairRetryPolicy retry = new RepairRetryPolicy(in.readInt(), Duration.ofMillis(in.readLong()),
                Duration.ofMillis(in.readLong()), Duration.ofMillis(in.readLong()));
        return new RepairSpecification(id, bucket, key, generation, artifact, target, length, sha, topology, policy, retry);
    }

    private static void writeHistory(DataOutputStream out, RepairHistoryEntry entry) throws IOException {
        out.writeUTF(entry.commandId()); out.writeUTF(entry.event());
        writeNullableText(out, entry.fromState() == null ? null : entry.fromState().name()); out.writeUTF(entry.toState().name());
        writeInstant(out, entry.occurredAt()); out.writeLong(entry.attemptNumber()); out.writeLong(entry.claimGeneration());
        writeNullableIdentity(out, entry.owner()); writeNullableText(out, entry.processSession()); out.writeUTF(entry.reason());
        writeNullableIdentity(out, entry.sourceHint());
    }

    private static RepairHistoryEntry readHistory(DataInputStream in) throws IOException {
        String command = in.readUTF(), event = in.readUTF(), fromName = readNullableText(in); RepairState to = RepairState.valueOf(in.readUTF());
        Instant occurred = readInstant(in); long attempt = in.readLong(), generation = in.readLong(); NodeIdentity owner = readNullableIdentity(in);
        String session = readNullableText(in), reason = in.readUTF(); NodeIdentity source = readNullableIdentity(in);
        return new RepairHistoryEntry(command, event, fromName == null ? null : RepairState.valueOf(fromName), to, occurred,
                attempt, generation, owner, session, reason, source);
    }

    private static void writeInstant(DataOutputStream out, Instant value) throws IOException {
        out.writeLong(value.getEpochSecond()); out.writeInt(value.getNano());
    }
    private static Instant readInstant(DataInputStream in) throws IOException { return Instant.ofEpochSecond(in.readLong(), in.readInt()); }
    private static void writeNullableInstant(DataOutputStream out, Instant value) throws IOException {
        out.writeBoolean(value != null); if (value != null) writeInstant(out, value);
    }
    private static Instant readNullableInstant(DataInputStream in) throws IOException { return in.readBoolean() ? readInstant(in) : null; }
    private static void writeNullableIdentity(DataOutputStream out, NodeIdentity value) throws IOException {
        writeNullableText(out, value == null ? null : value.toString());
    }
    private static NodeIdentity readNullableIdentity(DataInputStream in) throws IOException {
        String value = readNullableText(in); return value == null ? null : NodeIdentity.parse(value);
    }
    private static void writeNullableText(DataOutputStream out, String value) throws IOException {
        out.writeBoolean(value != null); if (value != null) out.writeUTF(value);
    }
    private static String readNullableText(DataInputStream in) throws IOException { return in.readBoolean() ? in.readUTF() : null; }
    private static int readCount(DataInputStream in, String name) throws IOException {
        int count = in.readInt(); if (count < 0 || count > 1_000_000) throw new IOException("invalid " + name + " count"); return count;
    }
    private static int readRepairVersion(
            DataInputStream in, int type) throws IOException {
        int version = in.readInt();
        if (version == REPAIR_COMMAND_VERSION
                || type == 21 && version == FENCED_REPAIR_ENSURE_VERSION) {
            return version;
        }
        throw new IOException("unsupported repair command type/version "
                + type + "/" + version);
    }

    private static void requireRepairVersion(DataInputStream in) throws IOException {
        int version = in.readInt(); if (version != REPAIR_COMMAND_VERSION) throw new IOException("unsupported repair command version " + version);
    }

    private static int readMaintenanceCycleVersion(
            DataInputStream in) throws IOException {
        int version = in.readInt();
        if (version != LEGACY_MAINTENANCE_CYCLE_COMMAND_VERSION
                && version != MAINTENANCE_CYCLE_COMMAND_VERSION) {
            throw new IOException("unsupported maintenance cycle command version "
                    + version);
        }
        return version;
    }

    private static void writeMaintenanceTimeEvidence(
            DataOutputStream out, MaintenanceTimeEvidence evidence)
            throws IOException {
        out.writeUTF(evidence.mode().name());
        writeInstant(out, evidence.authoritativeAt());
        out.writeInt(evidence.signers().size());
        for (NodeIdentity signer : evidence.signers()) {
            out.writeUTF(signer.toString());
        }
        out.writeInt(evidence.presentedAttestations());
        out.writeLong(evidence.selectedSkewMillis());
    }

    private static MaintenanceTimeEvidence readMaintenanceTimeEvidence(
            DataInputStream in) throws IOException {
        MaintenanceTimeEvidence.Mode mode =
                MaintenanceTimeEvidence.Mode.valueOf(in.readUTF());
        Instant authoritativeAt = readInstant(in);
        int signerCount = in.readInt();
        if (signerCount < 0
                || signerCount > MaintenanceTimeProof.MAXIMUM_ATTESTATIONS) {
            throw new IOException(
                    "maintenance time evidence signer count is invalid");
        }
        List<NodeIdentity> signers = new ArrayList<>(signerCount);
        for (int index = 0; index < signerCount; index++) {
            signers.add(NodeIdentity.parse(in.readUTF()));
        }
        return new MaintenanceTimeEvidence(
                mode, authoritativeAt, signers, in.readInt(), in.readLong());
    }

    static void writeMultipartExpiryPolicy(
            DataOutputStream out, MultipartExpiryPolicy policy) throws IOException {
        out.writeInt(policy.policyVersion());
        out.writeLong(policy.idleAgeSeconds());
        out.writeInt(policy.digest().length);
        out.write(policy.digest());
    }

    static MultipartExpiryPolicy readMultipartExpiryPolicy(
            DataInputStream in) throws IOException {
        int version = in.readInt();
        long idleAgeSeconds = in.readLong();
        int digestLength = in.readInt();
        byte[] digest = in.readNBytes(digestLength);
        return new MultipartExpiryPolicy(version, idleAgeSeconds, digest);
    }

    static String encodeMultipartExpiryPolicyQuery(MultipartExpiryPolicy policy) {
        return java.util.Base64.getEncoder()
                .encodeToString(write(out -> writeMultipartExpiryPolicy(out, policy)));
    }

    static java.util.Optional<MultipartExpiryPolicy> decodeMultipartExpiryPolicyQuery(
            String value) {
        if (value == null || value.isBlank()) {
            return java.util.Optional.empty();
        }
        try {
            return java.util.Optional.of(readMultipartExpiryPolicy(
                    new DataInputStream(
                            new ByteArrayInputStream(
                                    java.util.Base64.getDecoder().decode(value)))));
        } catch (IOException e) {
            throw new IllegalStateException(
                    "multipart expiry policy query is corrupted", e);
        }
    }

    private static void writeMaintenanceTimeProofV2(
            DataOutputStream out, MaintenanceTimeProofV2 proof) throws IOException {
        out.writeInt(proof.attestations().size());
        for (MaintenanceTimeAttestation attestation : proof.attestations()) {
            out.writeUTF(attestation.signer().toString());
            writeInstant(out, attestation.observedAt());
            out.writeUTF(attestation.certificateDerBase64());
            out.writeUTF(attestation.signatureBase64());
        }
    }

    private static MaintenanceTimeProofV2 readMaintenanceTimeProofV2(
            DataInputStream in,
            MaintenanceTimeChallengeV2 challenge) throws IOException {
        int count = in.readInt();
        if (count < 1 || count > MaintenanceTimeProofV2.MAXIMUM_ATTESTATIONS) {
            throw new IOException(
                    "maintenance v2 time attestation count is outside fixed bounds");
        }
        List<MaintenanceTimeAttestation> attestations = new ArrayList<>(count);
        for (int index = 0; index < count; index++) {
            attestations.add(new MaintenanceTimeAttestation(
                    NodeIdentity.parse(in.readUTF()),
                    readInstant(in), in.readUTF(), in.readUTF()));
        }
        return new MaintenanceTimeProofV2(challenge, attestations);
    }

    private static void writeMaintenanceTimeProof(
            DataOutputStream out, MaintenanceTimeProof proof) throws IOException {
        out.writeInt(proof.attestations().size());
        for (MaintenanceTimeAttestation attestation : proof.attestations()) {
            out.writeUTF(attestation.signer().toString());
            writeInstant(out, attestation.observedAt());
            out.writeUTF(attestation.certificateDerBase64());
            out.writeUTF(attestation.signatureBase64());
        }
    }

    private static MaintenanceTimeProof readMaintenanceTimeProof(
            DataInputStream in,
            MaintenanceTimeChallenge challenge) throws IOException {
        int count = in.readInt();
        if (count < 1 || count > MaintenanceTimeProof.MAXIMUM_ATTESTATIONS) {
            throw new IOException(
                    "maintenance time attestation count is outside fixed bounds");
        }
        List<MaintenanceTimeAttestation> attestations = new ArrayList<>(count);
        for (int index = 0; index < count; index++) {
            attestations.add(new MaintenanceTimeAttestation(
                    NodeIdentity.parse(in.readUTF()),
                    readInstant(in), in.readUTF(), in.readUTF()));
        }
        return new MaintenanceTimeProof(challenge, attestations);
    }

    private static void writeMaintenanceFence(
            DataOutputStream out, MaintenanceCycleFence fence) throws IOException {
        out.writeUTF(fence.taskId());
        writeInstant(out, fence.cycleDue());
        out.writeUTF(fence.owner().toString());
        out.writeUTF(fence.processSession());
        out.writeLong(fence.leaderTerm());
        out.writeLong(fence.fencingToken());
    }

    private static MaintenanceCycleFence readMaintenanceFence(
            DataInputStream in) throws IOException {
        return new MaintenanceCycleFence(
                in.readUTF(), readInstant(in), NodeIdentity.parse(in.readUTF()),
                in.readUTF(), in.readLong(), in.readLong());
    }
    private static int readCleanupQueryVersion(DataInputStream in) throws IOException {
        int version = in.readInt();
        if (version == CLEANUP_COMMAND_VERSION
                || version == PARAMETERIZED_CLEANUP_COMMAND_VERSION) {
            return version;
        }
        throw new IOException("unsupported cleanup query version " + version);
    }

    private static int readCleanupVersion(
            DataInputStream in, int type) throws IOException {
        int version = in.readInt();
        if (version == CLEANUP_COMMAND_VERSION
                || version == PARAMETERIZED_CLEANUP_COMMAND_VERSION) {
            return version;
        }
        throw new IOException("unsupported cleanup type/version " + type + "/" + version);
    }

    private static void requireSupportedCleanupVersion(int version) {
        if (version != CLEANUP_COMMAND_VERSION
                && version != PARAMETERIZED_CLEANUP_COMMAND_VERSION) {
            throw new IllegalArgumentException(
                    "unsupported cleanup query version " + version);
        }
    }
    private static void requireParameterizedEcCommandVersion(
            DataInputStream in) throws IOException {
        int version = in.readInt();
        if (version != PARAMETERIZED_EC_COMMAND_VERSION) {
            throw new IOException(
                    "unsupported parameterized EC command version " + version);
        }
    }
    private static void requireParameterizedEcRebalanceCommandVersion(
            DataInputStream in) throws IOException {
        int version = in.readInt();
        if (version != PARAMETERIZED_EC_REBALANCE_COMMAND_VERSION) {
            throw new IOException(
                    "unsupported parameterized EC rebalance command version " + version);
        }
    }

    private static String encodeBinary(IoWriter writer) { return Base64.getUrlEncoder().withoutPadding().encodeToString(write(writer)); }
    private static <T> T decodeBinary(String encoded, IoReader<T> reader) {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(Base64.getUrlDecoder().decode(encoded)))) {
            T value = reader.read(in); if (in.available() != 0) throw new IOException("trailing encoded control data"); return value;
        } catch (IOException | IllegalArgumentException failure) { throw new IllegalArgumentException("invalid encoded control data", failure); }
    }

    private static byte[] write(IoWriter writer) {
        try { ByteArrayOutputStream bytes = new ByteArrayOutputStream(); try (DataOutputStream out = new DataOutputStream(bytes)) { writer.write(out); } return bytes.toByteArray(); }
        catch (IOException impossible) { throw new UncheckedIOException(impossible); }
    }
    @FunctionalInterface private interface IoWriter { void write(DataOutputStream out) throws IOException; }
    @FunctionalInterface private interface IoReader<T> { T read(DataInputStream in) throws IOException; }
    sealed interface Command permits CreateBucket, SaveBucket, DeleteBucket,
            Publish, PublishVersioned, UpdateObjectMetadata, RenameObject,
            CreateDeleteMarker, DeleteObjectVersion, UpdateObjectVersionTags,
            QueryLatestObjectVersion, QueryObjectVersion, QueryObjectVersions,
            ProposeMembershipChange, CompactRepairHistory,
            DeleteObject, SaveMultipart,
            EcPublish, RebalanceEc, RebalanceEcParameterized, QueryMembership, QueryBucket,
            QueryReference, QueryBuckets, QueryReferences, QueryObjectGeneration, QueryTombstone,
            QueryMultipart, QueryMultiparts, QueryMultipartUploads,
            QueryMultipartUploadPage, QueryMultipartSummary, QueryMultipartPartPage,
            RepairWrite, QueryRepair, QueryRepairs, CleanupWrite, QueryCleanup,
            QueryCleanups, MaintenanceCycleWrite, QueryMaintenanceCycle,
            MultipartExpiryWrite, MultipartExpiryWriteV2, QueryMultipartExpiry,
            CommitMultipartExpiryPolicy, QueryMultipartExpiryPolicy {}
    record CreateBucket(String bucket) implements Command {}
    record SaveBucket(String bucket, String configJson) implements Command {}
    record DeleteBucket(String bucket) implements Command {}
    record PublishVersioned(
            String bucket,
            String key,
            long priorGeneration,
            String operationId,
            String artifactId,
            long length,
            String sha256,
            String topologyEpoch,
            String policyEpoch,
            List<NodeIdentity> replicas,
            ClusterObjectMetadata metadata,
            ClusterWritePrecondition precondition,
            boolean bucketVersioningEnabled,
            String versionId) implements Command {
        PublishVersioned {
            replicas = replicas.stream().distinct().sorted(Comparator.naturalOrder()).toList();
        }
    }
    record UpdateObjectMetadata(
            String bucket,
            String key,
            long expectedGeneration,
            String operationId,
            ClusterObjectMetadata metadata) implements Command {}
    record RenameObject(
            String bucket,
            String oldKey,
            String newKey,
            String operationId,
            Instant renamedAt) implements Command {}
    record CreateDeleteMarker(
            String bucket,
            String key,
            String versionId,
            boolean bucketVersioningEnabled,
            Instant deletedAt) implements Command {}
    record DeleteObjectVersion(
            String bucket,
            String key,
            String versionId,
            Instant deletedAt) implements Command {}
    record UpdateObjectVersionTags(
            String bucket,
            String key,
            String versionId,
            Map<String, String> tags) implements Command {}
    record QueryLatestObjectVersion(String bucket, String key) implements Command {}
    record QueryObjectVersion(String bucket, String key, String versionId) implements Command {}
    record QueryObjectVersions(String bucket, String prefix) implements Command {}
    record ProposeMembershipChange(MembershipChangeProposal proposal) implements Command {}
    record CompactRepairHistory(RepairHistoryCompactionProposal proposal) implements Command {}
    record DeleteObject(ObjectDeleteProposal proposal) implements Command {}
    record SaveMultipart(MultipartStateProposal proposal) implements Command {}
    record Publish(String bucket, String key, long priorGeneration, String operationId, String artifactId, long length,
                   String sha256, String topologyEpoch, String policyEpoch, List<NodeIdentity> replicas,
                   ClusterObjectMetadata metadata) implements Command {
        Publish { replicas = replicas.stream().distinct().sorted(Comparator.naturalOrder()).toList(); }
    }
    sealed interface EcPublish extends Command permits PublishEc, PublishEcParameterized {
        String bucket();
        String key();
        long priorGeneration();
        String operationId();
        long objectLength();
        String objectSha256();
        String topologyEpoch();
        String policyEpoch();
        List<EcShardReference> shards();
        ClusterObjectMetadata metadata();
    }
    record PublishEc(
            String bucket, String key, long priorGeneration, String operationId,
            long objectLength, String objectSha256, String topologyEpoch, String policyEpoch,
            List<EcShardReference> shards, ClusterObjectMetadata metadata) implements EcPublish {
        PublishEc { shards = shards.stream().sorted().toList(); }
    }
    record PublishEcParameterized(
            String bucket, String key, long priorGeneration, String operationId,
            long objectLength, String objectSha256, String topologyEpoch, String policyEpoch,
            List<EcShardReference> shards, ClusterObjectMetadata metadata) implements EcPublish {
        PublishEcParameterized { shards = shards.stream().sorted().toList(); }
    }
    record RebalanceEc(
            String bucket, String key, long priorGeneration, String operationId,
            long objectLength, String objectSha256, String topologyEpoch, String policyEpoch,
            List<EcShardReference> targetShards, ClusterObjectMetadata metadata) implements Command {
        RebalanceEc { targetShards = targetShards.stream().sorted().toList(); }
    }
    record RebalanceEcParameterized(
            String operationId,
            ObjectReferenceGeneration observedReference,
            List<EcShardReference> targetShards) implements Command {
        RebalanceEcParameterized {
            if (operationId == null || operationId.isBlank()) {
                throw new IllegalArgumentException("rebalance operation ID is required");
            }
            java.util.Objects.requireNonNull(observedReference, "observedReference");
            targetShards = targetShards.stream().sorted().toList();
        }
    }
    record QueryMembership() implements Command {}
    record QueryBucket(String bucket) implements Command {}
    record QueryReference(String bucket, String key) implements Command {}
    record QueryBuckets() implements Command {}
    record QueryReferences(ReferencePageQuery query) implements Command {}
    record QueryObjectGeneration(String bucket, String key) implements Command {}
    record QueryTombstone(String bucket, String key) implements Command {}
    record QueryMultipart(String uploadId) implements Command {}
    record QueryMultiparts(String bucketId) implements Command {}
    record QueryMultipartUploads() implements Command {}
    record QueryMultipartUploadPage(MultipartUploadPageQuery query) implements Command {}
    record QueryMultipartSummary(String uploadId) implements Command {}
    record QueryMultipartPartPage(MultipartPartPageQuery query) implements Command {}
    record MaintenanceCycleWrite(
            MaintenanceCycleCommands.Command command) implements Command {}
    record QueryMaintenanceCycle(String taskId) implements Command {}
    record MultipartExpiryWrite(
            MultipartExpiryCommands.Expire command) implements Command {}
    record MultipartExpiryWriteV2(
            MultipartExpiryCommands.ExpireV2 command) implements Command {}
    record CommitMultipartExpiryPolicy(
            MultipartExpiryPolicyCommit command) implements Command {}
    record QueryMultipartExpiry(String uploadId) implements Command {}
    record QueryMultipartExpiryPolicy() implements Command {}
    record RepairWrite(RepairCommands.Command command) implements Command {}
    record QueryRepair(RepairJobId jobId) implements Command {}
    record QueryRepairs(RepairJobQuery query) implements Command {}
    record CleanupWrite(EcCleanupCommands.Command command) implements Command {}
    record QueryCleanup(EcArtifactRetirementId jobId,
                        int representationVersion) implements Command {}
    record QueryCleanups(EcCleanupJobQuery query) implements Command {}
}
