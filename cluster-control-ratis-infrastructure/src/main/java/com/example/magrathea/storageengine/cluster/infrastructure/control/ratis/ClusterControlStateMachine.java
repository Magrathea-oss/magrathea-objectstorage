package com.example.magrathea.storageengine.cluster.infrastructure.control.ratis;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.storage.FileInfo;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.SnapshotInfo;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.statemachine.impl.SimpleStateMachineStorage;
import org.apache.ratis.statemachine.impl.SingleFileSnapshotInfo;
import org.apache.ratis.util.MD5FileUtil;
import com.example.magrathea.storageengine.cluster.application.*;

/** Deterministic replicated state machine for fixed metadata and fenced repair control facts. */
final class ClusterControlStateMachine extends BaseStateMachine {
    private static final int SNAPSHOT_VERSION_1 = 1;
    private static final int SNAPSHOT_VERSION_2 = 2;
    private static final int SNAPSHOT_VERSION_3 = 3;
    private static final int SNAPSHOT_VERSION_4 = 4;
    private static final int SNAPSHOT_VERSION_5 = 5;
    private static final int SNAPSHOT_VERSION_6 = 6;
    private static final int SNAPSHOT_VERSION_7 = 7;
    private static final int SNAPSHOT_VERSION_8 = 8;
    private static final int SNAPSHOT_VERSION_9 = 9;
    private static final int SNAPSHOT_VERSION_10 = 10;
    private static final int SNAPSHOT_VERSION_11 = 11;
    private static final int SNAPSHOT_VERSION_12 = 12;
    private final MembershipSnapshot initialBootstrapMembership;
    private MembershipSnapshot membership;
    private boolean dynamicMembershipCommitted;
    private final ControlSnapshotCheckpoint snapshotCheckpoint;
    private final Function<MaintenanceTimeProof, MaintenanceTimeEvidence>
            maintenanceTimeVerifier;
    private final Function<MaintenanceTimeProofV2, MaintenanceTimeEvidence>
            maintenanceTimeVerifierV2;
    private final SimpleStateMachineStorage storage = new SimpleStateMachineStorage();
    private final NavigableMap<String, BucketNamespace> buckets = new TreeMap<>();
    private final NavigableMap<String, ObjectReferenceGeneration> references = new TreeMap<>();
    private final NavigableMap<String, ObjectDeletionTombstone> tombstones = new TreeMap<>();
    private final NavigableMap<String, ClusterMultipartUploadState> multipartUploads =
            new TreeMap<>();
    private final NavigableMap<RepairJobId, MutableRepairJob> repairJobs = new TreeMap<>();
    private final NavigableMap<String, RepairCommandResult> commandResults = new TreeMap<>();
    private final NavigableMap<EcArtifactRetirementId, MutableEcCleanupJob> cleanupJobs =
            new TreeMap<>();
    private final NavigableMap<String, EcArtifactRetirementId>
            parameterizedCleanupCommandResults = new TreeMap<>();
    private final NavigableMap<String, CleanupReplay>
            parameterizedCleanupLifecycleResults = new TreeMap<>();
    private final NavigableMap<String, MaintenanceCycleLease>
            maintenanceCycleLeases = new TreeMap<>();
    private final NavigableMap<String, MaintenanceCycleReplay>
            maintenanceCycleResults = new TreeMap<>();
    private final NavigableMap<String, MultipartExpiryReplay>
            multipartExpiryResults = new TreeMap<>();
    private MultipartExpiryPolicy multipartExpiryPolicy;
    private final NavigableMap<String, List<ClusterObjectVersionRecord>> versionStacks =
            new TreeMap<>();
    private final NavigableMap<String, MembershipSnapshot> membershipChangeReplays =
            new TreeMap<>();
    private final NavigableMap<String, RepairHistoryCompactionResult> repairCompactionReplays =
            new TreeMap<>();

    ClusterControlStateMachine(MembershipSnapshot membership) {
        this(membership, ControlSnapshotCheckpoint.open(), proof -> {
            throw new IllegalArgumentException(
                    "signed maintenance time verifier is not configured");
        });
    }

    ClusterControlStateMachine(
            MembershipSnapshot membership,
            ControlSnapshotCheckpoint snapshotCheckpoint) {
        this(membership, snapshotCheckpoint, proof -> {
            throw new IllegalArgumentException(
                    "signed maintenance time verifier is not configured");
        });
    }

    ClusterControlStateMachine(
            MembershipSnapshot membership,
            ControlSnapshotCheckpoint snapshotCheckpoint,
            Function<MaintenanceTimeProof, MaintenanceTimeEvidence>
                    maintenanceTimeVerifier) {
        this(membership, snapshotCheckpoint, maintenanceTimeVerifier, proofV2 -> {
            throw new IllegalArgumentException(
                    "signed maintenance v2 time verifier is not configured");
        });
    }

    ClusterControlStateMachine(
            MembershipSnapshot membership,
            ControlSnapshotCheckpoint snapshotCheckpoint,
            Function<MaintenanceTimeProof, MaintenanceTimeEvidence>
                    maintenanceTimeVerifier,
            Function<MaintenanceTimeProofV2, MaintenanceTimeEvidence>
                    maintenanceTimeVerifierV2) {
        this.initialBootstrapMembership = Objects.requireNonNull(membership, "membership");
        this.membership = this.initialBootstrapMembership;
        this.snapshotCheckpoint = Objects.requireNonNull(
                snapshotCheckpoint, "snapshotCheckpoint");
        this.maintenanceTimeVerifier = Objects.requireNonNull(
                maintenanceTimeVerifier, "maintenanceTimeVerifier");
        this.maintenanceTimeVerifierV2 = Objects.requireNonNull(
                maintenanceTimeVerifierV2, "maintenanceTimeVerifierV2");
    }

    @Override
    public synchronized void initialize(RaftServer server, org.apache.ratis.protocol.RaftGroupId groupId, RaftStorage raftStorage) throws IOException {
        super.initialize(server, groupId, raftStorage);
        storage.init(raftStorage);
        loadSnapshot(storage.loadLatestSnapshot());
    }

    @Override public org.apache.ratis.statemachine.StateMachineStorage getStateMachineStorage() { return storage; }
    @Override public SnapshotInfo getLatestSnapshot() { return storage.getLatestSnapshot(); }

    @Override
    public synchronized CompletableFuture<Message> applyTransaction(TransactionContext transaction) {
        var entry = transaction.getLogEntry();
        byte[] bytes = entry.getStateMachineLogEntry().getLogData().toByteArray();
        String result = apply(ControlPlaneCodec.readCommand(bytes), entry.getTerm());
        updateLastAppliedTermIndex(entry.getTerm(), entry.getIndex());
        return CompletableFuture.completedFuture(Message.valueOf(result));
    }

    @Override
    public synchronized CompletableFuture<Message> query(Message request) {
        return CompletableFuture.completedFuture(Message.valueOf(query(ControlPlaneCodec.readCommand(request.getContent().toByteArray()))));
    }

    private String apply(ControlPlaneCodec.Command command, long committedTerm) {
        if (command instanceof ControlPlaneCodec.CreateBucket create) {
            BucketNamespace bucket = buckets.computeIfAbsent(create.bucket(), name -> new BucketNamespace(name, 1));
            return "OK\tB\t" + ControlPlaneCodec.encode(bucket);
        }
        if (command instanceof ControlPlaneCodec.SaveBucket saveBucket) {
            String normalizedConfig = saveBucket.configJson() == null ? "" : saveBucket.configJson();
            BucketNamespace existing = buckets.get(saveBucket.bucket());
            BucketNamespace updated;
            if (existing == null) {
                updated = new BucketNamespace(saveBucket.bucket(), 1, normalizedConfig);
            } else if (existing.configJson().equals(normalizedConfig)) {
                updated = existing;
            } else {
                updated = new BucketNamespace(
                        saveBucket.bucket(), existing.generation() + 1, normalizedConfig);
            }
            buckets.put(saveBucket.bucket(), updated);
            return "OK\tB\t" + ControlPlaneCodec.encode(updated);
        }
        if (command instanceof ControlPlaneCodec.DeleteBucket deleteBucket) {
            BucketNamespace existing = buckets.get(deleteBucket.bucket());
            if (existing == null) {
                return error(ControlPlaneException.Code.NOT_FOUND, "bucket not found");
            }
            String prefix = deleteBucket.bucket() + "\u0000";
            boolean hasLiveReferences = references.tailMap(prefix, true).keySet().stream()
                    .takeWhile(k -> k.startsWith(prefix))
                    .findFirst().isPresent();
            boolean hasVersions = versionStacks.tailMap(prefix, true).entrySet().stream()
                    .takeWhile(e -> e.getKey().startsWith(prefix))
                    .anyMatch(e -> !e.getValue().isEmpty());
            if (hasLiveReferences || hasVersions) {
                return error(ControlPlaneException.Code.BUCKET_NOT_EMPTY,
                        "bucket still contains committed object references or versions");
            }
            buckets.remove(deleteBucket.bucket());
            tombstones.keySet().removeIf(k -> k.startsWith(prefix));
            versionStacks.keySet().removeIf(k -> k.startsWith(prefix));
            return "OK\tB\t" + ControlPlaneCodec.encode(existing);
        }
        if (command instanceof ControlPlaneCodec.PublishVersioned publishVer) {
            return applyPublishVersioned(publishVer);
        }
        if (command instanceof ControlPlaneCodec.UpdateObjectMetadata updateMeta) {
            return applyUpdateObjectMetadata(updateMeta);
        }
        if (command instanceof ControlPlaneCodec.RenameObject renameObj) {
            return applyRenameObject(renameObj);
        }
        if (command instanceof ControlPlaneCodec.CreateDeleteMarker createDm) {
            return applyCreateDeleteMarker(createDm);
        }
        if (command instanceof ControlPlaneCodec.DeleteObjectVersion deleteVer) {
            return applyDeleteObjectVersion(deleteVer);
        }
        if (command instanceof ControlPlaneCodec.UpdateObjectVersionTags updateTags) {
            return applyUpdateObjectVersionTags(updateTags);
        }
        if (command instanceof ControlPlaneCodec.ProposeMembershipChange membershipChange) {
            return applyMembershipChange(membershipChange.proposal());
        }
        if (command instanceof ControlPlaneCodec.CompactRepairHistory compactRepair) {
            return "OK\tRC\t" + ControlPlaneCodec.encodeRepairCompactionResult(
                    applyCompactRepairHistory(compactRepair.proposal()));
        }
        if (command instanceof ControlPlaneCodec.Publish publish) {
            String key = publish.bucket() + "\u0000" + publish.key();
            ObjectReferenceGeneration current = references.get(key);
            if (current != null
                    && current.generation() == publish.priorGeneration() + 1
                    && current.operationId().equals(publish.operationId())
                    && current.artifactId().equals(publish.artifactId())
                    && current.length() == publish.length()
                    && current.sha256().equals(publish.sha256())
                    && current.topologyEpoch().equals(publish.topologyEpoch())
                    && current.policyEpoch().equals(publish.policyEpoch())
                    && current.metadata().equals(publish.metadata())
                    && current.replicas().equals(publish.replicas())) {
                return "OK\tR\t" + ControlPlaneCodec.encode(current);
            }
            long actual = latestGeneration(key);
            if (publish.priorGeneration() != actual) return error(ControlPlaneException.Code.STALE_GENERATION, "expected " + actual);
            if (!membership.topologyEpoch().equals(publish.topologyEpoch())) return error(ControlPlaneException.Code.STALE_TOPOLOGY_EPOCH, "topology epoch changed");
            if (!membership.policyEpoch().equals(publish.policyEpoch())) return error(ControlPlaneException.Code.STALE_POLICY_EPOCH, "policy epoch changed");
            if (publish.replicas().size() < 2 || !membership.voterIdentities().containsAll(publish.replicas())) return error(ControlPlaneException.Code.INVALID_ACKNOWLEDGEMENT, "replicas are not unique fixed voters");
            if (publish.replicas().stream().anyMatch(node ->
                    isRetiredPair(publish.artifactId(), node))) {
                return error(ControlPlaneException.Code.REACHABLE_ARTIFACT,
                        "whole-object publication targets a retired artifact location");
            }
            ObjectReferenceGeneration next = new ObjectReferenceGeneration(publish.bucket(), publish.key(), actual + 1,
                    publish.operationId(), publish.artifactId(), publish.length(), publish.sha256(), publish.topologyEpoch(),
                    publish.policyEpoch(), publish.replicas(), publish.metadata());
            references.put(key, next);
            tombstones.remove(key);
            obsoleteSupersededJobs(next, "publish:" + publish.operationId(), publish.metadata().createdAt());
            return "OK\tR\t" + ControlPlaneCodec.encode(next);
        }
        if (command instanceof ControlPlaneCodec.DeleteObject delete) {
            ObjectDeleteProposal proposal = delete.proposal();
            String key = proposal.namespaceKey();
            ObjectDeletionTombstone existing = tombstones.get(key);
            if (existing != null && existing.operationId().equals(proposal.operationId())
                    && existing.generation() == proposal.priorGeneration() + 1) {
                return "OK\tD\t" + ControlPlaneCodec.encode(existing);
            }
            ObjectReferenceGeneration current = references.get(key);
            long actual = latestGeneration(key);
            if (current == null) {
                return error(existing == null ? ControlPlaneException.Code.NOT_FOUND
                                : ControlPlaneException.Code.STALE_GENERATION,
                        existing == null ? "reference not found" : "expected " + actual);
            }
            if (proposal.priorGeneration() != actual) {
                return error(ControlPlaneException.Code.STALE_GENERATION,
                        "expected " + actual);
            }
            ObjectDeletionTombstone tombstone = new ObjectDeletionTombstone(
                    current.bucket(), current.objectKey(), current.generation() + 1,
                    proposal.operationId(), current.artifactId(), current.length(),
                    current.sha256(), proposal.deletedAt());
            references.remove(key);
            tombstones.put(key, tombstone);
            obsoleteDeletedJobs(key, "delete:" + proposal.operationId(), proposal.deletedAt());
            return "OK\tD\t" + ControlPlaneCodec.encode(tombstone);
        }
        if (command instanceof ControlPlaneCodec.SaveMultipart save) {
            try {
                ClusterMultipartUploadState state = applyMultipart(save.proposal());
                return "OK\tU\t" + ControlPlaneCodec.encode(state);
            } catch (ControlPlaneException rejected) {
                return error(rejected.code(), rejected.getMessage());
            }
        }
        if (command instanceof ControlPlaneCodec.EcPublish publish) {
            String key = publish.bucket() + "\u0000" + publish.key();
            ObjectReferenceGeneration current = references.get(key);
            if (current != null
                    && current.generation() == publish.priorGeneration() + 1
                    && current.operationId().equals(publish.operationId())
                    && current.length() == publish.objectLength()
                    && current.sha256().equals(publish.objectSha256())
                    && current.topologyEpoch().equals(publish.topologyEpoch())
                    && current.policyEpoch().equals(publish.policyEpoch())
                    && current.metadata().equals(publish.metadata())
                    && current.ecShards().equals(publish.shards())) {
                return "OK\tR\t" + ControlPlaneCodec.encode(current);
            }
            long actual = latestGeneration(key);
            if (publish.priorGeneration() != actual) {
                return error(ControlPlaneException.Code.STALE_GENERATION, "expected " + actual);
            }
            if (!membership.topologyEpoch().equals(publish.topologyEpoch())) {
                return error(ControlPlaneException.Code.STALE_TOPOLOGY_EPOCH, "topology epoch changed");
            }
            if (!membership.policyEpoch().equals(publish.policyEpoch())) {
                return error(ControlPlaneException.Code.STALE_POLICY_EPOCH, "policy epoch changed");
            }
            if (publish.shards().stream().anyMatch(this::isRetiredPair)) {
                return error(ControlPlaneException.Code.REACHABLE_ARTIFACT,
                        "EC publication targets a permanently retired artifact location");
            }
            EcPublicationProposal proposal = new EcPublicationProposal(
                    publish.bucket(), publish.key(), publish.priorGeneration(),
                    publish.operationId(), publish.objectLength(), publish.objectSha256(),
                    publish.topologyEpoch(), publish.policyEpoch(), publish.shards(),
                    List.of(), publish.metadata());
            try {
                EcReferencePublicationService.validateLayout(proposal);
            } catch (ControlPlaneException invalid) {
                return error(invalid.code(), invalid.getMessage());
            }
            List<NodeIdentity> arranged = membership.voterIdentities().stream().sorted().toList();
            boolean validLocations = arranged.size() == 3
                    && publish.shards().stream().allMatch(shard ->
                            membership.voterIdentities().contains(shard.location())
                                    && shard.location().equals(
                                            arranged.get(shard.shardIndex() % arranged.size())));
            if (!validLocations) {
                return error(ControlPlaneException.Code.INVALID_ACKNOWLEDGEMENT,
                        "EC shard locations do not match deterministic A/B/C placement");
            }
            ObjectReferenceGeneration next = ObjectReferenceGeneration.ec(
                    publish.bucket(), publish.key(), actual + 1, publish.operationId(),
                    publish.objectLength(), publish.objectSha256(), publish.topologyEpoch(),
                    publish.policyEpoch(), publish.shards(), publish.metadata());
            references.put(key, next);
            tombstones.remove(key);
            obsoleteSupersededJobs(next, "publish-ec:" + publish.operationId(),
                    publish.metadata().createdAt());
            return "OK\tR\t" + ControlPlaneCodec.encode(next);
        }
        if (command instanceof ControlPlaneCodec.RebalanceEc rebalance) {
            String key = rebalance.bucket() + "\u0000" + rebalance.key();
            ObjectReferenceGeneration current = references.get(key);
            if (current != null
                    && current.generation() == rebalance.priorGeneration() + 1
                    && current.operationId().equals(rebalance.operationId())
                    && current.length() == rebalance.objectLength()
                    && current.sha256().equals(rebalance.objectSha256())
                    && current.topologyEpoch().equals(rebalance.topologyEpoch())
                    && current.policyEpoch().equals(rebalance.policyEpoch())
                    && current.metadata().equals(rebalance.metadata())
                    && current.ecShards().equals(rebalance.targetShards())) {
                return "OK\tR\t" + ControlPlaneCodec.encode(current);
            }
            long actual = current == null ? 0 : current.generation();
            if (rebalance.priorGeneration() != actual) {
                return error(ControlPlaneException.Code.STALE_GENERATION,
                        "expected " + actual);
            }
            if (!membership.topologyEpoch().equals(rebalance.topologyEpoch())) {
                return error(ControlPlaneException.Code.STALE_TOPOLOGY_EPOCH,
                        "topology epoch changed");
            }
            if (!membership.policyEpoch().equals(rebalance.policyEpoch())) {
                return error(ControlPlaneException.Code.STALE_POLICY_EPOCH,
                        "policy epoch changed");
            }
            if (rebalance.targetShards().stream().anyMatch(this::isRetiredPair)) {
                return error(ControlPlaneException.Code.REACHABLE_ARTIFACT,
                        "EC rebalance targets a permanently retired artifact location");
            }
            if (current == null || !current.fixedEc42()
                    || current.length() != rebalance.objectLength()
                    || !current.sha256().equals(rebalance.objectSha256())
                    || !current.metadata().equals(rebalance.metadata())) {
                return error(ControlPlaneException.Code.INVALID_ACKNOWLEDGEMENT,
                        "rebalance must preserve current logical object facts");
            }
            EcPublicationProposal layout = new EcPublicationProposal(
                    rebalance.bucket(), rebalance.key(), rebalance.priorGeneration(),
                    rebalance.operationId(), rebalance.objectLength(),
                    rebalance.objectSha256(), rebalance.topologyEpoch(),
                    rebalance.policyEpoch(), rebalance.targetShards(), List.of(),
                    rebalance.metadata());
            try {
                EcReferencePublicationService.validateLayout(layout);
            } catch (ControlPlaneException invalid) {
                return error(invalid.code(), invalid.getMessage());
            }
            Map<Integer, EcShardReference> sources = current.ecShards().stream()
                    .collect(java.util.stream.Collectors.toMap(
                            EcShardReference::shardIndex, shard -> shard));
            long moved = rebalance.targetShards().stream().filter(target -> {
                EcShardReference source = sources.get(target.shardIndex());
                return source != null && !source.location().equals(target.location());
            }).count();
            boolean exactTargets = rebalance.targetShards().stream().allMatch(target -> {
                EcShardReference source = sources.get(target.shardIndex());
                return source != null
                        && ClusterEcRebalanceCoordinator.sameIdentityExceptLocation(
                                source, target)
                        && membership.voterIdentities().contains(target.location());
            });
            if (!exactTargets || moved != 2) {
                return error(ControlPlaneException.Code.INVALID_ACKNOWLEDGEMENT,
                        "rebalance requires one exact two-shard placement swap");
            }
            ObjectReferenceGeneration next = ObjectReferenceGeneration.ec42(
                    rebalance.bucket(), rebalance.key(), actual + 1,
                    rebalance.operationId(), rebalance.objectLength(),
                    rebalance.objectSha256(), rebalance.topologyEpoch(),
                    rebalance.policyEpoch(), rebalance.targetShards(),
                    rebalance.metadata());
            references.put(key, next);
            obsoleteSupersededJobs(next, "rebalance-ec:" + rebalance.operationId(),
                    rebalance.metadata().createdAt());
            return "OK\tR\t" + ControlPlaneCodec.encode(next);
        }
        if (command instanceof ControlPlaneCodec.RebalanceEcParameterized rebalance) {
            ObjectReferenceGeneration observed = rebalance.observedReference();
            String key = observed.namespaceKey();
            ObjectReferenceGeneration current = references.get(key);
            boolean exactTransition = ClusterEcRebalanceCoordinator
                    .exactParameterizedEc34Transition(observed, rebalance.targetShards());
            if (current != null && exactTransition
                    && current.generation() == observed.generation() + 1
                    && current.operationId().equals(rebalance.operationId())
                    && current.length() == observed.length()
                    && current.sha256().equals(observed.sha256())
                    && current.topologyEpoch().equals(observed.topologyEpoch())
                    && current.policyEpoch().equals(observed.policyEpoch())
                    && current.metadata().equals(observed.metadata())
                    && current.ecShards().equals(rebalance.targetShards())) {
                return "OK\tR\t" + ControlPlaneCodec.encode(current);
            }
            long actual = current == null ? 0 : current.generation();
            if (observed.generation() != actual) {
                return error(ControlPlaneException.Code.STALE_GENERATION,
                        "expected " + actual);
            }
            if (!membership.topologyEpoch().equals(observed.topologyEpoch())) {
                return error(ControlPlaneException.Code.STALE_TOPOLOGY_EPOCH,
                        "topology epoch changed");
            }
            if (!membership.policyEpoch().equals(observed.policyEpoch())) {
                return error(ControlPlaneException.Code.STALE_POLICY_EPOCH,
                        "policy epoch changed");
            }
            if (current == null || !current.equals(observed)
                    || !membership.voterIdentities().equals(Set.copyOf(observed.replicas()))) {
                return error(ControlPlaneException.Code.INVALID_ACKNOWLEDGEMENT,
                        "complete observed parameterized reference differs from authority");
            }
            if (!exactTransition) {
                return error(ControlPlaneException.Code.INVALID_ACKNOWLEDGEMENT,
                        "parameterized rebalance requires the exact EC 3+4 A/B swap");
            }
            if (rebalance.targetShards().stream().anyMatch(this::isRetiredPair)) {
                return error(ControlPlaneException.Code.REACHABLE_ARTIFACT,
                        "parameterized rebalance targets a retired artifact location");
            }
            try {
                EcReferencePublicationService.validateLayout(new EcPublicationProposal(
                        observed.bucket(), observed.objectKey(), observed.generation(),
                        rebalance.operationId(), observed.length(), observed.sha256(),
                        observed.topologyEpoch(), observed.policyEpoch(),
                        rebalance.targetShards(), List.of(), observed.metadata()));
            } catch (ControlPlaneException invalid) {
                return error(invalid.code(), invalid.getMessage());
            }
            ObjectReferenceGeneration next = ObjectReferenceGeneration.ec(
                    observed.bucket(), observed.objectKey(), observed.generation() + 1,
                    rebalance.operationId(), observed.length(), observed.sha256(),
                    observed.topologyEpoch(), observed.policyEpoch(),
                    rebalance.targetShards(), observed.metadata());
            references.put(key, next);
            obsoleteSupersededJobs(next,
                    "rebalance-ec-parameterized:" + rebalance.operationId(),
                    observed.metadata().createdAt());
            return "OK\tR\t" + ControlPlaneCodec.encode(next);
        }
        if (command instanceof ControlPlaneCodec.CleanupWrite cleanup) {
            try {
                return "OK\tC\t" + ControlPlaneCodec.encode(applyCleanup(cleanup.command()));
            } catch (ControlPlaneException rejected) {
                return error(rejected.code(), rejected.getMessage());
            }
        }
        if (command instanceof ControlPlaneCodec.RepairWrite repair) {
            return "OK\tJ\t" + ControlPlaneCodec.encode(
                    applyRepair(repair.command(), committedTerm));
        }
        if (command instanceof ControlPlaneCodec.MaintenanceCycleWrite maintenance) {
            try {
                return "OK\tH\t" + ControlPlaneCodec.encode(
                        applyMaintenanceCycle(
                                maintenance.command(), committedTerm));
            } catch (ControlPlaneException rejected) {
                return error(rejected.code(), rejected.getMessage());
            }
        }
        if (command instanceof ControlPlaneCodec.MultipartExpiryWrite expiry) {
            try {
                return "OK\tX\t" + ControlPlaneCodec.encode(
                        applyMultipartExpiry(
                                expiry.command(), committedTerm));
            } catch (ControlPlaneException rejected) {
                return error(rejected.code(), rejected.getMessage());
            }
        }
        if (command instanceof ControlPlaneCodec.MultipartExpiryWriteV2 writeV2) {
            try {
                return "OK\tX\t" + ControlPlaneCodec.encode(
                        applyMultipartExpiryV2(
                                writeV2.command(), committedTerm));
            } catch (ControlPlaneException rejected) {
                return error(rejected.code(), rejected.getMessage());
            }
        }
        if (command instanceof ControlPlaneCodec.CommitMultipartExpiryPolicy commit) {
            try {
                return "OK\tX\t" + ControlPlaneCodec.encode(
                        applyCommitMultipartExpiryPolicy(
                                commit.command(), committedTerm));
            } catch (ControlPlaneException rejected) {
                return error(rejected.code(), rejected.getMessage());
            }
        }
        return error(ControlPlaneException.Code.INTERNAL_FAILURE, "query submitted as write");
    }

    private String query(ControlPlaneCodec.Command command) {
        if (command instanceof ControlPlaneCodec.QueryMembership) {
            String base = "OK\tM\t" + membership.topologyEpoch() + "\t" + membership.policyEpoch() + "\t"
                    + membership.voters().stream().map(v -> v.capacityWeight() == ClusterMember.DEFAULT_CAPACITY_WEIGHT
                            ? String.join(",",
                                    v.name(), v.identity().toString(), v.host(), Integer.toString(v.controlPort()),
                                    v.dataHost(), Integer.toString(v.dataPort()), v.failureDomain())
                            : String.join(",",
                                    v.name(), v.identity().toString(), v.host(), Integer.toString(v.controlPort()),
                                    v.dataHost(), Integer.toString(v.dataPort()), v.failureDomain(),
                                    Integer.toString(v.capacityWeight())))
                    .reduce((a,b) -> a + ";" + b).orElse("");
            if (membership.decommissioningVoters().isEmpty()) {
                return base;
            }
            String decom = membership.decommissioningVoters().stream()
                    .sorted()
                    .map(NodeIdentity::toString)
                    .reduce((a, b) -> a + "," + b)
                    .orElse("");
            return base + "\t" + decom;
        }
        if (command instanceof ControlPlaneCodec.QueryLatestObjectVersion queryLatestVer) {
            return queryLatestObjectVersion(queryLatestVer.bucket(), queryLatestVer.key());
        }
        if (command instanceof ControlPlaneCodec.QueryObjectVersion queryVer) {
            return querySpecificObjectVersion(
                    queryVer.bucket(), queryVer.key(), queryVer.versionId());
        }
        if (command instanceof ControlPlaneCodec.QueryObjectVersions queryVers) {
            return "OK\tVL\t" + ControlPlaneCodec.encodeObjectVersionRecords(
                    collectObjectVersions(queryVers.bucket(), queryVers.prefix()));
        }
        if (command instanceof ControlPlaneCodec.QueryBucket query) {
            BucketNamespace value = buckets.get(query.bucket());
            return value == null ? error(ControlPlaneException.Code.NOT_FOUND, "bucket not found") : "OK\tB\t" + ControlPlaneCodec.encode(value);
        }
        if (command instanceof ControlPlaneCodec.QueryReference query) {
            ObjectReferenceGeneration value = references.get(query.bucket() + "\u0000" + query.key());
            return value == null ? error(ControlPlaneException.Code.NOT_FOUND, "reference not found") : "OK\tR\t" + ControlPlaneCodec.encode(value);
        }
        if (command instanceof ControlPlaneCodec.QueryBuckets) {
            return "OK\tL\t" + ControlPlaneCodec.encodeBuckets(List.copyOf(buckets.values()));
        }
        if (command instanceof ControlPlaneCodec.QueryReferences query) {
            return "OK\tP\t" + ControlPlaneCodec.encodeReferencePage(
                    currentReferencePage(query.query()));
        }
        if (command instanceof ControlPlaneCodec.QueryObjectGeneration query) {
            return "OK\tG\t" + latestGeneration(query.bucket() + "\u0000" + query.key());
        }
        if (command instanceof ControlPlaneCodec.QueryTombstone query) {
            ObjectDeletionTombstone value = tombstones.get(
                    query.bucket() + "\u0000" + query.key());
            return value == null
                    ? error(ControlPlaneException.Code.NOT_FOUND, "tombstone not found")
                    : "OK\tD\t" + ControlPlaneCodec.encode(value);
        }
        if (command instanceof ControlPlaneCodec.QueryMultipart query) {
            ClusterMultipartUploadState value = multipartUploads.get(query.uploadId());
            return value == null
                    ? error(ControlPlaneException.Code.NOT_FOUND, "multipart upload not found")
                    : "OK\tU\t" + ControlPlaneCodec.encode(value);
        }
        if (command instanceof ControlPlaneCodec.QueryMultiparts query) {
            List<ClusterMultipartUploadState> values = multipartUploads.values().stream()
                    .filter(upload -> upload.bucketId().equals(query.bucketId()))
                    .toList();
            return "OK\tV\t" + ControlPlaneCodec.encodeMultiparts(values);
        }
        if (command instanceof ControlPlaneCodec.QueryMultipartUploads) {
            List<ClusterMultipartUploadState> values = multipartUploads.values().stream()
                    .sorted(java.util.Comparator.comparing(
                            ClusterMultipartUploadState::uploadId))
                    .toList();
            return "OK\tV\t" + ControlPlaneCodec.encodeMultiparts(values);
        }
        if (command instanceof ControlPlaneCodec.QueryMultipartUploadPage query) {
            MultipartUploadPageQuery pageQuery = query.query();
            java.util.stream.Stream<ClusterMultipartUploadState> candidates =
                    pageQuery.exclusiveAfter() == null
                            ? multipartUploads.values().stream()
                            : multipartUploads.tailMap(pageQuery.exclusiveAfter(), false)
                                    .values().stream();
            List<ClusterMultipartUploadState> bounded = candidates
                    .limit((long) pageQuery.limit() + 1).toList();
            boolean terminal = bounded.size() <= pageQuery.limit();
            List<ClusterMultipartUploadSummary> uploads = bounded.stream()
                    .limit(pageQuery.limit())
                    .map(ClusterMultipartUploadSummary::from)
                    .collect(java.util.stream.Collectors.toCollection(ArrayList::new));
            String encoded;
            while (true) {
                String cursor = uploads.isEmpty() ? null
                        : uploads.get(uploads.size() - 1).uploadId();
                MultipartUploadPage page = new MultipartUploadPage(
                        uploads, cursor, terminal);
                encoded = ControlPlaneCodec.encodeMultipartUploadPage(page);
                if (encoded.length() + 5
                        <= MultipartUploadPageQuery.MAXIMUM_ENCODED_BYTES) break;
                if (uploads.isEmpty()) {
                    return error(ControlPlaneException.Code.INTERNAL_FAILURE,
                            "multipart summary exceeds the bounded response size");
                }
                uploads.remove(uploads.size() - 1);
                terminal = false;
            }
            return "OK\tW\t" + encoded;
        }
        if (command instanceof ControlPlaneCodec.QueryMultipartSummary query) {
            ClusterMultipartUploadState upload = multipartUploads.get(query.uploadId());
            return upload == null
                    ? error(ControlPlaneException.Code.NOT_FOUND,
                            "multipart upload not found")
                    : "OK\tZ\t" + ControlPlaneCodec.encodeMultipartSummary(
                            ClusterMultipartUploadSummary.from(upload));
        }
        if (command instanceof ControlPlaneCodec.QueryMultipartPartPage query) {
            MultipartPartPageQuery pageQuery = query.query();
            ClusterMultipartUploadState upload = multipartUploads.get(pageQuery.uploadId());
            if (upload == null) {
                return error(ControlPlaneException.Code.NOT_FOUND,
                        "multipart upload not found");
            }
            java.util.stream.Stream<ClusterMultipartPart> candidates = upload.parts().stream()
                    .filter(part -> pageQuery.exclusiveAfterPartNumber() == null
                            || part.partNumber() > pageQuery.exclusiveAfterPartNumber());
            List<ClusterMultipartPart> bounded = candidates
                    .limit((long) pageQuery.limit() + 1).toList();
            boolean terminal = bounded.size() <= pageQuery.limit();
            List<ClusterMultipartPart> parts = terminal ? bounded
                    : bounded.subList(0, pageQuery.limit());
            Integer cursor = parts.isEmpty() ? null
                    : parts.get(parts.size() - 1).partNumber();
            String encoded = ControlPlaneCodec.encodeMultipartPartPage(
                    new MultipartPartPage(upload.uploadId(), parts, cursor, terminal));
            if (encoded.length() + 5 > MultipartPartPageQuery.MAXIMUM_ENCODED_BYTES) {
                return error(ControlPlaneException.Code.INTERNAL_FAILURE,
                        "multipart part page exceeds the bounded response size");
            }
            return "OK\tY\t" + encoded;
        }
        if (command instanceof ControlPlaneCodec.QueryMultipartExpiry query) {
            MultipartExpiryCommandResult value = multipartExpiryResults.values().stream()
                    .filter(replay -> replay.command().uploadId().equals(query.uploadId()))
                    .map(MultipartExpiryReplay::result)
                    .findFirst().orElse(null);
            return value == null
                    ? error(ControlPlaneException.Code.NOT_FOUND,
                            "multipart expiry claim not found")
                    : "OK\tX\t" + ControlPlaneCodec.encode(value);
        }
        if (command instanceof ControlPlaneCodec.QueryMultipartExpiryPolicy) {
            MultipartExpiryPolicy policy = multipartExpiryPolicy;
            return policy == null
                    ? "OK\tQ\t"
                    : "OK\tQ\t" + ControlPlaneCodec
                            .encodeMultipartExpiryPolicyQuery(policy);
        }
        if (command instanceof ControlPlaneCodec.QueryRepair query) {
            MutableRepairJob job = repairJobs.get(query.jobId());
            return job == null ? error(ControlPlaneException.Code.NOT_FOUND, "repair job not found")
                    : "OK\tW\t" + ControlPlaneCodec.encode(view(job));
        }
        if (command instanceof ControlPlaneCodec.QueryRepairs query) {
            List<RepairJob> jobs = repairJobs.values().stream().filter(job -> matches(job, query.query()))
                    .map(this::view).toList();
            return "OK\tX\t" + ControlPlaneCodec.encodeRepairJobs(jobs);
        }
        if (command instanceof ControlPlaneCodec.QueryMaintenanceCycle query) {
            MaintenanceCycleLease lease = maintenanceCycleLeases.get(query.taskId());
            return lease == null
                    ? error(ControlPlaneException.Code.NOT_FOUND,
                            "maintenance cycle lease not found")
                    : "OK\tI\t" + ControlPlaneCodec.encode(lease);
        }
        if (command instanceof ControlPlaneCodec.QueryCleanup query) {
            MutableEcCleanupJob job = cleanupJobs.get(query.jobId());
            return job == null || job.retirement.representationVersion()
                    != query.representationVersion()
                    ? error(ControlPlaneException.Code.NOT_FOUND,
                            "version-isolated EC cleanup job not found")
                    : "OK\tC\t" + ControlPlaneCodec.encode(view(job));
        }
        if (command instanceof ControlPlaneCodec.QueryCleanups query) {
            EcCleanupJobQuery cleanupQuery = query.query();
            if (cleanupQuery.representationVersion()
                    == EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION
                    && !membership.voterIdentities().contains(cleanupQuery.target())) {
                return error(ControlPlaneException.Code.INVALID_ACKNOWLEDGEMENT,
                        "version-2 cleanup query target is not a current voter");
            }
            List<EcCleanupJob> jobs = cleanupJobs.values().stream()
                    .filter(job -> matches(job, cleanupQuery))
                    .limit(cleanupQuery.limit()).map(this::view).toList();
            return "OK\tY\t" + ControlPlaneCodec.encodeCleanupJobs(jobs);
        }
        return error(ControlPlaneException.Code.INTERNAL_FAILURE, "write submitted as query");
    }

    private ClusterMultipartUploadState applyMultipart(MultipartStateProposal proposal) {
        ClusterMultipartUploadState desired = proposal.desiredState();
        ClusterMultipartUploadState current = multipartUploads.get(desired.uploadId());
        if (current != null && current.equals(desired)
                && proposal.expectedRevision() + 1 == current.revision()) {
            return current;
        }
        long actualRevision = current == null ? 0 : current.revision();
        if (proposal.expectedRevision() != actualRevision) {
            throw new ControlPlaneException(ControlPlaneException.Code.STALE_GENERATION,
                    "expected multipart revision " + actualRevision);
        }
        if (current != null) {
            boolean sameIdentity = current.aggregateId().equals(desired.aggregateId())
                    && current.bucketId().equals(desired.bucketId())
                    && current.bucket().equals(desired.bucket())
                    && current.objectKey().equals(desired.objectKey())
                    && current.uploadId().equals(desired.uploadId())
                    && current.initiated().equals(desired.initiated());
            if (!sameIdentity) {
                throw new ControlPlaneException(ControlPlaneException.Code.ARTIFACT_CONFLICT,
                        "multipart upload identity is immutable");
            }
            if (!current.active()) {
                throw new ControlPlaneException(ControlPlaneException.Code.ILLEGAL_TRANSITION,
                        "terminal multipart upload cannot transition");
            }
        } else if (desired.completed() || desired.aborted() || !desired.parts().isEmpty()) {
            throw new ControlPlaneException(ControlPlaneException.Code.ILLEGAL_TRANSITION,
                    "multipart upload must be initiated before parts or a terminal state");
        }

        NavigableMap<Integer, ClusterMultipartPart> mergedParts = new TreeMap<>();
        if (current != null) {
            current.parts().forEach(part -> mergedParts.put(part.partNumber(), part));
        }
        desired.parts().forEach(part -> mergedParts.put(part.partNumber(), part));
        ClusterMultipartUploadState committed = new ClusterMultipartUploadState(
                desired.aggregateId(), desired.bucketId(), desired.bucket(),
                desired.objectKey(), desired.uploadId(), desired.initiated(),
                List.copyOf(mergedParts.values()), desired.completed(), desired.aborted(),
                actualRevision + 1);
        multipartUploads.put(committed.uploadId(), committed);
        return committed;
    }

    private MultipartExpiryCommandResult applyMultipartExpiry(
            MultipartExpiryCommands.Expire command, long committedTerm) {
        MultipartExpiryReplay replay = multipartExpiryResults.get(
                command.commandId());
        if (replay != null) {
            if (!replay.command().equals(command)) {
                throw new ControlPlaneException(
                        ControlPlaneException.Code.ARTIFACT_CONFLICT,
                        "multipart expiry command ID has different immutable facts");
            }
            return replay.result();
        }
        if (multipartExpiryPolicy != null) {
            return multipartExpiryResult(command, false,
                    MultipartExpiryCommandResult.Code.UNSUPPORTED_VERSION,
                    "live version-1 multipart expiry command is rejected after committed idle-age policy activation; historical replay remains frozen");
        }
        if (command.leaderTerm() != committedTerm) {
            return multipartExpiryResult(command, false,
                    MultipartExpiryCommandResult.Code.STALE_TERM,
                    "declared expiry term differs from committed log term");
        }
        requireMaintenanceOwner(command.owner());
        MaintenanceTimeEvidence time = verifyMaintenanceTime(
                command.timeProof());
        if (time == null) {
            return multipartExpiryResult(command, false,
                    MultipartExpiryCommandResult.Code.UNTRUSTED_TIME,
                    "signed fixed-voter multipart expiry proof is invalid");
        }
        java.time.Instant authoritativeAt = time.authoritativeAt();
        if (command.due().isAfter(authoritativeAt)
                || !command.deadline().isAfter(authoritativeAt)
                || command.deadline().isAfter(authoritativeAt.plus(
                        MultipartExpiryCommands.MAXIMUM_EXPIRY_CLAIM_DURATION))) {
            return multipartExpiryResult(command, false,
                    MultipartExpiryCommandResult.Code.INVALID_DEADLINE,
                    "signed multipart expiry time does not admit due identity and finite deadline");
        }
        ClusterMultipartUploadState current = multipartUploads.get(
                command.uploadId());
        if (current == null) {
            return multipartExpiryResult(command, false,
                    MultipartExpiryCommandResult.Code.NOT_FOUND,
                    "multipart upload not found");
        }
        MultipartExpiryReplay fenced = multipartExpiryResults.values().stream()
                .filter(candidate -> candidate.command().uploadId()
                        .equals(command.uploadId()))
                .filter(candidate -> candidate.result().accepted()
                        && candidate.command().leaderTerm() == command.leaderTerm())
                .findFirst().orElse(null);
        if (fenced != null
                && (!fenced.command().owner().equals(command.owner())
                        || !fenced.command().processSession()
                                .equals(command.processSession()))) {
            return multipartExpiryResult(command, false,
                    MultipartExpiryCommandResult.Code.FENCED,
                    "a different owner or session holds the current multipart expiry claim");
        }
        if (current.aborted()) {
            return multipartExpiryResult(command, true,
                    MultipartExpiryCommandResult.Code.NO_CHANGE,
                    "multipart upload already aborted");
        }
        if (command.expectedRevision() != current.revision()) {
            return multipartExpiryResult(command, false,
                    MultipartExpiryCommandResult.Code.STALE_GENERATION,
                    "multipart expiry expected revision differs from committed revision");
        }
        if (!command.latestActivity().isBefore(authoritativeAt)) {
            return multipartExpiryResult(command, false,
                    MultipartExpiryCommandResult.Code.NOT_EXPIRED,
                    "multipart upload is not strictly older than the signed-voter cutoff");
        }
        ClusterMultipartUploadState aborted = new ClusterMultipartUploadState(
                current.aggregateId(), current.bucketId(), current.bucket(),
                current.objectKey(), current.uploadId(), current.initiated(),
                current.parts(), false, true, current.revision() + 1);
        multipartUploads.put(aborted.uploadId(), aborted);
        MultipartExpiryCommandResult result = new MultipartExpiryCommandResult(
                command.commandId(), command.uploadId(), true,
                MultipartExpiryCommandResult.Code.APPLIED, aborted.revision(),
                1, time, command.due(),
                "multipart upload expired and durably aborted");
        multipartExpiryResults.put(command.commandId(),
                new MultipartExpiryReplay(command, result));
        return result;
    }

    private MultipartExpiryCommandResult applyMultipartExpiryV2(
            MultipartExpiryCommands.ExpireV2 command, long committedTerm) {
        MultipartExpiryReplay replay = multipartExpiryResults.get(
                command.commandId());
        if (replay != null) {
            if (!replay.command().equals(command)) {
                throw new ControlPlaneException(
                        ControlPlaneException.Code.ARTIFACT_CONFLICT,
                        "multipart expiry v2 command ID has different immutable facts");
            }
            return replay.result();
        }
        if (command.leaderTerm() != committedTerm) {
            return multipartExpiryV2Result(command, false,
                    MultipartExpiryCommandResult.Code.STALE_TERM,
                    "declared expiry term differs from committed log term");
        }
        requireMaintenanceOwner(command.owner());
        MaintenanceTimeEvidence time = verifyMaintenanceTimeV2(
                command.timeProof());
        if (time == null) {
            return multipartExpiryV2Result(command, false,
                    MultipartExpiryCommandResult.Code.UNTRUSTED_TIME,
                    "signed fixed-voter multipart expiry v2 proof is invalid");
        }
        java.time.Instant authoritativeAt = time.authoritativeAt();
        if (command.due().isAfter(authoritativeAt)
                || !command.deadline().isAfter(authoritativeAt)
                || command.deadline().isAfter(authoritativeAt.plus(
                        MultipartExpiryCommands.MAXIMUM_EXPIRY_CLAIM_DURATION))) {
            return multipartExpiryV2Result(command, false,
                    MultipartExpiryCommandResult.Code.INVALID_DEADLINE,
                    "signed multipart expiry v2 time does not admit due identity and finite deadline");
        }
        ClusterMultipartUploadState current = multipartUploads.get(
                command.uploadId());
        if (current == null) {
            return multipartExpiryV2Result(command, false,
                    MultipartExpiryCommandResult.Code.NOT_FOUND,
                    "multipart upload not found");
        }
        MultipartExpiryReplay fenced = multipartExpiryResults.values().stream()
                .filter(candidate -> candidate.command().uploadId()
                        .equals(command.uploadId()))
                .filter(candidate -> candidate.result().accepted()
                        && candidate.command().leaderTerm() == command.leaderTerm())
                .findFirst().orElse(null);
        if (fenced != null
                && (!fenced.command().owner().equals(command.owner())
                        || !fenced.command().processSession()
                                .equals(command.processSession()))) {
            return multipartExpiryV2Result(command, false,
                    MultipartExpiryCommandResult.Code.FENCED,
                    "a different owner or session holds the current multipart expiry claim");
        }
        if (current.aborted()) {
            return multipartExpiryV2Result(command, true,
                    MultipartExpiryCommandResult.Code.NO_CHANGE,
                    "multipart upload already aborted");
        }
        if (command.expectedRevision() != current.revision()) {
            return multipartExpiryV2Result(command, false,
                    MultipartExpiryCommandResult.Code.STALE_GENERATION,
                    "multipart expiry v2 expected revision differs from committed revision");
        }
        if (current.completed()) {
            return multipartExpiryV2Result(command, false,
                    MultipartExpiryCommandResult.Code.COMPLETED,
                    "multipart upload already completed; final object authority is unchanged");
        }
        MultipartExpiryPolicy policy = multipartExpiryPolicy;
        if (policy == null) {
            return multipartExpiryV2Result(command, false,
                    MultipartExpiryCommandResult.Code.POLICY_ABSENT,
                    "no consensus-committed multipart idle-age policy; version-2 expiry path is disabled");
        }
        if (command.policyVersion() != policy.policyVersion()
                || !java.util.Arrays.equals(
                        command.policyDigest(), policy.digest())) {
            return multipartExpiryV2Result(command, false,
                    MultipartExpiryCommandResult.Code.POLICY_MISMATCH,
                    "claim policy version or digest differs from the committed policy");
        }
        java.time.Instant latestActivity = current.latestCommittedActivity();
        java.time.Instant cutoff = authoritativeAt.minusSeconds(
                policy.idleAgeSeconds());
        if (!latestActivity.isBefore(cutoff)) {
            return multipartExpiryV2Result(command, false,
                    MultipartExpiryCommandResult.Code.NOT_IDLE,
                    "recomputed committed activity is not strictly older than the consensus idle-age cutoff");
        }
        ClusterMultipartUploadState aborted = new ClusterMultipartUploadState(
                current.aggregateId(), current.bucketId(), current.bucket(),
                current.objectKey(), current.uploadId(), current.initiated(),
                current.parts(), false, true, current.revision() + 1);
        multipartUploads.put(aborted.uploadId(), aborted);
        MultipartExpiryCommandResult result = new MultipartExpiryCommandResult(
                command.commandId(), command.uploadId(), true,
                MultipartExpiryCommandResult.Code.APPLIED, aborted.revision(),
                command.fencingToken(), time, command.due(),
                "multipart upload expired under committed idle-age policy and durably aborted");
        multipartExpiryResults.put(command.commandId(),
                new MultipartExpiryReplay(command, result));
        return result;
    }

    private MultipartExpiryPolicyCommitResult applyCommitMultipartExpiryPolicy(
            MultipartExpiryPolicyCommit commit, long committedTerm) {
        if (commit.leaderTerm() != committedTerm) {
            return new MultipartExpiryPolicyCommitResult(
                    commit.commandId(), false, commit.policy().policyVersion(),
                    commit.policy().idleAgeSeconds(),
                    "declared policy commit term differs from committed log term");
        }
        requireMaintenanceOwner(commit.owner());
        MultipartExpiryPolicy policy = commit.policy();
        MultipartExpiryPolicy current = multipartExpiryPolicy;
        if (current != null && current.policyVersion() == policy.policyVersion()
                && !current.equals(policy)) {
            throw new ControlPlaneException(
                    ControlPlaneException.Code.ARTIFACT_CONFLICT,
                    "committed multipart expiry policy version differs from the proposed policy");
        }
        multipartExpiryPolicy = policy;
        return new MultipartExpiryPolicyCommitResult(
                commit.commandId(), true, policy.policyVersion(),
                policy.idleAgeSeconds(),
                current == null
                        ? "multipart expiry idle-age policy committed and version-2 path activated"
                        : "multipart expiry idle-age policy re-committed");
    }

    private MaintenanceTimeEvidence verifyMaintenanceTimeV2(
            MaintenanceTimeProofV2 proof) {
        try {
            return maintenanceTimeVerifierV2.apply(proof);
        } catch (IllegalArgumentException rejected) {
            return null;
        }
    }

    private static MultipartExpiryCommandResult multipartExpiryV2Result(
            MultipartExpiryCommands.ExpireV2 command,
            boolean accepted,
            MultipartExpiryCommandResult.Code code,
            String reason) {
        return new MultipartExpiryCommandResult(
                command.commandId(), command.uploadId(), accepted, code,
                0, command.fencingToken(), null, command.occurredAt(), reason);
    }

    private static MultipartExpiryCommandResult multipartExpiryResult(
            MultipartExpiryCommands.Expire command,
            boolean accepted,
            MultipartExpiryCommandResult.Code code,
            String reason) {
        return new MultipartExpiryCommandResult(
                command.commandId(), command.uploadId(), accepted, code,
                0, command.fencingToken(), null, command.occurredAt(), reason);
    }

    private long latestGeneration(String namespaceKey) {
        ObjectReferenceGeneration active = references.get(namespaceKey);
        if (active != null) return active.generation();
        ObjectDeletionTombstone deleted = tombstones.get(namespaceKey);
        return deleted == null ? 0 : deleted.generation();
    }

    private ReferencePage currentReferencePage(ReferencePageQuery query) {
        NavigableMap<String, ObjectReferenceGeneration> remaining = query.exclusiveAfter() == null
                ? references
                : references.tailMap(query.exclusiveAfter().namespaceKey(), false);
        Iterator<ObjectReferenceGeneration> iterator = remaining.values().iterator();
        List<ObjectReferenceGeneration> page = new ArrayList<>(query.limit());
        while (iterator.hasNext() && page.size() < query.limit()) {
            page.add(iterator.next());
        }
        boolean terminal = !iterator.hasNext();
        ReferencePageQuery.Cursor cursor = page.isEmpty() ? null
                : ReferencePageQuery.Cursor.after(page.get(page.size() - 1));
        return new ReferencePage(page, cursor, terminal);
    }

    @Override
    public synchronized long takeSnapshot() throws IOException {
        TermIndex applied = getLastAppliedTermIndex();
        if (applied == null || applied.getIndex() < 0) return -1;
        File target = storage.getSnapshotFile(applied.getTerm(), applied.getIndex());
        File temporary = new File(target.getParentFile(), target.getName() + ".tmp");
        boolean parameterizedEc = references.values().stream().anyMatch(reference ->
                reference.storageLayout() == ClusterStorageLayout.EC_PARAMETERIZED);
        boolean parameterizedRetirement = cleanupJobs.values().stream()
                .anyMatch(job -> job.retirement.parameterized());
        boolean parameterizedLifecycle = cleanupJobs.values().stream()
                .anyMatch(job -> job.retirement.parameterized()
                        && job.state != EcCleanupState.READY);
        boolean hasV2ExpiryReplay = multipartExpiryResults.values().stream()
                .anyMatch(replay -> replay.command()
                        instanceof MultipartExpiryCommands.ExpireV2);
        boolean hasV1ExpiryReplay = multipartExpiryResults.values().stream()
                .anyMatch(replay -> replay.command()
                        instanceof MultipartExpiryCommands.Expire);
        boolean hasCustomVoterWeights = membership.voters().stream()
                .anyMatch(v -> v.capacityWeight() != ClusterMember.DEFAULT_CAPACITY_WEIGHT)
                || membershipChangeReplays.values().stream()
                        .flatMap(s -> s.voters().stream())
                        .anyMatch(v -> v.capacityWeight() != ClusterMember.DEFAULT_CAPACITY_WEIGHT);
        boolean hasWave3State = dynamicMembershipCommitted
                || !versionStacks.isEmpty()
                || !membershipChangeReplays.isEmpty()
                || !repairCompactionReplays.isEmpty()
                || buckets.values().stream().anyMatch(b -> !b.configJson().isEmpty())
                || references.values().stream()
                        .anyMatch(r -> !r.metadata().objectConfigJson().isEmpty());
        int snapshotVersion = hasCustomVoterWeights ? SNAPSHOT_VERSION_12
                : hasWave3State ? SNAPSHOT_VERSION_11
                : multipartExpiryPolicy != null
                || hasV2ExpiryReplay ? SNAPSHOT_VERSION_10
                : !maintenanceCycleLeases.isEmpty()
                || !maintenanceCycleResults.isEmpty()
                || hasV1ExpiryReplay ? SNAPSHOT_VERSION_9
                : !multipartUploads.isEmpty() ? SNAPSHOT_VERSION_8
                : !tombstones.isEmpty() ? SNAPSHOT_VERSION_7
                : parameterizedLifecycle ? SNAPSHOT_VERSION_6
                : parameterizedRetirement ? SNAPSHOT_VERSION_5
                : parameterizedEc ? SNAPSHOT_VERSION_4
                : cleanupJobs.isEmpty() ? SNAPSHOT_VERSION_2 : SNAPSHOT_VERSION_3;
        try (DataOutputStream out = new DataOutputStream(new BufferedOutputStream(new FileOutputStream(temporary)))) {
            out.writeInt(snapshotVersion);
            out.writeUTF(initialBootstrapMembership.topologyEpoch());
            out.writeUTF(initialBootstrapMembership.policyEpoch());
            out.writeInt(buckets.size()); for (BucketNamespace bucket : buckets.values()) { out.writeUTF(bucket.bucket()); out.writeLong(bucket.generation()); }
            out.writeInt(references.size()); for (ObjectReferenceGeneration reference : references.values()) out.writeUTF(ControlPlaneCodec.encode(reference));
            out.writeInt(repairJobs.size()); for (MutableRepairJob job : repairJobs.values()) ControlPlaneCodec.writeRepairJob(out, view(job));
            out.writeInt(commandResults.size()); for (RepairCommandResult result : commandResults.values()) ControlPlaneCodec.writeRepairResult(out, result);
            if (snapshotVersion >= SNAPSHOT_VERSION_3) {
                out.writeInt(cleanupJobs.size());
                for (MutableEcCleanupJob job : cleanupJobs.values()) {
                    if (snapshotVersion >= SNAPSHOT_VERSION_5) {
                        out.writeInt(job.retirement.representationVersion());
                        if (job.retirement.parameterized()) {
                            ControlPlaneCodec.writeParameterizedCleanupJob(out, view(job));
                        } else {
                            ControlPlaneCodec.writeCleanupJob(out, view(job));
                        }
                    } else {
                        ControlPlaneCodec.writeCleanupJob(out, view(job));
                    }
                }
                if (snapshotVersion >= SNAPSHOT_VERSION_5) {
                    out.writeInt(parameterizedCleanupCommandResults.size());
                    for (Map.Entry<String, EcArtifactRetirementId> result
                            : parameterizedCleanupCommandResults.entrySet()) {
                        out.writeUTF(result.getKey());
                        out.writeUTF(result.getValue().value());
                    }
                }
                if (snapshotVersion >= SNAPSHOT_VERSION_6) {
                    out.writeInt(parameterizedCleanupLifecycleResults.size());
                    for (CleanupReplay replay
                            : parameterizedCleanupLifecycleResults.values()) {
                        byte[] command = ControlPlaneCodec.cleanup(replay.command());
                        out.writeInt(command.length);
                        out.write(command);
                        out.writeUTF(ControlPlaneCodec.encode(replay.result()));
                    }
                }
            }
            if (snapshotVersion >= SNAPSHOT_VERSION_7) {
                out.writeInt(tombstones.size());
                for (ObjectDeletionTombstone tombstone : tombstones.values()) {
                    out.writeUTF(ControlPlaneCodec.encode(tombstone));
                }
            }
            if (snapshotVersion >= SNAPSHOT_VERSION_8) {
                out.writeInt(multipartUploads.size());
                for (ClusterMultipartUploadState upload : multipartUploads.values()) {
                    out.writeUTF(ControlPlaneCodec.encode(upload));
                }
            }
            if (snapshotVersion >= SNAPSHOT_VERSION_9) {
                out.writeInt(maintenanceCycleLeases.size());
                for (MaintenanceCycleLease lease : maintenanceCycleLeases.values()) {
                    out.writeUTF(ControlPlaneCodec.encode(lease));
                }
                out.writeInt(maintenanceCycleResults.size());
                for (MaintenanceCycleReplay replay
                        : maintenanceCycleResults.values()) {
                    byte[] command = ControlPlaneCodec.maintenanceCycle(
                            replay.command());
                    out.writeInt(command.length);
                    out.write(command);
                    out.writeUTF(ControlPlaneCodec.encode(replay.result()));
                }
                List<MultipartExpiryReplay> v1ExpiryReplays =
                        multipartExpiryResults.values().stream()
                                .filter(replay -> replay.command()
                                        instanceof MultipartExpiryCommands.Expire)
                                .toList();
                out.writeInt(v1ExpiryReplays.size());
                for (MultipartExpiryReplay replay : v1ExpiryReplays) {
                    byte[] command = ControlPlaneCodec.multipartExpiry(
                            (MultipartExpiryCommands.Expire) replay.command());
                    out.writeInt(command.length);
                    out.write(command);
                    out.writeUTF(ControlPlaneCodec.encode(replay.result()));
                }
            }
            if (snapshotVersion >= SNAPSHOT_VERSION_10) {
                out.writeBoolean(multipartExpiryPolicy != null);
                if (multipartExpiryPolicy != null) {
                    ControlPlaneCodec.writeMultipartExpiryPolicy(
                            out, multipartExpiryPolicy);
                }
                List<MultipartExpiryReplay> v2ExpiryReplays =
                        multipartExpiryResults.values().stream()
                                .filter(replay -> replay.command()
                                        instanceof MultipartExpiryCommands.ExpireV2)
                                .toList();
                out.writeInt(v2ExpiryReplays.size());
                for (MultipartExpiryReplay replay : v2ExpiryReplays) {
                    byte[] command = ControlPlaneCodec.multipartExpiryV2(
                            (MultipartExpiryCommands.ExpireV2) replay.command());
                    out.writeInt(command.length);
                    out.write(command);
                    out.writeUTF(ControlPlaneCodec.encode(replay.result()));
                }
            }
            if (snapshotVersion >= SNAPSHOT_VERSION_11) {
                out.writeBoolean(dynamicMembershipCommitted);
                if (dynamicMembershipCommitted) {
                    ControlPlaneCodec.writeMembershipSnapshot(out, membership);
                }
                List<BucketNamespace> configuredBuckets = buckets.values().stream()
                        .filter(b -> !b.configJson().isEmpty())
                        .toList();
                out.writeInt(configuredBuckets.size());
                for (BucketNamespace b : configuredBuckets) {
                    out.writeUTF(b.bucket());
                    out.writeLong(b.generation());
                    out.writeUTF(b.configJson());
                }
                out.writeInt(versionStacks.size());
                for (Map.Entry<String, List<ClusterObjectVersionRecord>> entry
                        : versionStacks.entrySet()) {
                    out.writeUTF(entry.getKey());
                    out.writeInt(entry.getValue().size());
                    for (ClusterObjectVersionRecord rec : entry.getValue()) {
                        ControlPlaneCodec.writeObjectVersionRecord(out, rec);
                    }
                }
                out.writeInt(membershipChangeReplays.size());
                for (Map.Entry<String, MembershipSnapshot> entry
                        : membershipChangeReplays.entrySet()) {
                    out.writeUTF(entry.getKey());
                    ControlPlaneCodec.writeMembershipSnapshot(out, entry.getValue());
                }
                out.writeInt(repairCompactionReplays.size());
                for (RepairHistoryCompactionResult result : repairCompactionReplays.values()) {
                    ControlPlaneCodec.writeRepairCompactionResult(out, result);
                }
            }
            if (snapshotVersion >= SNAPSHOT_VERSION_12) {
                ControlPlaneCodec.writeWeightedMembershipSnapshot(out, membership);
                out.writeInt(membershipChangeReplays.size());
                for (Map.Entry<String, MembershipSnapshot> entry : membershipChangeReplays.entrySet()) {
                    out.writeUTF(entry.getKey());
                    ControlPlaneCodec.writeWeightedMembershipSnapshot(out, entry.getValue());
                }
            }
        }
        snapshotCheckpoint.versionedStateWritten(temporary.toPath());
        Files.move(temporary.toPath(), target.toPath(), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        var digest = MD5FileUtil.computeAndSaveMd5ForFile(target);
        storage.updateLatestSnapshot(new SingleFileSnapshotInfo(new FileInfo(target.toPath(), digest), applied));
        return applied.getIndex();
    }

    private synchronized void loadSnapshot(SingleFileSnapshotInfo snapshot) throws IOException {
        if (snapshot == null) return;
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(new FileInputStream(snapshot.getFile().getPath().toFile())))) {
            int version = in.readInt();
            if (version != SNAPSHOT_VERSION_1 && version != SNAPSHOT_VERSION_2
                    && version != SNAPSHOT_VERSION_3 && version != SNAPSHOT_VERSION_4
                    && version != SNAPSHOT_VERSION_5
                    && version != SNAPSHOT_VERSION_6
                    && version != SNAPSHOT_VERSION_7
                    && version != SNAPSHOT_VERSION_8
                    && version != SNAPSHOT_VERSION_9
                    && version != SNAPSHOT_VERSION_10
                    && version != SNAPSHOT_VERSION_11
                    && version != SNAPSHOT_VERSION_12) {
                throw new IOException("unsupported control snapshot version " + version);
            }
            if (!initialBootstrapMembership.topologyEpoch().equals(in.readUTF())
                    || !initialBootstrapMembership.policyEpoch().equals(in.readUTF())) {
                throw new IOException("bootstrap epochs cannot rewrite persisted state");
            }
            membership = initialBootstrapMembership;
            dynamicMembershipCommitted = false;
            versionStacks.clear();
            membershipChangeReplays.clear();
            repairCompactionReplays.clear();
            buckets.clear(); int bucketCount = readCount(in, "bucket"); for (int i=0;i<bucketCount;i++) { BucketNamespace b = new BucketNamespace(in.readUTF(), in.readLong()); buckets.put(b.bucket(), b); }
            references.clear(); int referenceCount = readCount(in, "reference"); for (int i=0;i<referenceCount;i++) { ObjectReferenceGeneration r = ControlPlaneCodec.decodeReference(in.readUTF()); references.put(r.namespaceKey(), r); }
            tombstones.clear();
            multipartUploads.clear();
            repairJobs.clear(); commandResults.clear(); cleanupJobs.clear();
            parameterizedCleanupCommandResults.clear();
            parameterizedCleanupLifecycleResults.clear();
            maintenanceCycleLeases.clear();
            maintenanceCycleResults.clear();
            multipartExpiryResults.clear();
            multipartExpiryPolicy = null;
            if (version >= SNAPSHOT_VERSION_2) {
                int repairCount = readCount(in, "repair");
                for (int i = 0; i < repairCount; i++) {
                    RepairJob restored = ControlPlaneCodec.readRepairJob(in); MutableRepairJob job = new MutableRepairJob(restored);
                    if (repairJobs.put(job.specification.jobId(), job) != null) throw new IOException("duplicate repair job in snapshot");
                    for (RepairCommandResult result : restored.commandResults()) mergeCommandResult(result);
                }
                int commandResultCount = readCount(in, "repair command result");
                for (int i = 0; i < commandResultCount; i++) mergeCommandResult(ControlPlaneCodec.readRepairResult(in));
            }
            if (version >= SNAPSHOT_VERSION_3) {
                int cleanupCount = readCount(in, "EC cleanup job");
                for (int i = 0; i < cleanupCount; i++) {
                    EcCleanupJob restored;
                    if (version >= SNAPSHOT_VERSION_5) {
                        int retirementVersion = in.readInt();
                        restored = switch (retirementVersion) {
                            case EcArtifactRetirement.FIXED_REPRESENTATION_VERSION ->
                                    ControlPlaneCodec.readCleanupJob(in);
                            case EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION ->
                                    ControlPlaneCodec.readParameterizedCleanupJob(in);
                            default -> throw new IOException(
                                    "unsupported embedded retirement version "
                                            + retirementVersion);
                        };
                    } else {
                        restored = ControlPlaneCodec.readCleanupJob(in);
                    }
                    if (version == SNAPSHOT_VERSION_5
                            && restored.retirement().parameterized()
                            && restored.state() != EcCleanupState.READY) {
                        throw new IOException(
                                "schema 5 cannot restore parameterized lifecycle authority");
                    }
                    MutableEcCleanupJob job = new MutableEcCleanupJob(restored);
                    if (cleanupJobs.put(job.retirement.retirementId(), job) != null) {
                        throw new IOException("duplicate EC cleanup job in snapshot");
                    }
                }
                if (version >= SNAPSHOT_VERSION_5) {
                    int resultCount = readCount(in,
                            "parameterized cleanup command result");
                    for (int i = 0; i < resultCount; i++) {
                        String commandId = in.readUTF();
                        EcArtifactRetirementId jobId =
                                new EcArtifactRetirementId(in.readUTF());
                        MutableEcCleanupJob job = cleanupJobs.get(jobId);
                        if (job == null || !job.retirement.parameterized()
                                || parameterizedCleanupCommandResults.put(
                                        commandId, jobId) != null) {
                            throw new IOException(
                                    "invalid parameterized cleanup command result");
                        }
                    }
                }
                if (version >= SNAPSHOT_VERSION_6) {
                    NavigableMap<String, CleanupReplay> restoredLifecycle =
                            new TreeMap<>();
                    int lifecycleCount = readCount(in,
                            "parameterized cleanup lifecycle result");
                    for (int i = 0; i < lifecycleCount; i++) {
                        int length = readCount(in,
                                "parameterized cleanup lifecycle command bytes");
                        byte[] bytes = in.readNBytes(length);
                        if (bytes.length != length) {
                            throw new EOFException(
                                    "truncated parameterized cleanup lifecycle command");
                        }
                        ControlPlaneCodec.Command decoded =
                                ControlPlaneCodec.readCommand(bytes);
                        if (!(decoded instanceof ControlPlaneCodec.CleanupWrite write)
                                || write.command() instanceof EcCleanupCommands.Retire
                                || write.command().representationVersion()
                                != EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION) {
                            throw new IOException(
                                    "invalid parameterized cleanup lifecycle command result");
                        }
                        EcCleanupCommands.Command command = write.command();
                        EcCleanupJob result = ControlPlaneCodec.decodeCleanupJob(
                                in.readUTF());
                        MutableEcCleanupJob job = cleanupJobs.get(command.jobId());
                        if (job == null || !job.retirement.parameterized()
                                || !result.jobId().equals(command.jobId())
                                || !result.retirement().equals(job.retirement)
                                || restoredLifecycle.put(command.commandId(),
                                        new CleanupReplay(command, result)) != null
                                || parameterizedCleanupCommandResults.containsKey(
                                        command.commandId())) {
                            throw new IOException(
                                    "invalid parameterized cleanup lifecycle command result");
                        }
                    }
                    validateLifecycleReplays(cleanupJobs, restoredLifecycle);
                    parameterizedCleanupLifecycleResults.putAll(restoredLifecycle);
                }
            }
            if (version >= SNAPSHOT_VERSION_7) {
                int tombstoneCount = readCount(in, "object deletion tombstone");
                for (int index = 0; index < tombstoneCount; index++) {
                    ObjectDeletionTombstone tombstone =
                            ControlPlaneCodec.decodeTombstone(in.readUTF());
                    if (references.containsKey(tombstone.namespaceKey())
                            || tombstones.put(tombstone.namespaceKey(), tombstone) != null) {
                        throw new IOException("duplicate active or deleted object namespace");
                    }
                }
            }
            if (version >= SNAPSHOT_VERSION_8) {
                int multipartCount = readCount(in, "multipart upload");
                for (int index = 0; index < multipartCount; index++) {
                    ClusterMultipartUploadState upload =
                            ControlPlaneCodec.decodeMultipart(in.readUTF());
                    if (multipartUploads.put(upload.uploadId(), upload) != null) {
                        throw new IOException("duplicate multipart upload in snapshot");
                    }
                }
            }
            if (version >= SNAPSHOT_VERSION_9) {
                int leaseCount = readCount(in, "maintenance cycle lease");
                for (int index = 0; index < leaseCount; index++) {
                    MaintenanceCycleLease lease =
                            ControlPlaneCodec.decodeMaintenanceCycleLease(
                                    in.readUTF());
                    if (maintenanceCycleLeases.put(
                            lease.taskId(), lease) != null) {
                        throw new IOException(
                                "duplicate maintenance cycle lease in snapshot");
                    }
                }
                int replayCount = readCount(in,
                        "maintenance cycle command result");
                for (int index = 0; index < replayCount; index++) {
                    int length = readCount(in,
                            "maintenance cycle command bytes");
                    byte[] bytes = in.readNBytes(length);
                    if (bytes.length != length) {
                        throw new EOFException(
                                "truncated maintenance cycle command");
                    }
                    ControlPlaneCodec.Command decoded =
                            ControlPlaneCodec.readCommand(bytes);
                    if (!(decoded instanceof
                            ControlPlaneCodec.MaintenanceCycleWrite write)) {
                        throw new IOException(
                                "invalid maintenance cycle command replay");
                    }
                    MaintenanceCycleCommandResult result =
                            ControlPlaneCodec.decodeMaintenanceCycleResult(
                                    in.readUTF());
                    if (!write.command().commandId().equals(result.commandId())
                            || !write.command().taskId().equals(result.taskId())
                            || maintenanceCycleResults.put(result.commandId(),
                                    new MaintenanceCycleReplay(
                                            write.command(), result)) != null) {
                        throw new IOException(
                                "invalid maintenance cycle command result");
                    }
                }
                int multipartReplayCount = readCount(in,
                        "multipart expiry command result");
                for (int index = 0; index < multipartReplayCount; index++) {
                    int length = readCount(in,
                            "multipart expiry command bytes");
                    byte[] bytes = in.readNBytes(length);
                    if (bytes.length != length) {
                        throw new EOFException(
                                "truncated multipart expiry command");
                    }
                    ControlPlaneCodec.Command decoded =
                            ControlPlaneCodec.readCommand(bytes);
                    if (!(decoded instanceof
                            ControlPlaneCodec.MultipartExpiryWrite write)) {
                        throw new IOException(
                                "invalid multipart expiry command replay");
                    }
                    MultipartExpiryCommandResult result =
                            ControlPlaneCodec.decodeMultipartExpiryResult(
                                    in.readUTF());
                    if (!write.command().commandId().equals(result.commandId())
                            || !write.command().uploadId().equals(result.uploadId())
                            || multipartExpiryResults.put(result.commandId(),
                                    new MultipartExpiryReplay(
                                            write.command(), result)) != null) {
                        throw new IOException(
                                "invalid multipart expiry command result");
                    }
                }
            }
            if (version >= SNAPSHOT_VERSION_10) {
                multipartExpiryPolicy = in.readBoolean()
                        ? ControlPlaneCodec.readMultipartExpiryPolicy(in)
                        : null;
                int multipartV2ReplayCount = readCount(in,
                        "multipart expiry v2 command result");
                for (int index = 0; index < multipartV2ReplayCount; index++) {
                    int length = readCount(in,
                            "multipart expiry v2 command bytes");
                    byte[] bytes = in.readNBytes(length);
                    if (bytes.length != length) {
                        throw new EOFException(
                                "truncated multipart expiry v2 command");
                    }
                    ControlPlaneCodec.Command decoded =
                            ControlPlaneCodec.readCommand(bytes);
                    if (!(decoded instanceof
                            ControlPlaneCodec.MultipartExpiryWriteV2 write)) {
                        throw new IOException(
                                "invalid multipart expiry v2 command replay");
                    }
                    MultipartExpiryCommandResult result =
                            ControlPlaneCodec.decodeMultipartExpiryResult(
                                    in.readUTF());
                    if (!write.command().commandId().equals(result.commandId())
                            || !write.command().uploadId().equals(result.uploadId())
                            || multipartExpiryResults.put(result.commandId(),
                                    new MultipartExpiryReplay(
                                            write.command(), result)) != null) {
                        throw new IOException(
                                "invalid multipart expiry v2 command result");
                    }
                }
            }
            if (version >= SNAPSHOT_VERSION_11) {
                dynamicMembershipCommitted = in.readBoolean();
                if (dynamicMembershipCommitted) {
                    membership = ControlPlaneCodec.readMembershipSnapshot(in);
                }
                int configuredBucketCount = readCount(in, "configured bucket");
                for (int i = 0; i < configuredBucketCount; i++) {
                    String name = in.readUTF();
                    long gen = in.readLong();
                    String cfg = in.readUTF();
                    buckets.put(name, new BucketNamespace(name, gen, cfg));
                }
                int stackCount = readCount(in, "object version stack");
                for (int i = 0; i < stackCount; i++) {
                    String key = in.readUTF();
                    int entryCount = readCount(in, "object version entry");
                    List<ClusterObjectVersionRecord> entries = new ArrayList<>(entryCount);
                    for (int j = 0; j < entryCount; j++) {
                        entries.add(ControlPlaneCodec.readObjectVersionRecord(in));
                    }
                    versionStacks.put(key, entries);
                }
                int mcReplayCount = readCount(in, "membership change replay");
                for (int i = 0; i < mcReplayCount; i++) {
                    membershipChangeReplays.put(
                            in.readUTF(), ControlPlaneCodec.readMembershipSnapshot(in));
                }
                int rcReplayCount = readCount(in, "repair compaction replay");
                for (int i = 0; i < rcReplayCount; i++) {
                    RepairHistoryCompactionResult res =
                            ControlPlaneCodec.readRepairCompactionResult(in);
                    repairCompactionReplays.put(res.commandId(), res);
                }
            }
            if (version >= SNAPSHOT_VERSION_12) {
                membership = ControlPlaneCodec.readWeightedMembershipSnapshot(in);
                int weightedReplayCount = readCount(in, "weighted membership change replay");
                membershipChangeReplays.clear();
                for (int i = 0; i < weightedReplayCount; i++) {
                    membershipChangeReplays.put(
                            in.readUTF(), ControlPlaneCodec.readWeightedMembershipSnapshot(in));
                }
            }
            if (in.read() != -1) throw new IOException("trailing control snapshot data");
        } catch (IllegalArgumentException invalid) {
            throw new IOException("invalid control snapshot", invalid);
        }
        setLastAppliedTermIndex(snapshot.getTermIndex());
    }

    private EcCleanupJob applyCleanup(EcCleanupCommands.Command command) {
        CleanupReplay lifecycleResult =
                parameterizedCleanupLifecycleResults.get(command.commandId());
        if (lifecycleResult != null) {
            if (!lifecycleResult.command().equals(command)) {
                throw cleanupError(ControlPlaneException.Code.ARTIFACT_CONFLICT,
                        "parameterized cleanup command ID has different immutable facts");
            }
            MutableEcCleanupJob replay = cleanupJobs.get(command.jobId());
            if (replay == null || !replay.retirement.parameterized()) {
                throw cleanupError(ControlPlaneException.Code.ARTIFACT_CONFLICT,
                        "parameterized cleanup replay result is unavailable");
            }
            return lifecycleResult.result();
        }
        EcArtifactRetirementId parameterizedResult =
                parameterizedCleanupCommandResults.get(command.commandId());
        if (parameterizedResult != null) {
            MutableEcCleanupJob job = cleanupJobs.get(parameterizedResult);
            boolean exact = job != null && command instanceof EcCleanupCommands.Retire retire
                    && job.retirement.equals(retire.retirement());
            if (!exact || !parameterizedResult.equals(command.jobId())) {
                throw cleanupError(ControlPlaneException.Code.ARTIFACT_CONFLICT,
                        "parameterized cleanup command ID has different immutable facts");
            }
            return view(job);
        }
        MutableEcCleanupJob duplicate = cleanupJobs.values().stream()
                .filter(job -> job.events.stream().anyMatch(event ->
                        event.commandId().equals(command.commandId())))
                .findFirst().orElse(null);
        if (duplicate != null) {
            boolean exactRetire = command instanceof EcCleanupCommands.Retire retire
                    && duplicate.retirement.equals(retire.retirement());
            if (!duplicate.retirement.retirementId().equals(command.jobId())
                    || command instanceof EcCleanupCommands.Retire && !exactRetire) {
                throw cleanupError(ControlPlaneException.Code.ARTIFACT_CONFLICT,
                        "cleanup command ID is already bound to different immutable facts");
            }
            return view(duplicate);
        }
        if (command instanceof EcCleanupCommands.Retire retire) {
            return retire(retire);
        }
        MutableEcCleanupJob job = cleanupJobs.get(command.jobId());
        if (job == null) throw cleanupError(ControlPlaneException.Code.NOT_FOUND,
                "EC cleanup job not found");
        if (job.retirement.representationVersion()
                != command.representationVersion()) {
            throw cleanupError(ControlPlaneException.Code.ILLEGAL_TRANSITION,
                    "cleanup command and job representations differ");
        }
        EcCleanupJob result;
        if (command instanceof EcCleanupCommands.Claim claim) result = claim(job, claim);
        else if (command instanceof EcCleanupCommands.AuthorizeDeletion authorize) {
            result = authorize(job, authorize);
        } else if (command instanceof EcCleanupCommands.Complete complete) {
            result = complete(job, complete);
        } else if (command instanceof EcCleanupCommands.Block block) {
            result = block(job, block);
        } else {
            throw cleanupError(ControlPlaneException.Code.ILLEGAL_TRANSITION,
                    "unsupported EC cleanup command");
        }
        if (command.representationVersion()
                == EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION) {
            parameterizedCleanupLifecycleResults.put(command.commandId(),
                    new CleanupReplay(command, result));
        }
        return result;
    }

    private EcCleanupJob retire(EcCleanupCommands.Retire command) {
        EcArtifactRetirement retirement = command.retirement();
        MutableEcCleanupJob existing = cleanupJobs.get(retirement.retirementId());
        if (existing != null) {
            if (!existing.retirement.equals(retirement)) {
                throw cleanupError(ControlPlaneException.Code.ARTIFACT_CONFLICT,
                        "canonical retirement identity has different immutable facts");
            }
            if (retirement.parameterized()) {
                parameterizedCleanupCommandResults.put(
                        command.commandId(), retirement.retirementId());
            }
            return view(existing);
        }
        ObjectReferenceGeneration current = references.get(retirement.namespaceKey());
        if (current == null || current.generation() != retirement.replacementGeneration()
                || !current.operationId().equals(retirement.replacementOperationId())) {
            throw cleanupError(ControlPlaneException.Code.STALE_GENERATION,
                    "replacement reference is not current");
        }
        if (retirement.parameterized()
                && !current.equals(retirement.replacementReference())) {
            throw cleanupError(ControlPlaneException.Code.STALE_GENERATION,
                    "complete parameterized replacement reference differs from authority");
        }
        if (!membership.topologyEpoch().equals(retirement.topologyEpoch())) {
            throw cleanupError(ControlPlaneException.Code.STALE_TOPOLOGY_EPOCH,
                    "topology epoch changed before retirement");
        }
        if (!membership.policyEpoch().equals(retirement.policyEpoch())) {
            throw cleanupError(ControlPlaneException.Code.STALE_POLICY_EPOCH,
                    "policy epoch changed before retirement");
        }
        boolean supportedGeometry = retirement.fixed() && current.fixedEc42()
                || retirement.parameterized()
                && current.storageLayout() == ClusterStorageLayout.EC_PARAMETERIZED
                && current.ecGeometry().equals(ClusterEcGeometry.of(3, 4));
        if (!supportedGeometry
                || !membership.voterIdentities().equals(Set.copyOf(current.replicas()))
                || !membership.voterIdentities().contains(
                        retirement.retiredShard().location())) {
            throw cleanupError(ControlPlaneException.Code.INVALID_ACKNOWLEDGEMENT,
                    "retirement requires the exact fixed-voter EC authority");
        }
        EcShardReference replacement = current.ecShards().stream()
                .filter(shard -> shard.shardIndex()
                        == retirement.retiredShard().shardIndex())
                .findFirst().orElse(null);
        if (replacement == null
                || replacement.location().equals(retirement.retiredShard().location())
                || !ClusterEcRebalanceCoordinator.sameIdentityExceptLocation(
                        retirement.retiredShard(), replacement)) {
            throw cleanupError(ControlPlaneException.Code.REACHABLE_ARTIFACT,
                    "retired shard is not an exact superseded location");
        }
        if (isReachable(retirement.retiredShard().artifactId(),
                retirement.retiredShard().location())) {
            throw cleanupError(ControlPlaneException.Code.REACHABLE_ARTIFACT,
                    "artifact and location remain reachable by a current reference");
        }
        java.time.Instant retentionUntil = current.metadata().createdAt()
                .plus(EcArtifactRetirement.MINIMUM_RETENTION);
        if (command.occurredAt().isBefore(retentionUntil)) {
            throw cleanupError(ControlPlaneException.Code.RETENTION_NOT_ELAPSED,
                    "minimum retirement retention has not elapsed");
        }
        MutableEcCleanupJob job = new MutableEcCleanupJob(retirement,
                command.occurredAt());
        job.event(command, "RETIRE", null, EcCleanupState.READY,
                "exact unreachable superseded EC location permanently retired");
        cleanupJobs.put(retirement.retirementId(), job);
        if (retirement.parameterized()) {
            parameterizedCleanupCommandResults.put(
                    command.commandId(), retirement.retirementId());
        }
        return view(job);
    }

    private EcCleanupJob claim(
            MutableEcCleanupJob job, EcCleanupCommands.Claim command) {
        boolean eligible = job.state == EcCleanupState.READY
                || job.state == EcCleanupState.CLAIMED
                && !command.occurredAt().isBefore(job.claim.deadline());
        if (!eligible) throw cleanupError(ControlPlaneException.Code.ILLEGAL_TRANSITION,
                "EC cleanup job is not claimable");
        if (!command.owner().equals(job.retirement.retiredShard().location())
                || !command.deadline().isAfter(command.occurredAt())
                || command.deadline().isAfter(command.occurredAt().plusSeconds(30))
                || command.representationVersion()
                        == EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION
                && command.claimGeneration() != job.claimGeneration + 1) {
            throw cleanupError(ControlPlaneException.Code.ILLEGAL_TRANSITION,
                    "cleanup claim owner or deadline is invalid");
        }
        EcCleanupState from = job.state;
        job.attemptNumber++;
        job.claimGeneration++;
        job.state = EcCleanupState.CLAIMED;
        job.claim = new EcCleanupClaim(command.owner(), command.processSession(),
                job.claimGeneration, command.deadline());
        job.reason = "claimed for exact target-local verification";
        job.updatedAt = command.occurredAt();
        job.event(command, "CLAIM", from, job.state, job.reason);
        return view(job);
    }

    private EcCleanupJob authorize(
            MutableEcCleanupJob job, EcCleanupCommands.AuthorizeDeletion command) {
        requireCleanupClaim(job, command.claimGeneration(), command.owner(),
                command.processSession());
        String expected = EcCleanupCommands.canonicalDeletionToken(
                job.retirement.retirementId(), job.claimGeneration,
                job.retirement.representationVersion());
        if (!expected.equals(command.deletionToken())) {
            throw cleanupError(ControlPlaneException.Code.STALE_CLEANUP_TOKEN,
                    "deletion token is not canonical for the current claim");
        }
        EcCleanupState from = job.state;
        job.state = EcCleanupState.DELETION_AUTHORIZED;
        job.deletionToken = expected;
        job.claim = null;
        job.reason = authorizationReason(command.probeStatus());
        job.updatedAt = command.occurredAt();
        job.event(command, "AUTHORIZE_DELETE", from, job.state, job.reason);
        return view(job);
    }

    private EcCleanupJob complete(
            MutableEcCleanupJob job, EcCleanupCommands.Complete command) {
        if (command.representationVersion()
                == EcArtifactRetirement.FIXED_REPRESENTATION_VERSION
                && job.state == EcCleanupState.SUCCEEDED
                && job.deletionToken.equals(command.deletionToken())) return view(job);
        if (job.state != EcCleanupState.DELETION_AUTHORIZED
                || !job.deletionToken.equals(command.deletionToken())) {
            throw cleanupError(ControlPlaneException.Code.STALE_CLEANUP_TOKEN,
                    "cleanup completion token is stale");
        }
        EcCleanupState from = job.state;
        job.state = EcCleanupState.SUCCEEDED;
        job.reason = command.reason();
        job.updatedAt = command.occurredAt();
        job.event(command, "COMPLETE", from, job.state, job.reason);
        return view(job);
    }

    private EcCleanupJob block(
            MutableEcCleanupJob job, EcCleanupCommands.Block command) {
        requireCleanupClaim(job, command.claimGeneration(), command.owner(),
                command.processSession());
        EcCleanupState from = job.state;
        job.state = EcCleanupState.BLOCKED;
        job.claim = null;
        job.reason = command.reason();
        job.updatedAt = command.occurredAt();
        job.event(command, "BLOCK", from, job.state, job.reason);
        return view(job);
    }

    private void requireCleanupClaim(
            MutableEcCleanupJob job, long generation, NodeIdentity owner,
            String session) {
        if (job.state != EcCleanupState.CLAIMED || job.claim == null
                || job.claimGeneration != generation
                || !job.claim.owner().equals(owner)
                || !job.claim.processSession().equals(session)) {
            throw cleanupError(ControlPlaneException.Code.STALE_CLAIM,
                    "cleanup claim token is stale");
        }
    }

    private boolean isReachable(String artifactId, NodeIdentity location) {
        return references.values().stream().anyMatch(reference ->
                reference.erasureCoded()
                        ? reference.ecShards().stream().anyMatch(shard ->
                                shard.artifactId().equals(artifactId)
                                        && shard.location().equals(location))
                        : reference.artifactId().equals(artifactId)
                                && reference.replicas().contains(location));
    }

    private boolean isRetiredPair(EcShardReference shard) {
        return isRetiredPair(shard.artifactId(), shard.location());
    }

    private boolean isRetiredPair(String artifactId, NodeIdentity location) {
        return cleanupJobs.values().stream().anyMatch(job -> {
            EcShardReference retired = job.retirement.retiredShard();
            return retired.artifactId().equals(artifactId)
                    && retired.location().equals(location);
        });
    }

    private EcCleanupJob view(MutableEcCleanupJob job) {
        return new EcCleanupJob(job.retirement, job.state, job.attemptNumber,
                job.claimGeneration, job.claim, job.deletionToken, job.reason,
                job.createdAt, job.updatedAt, job.events);
    }

    private static boolean matches(
            MutableEcCleanupJob job, EcCleanupJobQuery query) {
        if (job.retirement.representationVersion()
                != query.representationVersion()) return false;
        if (!job.retirement.retiredShard().location().equals(query.target())) return false;
        if (query.representationVersion()
                == EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION
                && job.state != EcCleanupState.READY
                && job.state != EcCleanupState.CLAIMED
                && job.state != EcCleanupState.DELETION_AUTHORIZED) return false;
        if (!query.states().isEmpty() && !query.states().contains(job.state)) return false;
        return job.state != EcCleanupState.CLAIMED
                || !job.claim.deadline().isAfter(query.eligibleAt());
    }

    private static void validateLifecycleReplays(
            NavigableMap<EcArtifactRetirementId, MutableEcCleanupJob> jobs,
            NavigableMap<String, CleanupReplay> replays) throws IOException {
        for (MutableEcCleanupJob mutable : jobs.values()) {
            if (!mutable.retirement.parameterized()) continue;
            EcCleanupJob current = new EcCleanupJob(mutable.retirement, mutable.state,
                    mutable.attemptNumber, mutable.claimGeneration, mutable.claim,
                    mutable.deletionToken, mutable.reason, mutable.createdAt,
                    mutable.updatedAt, mutable.events);
            validateLifecycleState(current);
            for (EcCleanupEvent event : current.events()) {
                if (event.action().equals("RETIRE")) continue;
                CleanupReplay replay = replays.get(event.commandId());
                if (replay == null || !replay.command().jobId().equals(current.jobId())) {
                    throw new IOException(
                            "missing parameterized cleanup lifecycle replay binding");
                }
            }
        }
        for (CleanupReplay replay : replays.values()) {
            MutableEcCleanupJob mutable = jobs.get(replay.command().jobId());
            if (mutable == null) {
                throw new IOException(
                        "parameterized cleanup lifecycle replay job is absent");
            }
            EcCleanupJob current = new EcCleanupJob(mutable.retirement, mutable.state,
                    mutable.attemptNumber, mutable.claimGeneration, mutable.claim,
                    mutable.deletionToken, mutable.reason, mutable.createdAt,
                    mutable.updatedAt, mutable.events);
            validateLifecycleReplay(current, replay, replays);
        }
    }

    private static void validateLifecycleReplay(
            EcCleanupJob current, CleanupReplay replay,
            NavigableMap<String, CleanupReplay> replays) throws IOException {
        EcCleanupCommands.Command command = replay.command();
        EcCleanupJob result = replay.result();
        validateLifecycleState(result);
        if (!result.createdAt().equals(current.createdAt())
                || result.events().isEmpty()
                || result.events().size() > current.events().size()
                || !current.events().subList(0, result.events().size())
                        .equals(result.events())) {
            throw new IOException(
                    "cleanup lifecycle result is not an exact current-job prefix");
        }
        EcCleanupEvent last = result.events().get(result.events().size() - 1);
        if (!last.commandId().equals(command.commandId())
                || !last.occurredAt().equals(command.occurredAt())
                || last.to() != result.state()
                || !result.updatedAt().equals(command.occurredAt())
                || !last.reason().equals(result.reason())) {
            throw new IOException(
                    "cleanup lifecycle command and result event differ");
        }
        switch (command) {
            case EcCleanupCommands.Claim claim -> {
                EcCleanupClaim resultClaim = result.claim();
                if (!last.action().equals("CLAIM")
                        || last.from() != EcCleanupState.READY
                                && last.from() != EcCleanupState.CLAIMED
                        || result.state() != EcCleanupState.CLAIMED
                        || result.claimGeneration() != claim.claimGeneration()
                        || resultClaim == null
                        || !resultClaim.owner().equals(claim.owner())
                        || !resultClaim.processSession().equals(
                                claim.processSession())
                        || !resultClaim.deadline().equals(claim.deadline())
                        || resultClaim.claimGeneration()
                                != claim.claimGeneration()) {
                    throw new IOException(
                            "cleanup claim command and result fence differ");
                }
            }
            case EcCleanupCommands.AuthorizeDeletion authorize -> {
                if (!last.action().equals("AUTHORIZE_DELETE")
                        || last.from() != EcCleanupState.CLAIMED
                        || result.state()
                                != EcCleanupState.DELETION_AUTHORIZED
                        || result.claim() != null
                        || result.claimGeneration()
                                != authorize.claimGeneration()
                        || !result.deletionToken().equals(
                                authorize.deletionToken())
                        || !result.reason().equals(
                                authorizationReason(authorize.probeStatus()))) {
                    throw new IOException(
                            "cleanup authorization command and result differ");
                }
                validatePriorClaim(result, authorize.claimGeneration(),
                        authorize.owner(), authorize.processSession(), replays);
            }
            case EcCleanupCommands.Complete complete -> {
                if (!last.action().equals("COMPLETE")
                        || last.from()
                                != EcCleanupState.DELETION_AUTHORIZED
                        || result.state() != EcCleanupState.SUCCEEDED
                        || !result.deletionToken().equals(
                                complete.deletionToken())
                        || !result.reason().equals(complete.reason())) {
                    throw new IOException(
                            "cleanup completion command and result differ");
                }
                validatePriorAuthorization(result, complete.deletionToken(), replays);
            }
            case EcCleanupCommands.Block block -> {
                if (!last.action().equals("BLOCK")
                        || last.from() != EcCleanupState.CLAIMED
                        || result.state() != EcCleanupState.BLOCKED
                        || result.claim() != null
                        || result.claimGeneration() != block.claimGeneration()
                        || !result.reason().equals(block.reason())) {
                    throw new IOException(
                            "cleanup block command and result fence differ");
                }
                validatePriorClaim(result, block.claimGeneration(), block.owner(),
                        block.processSession(), replays);
            }
            case EcCleanupCommands.Retire ignored -> throw new IOException(
                    "retirement is not a lifecycle replay command");
        }
    }

    private static void validatePriorClaim(
            EcCleanupJob result, long generation, NodeIdentity owner, String session,
            NavigableMap<String, CleanupReplay> replays) throws IOException {
        if (result.events().size() < 2) {
            throw new IOException("cleanup lifecycle claim predecessor is absent");
        }
        EcCleanupEvent prior = result.events().get(result.events().size() - 2);
        CleanupReplay replay = replays.get(prior.commandId());
        if (replay == null || !(replay.command() instanceof EcCleanupCommands.Claim claim)
                || claim.claimGeneration() != generation
                || !claim.owner().equals(owner)
                || !claim.processSession().equals(session)
                || replay.result().claim() == null
                || !replay.result().claim().deadline().equals(claim.deadline())) {
            throw new IOException("cleanup lifecycle claim fence is not bound");
        }
    }

    private static void validatePriorAuthorization(
            EcCleanupJob result, String deletionToken,
            NavigableMap<String, CleanupReplay> replays) throws IOException {
        if (result.events().size() < 2) {
            throw new IOException(
                    "cleanup lifecycle authorization predecessor is absent");
        }
        EcCleanupEvent prior = result.events().get(result.events().size() - 2);
        CleanupReplay replay = replays.get(prior.commandId());
        if (replay == null
                || !(replay.command()
                        instanceof EcCleanupCommands.AuthorizeDeletion authorize)
                || !authorize.deletionToken().equals(deletionToken)
                || replay.result().state()
                        != EcCleanupState.DELETION_AUTHORIZED) {
            throw new IOException(
                    "cleanup lifecycle authorization token is not bound");
        }
    }

    private static void validateLifecycleState(EcCleanupJob job) throws IOException {
        long generation = 0;
        long attempts = 0;
        for (EcCleanupEvent event : job.events()) {
            if (event.action().equals("CLAIM")) {
                generation++;
                attempts++;
            }
            if (event.claimGeneration() != generation) {
                throw new IOException(
                        "cleanup lifecycle generation is not monotonic");
            }
        }
        if (job.claimGeneration() != generation
                || job.attemptNumber() != attempts
                || job.events().isEmpty()) {
            throw new IOException("cleanup lifecycle counters differ from events");
        }
        EcCleanupEvent last = job.events().get(job.events().size() - 1);
        boolean schema5ReadyMeaning = job.state() == EcCleanupState.READY
                && last.action().equals("RETIRE")
                && job.reason().equals("retired and ready");
        if (last.to() != job.state()
                || !last.occurredAt().equals(job.updatedAt())
                || !schema5ReadyMeaning && !last.reason().equals(job.reason())) {
            throw new IOException("cleanup lifecycle state differs from last event");
        }
    }

    private static String authorizationReason(
            LocalArtifactPort.ArtifactProbe.Status probeStatus) {
        return probeStatus == LocalArtifactPort.ArtifactProbe.Status.MISSING
                ? "permanent tombstone authorizes already-missing completion"
                : "permanent tombstone authorizes exact deletion";
    }

    private static ControlPlaneException cleanupError(
            ControlPlaneException.Code code, String message) {
        return new ControlPlaneException(code, message);
    }

    private MaintenanceCycleCommandResult applyMaintenanceCycle(
            MaintenanceCycleCommands.Command command, long committedTerm) {
        MaintenanceCycleReplay replay = maintenanceCycleResults.get(
                command.commandId());
        if (replay != null) {
            if (!replay.command().equals(command)) {
                throw new ControlPlaneException(
                        ControlPlaneException.Code.ARTIFACT_CONFLICT,
                        "maintenance cycle command ID has different immutable facts");
            }
            return replay.result();
        }
        MaintenanceCycleCommandResult result = switch (command) {
            case MaintenanceCycleCommands.Acquire acquire ->
                    acquireMaintenanceCycle(acquire, committedTerm);
            case MaintenanceCycleCommands.RecoverExpired recover ->
                    recoverExpiredMaintenanceCycle(recover, committedTerm);
            case MaintenanceCycleCommands.Complete complete ->
                    completeMaintenanceCycle(complete, committedTerm);
        };
        maintenanceCycleResults.put(command.commandId(),
                new MaintenanceCycleReplay(command, result));
        return result;
    }

    private MaintenanceCycleCommandResult acquireMaintenanceCycle(
            MaintenanceCycleCommands.Acquire command, long committedTerm) {
        MaintenanceCycleLease current = maintenanceCycleLeases.get(
                command.taskId());
        if (command.leaderTerm() != committedTerm) {
            return maintenanceResult(command, false,
                    MaintenanceCycleCommandResult.Code.STALE_TERM, current,
                    "declared leader term differs from committed log term");
        }
        requireMaintenanceOwner(command.owner());
        MaintenanceTimeEvidence time = verifyMaintenanceTime(
                command.timeProof());
        if (time == null) {
            return maintenanceResult(command, false,
                    MaintenanceCycleCommandResult.Code.UNTRUSTED_TIME, current,
                    "signed fixed-voter maintenance time proof is invalid");
        }
        java.time.Instant authoritativeAt = time.authoritativeAt();
        if (command.cycleDue().isAfter(authoritativeAt)
                || !command.deadline().isAfter(authoritativeAt)
                || command.deadline().isAfter(authoritativeAt.plus(
                        MaintenanceCycleCommands.MAXIMUM_LEASE_DURATION))) {
            return maintenanceResult(command, false,
                    MaintenanceCycleCommandResult.Code.INVALID_DEADLINE,
                    current, authoritativeAt,
                    "signed maintenance time does not admit due identity and finite deadline");
        }
        if (current != null
                && command.cycleDue().isBefore(current.cycleDue())) {
            return maintenanceResult(command, false,
                    MaintenanceCycleCommandResult.Code.STALE_TERM, current,
                    authoritativeAt,
                    "maintenance due identity precedes current authority");
        }
        if (current != null
                && current.state() == MaintenanceCycleLease.State.COMPLETED
                && command.cycleDue().equals(current.cycleDue())) {
            return maintenanceResult(command, false,
                    MaintenanceCycleCommandResult.Code.STALE_FENCE, current,
                    authoritativeAt,
                    "completed due identity cannot be reacquired");
        }
        if (current != null
                && current.state() == MaintenanceCycleLease.State.ACTIVE
                && command.leaderTerm() < current.leaderTerm()) {
            return maintenanceResult(command, false,
                    MaintenanceCycleCommandResult.Code.STALE_TERM, current,
                    authoritativeAt,
                    "maintenance acquisition term precedes active authority");
        }
        if (current != null
                && current.state() == MaintenanceCycleLease.State.ACTIVE
                && command.leaderTerm() == current.leaderTerm()) {
            if (!authoritativeAt.isBefore(current.deadline())) {
                return maintenanceResult(command, false,
                        MaintenanceCycleCommandResult.Code
                                .EXPIRED_RECOVERY_REQUIRED,
                        current, authoritativeAt,
                        "expired maintenance authority requires explicit token recovery");
            }
            if (sameMaintenanceOwnerAndCycle(current, command)) {
                return maintenanceResult(command, true,
                        MaintenanceCycleCommandResult.Code.NO_CHANGE, current,
                        authoritativeAt,
                        "exact unexpired maintenance authority already exists");
            }
            return maintenanceResult(command, false,
                    MaintenanceCycleCommandResult.Code.HELD_BY_CURRENT_TERM,
                    current, authoritativeAt,
                    "an unexpired current-term maintenance lease is active");
        }

        MaintenanceCycleLease.AcquisitionOutcome outcome;
        if (current == null) {
            outcome = MaintenanceCycleLease.AcquisitionOutcome.INITIAL;
        } else if (current.state() == MaintenanceCycleLease.State.ACTIVE) {
            outcome = MaintenanceCycleLease.AcquisitionOutcome
                    .REPLACED_HIGHER_TERM;
        } else {
            outcome = MaintenanceCycleLease.AcquisitionOutcome.NEXT_CYCLE;
        }
        MaintenanceCycleLease acquired = activeMaintenanceLease(
                command.taskId(), command.cycleDue(), command.owner(),
                command.processSession(), command.leaderTerm(),
                current == null ? 1 : current.fencingToken() + 1,
                authoritativeAt, command.deadline(), outcome, time);
        maintenanceCycleLeases.put(command.taskId(), acquired);
        return maintenanceResult(command, true,
                MaintenanceCycleCommandResult.Code.APPLIED, acquired,
                authoritativeAt, "maintenance cycle lease acquired");
    }

    private MaintenanceCycleCommandResult recoverExpiredMaintenanceCycle(
            MaintenanceCycleCommands.RecoverExpired command,
            long committedTerm) {
        MaintenanceCycleLease current = maintenanceCycleLeases.get(
                command.taskId());
        if (command.leaderTerm() != committedTerm) {
            return maintenanceResult(command, false,
                    MaintenanceCycleCommandResult.Code.STALE_TERM, current,
                    "declared recovery term differs from committed log term");
        }
        requireMaintenanceOwner(command.owner());
        MaintenanceTimeEvidence time = verifyMaintenanceTime(
                command.timeProof());
        if (time == null) {
            return maintenanceResult(command, false,
                    MaintenanceCycleCommandResult.Code.UNTRUSTED_TIME, current,
                    "signed fixed-voter maintenance time proof is invalid");
        }
        java.time.Instant authoritativeAt = time.authoritativeAt();
        if (command.cycleDue().isAfter(authoritativeAt)
                || !command.deadline().isAfter(authoritativeAt)
                || command.deadline().isAfter(authoritativeAt.plus(
                        MaintenanceCycleCommands.MAXIMUM_LEASE_DURATION))) {
            return maintenanceResult(command, false,
                    MaintenanceCycleCommandResult.Code.INVALID_DEADLINE,
                    current, authoritativeAt,
                    "signed recovery time does not admit due identity and finite deadline");
        }
        if (current == null) {
            return maintenanceResult(command, false,
                    MaintenanceCycleCommandResult.Code.NOT_FOUND, null,
                    authoritativeAt,
                    "expired maintenance authority is absent");
        }
        if (current.state() != MaintenanceCycleLease.State.ACTIVE
                || current.fencingToken() != command.expiredFencingToken()
                || current.leaderTerm() != command.leaderTerm()
                || !current.owner().equals(command.owner())
                || !current.processSession().equals(command.processSession())) {
            return maintenanceResult(command, false,
                    MaintenanceCycleCommandResult.Code.STALE_FENCE, current,
                    authoritativeAt,
                    "explicit recovery does not cite exact active authority");
        }
        if (!command.cycleDue().isAfter(current.cycleDue())) {
            return maintenanceResult(command, false,
                    MaintenanceCycleCommandResult.Code.STALE_FENCE, current,
                    authoritativeAt,
                    "explicit recovery requires a later due identity");
        }
        if (authoritativeAt.isBefore(current.deadline())) {
            return maintenanceResult(command, false,
                    MaintenanceCycleCommandResult.Code.HELD_BY_CURRENT_TERM,
                    current, authoritativeAt,
                    "maintenance authority has not expired");
        }
        MaintenanceCycleLease recovered = activeMaintenanceLease(
                command.taskId(), command.cycleDue(), command.owner(),
                command.processSession(), command.leaderTerm(),
                current.fencingToken() + 1, authoritativeAt,
                command.deadline(), MaintenanceCycleLease.AcquisitionOutcome
                        .RECLAIMED_EXPIRED, time);
        maintenanceCycleLeases.put(command.taskId(), recovered);
        return maintenanceResult(command, true,
                MaintenanceCycleCommandResult.Code.APPLIED, recovered,
                authoritativeAt,
                "expired maintenance cycle lease explicitly recovered");
    }

    private void requireMaintenanceOwner(NodeIdentity owner) {
        if (!membership.voterIdentities().contains(owner)) {
            throw new ControlPlaneException(
                    ControlPlaneException.Code.INVALID_MEMBERSHIP,
                    "maintenance cycle owner is not a fixed voter");
        }
    }

    private static boolean sameMaintenanceOwnerAndCycle(
            MaintenanceCycleLease current,
            MaintenanceCycleCommands.Acquire command) {
        return command.cycleDue().equals(current.cycleDue())
                && command.owner().equals(current.owner())
                && command.processSession().equals(current.processSession())
                && command.leaderTerm() == current.leaderTerm();
    }

    private MaintenanceTimeEvidence verifyMaintenanceTime(
            MaintenanceTimeProof proof) {
        try {
            return maintenanceTimeVerifier.apply(proof);
        } catch (IllegalArgumentException rejected) {
            return null;
        }
    }

    private static MaintenanceCycleLease activeMaintenanceLease(
            String taskId,
            java.time.Instant cycleDue,
            NodeIdentity owner,
            String processSession,
            long leaderTerm,
            long fencingToken,
            java.time.Instant acquiredAt,
            java.time.Instant deadline,
            MaintenanceCycleLease.AcquisitionOutcome outcome,
            MaintenanceTimeEvidence timeEvidence) {
        return new MaintenanceCycleLease(
                taskId, cycleDue, owner, processSession, leaderTerm,
                fencingToken, acquiredAt, deadline,
                MaintenanceCycleLease.State.ACTIVE, outcome,
                acquiredAt, null, timeEvidence);
    }

    private MaintenanceCycleCommandResult completeMaintenanceCycle(
            MaintenanceCycleCommands.Complete command, long committedTerm) {
        MaintenanceCycleLease current = maintenanceCycleLeases.get(
                command.taskId());
        if (current == null) {
            return maintenanceResult(command, false,
                    MaintenanceCycleCommandResult.Code.NOT_FOUND, null,
                    "maintenance cycle lease not found");
        }
        if (current.state() == MaintenanceCycleLease.State.COMPLETED
                && exactMaintenanceFence(current, command.fence())
                && committedTerm == command.leaderTerm()) {
            return maintenanceResult(command, true,
                    MaintenanceCycleCommandResult.Code.NO_CHANGE, current,
                    "maintenance cycle lease already completed");
        }
        if (!validMaintenanceFence(
                command.fence(), command.occurredAt(), committedTerm)) {
            return maintenanceResult(command, false,
                    MaintenanceCycleCommandResult.Code.STALE_FENCE, current,
                    "maintenance cycle completion fence is stale");
        }
        MaintenanceCycleLease completed = new MaintenanceCycleLease(
                current.taskId(), current.cycleDue(), current.owner(),
                current.processSession(), current.leaderTerm(),
                current.fencingToken(), current.acquiredAt(),
                current.deadline(), MaintenanceCycleLease.State.COMPLETED,
                current.acquisitionOutcome(), command.occurredAt(),
                command.occurredAt(), current.timeEvidence());
        maintenanceCycleLeases.put(command.taskId(), completed);
        return maintenanceResult(command, true,
                MaintenanceCycleCommandResult.Code.APPLIED, completed,
                "maintenance cycle lease completed");
    }

    private boolean validMaintenanceFence(
            MaintenanceCycleFence fence,
            java.time.Instant occurredAt,
            long committedTerm) {
        MaintenanceCycleLease current = maintenanceCycleLeases.get(
                fence.taskId());
        return current != null
                && current.state() == MaintenanceCycleLease.State.ACTIVE
                && exactMaintenanceFence(current, fence)
                && committedTerm == fence.leaderTerm()
                && occurredAt.isBefore(current.deadline());
    }

    private static boolean exactMaintenanceFence(
            MaintenanceCycleLease lease, MaintenanceCycleFence fence) {
        return lease.taskId().equals(fence.taskId())
                && lease.cycleDue().equals(fence.cycleDue())
                && lease.owner().equals(fence.owner())
                && lease.processSession().equals(fence.processSession())
                && lease.leaderTerm() == fence.leaderTerm()
                && lease.fencingToken() == fence.fencingToken();
    }

    private static MaintenanceCycleCommandResult maintenanceResult(
            MaintenanceCycleCommands.Command command,
            boolean accepted,
            MaintenanceCycleCommandResult.Code code,
            MaintenanceCycleLease lease,
            String reason) {
        return maintenanceResult(command, accepted, code, lease,
                command.occurredAt(), reason);
    }

    private static MaintenanceCycleCommandResult maintenanceResult(
            MaintenanceCycleCommands.Command command,
            boolean accepted,
            MaintenanceCycleCommandResult.Code code,
            MaintenanceCycleLease lease,
            java.time.Instant occurredAt,
            String reason) {
        return new MaintenanceCycleCommandResult(
                command.commandId(), command.taskId(), accepted, code,
                lease, occurredAt, reason);
    }

    private RepairCommandResult applyRepair(
            RepairCommands.Command command, long committedTerm) {
        RepairCommandResult duplicate = commandResults.get(command.commandId());
        if (duplicate != null) return duplicate;
        if (command instanceof RepairCommands.Ensure ensure) {
            return ensure(ensure, committedTerm);
        }
        MutableRepairJob job = repairJobs.get(command.jobId());
        if (job == null) return remember(result(command, false, RepairCommandResult.Code.NOT_FOUND, null, 0, 0, "repair job not found"));
        if (command instanceof RepairCommands.Claim claim) return claim(job, claim);
        if (command instanceof RepairCommands.Renew renew) return renew(job, renew);
        if (command instanceof RepairCommands.Retry retry) return retry(job, retry);
        if (command instanceof RepairCommands.Block block) return block(job, block);
        if (command instanceof RepairCommands.Succeed succeed) return succeed(job, succeed);
        if (command instanceof RepairCommands.Obsolete obsolete) return obsolete(job, obsolete);
        if (command instanceof RepairCommands.Reevaluate reevaluate) return reevaluate(job, reevaluate);
        return remember(result(command, false, RepairCommandResult.Code.ILLEGAL_TRANSITION,
                job.state, job.attemptNumber, job.claimGeneration, "unsupported repair command"));
    }

    private RepairCommandResult ensure(
            RepairCommands.Ensure command, long committedTerm) {
        RepairSpecification specification = command.specification();
        if (command.maintenanceFence() != null
                && !validMaintenanceFence(
                        command.maintenanceFence(), command.occurredAt(),
                        committedTerm)) {
            MutableRepairJob fencedJob = repairJobs.get(specification.jobId());
            return remember(result(command, false,
                    RepairCommandResult.Code.STALE_CYCLE_LEASE,
                    fencedJob == null ? null : fencedJob.state,
                    fencedJob == null ? 0 : fencedJob.attemptNumber,
                    fencedJob == null ? 0 : fencedJob.claimGeneration,
                    "maintenance cycle term or fencing token is stale"));
        }
        MutableRepairJob existing = repairJobs.get(specification.jobId());
        if (!isExactCurrent(specification)) {
            return remember(result(command, false, RepairCommandResult.Code.INVALID_REFERENCE,
                    existing == null ? null : existing.state, existing == null ? 0 : existing.attemptNumber,
                    existing == null ? 0 : existing.claimGeneration, "repair specification is not the exact current reference target"));
        }
        if (existing != null) {
            if (!existing.specification.equals(specification)) {
                return remember(result(command, false, RepairCommandResult.Code.INVALID_REFERENCE, existing.state,
                        existing.attemptNumber, existing.claimGeneration, "canonical repair identity has different immutable facts"));
            }
            return remember(result(command, true, RepairCommandResult.Code.NO_CHANGE, existing.state,
                    existing.attemptNumber, existing.claimGeneration, "logical repair job already exists"));
        }
        MutableRepairJob job = new MutableRepairJob(specification, command.occurredAt());
        job.history.add(history(command, "ENSURE", null, RepairState.READY, job, "exact current obligation", command.sourceHint()));
        repairJobs.put(specification.jobId(), job);
        return remember(result(command, true, RepairCommandResult.Code.APPLIED, job.state, 0, 0, "repair job ensured"));
    }

    private RepairCommandResult claim(MutableRepairJob job, RepairCommands.Claim command) {
        if (!isExactCurrent(job.specification)) return transitionObsolete(job, command, "bound reference is no longer current");
        if (!membership.voterIdentities().contains(command.owner())) return reject(job, command, RepairCommandResult.Code.ILLEGAL_TRANSITION, "claim owner is not a fixed voter");
        if (!command.deadline().isAfter(command.occurredAt())
                || command.deadline().isAfter(command.occurredAt().plus(job.specification.retryPolicy().maximumClaimDuration()))) {
            return reject(job, command, RepairCommandResult.Code.INVALID_DEADLINE, "claim deadline exceeds committed finite bound");
        }
        boolean eligible = job.state == RepairState.READY
                || job.state == RepairState.RETRY_WAIT && !command.occurredAt().isBefore(job.nextEligibleAt)
                || job.state == RepairState.CLAIMED && !command.occurredAt().isBefore(job.claim.deadline());
        if (!eligible) return reject(job, command, RepairCommandResult.Code.ILLEGAL_TRANSITION, "job is not claimable at command timestamp");
        if (!job.specification.retryPolicy().permitsAttempt(job.attemptNumber)) {
            return transition(job, command, RepairState.BLOCKED, "retry attempts exhausted", null,
                    RepairCommandResult.Code.RETRY_EXHAUSTED, true, command.sourceHint());
        }
        RepairState from = job.state; job.attemptNumber++; job.claimGeneration++;
        job.state = RepairState.CLAIMED; job.claim = new RepairClaim(command.owner(), command.processSession(), command.deadline(),
                job.attemptNumber, job.claimGeneration); job.nextEligibleAt = null; job.reason = "claimed"; job.updatedAt = command.occurredAt();
        job.history.add(history(command, from == RepairState.CLAIMED ? "RECLAIM" : "CLAIM", from, job.state, job, job.reason, command.sourceHint()));
        return remember(result(command, true, RepairCommandResult.Code.APPLIED, job.state, job.attemptNumber, job.claimGeneration, job.reason));
    }

    private RepairCommandResult renew(MutableRepairJob job, RepairCommands.Renew command) {
        if (!matchesClaim(job, command.claimGeneration(), command.owner(), command.processSession())) return stale(job, command);
        if (!isExactCurrent(job.specification)) return transitionObsolete(job, command, "bound reference is no longer current");
        if (!command.deadline().isAfter(command.occurredAt())
                || command.deadline().isAfter(command.occurredAt().plus(job.specification.retryPolicy().maximumClaimDuration()))) {
            return reject(job, command, RepairCommandResult.Code.INVALID_DEADLINE, "renewed deadline exceeds committed finite bound");
        }
        job.claim = new RepairClaim(job.claim.owner(), job.claim.processSession(), command.deadline(), job.attemptNumber, job.claimGeneration);
        job.updatedAt = command.occurredAt(); job.history.add(history(command, "RENEW", job.state, job.state, job, "claim renewed", null));
        return remember(result(command, true, RepairCommandResult.Code.APPLIED, job.state, job.attemptNumber, job.claimGeneration, "claim renewed"));
    }

    private RepairCommandResult retry(MutableRepairJob job, RepairCommands.Retry command) {
        if (!matchesClaim(job, command.claimGeneration(), command.owner(), command.processSession())) return stale(job, command);
        if (!isExactCurrent(job.specification)) return transitionObsolete(job, command, "bound reference is no longer current");
        if (!job.specification.retryPolicy().permitsAttempt(job.attemptNumber)) {
            return transition(job, command, RepairState.BLOCKED, "retry attempts exhausted: " + command.reason(), null,
                    RepairCommandResult.Code.RETRY_EXHAUSTED, true, null);
        }
        return transition(job, command, RepairState.RETRY_WAIT, command.reason(),
                job.specification.retryPolicy().nextEligibleAt(command.occurredAt(), job.attemptNumber),
                RepairCommandResult.Code.APPLIED, true, null);
    }

    private RepairCommandResult block(MutableRepairJob job, RepairCommands.Block command) {
        if (!matchesClaim(job, command.claimGeneration(), command.owner(), command.processSession())) return stale(job, command);
        if (!isExactCurrent(job.specification)) return transitionObsolete(job, command, "bound reference is no longer current");
        return transition(job, command, RepairState.BLOCKED, command.reason(), null, RepairCommandResult.Code.APPLIED, true, null);
    }

    private RepairCommandResult succeed(MutableRepairJob job, RepairCommands.Succeed command) {
        if (!matchesClaim(job, command.claimGeneration(), command.owner(), command.processSession())) return stale(job, command);
        if (!isExactCurrent(job.specification)) return transitionObsolete(job, command, "bound reference is no longer current");
        if (command.durableLength() != job.specification.length()
                || !command.durableSha256().equalsIgnoreCase(job.specification.sha256())) {
            return reject(job, command, RepairCommandResult.Code.ILLEGAL_TRANSITION, "durable publication facts do not match immutable repair facts");
        }
        return transition(job, command, RepairState.SUCCEEDED, command.reason(), null, RepairCommandResult.Code.APPLIED, true, null);
    }

    private RepairCommandResult obsolete(MutableRepairJob job, RepairCommands.Obsolete command) {
        if (job.state == RepairState.OBSOLETE) return reject(job, command, RepairCommandResult.Code.ILLEGAL_TRANSITION, "obsolete is terminal");
        if (job.state == RepairState.CLAIMED
                && !matchesClaim(job, command.claimGeneration(), command.owner(), command.processSession())) return stale(job, command);
        if (isExactCurrent(job.specification)) return reject(job, command, RepairCommandResult.Code.INVALID_REFERENCE, "repair obligation is still current");
        return transitionObsolete(job, command, command.reason());
    }

    private RepairCommandResult reevaluate(MutableRepairJob job, RepairCommands.Reevaluate command) {
        if (job.state != RepairState.BLOCKED && job.state != RepairState.SUCCEEDED) {
            return reject(job, command, RepairCommandResult.Code.ILLEGAL_TRANSITION, "only blocked or succeeded work can be re-evaluated");
        }
        if (!isExactCurrent(job.specification)) return transitionObsolete(job, command, "bound reference is no longer current");
        return transition(job, command, RepairState.READY, command.reason(), null,
                RepairCommandResult.Code.APPLIED, true, command.sourceHint());
    }

    private RepairCommandResult transitionObsolete(MutableRepairJob job, RepairCommands.Command command, String reason) {
        if (job.state == RepairState.OBSOLETE) return reject(job, command, RepairCommandResult.Code.ILLEGAL_TRANSITION, "obsolete is terminal");
        return transition(job, command, RepairState.OBSOLETE, reason, null, RepairCommandResult.Code.APPLIED, true, null);
    }

    private RepairCommandResult transition(MutableRepairJob job, RepairCommands.Command command, RepairState to,
                                           String reason, java.time.Instant nextEligible,
                                           RepairCommandResult.Code code, boolean accepted, NodeIdentity sourceHint) {
        RepairState from = job.state; job.state = to; job.claim = null; job.nextEligibleAt = nextEligible;
        job.reason = reason; job.updatedAt = command.occurredAt();
        job.history.add(history(command, to.name(), from, to, job, reason, sourceHint));
        return remember(result(command, accepted, code, job.state, job.attemptNumber, job.claimGeneration, reason));
    }

    private RepairCommandResult reject(MutableRepairJob job, RepairCommands.Command command,
                                       RepairCommandResult.Code code, String reason) {
        return remember(result(command, false, code, job.state, job.attemptNumber, job.claimGeneration, reason));
    }

    private RepairCommandResult stale(MutableRepairJob job, RepairCommands.Command command) {
        return reject(job, command, RepairCommandResult.Code.STALE_TOKEN, "claim token or process session is stale");
    }

    private boolean matchesClaim(MutableRepairJob job, long generation, NodeIdentity owner, String session) {
        return job.state == RepairState.CLAIMED && job.claim != null && job.claimGeneration == generation
                && job.claim.owner().equals(owner) && job.claim.processSession().equals(session);
    }

    private void obsoleteDeletedJobs(String namespaceKey, String commandId,
                                     java.time.Instant occurredAt) {
        for (MutableRepairJob job : repairJobs.values()) {
            if (job.state != RepairState.OBSOLETE
                    && job.specification.namespaceKey().equals(namespaceKey)) {
                RepairState from = job.state;
                job.state = RepairState.OBSOLETE;
                job.claim = null;
                job.nextEligibleAt = null;
                job.reason = "logical deletion removed the repair obligation";
                job.updatedAt = occurredAt;
                job.history.add(new RepairHistoryEntry(commandId, "DELETE_OBSOLETE", from,
                        RepairState.OBSOLETE, occurredAt, job.attemptNumber,
                        job.claimGeneration, null, "", job.reason, null));
            }
        }
    }

    private void obsoleteSupersededJobs(ObjectReferenceGeneration current, String commandId, java.time.Instant occurredAt) {
        for (MutableRepairJob job : repairJobs.values()) {
            if (job.state != RepairState.OBSOLETE && job.specification.namespaceKey().equals(current.namespaceKey())
                    && !isExact(current, job.specification)) {
                RepairState from = job.state; job.state = RepairState.OBSOLETE; job.claim = null; job.nextEligibleAt = null;
                job.reason = "current reference no longer names exact repair obligation"; job.updatedAt = occurredAt;
                job.history.add(new RepairHistoryEntry(commandId, "PUBLISH_OBSOLETE", from, RepairState.OBSOLETE, occurredAt,
                        job.attemptNumber, job.claimGeneration, null, "", job.reason, null));
            }
        }
    }

    private boolean isExactCurrent(RepairSpecification specification) {
        ObjectReferenceGeneration current = references.get(specification.namespaceKey());
        return current != null && isExact(current, specification);
    }

    private boolean isExact(ObjectReferenceGeneration reference, RepairSpecification specification) {
        if (reference.generation() != specification.referenceGeneration()
                || !reference.topologyEpoch().equals(specification.topologyEpoch())
                || !reference.policyEpoch().equals(specification.policyEpoch())) {
            return false;
        }
        Optional<EcShardRepairIdentity> ecIdentity;
        try {
            ecIdentity = EcShardRepairIdentity.parse(specification.artifactId());
        } catch (IllegalArgumentException malformed) {
            return false;
        }
        if (ecIdentity.isPresent()) {
            if (!reference.erasureCoded()) return false;
            EcShardRepairIdentity identity = ecIdentity.orElseThrow();
            return reference.ecShards().stream().anyMatch(shard ->
                    shard.geometry().equals(identity.geometry())
                            && shard.stripeIndex() == identity.stripeIndex()
                            && shard.shardIndex() == identity.shardIndex()
                            && shard.artifactId().equals(identity.artifactId())
                            && shard.location().equals(specification.target())
                            && shard.storedLength() == specification.length()
                            && shard.sha256().equalsIgnoreCase(specification.sha256()));
        }
        return !reference.erasureCoded()
                && reference.artifactId().equals(specification.artifactId())
                && reference.length() == specification.length()
                && reference.sha256().equalsIgnoreCase(specification.sha256())
                && (reference.replicas().contains(specification.target())
                    || ("replica-n3-w2-v1".equals(reference.policyEpoch())
                        && membership.voterIdentities().contains(specification.target()))
                    || (dynamicMembershipCommitted
                        && membership.voterIdentities().contains(specification.target())
                        && !membership.decommissioningVoters().contains(specification.target())));
    }

    private RepairHistoryEntry history(RepairCommands.Command command, String event, RepairState from, RepairState to,
                                       MutableRepairJob job, String reason, NodeIdentity sourceHint) {
        NodeIdentity owner = job.claim == null ? null : job.claim.owner(); String session = job.claim == null ? "" : job.claim.processSession();
        return new RepairHistoryEntry(command.commandId(), event, from, to, command.occurredAt(), job.attemptNumber,
                job.claimGeneration, owner, session, reason, sourceHint);
    }

    private RepairCommandResult result(RepairCommands.Command command, boolean accepted, RepairCommandResult.Code code,
                                       RepairState state, long attempt, long generation, String reason) {
        return new RepairCommandResult(command.commandId(), command.jobId(), accepted, code, state, attempt, generation,
                command.occurredAt(), reason);
    }

    private RepairCommandResult remember(RepairCommandResult result) {
        commandResults.put(result.commandId(), result); return result;
    }

    private void mergeCommandResult(RepairCommandResult result) throws IOException {
        RepairCommandResult duplicate = commandResults.put(result.commandId(), result);
        if (duplicate != null && !duplicate.equals(result)) throw new IOException("conflicting repair command result in snapshot");
    }

    private RepairJob view(MutableRepairJob job) {
        List<RepairCommandResult> results = commandResults.values().stream().filter(result -> result.jobId().equals(job.specification.jobId())).toList();
        return new RepairJob(job.specification, job.state, job.attemptNumber, job.claimGeneration, job.claim,
                job.nextEligibleAt, job.reason, job.createdAt, job.updatedAt, job.history, results);
    }

    private static boolean matches(MutableRepairJob job, RepairJobQuery query) {
        if (!query.states().isEmpty() && !query.states().contains(job.state)) return false;
        if (query.eligibleAt() == null) return true;
        return switch (job.state) {
            case READY -> true;
            case RETRY_WAIT -> !job.nextEligibleAt.isAfter(query.eligibleAt());
            case CLAIMED -> !job.claim.deadline().isAfter(query.eligibleAt());
            default -> false;
        };
    }

    private static int readCount(DataInputStream in, String name) throws IOException {
        int count = in.readInt(); if (count < 0 || count > 1_000_000) throw new IOException("invalid " + name + " count"); return count;
    }

    private record MaintenanceCycleReplay(
            MaintenanceCycleCommands.Command command,
            MaintenanceCycleCommandResult result) { }

    private record MultipartExpiryReplay(
            MultipartExpiryCommands.Command command,
            MultipartExpiryCommandResult result) { }

    MultipartExpiryPolicy committedMultipartExpiryPolicy() {
        return multipartExpiryPolicy;
    }

    private record CleanupReplay(
            EcCleanupCommands.Command command, EcCleanupJob result) { }

    private static final class MutableEcCleanupJob {
        private final EcArtifactRetirement retirement;
        private EcCleanupState state;
        private long attemptNumber;
        private long claimGeneration;
        private EcCleanupClaim claim;
        private String deletionToken;
        private String reason;
        private final java.time.Instant createdAt;
        private java.time.Instant updatedAt;
        private final List<EcCleanupEvent> events;

        private MutableEcCleanupJob(
                EcArtifactRetirement retirement, java.time.Instant createdAt) {
            this.retirement = retirement;
            this.state = EcCleanupState.READY;
            this.deletionToken = "";
            this.reason = "retired and ready";
            this.createdAt = createdAt;
            this.updatedAt = createdAt;
            this.events = new ArrayList<>();
        }

        private MutableEcCleanupJob(EcCleanupJob restored) {
            this.retirement = restored.retirement();
            this.state = restored.state();
            this.attemptNumber = restored.attemptNumber();
            this.claimGeneration = restored.claimGeneration();
            this.claim = restored.claim();
            this.deletionToken = restored.deletionToken();
            this.reason = restored.reason();
            this.createdAt = restored.createdAt();
            this.updatedAt = restored.updatedAt();
            this.events = new ArrayList<>(restored.events());
        }

        private void event(EcCleanupCommands.Command command, String action,
                           EcCleanupState from, EcCleanupState to, String reason) {
            events.add(new EcCleanupEvent(events.size() + 1L, command.commandId(),
                    action, from, to, claimGeneration, command.occurredAt(), reason));
        }
    }

    private static final class MutableRepairJob {
        private final RepairSpecification specification;
        private RepairState state;
        private long attemptNumber;
        private long claimGeneration;
        private RepairClaim claim;
        private java.time.Instant nextEligibleAt;
        private String reason;
        private final java.time.Instant createdAt;
        private java.time.Instant updatedAt;
        private final List<RepairHistoryEntry> history;

        private MutableRepairJob(RepairSpecification specification, java.time.Instant createdAt) {
            this.specification = specification; this.state = RepairState.READY; this.reason = "exact current obligation";
            this.createdAt = createdAt; this.updatedAt = createdAt; this.history = new ArrayList<>();
        }

        private MutableRepairJob(RepairJob restored) {
            this.specification = restored.specification(); this.state = restored.state(); this.attemptNumber = restored.attemptNumber();
            this.claimGeneration = restored.claimGeneration(); this.claim = restored.claim(); this.nextEligibleAt = restored.nextEligibleAt();
            this.reason = restored.reason(); this.createdAt = restored.createdAt(); this.updatedAt = restored.updatedAt();
            this.history = new ArrayList<>(restored.history());
        }
    }

    private String applyPublishVersioned(ControlPlaneCodec.PublishVersioned publish) {
        String key = publish.bucket() + "\u0000" + publish.key();
        ObjectReferenceGeneration current = references.get(key);
        if (current != null
                && current.generation() == publish.priorGeneration() + 1
                && current.operationId().equals(publish.operationId())
                && current.artifactId().equals(publish.artifactId())
                && current.length() == publish.length()
                && current.sha256().equals(publish.sha256())
                && current.topologyEpoch().equals(publish.topologyEpoch())
                && current.policyEpoch().equals(publish.policyEpoch())
                && current.metadata().equals(publish.metadata())
                && current.replicas().equals(publish.replicas())) {
            String replayVersionId = findCommittedVersionIdForReference(key, current);
            return "OK\tVR\t" + ControlPlaneCodec.encodeVersionedPublishResult(
                    new ClusterVersionedPublishResult(current, replayVersionId));
        }
        if (!publish.precondition().isUnconditional()) {
            Optional<String> currentRawEtag = current == null
                    ? Optional.empty()
                    : Optional.of(current.metadata().etag());
            if (!publish.precondition().allows(currentRawEtag)) {
                return error(ControlPlaneException.Code.PRECONDITION_FAILED,
                        "conditional write precondition failed against committed ETag");
            }
        }
        long actual = latestGeneration(key);
        if (publish.priorGeneration() != actual) {
            return error(ControlPlaneException.Code.STALE_GENERATION, "expected " + actual);
        }
        if (!membership.topologyEpoch().equals(publish.topologyEpoch())) {
            return error(ControlPlaneException.Code.STALE_TOPOLOGY_EPOCH, "topology epoch changed");
        }
        if (!membership.policyEpoch().equals(publish.policyEpoch())) {
            return error(ControlPlaneException.Code.STALE_POLICY_EPOCH, "policy epoch changed");
        }
        if (publish.replicas().size() < 2
                || !membership.voterIdentities().containsAll(publish.replicas())) {
            return error(ControlPlaneException.Code.INVALID_ACKNOWLEDGEMENT,
                    "replicas are not unique committed voters");
        }
        if (publish.replicas().stream().anyMatch(node ->
                isRetiredPair(publish.artifactId(), node))) {
            return error(ControlPlaneException.Code.REACHABLE_ARTIFACT,
                    "whole-object publication targets a retired artifact location");
        }
        ObjectReferenceGeneration next = new ObjectReferenceGeneration(
                publish.bucket(), publish.key(), actual + 1,
                publish.operationId(), publish.artifactId(), publish.length(), publish.sha256(),
                publish.topologyEpoch(), publish.policyEpoch(), publish.replicas(),
                publish.metadata());
        references.put(key, next);
        tombstones.remove(key);
        obsoleteSupersededJobs(
                next, "publish-ver:" + publish.operationId(), publish.metadata().createdAt());

        List<ClusterObjectVersionRecord> existingStack = versionStacks.get(key);
        String effectiveVersionId = null;
        if (publish.bucketVersioningEnabled()) {
            effectiveVersionId = (publish.versionId() == null || publish.versionId().isBlank())
                    ? UUID.randomUUID().toString()
                    : publish.versionId();
            List<ClusterObjectVersionRecord> updatedStack = new ArrayList<>();
            updatedStack.add(new ClusterObjectVersionRecord(
                    publish.bucket(),
                    publish.key(),
                    effectiveVersionId,
                    false,
                    true,
                    publish.metadata().createdAt(),
                    next,
                    publish.metadata().objectTags()));
            if (existingStack != null) {
                for (ClusterObjectVersionRecord prev : existingStack) {
                    updatedStack.add(prev.withLatest(false));
                }
            }
            versionStacks.put(key, updatedStack);
        } else if (existingStack != null && !existingStack.isEmpty()) {
            List<ClusterObjectVersionRecord> updatedStack = new ArrayList<>();
            updatedStack.add(new ClusterObjectVersionRecord(
                    publish.bucket(),
                    publish.key(),
                    "null",
                    false,
                    true,
                    publish.metadata().createdAt(),
                    next,
                    publish.metadata().objectTags()));
            for (ClusterObjectVersionRecord prev : existingStack) {
                if (!"null".equals(prev.versionId())) {
                    updatedStack.add(prev.withLatest(false));
                }
            }
            versionStacks.put(key, updatedStack);
            effectiveVersionId = "null";
        }
        return "OK\tVR\t" + ControlPlaneCodec.encodeVersionedPublishResult(
                new ClusterVersionedPublishResult(next, effectiveVersionId));
    }

    private String findCommittedVersionIdForReference(
            String key, ObjectReferenceGeneration reference) {
        List<ClusterObjectVersionRecord> stack = versionStacks.get(key);
        if (stack == null) {
            return null;
        }
        for (ClusterObjectVersionRecord rec : stack) {
            if (!rec.deleteMarker()
                    && rec.reference() != null
                    && rec.reference().generation() == reference.generation()) {
                return rec.versionId();
            }
        }
        return null;
    }

    private String applyUpdateObjectMetadata(ControlPlaneCodec.UpdateObjectMetadata update) {
        String key = update.bucket() + "\u0000" + update.key();
        ObjectReferenceGeneration current = references.get(key);
        if (current == null) {
            return error(ControlPlaneException.Code.NOT_FOUND, "reference not found");
        }
        if (current.operationId().equals(update.operationId())
                && current.metadata().equals(update.metadata())) {
            return "OK\tR\t" + ControlPlaneCodec.encode(current);
        }
        if (update.expectedGeneration() != current.generation()) {
            return error(ControlPlaneException.Code.STALE_GENERATION,
                    "expected " + current.generation());
        }
        long nextGen = latestGeneration(key) + 1;
        ObjectReferenceGeneration updated = new ObjectReferenceGeneration(
                current.bucket(),
                current.objectKey(),
                nextGen,
                update.operationId(),
                current.artifactId(),
                current.length(),
                current.sha256(),
                current.topologyEpoch(),
                current.policyEpoch(),
                current.replicas(),
                update.metadata(),
                current.storageLayout(),
                current.ecShards());
        references.put(key, updated);
        List<ClusterObjectVersionRecord> stack = versionStacks.get(key);
        if (stack != null && !stack.isEmpty() && !stack.get(0).deleteMarker()) {
            List<ClusterObjectVersionRecord> nextStack = new ArrayList<>(stack);
            nextStack.set(0, stack.get(0).withReference(updated));
            versionStacks.put(key, nextStack);
        }
        return "OK\tR\t" + ControlPlaneCodec.encode(updated);
    }

    private String applyRenameObject(ControlPlaneCodec.RenameObject rename) {
        String oldNsKey = rename.bucket() + "\u0000" + rename.oldKey();
        String newNsKey = rename.bucket() + "\u0000" + rename.newKey();
        ObjectReferenceGeneration existingTarget = references.get(newNsKey);
        if (existingTarget != null && existingTarget.operationId().equals(rename.operationId())) {
            return "OK\tR\t" + ControlPlaneCodec.encode(existingTarget);
        }
        ObjectReferenceGeneration source = references.get(oldNsKey);
        if (source == null) {
            return error(ControlPlaneException.Code.NOT_FOUND, "source object not found");
        }
        if (oldNsKey.equals(newNsKey)) {
            return "OK\tR\t" + ControlPlaneCodec.encode(source);
        }
        long nextTargetGen = latestGeneration(newNsKey) + 1;
        ObjectReferenceGeneration targetRef = new ObjectReferenceGeneration(
                rename.bucket(),
                rename.newKey(),
                nextTargetGen,
                rename.operationId(),
                source.artifactId(),
                source.length(),
                source.sha256(),
                source.topologyEpoch(),
                source.policyEpoch(),
                source.replicas(),
                source.metadata(),
                source.storageLayout(),
                source.ecShards());
        references.put(newNsKey, targetRef);
        tombstones.remove(newNsKey);
        obsoleteSupersededJobs(targetRef, "rename-dst:" + rename.operationId(), rename.renamedAt());

        ObjectDeletionTombstone tombstone = new ObjectDeletionTombstone(
                source.bucket(),
                source.objectKey(),
                source.generation() + 1,
                rename.operationId(),
                source.artifactId(),
                source.length(),
                source.sha256(),
                rename.renamedAt());
        references.remove(oldNsKey);
        tombstones.put(oldNsKey, tombstone);
        obsoleteDeletedJobs(oldNsKey, "rename-src:" + rename.operationId(), rename.renamedAt());

        List<ClusterObjectVersionRecord> oldStack = versionStacks.remove(oldNsKey);
        if (oldStack != null && !oldStack.isEmpty()) {
            List<ClusterObjectVersionRecord> migrated = new ArrayList<>(oldStack.size());
            for (int i = 0; i < oldStack.size(); i++) {
                ClusterObjectVersionRecord rec = oldStack.get(i);
                ObjectReferenceGeneration migratedRef = rec.deleteMarker()
                        ? null
                        : (i == 0 ? targetRef
                                : new ObjectReferenceGeneration(
                                        rename.bucket(),
                                        rename.newKey(),
                                        rec.reference().generation(),
                                        rec.reference().operationId(),
                                        rec.reference().artifactId(),
                                        rec.reference().length(),
                                        rec.reference().sha256(),
                                        rec.reference().topologyEpoch(),
                                        rec.reference().policyEpoch(),
                                        rec.reference().replicas(),
                                        rec.reference().metadata(),
                                        rec.reference().storageLayout(),
                                        rec.reference().ecShards()));
                migrated.add(new ClusterObjectVersionRecord(
                        rename.bucket(),
                        rename.newKey(),
                        rec.versionId(),
                        rec.deleteMarker(),
                        rec.latest(),
                        rec.lastModified(),
                        migratedRef,
                        rec.versionTags()));
            }
            versionStacks.put(newNsKey, migrated);
        }
        return "OK\tR\t" + ControlPlaneCodec.encode(targetRef);
    }

    private String applyCreateDeleteMarker(ControlPlaneCodec.CreateDeleteMarker dm) {
        String key = dm.bucket() + "\u0000" + dm.key();
        List<ClusterObjectVersionRecord> existingStack = versionStacks.get(key);
        ObjectReferenceGeneration current = references.get(key);
        boolean trackVersion = dm.bucketVersioningEnabled()
                || (existingStack != null && !existingStack.isEmpty());
        if (!trackVersion) {
            if (current != null) {
                ObjectDeletionTombstone tombstone = new ObjectDeletionTombstone(
                        current.bucket(),
                        current.objectKey(),
                        current.generation() + 1,
                        "dm-unver-" + dm.deletedAt().toEpochMilli(),
                        current.artifactId(),
                        current.length(),
                        current.sha256(),
                        dm.deletedAt());
                references.remove(key);
                tombstones.put(key, tombstone);
                obsoleteDeletedJobs(key, "delete-unver", dm.deletedAt());
            }
            return "OK\tVD\t" + ControlPlaneCodec.encodeDeleteVersionResult(
                    new ClusterDeleteVersionResult(dm.bucket(), dm.key(), null, false, null));
        }

        String dmVersionId = dm.bucketVersioningEnabled()
                ? ((dm.versionId() == null || dm.versionId().isBlank())
                        ? UUID.randomUUID().toString()
                        : dm.versionId())
                : "null";
        if (existingStack != null && !existingStack.isEmpty()
                && existingStack.get(0).deleteMarker()
                && existingStack.get(0).versionId().equals(dmVersionId)
                && dm.bucketVersioningEnabled()) {
            return "OK\tVD\t" + ControlPlaneCodec.encodeDeleteVersionResult(
                    new ClusterDeleteVersionResult(
                            dm.bucket(), dm.key(), null, true, dmVersionId));
        }

        List<ClusterObjectVersionRecord> updatedStack = new ArrayList<>();
        updatedStack.add(new ClusterObjectVersionRecord(
                dm.bucket(), dm.key(), dmVersionId, true, true, dm.deletedAt(), null, Map.of()));
        if (existingStack != null) {
            for (ClusterObjectVersionRecord prev : existingStack) {
                if (dm.bucketVersioningEnabled() || !"null".equals(prev.versionId())) {
                    updatedStack.add(prev.withLatest(false));
                }
            }
        } else if (current != null) {
            updatedStack.add(new ClusterObjectVersionRecord(
                    dm.bucket(),
                    dm.key(),
                    "null",
                    false,
                    false,
                    current.metadata().createdAt(),
                    current,
                    current.metadata().objectTags()));
        }
        versionStacks.put(key, updatedStack);
        if (current != null) {
            ObjectDeletionTombstone tombstone = new ObjectDeletionTombstone(
                    current.bucket(),
                    current.objectKey(),
                    current.generation() + 1,
                    "dm-" + dmVersionId,
                    current.artifactId(),
                    current.length(),
                    current.sha256(),
                    dm.deletedAt());
            references.remove(key);
            tombstones.put(key, tombstone);
            obsoleteDeletedJobs(key, "dm:" + dmVersionId, dm.deletedAt());
        }
        return "OK\tVD\t" + ControlPlaneCodec.encodeDeleteVersionResult(
                new ClusterDeleteVersionResult(dm.bucket(), dm.key(), null, true, dmVersionId));
    }

    private String applyDeleteObjectVersion(ControlPlaneCodec.DeleteObjectVersion del) {
        String key = del.bucket() + "\u0000" + del.key();
        List<ClusterObjectVersionRecord> existingStack = versionStacks.get(key);
        ObjectReferenceGeneration current = references.get(key);
        if (existingStack == null || existingStack.isEmpty()) {
            if ("null".equals(del.versionId()) && current != null) {
                ObjectDeletionTombstone tombstone = new ObjectDeletionTombstone(
                        current.bucket(),
                        current.objectKey(),
                        current.generation() + 1,
                        "del-null-" + del.deletedAt().toEpochMilli(),
                        current.artifactId(),
                        current.length(),
                        current.sha256(),
                        del.deletedAt());
                references.remove(key);
                tombstones.put(key, tombstone);
                obsoleteDeletedJobs(key, "del-null", del.deletedAt());
                return "OK\tVD\t" + ControlPlaneCodec.encodeDeleteVersionResult(
                        new ClusterDeleteVersionResult(
                                del.bucket(), del.key(), "null", false, null));
            }
            return error(ControlPlaneException.Code.NOT_FOUND, "version not found");
        }
        int matchIdx = -1;
        for (int i = 0; i < existingStack.size(); i++) {
            if (existingStack.get(i).versionId().equals(del.versionId())) {
                matchIdx = i;
                break;
            }
        }
        if (matchIdx < 0) {
            return error(ControlPlaneException.Code.NOT_FOUND, "version not found");
        }
        ClusterObjectVersionRecord removed = existingStack.get(matchIdx);
        List<ClusterObjectVersionRecord> remaining = new ArrayList<>(existingStack.size() - 1);
        for (int i = 0; i < existingStack.size(); i++) {
            if (i != matchIdx) {
                remaining.add(existingStack.get(i));
            }
        }
        if (remaining.isEmpty()) {
            versionStacks.remove(key);
            if (current != null) {
                ObjectDeletionTombstone tombstone = new ObjectDeletionTombstone(
                        current.bucket(),
                        current.objectKey(),
                        current.generation() + 1,
                        "del-ver-" + del.versionId(),
                        current.artifactId(),
                        current.length(),
                        current.sha256(),
                        del.deletedAt());
                references.remove(key);
                tombstones.put(key, tombstone);
                obsoleteDeletedJobs(key, "del-ver:" + del.versionId(), del.deletedAt());
            }
        } else {
            ClusterObjectVersionRecord newTop = remaining.get(0).withLatest(true);
            remaining.set(0, newTop);
            for (int i = 1; i < remaining.size(); i++) {
                remaining.set(i, remaining.get(i).withLatest(false));
            }
            if (newTop.deleteMarker()) {
                versionStacks.put(key, remaining);
                if (current != null) {
                    ObjectDeletionTombstone tombstone = new ObjectDeletionTombstone(
                            current.bucket(),
                            current.objectKey(),
                            current.generation() + 1,
                            "del-ver-dm-" + del.versionId(),
                            current.artifactId(),
                            current.length(),
                            current.sha256(),
                            del.deletedAt());
                    references.remove(key);
                    tombstones.put(key, tombstone);
                    obsoleteDeletedJobs(key, "del-ver-dm:" + del.versionId(), del.deletedAt());
                }
            } else {
                ObjectReferenceGeneration baseRef = newTop.reference();
                long promotedGen = Math.max(latestGeneration(key) + 1, baseRef.generation());
                ObjectReferenceGeneration promoted = new ObjectReferenceGeneration(
                        baseRef.bucket(),
                        baseRef.objectKey(),
                        promotedGen,
                        "promote-" + newTop.versionId() + "-" + promotedGen,
                        baseRef.artifactId(),
                        baseRef.length(),
                        baseRef.sha256(),
                        baseRef.topologyEpoch(),
                        baseRef.policyEpoch(),
                        baseRef.replicas(),
                        baseRef.metadata(),
                        baseRef.storageLayout(),
                        baseRef.ecShards());
                remaining.set(0, newTop.withReference(promoted).withLatest(true));
                versionStacks.put(key, remaining);
                references.put(key, promoted);
                tombstones.remove(key);
            }
        }
        return "OK\tVD\t" + ControlPlaneCodec.encodeDeleteVersionResult(
                new ClusterDeleteVersionResult(
                        del.bucket(),
                        del.key(),
                        removed.versionId(),
                        removed.deleteMarker(),
                        removed.deleteMarker() ? removed.versionId() : null));
    }

    private String applyUpdateObjectVersionTags(ControlPlaneCodec.UpdateObjectVersionTags cmd) {
        String key = cmd.bucket() + "\u0000" + cmd.key();
        List<ClusterObjectVersionRecord> existingStack = versionStacks.get(key);
        ObjectReferenceGeneration current = references.get(key);
        if (existingStack == null || existingStack.isEmpty()) {
            if ("null".equals(cmd.versionId()) && current != null) {
                ClusterObjectMetadata nextMeta = current.metadata().withObjectTags(cmd.tags());
                ObjectReferenceGeneration updated = new ObjectReferenceGeneration(
                        current.bucket(),
                        current.objectKey(),
                        latestGeneration(key) + 1,
                        "ver-tag-null-" + (latestGeneration(key) + 1),
                        current.artifactId(),
                        current.length(),
                        current.sha256(),
                        current.topologyEpoch(),
                        current.policyEpoch(),
                        current.replicas(),
                        nextMeta,
                        current.storageLayout(),
                        current.ecShards());
                references.put(key, updated);
                return "OK\tVT\t" + cmd.versionId();
            }
            return error(ControlPlaneException.Code.NOT_FOUND, "version not found");
        }
        int matchIdx = -1;
        for (int i = 0; i < existingStack.size(); i++) {
            if (existingStack.get(i).versionId().equals(cmd.versionId())) {
                matchIdx = i;
                break;
            }
        }
        if (matchIdx < 0) {
            return error(ControlPlaneException.Code.NOT_FOUND, "version not found");
        }
        ClusterObjectVersionRecord target = existingStack.get(matchIdx);
        if (target.deleteMarker()) {
            return error(ControlPlaneException.Code.DELETE_MARKER_CONFLICT,
                    "cannot tag a delete marker");
        }
        ClusterObjectVersionRecord updatedEntry = target.withVersionTags(cmd.tags());
        List<ClusterObjectVersionRecord> updatedStack = new ArrayList<>(existingStack);
        updatedStack.set(matchIdx, updatedEntry);
        versionStacks.put(key, updatedStack);
        if (matchIdx == 0 && current != null) {
            ObjectReferenceGeneration nextCurrent = new ObjectReferenceGeneration(
                    current.bucket(),
                    current.objectKey(),
                    latestGeneration(key) + 1,
                    "ver-tag-" + cmd.versionId() + "-" + (latestGeneration(key) + 1),
                    current.artifactId(),
                    current.length(),
                    current.sha256(),
                    current.topologyEpoch(),
                    current.policyEpoch(),
                    current.replicas(),
                    current.metadata().withObjectTags(cmd.tags()),
                    current.storageLayout(),
                    current.ecShards());
            references.put(key, nextCurrent);
            updatedStack.set(0, updatedEntry.withReference(nextCurrent).withLatest(true));
        }
        return "OK\tVT\t" + cmd.versionId();
    }

    private String queryLatestObjectVersion(String bucket, String objectKey) {
        String key = bucket + "\u0000" + objectKey;
        List<ClusterObjectVersionRecord> stack = versionStacks.get(key);
        if (stack == null || stack.isEmpty()) {
            return error(ControlPlaneException.Code.NOT_FOUND, "no version history");
        }
        return "OK\tVV\t" + ControlPlaneCodec.encodeObjectVersionRecord(stack.get(0));
    }

    private String querySpecificObjectVersion(String bucket, String objectKey, String versionId) {
        String key = bucket + "\u0000" + objectKey;
        List<ClusterObjectVersionRecord> stack = versionStacks.get(key);
        if (stack != null) {
            for (ClusterObjectVersionRecord rec : stack) {
                if (rec.versionId().equals(versionId)) {
                    return "OK\tVV\t" + ControlPlaneCodec.encodeObjectVersionRecord(rec);
                }
            }
        }
        if ("null".equals(versionId)) {
            ObjectReferenceGeneration current = references.get(key);
            if (current != null && (stack == null || stack.isEmpty())) {
                ClusterObjectVersionRecord synthetic = new ClusterObjectVersionRecord(
                        bucket,
                        objectKey,
                        "null",
                        false,
                        true,
                        current.metadata().createdAt(),
                        current,
                        current.metadata().objectTags());
                return "OK\tVV\t" + ControlPlaneCodec.encodeObjectVersionRecord(synthetic);
            }
        }
        return error(ControlPlaneException.Code.NOT_FOUND, "version not found");
    }

    private List<ClusterObjectVersionRecord> collectObjectVersions(String bucket, String prefix) {
        String nsPrefix = bucket + "\u0000" + (prefix == null ? "" : prefix);
        String bucketPrefix = bucket + "\u0000";
        NavigableSet<String> allKeys = new TreeSet<>();
        versionStacks.tailMap(nsPrefix, true).keySet().stream()
                .takeWhile(k -> k.startsWith(bucketPrefix))
                .filter(k -> k.substring(bucketPrefix.length())
                        .startsWith(prefix == null ? "" : prefix))
                .forEach(allKeys::add);
        references.tailMap(nsPrefix, true).keySet().stream()
                .takeWhile(k -> k.startsWith(bucketPrefix))
                .filter(k -> k.substring(bucketPrefix.length())
                        .startsWith(prefix == null ? "" : prefix))
                .forEach(allKeys::add);

        List<ClusterObjectVersionRecord> out = new ArrayList<>();
        for (String nsKey : allKeys) {
            List<ClusterObjectVersionRecord> stack = versionStacks.get(nsKey);
            if (stack != null && !stack.isEmpty()) {
                out.addAll(stack);
            } else {
                ObjectReferenceGeneration ref = references.get(nsKey);
                if (ref != null) {
                    out.add(new ClusterObjectVersionRecord(
                            ref.bucket(),
                            ref.objectKey(),
                            "null",
                            false,
                            true,
                            ref.metadata().createdAt(),
                            ref,
                            ref.metadata().objectTags()));
                }
            }
        }
        return out;
    }

    private String applyMembershipChange(MembershipChangeProposal proposal) {
        MembershipSnapshot replay = membershipChangeReplays.get(proposal.commandId());
        if (replay != null) {
            return "OK\tMC\t" + ControlPlaneCodec.encodeMembershipSnapshot(replay);
        }
        if (!membership.topologyEpoch().equals(proposal.expectedTopologyEpoch())) {
            return error(ControlPlaneException.Code.STALE_TOPOLOGY_EPOCH,
                    "expected topology epoch " + membership.topologyEpoch());
        }
        List<ClusterMember> nextVoters = new ArrayList<>(membership.voters());
        Set<NodeIdentity> nextDecom = new LinkedHashSet<>(membership.decommissioningVoters());
        try {
            switch (proposal.action()) {
                case JOIN_VOTER -> {
                    ClusterMember joining = proposal.member();
                    boolean duplicate = nextVoters.stream().anyMatch(v ->
                            v.identity().equals(joining.identity())
                                    || v.name().equals(joining.name()));
                    if (duplicate) {
                        return error(ControlPlaneException.Code.IDENTITY_CONFLICT,
                                "joining voter identity or name already exists");
                    }
                    nextVoters.add(joining);
                }
                case DECOMMISSION_VOTER -> {
                    NodeIdentity target = proposal.targetIdentity();
                    if (!membership.voterIdentities().contains(target)) {
                        return error(ControlPlaneException.Code.INVALID_MEMBERSHIP,
                                "target voter does not belong to committed membership");
                    }
                    nextDecom.add(target);
                    if (nextVoters.size() - nextDecom.size() < 3) {
                        return error(ControlPlaneException.Code.INVALID_MEMBERSHIP,
                                "cannot decommission voter when fewer than three active voters remain");
                    }
                }
                case REMOVE_VOTER -> {
                    NodeIdentity target = proposal.targetIdentity();
                    boolean removed = nextVoters.removeIf(v -> v.identity().equals(target));
                    if (!removed) {
                        return error(ControlPlaneException.Code.INVALID_MEMBERSHIP,
                                "voter to remove is not in committed membership");
                    }
                    nextDecom.remove(target);
                    if (nextVoters.size() - nextDecom.size() < 3) {
                        return error(ControlPlaneException.Code.INVALID_MEMBERSHIP,
                                "cannot remove voter below minimum three-voter quorum");
                    }
                }
                case REPLACE_VOTER -> {
                    NodeIdentity departing = proposal.targetIdentity();
                    ClusterMember arriving = proposal.member();
                    boolean removed = nextVoters.removeIf(v -> v.identity().equals(departing));
                    if (!removed) {
                        return error(ControlPlaneException.Code.INVALID_MEMBERSHIP,
                                "departing voter is not in committed membership");
                    }
                    nextDecom.remove(departing);
                    boolean duplicate = nextVoters.stream().anyMatch(v ->
                            v.identity().equals(arriving.identity())
                                    || v.name().equals(arriving.name()));
                    if (duplicate) {
                        return error(ControlPlaneException.Code.IDENTITY_CONFLICT,
                                "arriving voter conflicts with existing voter");
                    }
                    nextVoters.add(arriving);
                }
                case UPDATE_VOTER_WEIGHT -> {
                    NodeIdentity target = proposal.targetIdentity();
                    int newWeight = proposal.newCapacityWeight();
                    boolean found = false;
                    for (int i = 0; i < nextVoters.size(); i++) {
                        ClusterMember current = nextVoters.get(i);
                        if (current.identity().equals(target)) {
                            nextVoters.set(i, current.withCapacityWeight(newWeight));
                            found = true;
                            break;
                        }
                    }
                    if (!found) {
                        return error(ControlPlaneException.Code.INVALID_MEMBERSHIP,
                                "target voter for weight update is not in committed membership");
                    }
                }
            }
            MembershipSnapshot updated = new MembershipSnapshot(
                    nextVoters,
                    proposal.nextTopologyEpoch(),
                    membership.policyEpoch(),
                    nextDecom);
            this.membership = updated;
            this.dynamicMembershipCommitted = true;
            this.membershipChangeReplays.put(proposal.commandId(), updated);
            return "OK\tMC\t" + ControlPlaneCodec.encodeMembershipSnapshot(updated);
        } catch (IllegalArgumentException invalid) {
            return error(ControlPlaneException.Code.INVALID_MEMBERSHIP, invalid.getMessage());
        }
    }

    private RepairHistoryCompactionResult applyCompactRepairHistory(
            RepairHistoryCompactionProposal proposal) {
        RepairHistoryCompactionResult replay = repairCompactionReplays.get(proposal.commandId());
        if (replay != null) {
            return replay;
        }
        List<MutableRepairJob> allTerminals = new ArrayList<>();
        int activeUntouched = 0;
        for (MutableRepairJob job : repairJobs.values()) {
            if (job.state == RepairState.SUCCEEDED || job.state == RepairState.OBSOLETE) {
                allTerminals.add(job);
            } else {
                activeUntouched++;
            }
        }
        allTerminals.sort(Comparator.comparing((MutableRepairJob j) -> j.updatedAt)
                .thenComparing(j -> j.specification.jobId()));

        int maxToCompact = Math.max(0, allTerminals.size() - proposal.maxRetainedTerminalJobs());
        Set<RepairJobId> compactedIds = new LinkedHashSet<>();
        for (MutableRepairJob terminal : allTerminals) {
            if (compactedIds.size() >= maxToCompact) {
                break;
            }
            if (!terminal.updatedAt.isAfter(proposal.completedBefore())) {
                compactedIds.add(terminal.specification.jobId());
            }
        }
        for (RepairJobId id : compactedIds) {
            repairJobs.remove(id);
        }
        int removedResults = 0;
        if (!compactedIds.isEmpty()) {
            Iterator<Map.Entry<String, RepairCommandResult>> it =
                    commandResults.entrySet().iterator();
            while (it.hasNext()) {
                if (compactedIds.contains(it.next().getValue().jobId())) {
                    it.remove();
                    removedResults++;
                }
            }
        }
        int remainingTerminals = allTerminals.size() - compactedIds.size();
        RepairHistoryCompactionResult outcome = new RepairHistoryCompactionResult(
                proposal.commandId(),
                compactedIds.size(),
                removedResults,
                remainingTerminals,
                activeUntouched);
        repairCompactionReplays.put(proposal.commandId(), outcome);
        return outcome;
    }

    private static String error(ControlPlaneException.Code code, String message) { return "ERR\t" + code + "\t" + message; }
}
