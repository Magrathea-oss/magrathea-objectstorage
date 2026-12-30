package com.example.magrathea.storageengine.cluster.application;

import com.example.magrathea.storageengine.domain.distributed.DistributedNode;
import com.example.magrathea.storageengine.domain.distributed.DistributedNodeHealth;
import com.example.magrathea.storageengine.domain.distributed.DistributedPlacementPlanner;
import com.example.magrathea.storageengine.domain.distributed.DistributedTopology;
import com.example.magrathea.storageengine.domain.distributed.PlacementDecision;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Coordinates background and on-demand replica/shard rebalancing across dynamic cluster membership
 * transitions ({@code JOIN_VOTER}, {@code DECOMMISSION_VOTER}, {@code UPDATE_VOTER_WEIGHT}) so
 * decommissioning voters drain to zero exclusive obligations before {@code REMOVE_VOTER} and
 * heterogeneous weighted voters converge toward their target capacity shares.
 */
public final class ClusterDynamicRebalanceService {

    private static final int REPLICATION_FACTOR = 3;
    private static final RepairRetryPolicy DEFAULT_RETRY_POLICY = new RepairRetryPolicy(
        5, Duration.ofSeconds(1), Duration.ofSeconds(15), Duration.ofSeconds(30));

    public record RebalanceScanSummary(
            String topologyEpoch,
            int scannedReferences,
            int scheduledWholeObjectRepairs,
            int completedEcRebalances,
            int remainingDecommissioningObligations) {
    }

    private final NodeIdentity localNode;
    private final ClusterControlPlanePort controlPlane;
    private final ClusterEcRebalanceCoordinator ecRebalanceCoordinator;
    private final DistributedPlacementPlanner placementPlanner = new DistributedPlacementPlanner();
    private final WeightedDynamicEcPlacement ecPlacement = new WeightedDynamicEcPlacement();
    private final Clock clock;

    public ClusterDynamicRebalanceService(
            NodeIdentity localNode,
            ClusterControlPlanePort controlPlane,
            ClusterEcRebalanceCoordinator ecRebalanceCoordinator,
            Clock clock) {
        this.localNode = Objects.requireNonNull(localNode, "localNode");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        this.ecRebalanceCoordinator = ecRebalanceCoordinator;
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * Counts committed references (whole-object or EC shards) that still reference any voter in
     * {@link MembershipSnapshot#decommissioningVoters()} without already having 3 active non-decommissioning
     * replicas (for whole-object, including completed {@link RepairState#SUCCEEDED} replica jobs) or
     * full active shard migration (for EC).
     */
    public Mono<Integer> countDecommissioningObligations(int pageLimit) {
        return Mono.zip(controlPlane.membership(), loadSucceededWholeRepairTargets())
            .flatMap(pair -> {
                MembershipSnapshot membership = pair.getT1();
                java.util.Map<String, Set<NodeIdentity>> succeededByRef = pair.getT2();
                if (membership.decommissioningVoters().isEmpty()) {
                    return Mono.just(0);
                }
                Set<NodeIdentity> decom = membership.decommissioningVoters();
                return streamAllReferences(Math.max(16, pageLimit))
                    .filter(ref -> hasDecommissioningDependency(ref, decom, succeededByRef))
                    .count()
                    .map(Math::toIntExact);
            });
    }

    /**
     * Scans up to {@code maxReferences} committed references and schedules whole-object repair
     * copies or executes EC shard rebalances onto {@link MembershipSnapshot#activePlacementVoters()}
     * weighted by {@link ClusterMember#capacityWeight()}.
     */
    public Mono<RebalanceScanSummary> rebalanceStep(int maxReferences) {
        int effectiveMax = Math.max(1, maxReferences);
        return Mono.zip(controlPlane.membership(), loadSucceededWholeRepairTargets())
            .flatMap(pair -> {
                MembershipSnapshot membership = pair.getT1();
                java.util.Map<String, Set<NodeIdentity>> succeededByRef = pair.getT2();
                List<ClusterMember> active = membership.activePlacementVoters();
                Set<NodeIdentity> decom = membership.decommissioningVoters();
                List<DistributedNode> weightedNodes = active.stream()
                    .map(m -> DistributedNode.weighted(
                        m.identity().toString(),
                        m.failureDomain(),
                        "voter-" + m.name(),
                        m.dataHost() + ":" + m.dataPort(),
                        DistributedNodeHealth.HEALTHY,
                        m.capacityWeight()))
                    .toList();
                DistributedTopology topology = DistributedTopology.of(
                    membership.topologyEpoch(), weightedNodes);

                return streamAllReferences(Math.min(effectiveMax, 128))
                    .take(effectiveMax)
                    .collectList()
                    .flatMap(refs -> {
                        int[] stats = new int[3]; // [wholeScheduled, ecRebalanced, remainingDecom]
                        return Flux.fromIterable(refs)
                            .concatMap(ref -> processReference(
                                ref, membership, topology, decom, succeededByRef, stats))
                            .then(Mono.fromSupplier(() -> new RebalanceScanSummary(
                                membership.topologyEpoch(),
                                refs.size(),
                                stats[0],
                                stats[1],
                                stats[2])));
                    });
            });
    }

    private Mono<Void> processReference(
            ObjectReferenceGeneration ref,
            MembershipSnapshot membership,
            DistributedTopology topology,
            Set<NodeIdentity> decom,
            java.util.Map<String, Set<NodeIdentity>> succeededByRef,
            int[] stats) {
        if (!ref.ecShards().isEmpty()) {
            boolean needsEcMove = ref.ecShards().stream()
                .anyMatch(s -> decom.contains(s.location()));
            if (!needsEcMove || ecRebalanceCoordinator == null) {
                if (needsEcMove) {
                    stats[2]++;
                }
                return Mono.empty();
            }
            List<PreparedEcShard> prepared = ref.ecShards().stream()
                .sorted(Comparator.comparingInt(EcShardReference::shardIndex))
                .map(s -> new PreparedEcShard(
                    new PreparedArtifact(ref.operationId(), s.artifactId(), s.location(), s.storedLength(), s.sha256()),
                    s.stripeIndex(),
                    s.shardIndex(),
                    s.dataShards(),
                    s.parityShards(),
                    s.parity(),
                    s.stripeLogicalLength(),
                    s.logicalDataLength()))
                .toList();
            List<EcShardReference> targetShards = ecPlacement.plan(membership, prepared);
            EcRebalanceRequest req = new EcRebalanceRequest(
                "rebal-" + UUID.randomUUID(),
                ref,
                targetShards);
            return ecRebalanceCoordinator.rebalance(req)
                .doOnNext(updated -> stats[1]++)
                .onErrorResume(err -> {
                    stats[2]++;
                    return Mono.empty();
                })
                .then();
        }

        // Whole-object replication
        PlacementDecision plan = placementPlanner.planWeighted(
            ref.bucket(), ref.objectKey(), REPLICATION_FACTOR, topology);
        if (!plan.readyForCommit()) {
            if (hasDecommissioningDependency(ref, decom, succeededByRef)) {
                stats[2]++;
            }
            return Mono.empty();
        }
        Set<NodeIdentity> completedRepairs = succeededByRef.getOrDefault(
            refGenerationKey(ref.bucket(), ref.objectKey(), ref.generation(), ref.artifactId()),
            Set.of());
        Set<NodeIdentity> desiredTargets = new LinkedHashSet<>();
        for (String nodeId : plan.selectedNodeIds()) {
            desiredTargets.add(NodeIdentity.parse(nodeId));
        }
        Set<NodeIdentity> currentActiveReplicas = new LinkedHashSet<>();
        for (NodeIdentity loc : ref.replicas()) {
            if (!decom.contains(loc)) {
                currentActiveReplicas.add(loc);
            }
        }
        for (NodeIdentity repairedLoc : completedRepairs) {
            if (!decom.contains(repairedLoc)) {
                currentActiveReplicas.add(repairedLoc);
            }
        }
        List<NodeIdentity> missingTargets = new ArrayList<>();
        for (NodeIdentity target : desiredTargets) {
            if (!ref.replicas().contains(target) && !completedRepairs.contains(target)) {
                missingTargets.add(target);
            }
        }
        if (currentActiveReplicas.size() < REPLICATION_FACTOR && missingTargets.isEmpty()) {
            for (ClusterMember m : membership.activePlacementVoters()) {
                if (!currentActiveReplicas.contains(m.identity())) {
                    missingTargets.add(m.identity());
                    if (currentActiveReplicas.size() + missingTargets.size() >= REPLICATION_FACTOR) {
                        break;
                    }
                }
            }
        }
        if (currentActiveReplicas.size() < REPLICATION_FACTOR
                && hasDecommissioningDependency(ref, decom, succeededByRef)) {
            stats[2]++;
        }
        if (missingTargets.isEmpty()) {
            return Mono.empty();
        }
        Instant now = Instant.now(clock);
        return Flux.fromIterable(missingTargets)
            .concatMap(target -> {
                RepairSpecification spec = new RepairSpecification(
                    ref.bucket(),
                    ref.objectKey(),
                    ref.generation(),
                    ref.artifactId(),
                    target,
                    ref.length(),
                    ref.sha256(),
                    ref.topologyEpoch(),
                    ref.policyEpoch(),
                    DEFAULT_RETRY_POLICY);
                return controlPlane.ensureRepair(new RepairCommands.Ensure(
                        "rebal-ens-" + UUID.randomUUID(), spec, now, localNode))
                    .doOnNext(ignored -> stats[0]++)
                    .onErrorResume(ignored -> Mono.empty());
            })
            .then();
    }

    private Mono<java.util.Map<String, Set<NodeIdentity>>> loadSucceededWholeRepairTargets() {
        return controlPlane.repairJobs(new RepairJobQuery(Set.of(RepairState.SUCCEEDED), null))
            .collectList()
            .map(jobs -> {
                java.util.Map<String, Set<NodeIdentity>> map = new java.util.HashMap<>();
                for (RepairJob job : jobs) {
                    RepairSpecification s = job.specification();
                    String k = refGenerationKey(
                        s.bucket(), s.objectKey(), s.referenceGeneration(), s.artifactId());
                    map.computeIfAbsent(k, ignored -> new LinkedHashSet<>()).add(s.target());
                }
                return map;
            })
            .onErrorReturn(java.util.Map.of());
    }

    private static String refGenerationKey(
            String bucket, String objectKey, long generation, String artifactId) {
        return bucket + "\0" + objectKey + "\0" + generation + "\0" + artifactId;
    }

    private static boolean hasDecommissioningDependency(
            ObjectReferenceGeneration ref,
            Set<NodeIdentity> decom,
            java.util.Map<String, Set<NodeIdentity>> succeededByRef) {
        if (decom.isEmpty()) {
            return false;
        }
        if (!ref.ecShards().isEmpty()) {
            return ref.ecShards().stream().anyMatch(s -> decom.contains(s.location()));
        }
        boolean touchesDecom = ref.replicas().stream().anyMatch(decom::contains);
        if (!touchesDecom) {
            return false;
        }
        Set<NodeIdentity> durableActive = new LinkedHashSet<>();
        for (NodeIdentity loc : ref.replicas()) {
            if (!decom.contains(loc)) {
                durableActive.add(loc);
            }
        }
        Set<NodeIdentity> repaired = succeededByRef.getOrDefault(
            refGenerationKey(ref.bucket(), ref.objectKey(), ref.generation(), ref.artifactId()),
            Set.of());
        for (NodeIdentity loc : repaired) {
            if (!decom.contains(loc)) {
                durableActive.add(loc);
            }
        }
        return durableActive.size() < REPLICATION_FACTOR;
    }

    private Flux<ObjectReferenceGeneration> streamAllReferences(int pageSize) {
        return fetchPageRecursive(null, pageSize);
    }

    private Flux<ObjectReferenceGeneration> fetchPageRecursive(
            ReferencePageQuery.Cursor cursor, int pageSize) {
        return controlPlane.currentReferences(new ReferencePageQuery(cursor, pageSize))
            .flatMapMany(page -> {
                Flux<ObjectReferenceGeneration> current = Flux.fromIterable(page.references());
                if (page.terminal() || page.nextExclusiveCursor() == null || page.references().isEmpty()) {
                    return current;
                }
                return current.concatWith(
                    Flux.defer(() -> fetchPageRecursive(page.nextExclusiveCursor(), pageSize)));
            });
    }
}
