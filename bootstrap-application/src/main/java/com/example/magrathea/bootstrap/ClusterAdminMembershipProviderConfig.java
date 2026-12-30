package com.example.magrathea.bootstrap;

import com.example.magrathea.admin.application.port.AdminClusterMembershipProvider;
import com.example.magrathea.storageengine.cluster.application.ClusterDynamicRebalanceService;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.ControlPlaneException;
import com.example.magrathea.storageengine.cluster.application.MembershipChangeProposal;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Locale;
import java.util.UUID;

/**
 * Exposes consensus dynamic cluster membership transitions and capacity-weighted rebalancing on the
 * Admin Control Plane ({@code /admin/cluster/membership}) and registers background rebalance on
 * {@link SystemHealthMaintenanceCoordinator}.
 */
@Configuration(proxyBeanMethods = false)
public class ClusterAdminMembershipProviderConfig {

    public static final String REBALANCE_TASK_ID = "cluster-dynamic-capacity-rebalance";

    @Bean
    @ConditionalOnBean(ClusterNodeRuntime.class)
    public AdminClusterMembershipProvider adminClusterMembershipProvider(ClusterNodeRuntime runtime) {
        return new RuntimeAdminClusterMembershipProvider(runtime);
    }

    @Bean
    @ConditionalOnBean(ClusterNodeRuntime.class)
    SystemHealthTask clusterDynamicCapacityRebalanceTask(ClusterNodeRuntime runtime) {
        return new SystemHealthTask() {
            @Override
            public String id() {
                return REBALANCE_TASK_ID;
            }

            @Override
            public int order() {
                return 64;
            }

            @Override
            public Mono<Result> run(Context context) {
                int bound = Math.max(1, Math.min(context.maximumRecords(), context.maximumRepairs()));
                return runtime.controlPlane().membership()
                    .doOnNext(runtime::syncDynamicPeers)
                    .then(runtime.dynamicRebalanceService().rebalanceStep(bound))
                    .map(summary -> {
                        long scanned = Math.min(
                            context.maximumRecords(),
                            Math.max(0L, summary.scannedReferences()));
                        long repaired = Math.min(
                            context.maximumRepairs(),
                            Math.max(0L, (long) summary.scheduledWholeObjectRepairs() + summary.completedEcRebalances()));
                        boolean incomplete = summary.remainingDecommissioningObligations() > 0;
                        String exhaustedBudget = incomplete
                            ? (repaired >= context.maximumRepairs() ? "REPAIR_LIMIT" : "RECORD_LIMIT")
                            : "NONE";
                        return new Result(
                            REBALANCE_TASK_ID,
                            "COMPLETED",
                            scanned,
                            repaired,
                            0,
                            0,
                            0,
                            0,
                            incomplete,
                            "NONE",
                            exhaustedBudget);
                    });
            }
        };
    }

    static final class RuntimeAdminClusterMembershipProvider implements AdminClusterMembershipProvider {
        private final ClusterNodeRuntime runtime;

        RuntimeAdminClusterMembershipProvider(ClusterNodeRuntime runtime) {
            this.runtime = runtime;
        }

        @Override
        public Mono<MembershipStatus> status() {
            return runtime.controlPlane().membership()
                .doOnNext(runtime::syncDynamicPeers)
                .flatMap(snap -> runtime.dynamicRebalanceService()
                    .countDecommissioningObligations(128)
                    .map(pending -> new MembershipStatus(
                        snap.topologyEpoch(),
                        snap.policyEpoch(),
                        snap.voters().size(),
                        snap.activePlacementVoters().size(),
                        pending,
                        toVoterSummaries(snap))));
        }

        @Override
        public Mono<MembershipTransitionOutcome> applyTransition(MembershipTransitionCommand cmd) {
            if (cmd == null || cmd.action() == null || cmd.action().isBlank()) {
                return Mono.error(new IllegalArgumentException("action is required"));
            }
            String actionUpper = cmd.action().trim().toUpperCase(Locale.ROOT);
            if ("TRIGGER_REBALANCE".equals(actionUpper)) {
                return runtime.dynamicRebalanceService().rebalanceStep(256)
                    .flatMap(summary -> runtime.controlPlane().membership()
                        .map(snap -> new MembershipTransitionOutcome(
                            "TRIGGER_REBALANCE",
                            snap.topologyEpoch(),
                            snap.voters().size(),
                            snap.activePlacementVoters().size(),
                            summary.scheduledWholeObjectRepairs() + summary.completedEcRebalances(),
                            summary.remainingDecommissioningObligations(),
                            toVoterSummaries(snap))));
            }

            return runtime.controlPlane().membership()
                .flatMap(current -> {
                    String cmdId = (cmd.commandId() == null || cmd.commandId().isBlank())
                        ? "admin-mc-" + UUID.randomUUID()
                        : cmd.commandId().trim();
                    String expectedEpoch = (cmd.expectedTopologyEpoch() == null || cmd.expectedTopologyEpoch().isBlank())
                        ? current.topologyEpoch()
                        : cmd.expectedTopologyEpoch().trim();
                    String nextEpoch = (cmd.nextTopologyEpoch() == null || cmd.nextTopologyEpoch().isBlank())
                        ? nextEpochName(current.topologyEpoch())
                        : cmd.nextTopologyEpoch().trim();

                    MembershipChangeProposal proposal = buildProposal(
                        actionUpper, cmdId, expectedEpoch, nextEpoch, cmd);

                    Mono<Void> preRemoveSafetyCheck = Mono.empty();
                    if (proposal.action() == MembershipChangeProposal.Action.REMOVE_VOTER) {
                        preRemoveSafetyCheck = runtime.dynamicRebalanceService()
                            .countDecommissioningObligations(128)
                            .flatMap(pending -> pending > 0
                                ? Mono.error(new IllegalStateException(
                                    "Cannot REMOVE_VOTER while " + pending
                                        + " decommissioning replica/shard obligation(s) are still draining"))
                                : Mono.empty());
                    }

                    return preRemoveSafetyCheck
                        .then(runtime.controlPlane().proposeMembershipChange(proposal))
                        .doOnNext(runtime::syncDynamicPeers)
                        .flatMap(updated -> runtime.dynamicRebalanceService().rebalanceStep(128)
                            .map(rebal -> new MembershipTransitionOutcome(
                                proposal.action().name(),
                                updated.topologyEpoch(),
                                updated.voters().size(),
                                updated.activePlacementVoters().size(),
                                rebal.scheduledWholeObjectRepairs() + rebal.completedEcRebalances(),
                                rebal.remainingDecommissioningObligations(),
                                toVoterSummaries(updated))));
                })
                .onErrorMap(ControlPlaneException.class, e -> new IllegalStateException(
                    e.code() + ": " + e.getMessage(), e));
        }

        private static MembershipChangeProposal buildProposal(
                String actionUpper,
                String cmdId,
                String expectedEpoch,
                String nextEpoch,
                MembershipTransitionCommand cmd) {
            MembershipChangeProposal.Action action = MembershipChangeProposal.Action.valueOf(actionUpper);
            return switch (action) {
                case JOIN_VOTER -> MembershipChangeProposal.joinVoter(
                    cmdId, buildMember(cmd), expectedEpoch, nextEpoch);
                case DECOMMISSION_VOTER -> MembershipChangeProposal.decommissionVoter(
                    cmdId, NodeIdentity.parse(requireText(cmd.targetNodeId(), "targetNodeId")),
                    expectedEpoch, nextEpoch);
                case REMOVE_VOTER -> MembershipChangeProposal.removeVoter(
                    cmdId, NodeIdentity.parse(requireText(cmd.targetNodeId(), "targetNodeId")),
                    expectedEpoch, nextEpoch);
                case REPLACE_VOTER -> MembershipChangeProposal.replaceVoter(
                    cmdId,
                    NodeIdentity.parse(requireText(cmd.targetNodeId(), "targetNodeId")),
                    buildMember(cmd),
                    expectedEpoch,
                    nextEpoch);
                case UPDATE_VOTER_WEIGHT -> {
                    if (cmd.capacityWeight() == null || cmd.capacityWeight() <= 0) {
                        throw new IllegalArgumentException("capacityWeight must be > 0");
                    }
                    yield MembershipChangeProposal.updateVoterWeight(
                        cmdId,
                        NodeIdentity.parse(requireText(cmd.targetNodeId(), "targetNodeId")),
                        cmd.capacityWeight(),
                        expectedEpoch,
                        nextEpoch);
                }
            };
        }

        private static ClusterMember buildMember(MembershipTransitionCommand cmd) {
            String name = requireText(cmd.name(), "name");
            NodeIdentity id = NodeIdentity.parse(requireText(cmd.nodeId(), "nodeId"));
            String cHost = requireText(cmd.controlHost(), "controlHost");
            int cPort = cmd.controlPort() == null ? 0 : cmd.controlPort();
            String dHost = (cmd.dataHost() == null || cmd.dataHost().isBlank()) ? cHost : cmd.dataHost().trim();
            int dPort = cmd.dataPort() == null ? (cPort + 100) : cmd.dataPort();
            String domain = (cmd.failureDomain() == null || cmd.failureDomain().isBlank())
                ? name : cmd.failureDomain().trim();
            int weight = (cmd.capacityWeight() == null || cmd.capacityWeight() <= 0)
                ? ClusterMember.DEFAULT_CAPACITY_WEIGHT : cmd.capacityWeight();
            return new ClusterMember(name, id, cHost, cPort, dHost, dPort, domain, weight);
        }

        private static String requireText(String v, String field) {
            if (v == null || v.isBlank()) {
                throw new IllegalArgumentException(field + " is required");
            }
            return v.trim();
        }

        private static String nextEpochName(String current) {
            int dash = current.lastIndexOf('-');
            if (dash > 0 && dash + 1 < current.length()) {
                try {
                    long num = Long.parseLong(current.substring(dash + 1));
                    return current.substring(0, dash + 1) + (num + 1L);
                } catch (NumberFormatException ignored) {
                }
            }
            return current + "-next";
        }

        private static List<VoterSummary> toVoterSummaries(MembershipSnapshot snap) {
            return snap.voters().stream()
                .map(v -> {
                    boolean decom = snap.decommissioningVoters().contains(v.identity());
                    return new VoterSummary(
                        v.name(),
                        v.identity().toString(),
                        v.host() + ":" + v.controlPort(),
                        v.dataHost() + ":" + v.dataPort(),
                        v.failureDomain(),
                        v.capacityWeight(),
                        decom,
                        !decom);
                })
                .toList();
        }
    }
}
