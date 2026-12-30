package com.example.magrathea.admin.application.port;

import reactor.core.publisher.Mono;

import java.util.List;

/**
 * Admin Control Plane port for inspecting and reconfiguring consensus cluster membership
 * ({@code JOIN_VOTER}, {@code DECOMMISSION_VOTER}, {@code REMOVE_VOTER}, {@code REPLACE_VOTER},
 * {@code UPDATE_VOTER_WEIGHT}) and triggering background capacity-weighted rebalance.
 */
public interface AdminClusterMembershipProvider {

    record VoterSummary(
            String name,
            String nodeId,
            String controlEndpoint,
            String dataEndpoint,
            String failureDomain,
            int capacityWeight,
            boolean decommissioning,
            boolean activeForPlacement) {
    }

    record MembershipStatus(
            String topologyEpoch,
            String policyEpoch,
            int totalVoters,
            int activePlacementVoters,
            int decommissioningDrainObligations,
            List<VoterSummary> voters) {
    }

    record MembershipTransitionCommand(
            String commandId,
            String action,
            String expectedTopologyEpoch,
            String nextTopologyEpoch,
            String targetNodeId,
            String name,
            String nodeId,
            String controlHost,
            Integer controlPort,
            String dataHost,
            Integer dataPort,
            String failureDomain,
            Integer capacityWeight) {
    }

    record MembershipTransitionOutcome(
            String action,
            String topologyEpoch,
            int totalVoters,
            int activePlacementVoters,
            int rebalancedObjects,
            int remainingDecommissioningObligations,
            List<VoterSummary> voters) {
    }

    Mono<MembershipStatus> status();

    Mono<MembershipTransitionOutcome> applyTransition(MembershipTransitionCommand command);
}
