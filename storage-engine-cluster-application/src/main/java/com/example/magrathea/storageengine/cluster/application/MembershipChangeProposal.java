package com.example.magrathea.storageengine.cluster.application;

import java.util.Objects;

/**
 * Consensus dynamic membership transition proposal (ADR 0135).
 *
 * <p>Every accepted membership transition atomically advances {@code topologyEpoch} from
 * {@code expectedTopologyEpoch} to {@code nextTopologyEpoch}, immediately fencing in-flight writes
 * prepared against the previous topology.</p>
 */
public record MembershipChangeProposal(
        String commandId,
        Action action,
        ClusterMember member,
        NodeIdentity targetIdentity,
        String expectedTopologyEpoch,
        String nextTopologyEpoch) {

    public enum Action {
        JOIN_VOTER,
        DECOMMISSION_VOTER,
        REMOVE_VOTER,
        REPLACE_VOTER
    }

    public MembershipChangeProposal {
        if (commandId == null || commandId.isBlank()) {
            throw new IllegalArgumentException("commandId is required");
        }
        Objects.requireNonNull(action, "action is required");
        if (expectedTopologyEpoch == null || expectedTopologyEpoch.isBlank()) {
            throw new IllegalArgumentException("expectedTopologyEpoch is required");
        }
        if (nextTopologyEpoch == null || nextTopologyEpoch.isBlank()) {
            throw new IllegalArgumentException("nextTopologyEpoch is required");
        }
        if (expectedTopologyEpoch.equals(nextTopologyEpoch)) {
            throw new IllegalArgumentException("nextTopologyEpoch must advance beyond expectedTopologyEpoch");
        }
        switch (action) {
            case JOIN_VOTER -> Objects.requireNonNull(member, "JOIN_VOTER requires a ClusterMember");
            case DECOMMISSION_VOTER, REMOVE_VOTER ->
                    Objects.requireNonNull(targetIdentity, action + " requires targetIdentity");
            case REPLACE_VOTER -> {
                Objects.requireNonNull(targetIdentity, "REPLACE_VOTER requires departing targetIdentity");
                Objects.requireNonNull(member, "REPLACE_VOTER requires arriving ClusterMember");
            }
        }
    }

    public static MembershipChangeProposal joinVoter(
            String commandId,
            ClusterMember newVoter,
            String expectedTopologyEpoch,
            String nextTopologyEpoch) {
        return new MembershipChangeProposal(
                commandId, Action.JOIN_VOTER, newVoter, null,
                expectedTopologyEpoch, nextTopologyEpoch);
    }

    public static MembershipChangeProposal decommissionVoter(
            String commandId,
            NodeIdentity voterToDrain,
            String expectedTopologyEpoch,
            String nextTopologyEpoch) {
        return new MembershipChangeProposal(
                commandId, Action.DECOMMISSION_VOTER, null, voterToDrain,
                expectedTopologyEpoch, nextTopologyEpoch);
    }

    public static MembershipChangeProposal removeVoter(
            String commandId,
            NodeIdentity voterToRemove,
            String expectedTopologyEpoch,
            String nextTopologyEpoch) {
        return new MembershipChangeProposal(
                commandId, Action.REMOVE_VOTER, null, voterToRemove,
                expectedTopologyEpoch, nextTopologyEpoch);
    }

    public static MembershipChangeProposal replaceVoter(
            String commandId,
            NodeIdentity departingVoter,
            ClusterMember arrivingVoter,
            String expectedTopologyEpoch,
            String nextTopologyEpoch) {
        return new MembershipChangeProposal(
                commandId, Action.REPLACE_VOTER, arrivingVoter, departingVoter,
                expectedTopologyEpoch, nextTopologyEpoch);
    }
}
