package com.example.magrathea.storageengine.cluster.application;

import java.util.Comparator;
import java.util.List;

/** Deterministic balanced placement for bounded EC geometries on fixed A/B/C membership. */
public final class ThreeNodeEcPlacement implements EcPlacementPlanner {

    @Override
    public List<EcShardReference> plan(
            MembershipSnapshot membership, List<PreparedEcShard> preparedShards) {
        if (membership == null) throw new IllegalArgumentException("membership is required");
        if (preparedShards == null || preparedShards.isEmpty()) {
            throw new IllegalArgumentException("prepared shards are required");
        }
        List<ClusterMember> members = membership.voters().stream()
                .sorted(Comparator.comparing(ClusterMember::identity)).toList();
        if (members.size() != 3
                || members.stream().map(ClusterMember::failureDomain).distinct().count() != 3) {
            throw new ControlPlaneException(ControlPlaneException.Code.INVALID_MEMBERSHIP,
                    "bounded EC placement requires exactly three distinct failure domains");
        }

        ClusterEcGeometry geometry = preparedShards.get(0).geometry()
                .requireThreeNodeSurvivability();
        if (preparedShards.size() != geometry.totalShards()
                || preparedShards.stream().anyMatch(shard ->
                        !geometry.equals(shard.geometry()))) {
            throw new ControlPlaneException(
                    ControlPlaneException.Code.UNSUPPORTED_EC_GEOMETRY,
                    "placement requires one complete stripe with one exact geometry");
        }

        List<EcShardReference> placed = preparedShards.stream().sorted()
                .map(shard -> shard.placedAt(
                        members.get(shard.shardIndex() % members.size()).identity()))
                .toList();
        long distinctIndices = placed.stream().map(EcShardReference::shardIndex)
                .distinct().count();
        if (distinctIndices != geometry.totalShards()) {
            throw new ControlPlaneException(
                    ControlPlaneException.Code.UNSUPPORTED_EC_GEOMETRY,
                    "placement requires every canonical shard index exactly once");
        }
        return placed;
    }
}
