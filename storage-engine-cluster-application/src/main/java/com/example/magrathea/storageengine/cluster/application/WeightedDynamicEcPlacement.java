package com.example.magrathea.storageengine.cluster.application;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Capacity-weighted erasure-coding shard placement across {@code N >= 3} active voters
 * ({@link MembershipSnapshot#activePlacementVoters()}), excluding decommissioning voters and
 * guaranteeing single-failure-domain survivability ({@code maxShardsPerDomain <= parityShards}).
 *
 * <p>When {@code N == 3} and all active voters have equal {@code capacityWeight}, this planner
 * produces the exact canonical {@code shardIndex % 3} assignment of {@link ThreeNodeEcPlacement}.
 * On {@code N >= 4} or heterogeneous weights (e.g. {@code 1 TB} weight {@code 100} vs {@code 4 TB}
 * weight {@code 400}), shards are distributed via Smooth Weighted Round-Robin across failure
 * domains capped at {@code parityShards} per failure domain.</p>
 */
public final class WeightedDynamicEcPlacement implements EcPlacementPlanner {

    @Override
    public List<EcShardReference> plan(
            MembershipSnapshot membership, List<PreparedEcShard> preparedShards) {
        if (membership == null) {
            throw new IllegalArgumentException("membership is required");
        }
        if (preparedShards == null || preparedShards.isEmpty()) {
            throw new IllegalArgumentException("prepared shards are required");
        }
        List<ClusterMember> activeMembers = membership.activePlacementVoters().stream()
            .sorted(Comparator.comparing(ClusterMember::identity))
            .toList();
        long distinctDomains = activeMembers.stream()
            .map(ClusterMember::failureDomain)
            .distinct()
            .count();
        if (activeMembers.size() < 3 || distinctDomains < 3) {
            throw new ControlPlaneException(
                ControlPlaneException.Code.INVALID_MEMBERSHIP,
                "dynamic EC placement requires at least three active failure domains");
        }

        ClusterEcGeometry geometry = preparedShards.get(0).geometry();
        if (preparedShards.size() != geometry.totalShards()
                || preparedShards.stream().anyMatch(shard -> !geometry.equals(shard.geometry()))) {
            throw new ControlPlaneException(
                ControlPlaneException.Code.UNSUPPORTED_EC_GEOMETRY,
                "placement requires one complete stripe with one exact geometry");
        }

        int maxPerDomainCap = geometry.parityShards();
        if ((long) maxPerDomainCap * distinctDomains < geometry.totalShards()) {
            throw new ControlPlaneException(
                ControlPlaneException.Code.UNSUPPORTED_EC_GEOMETRY,
                geometry.identity() + " cannot retain k=" + geometry.dataShards()
                    + " shards after any one failure-domain loss across " + distinctDomains + " active domains");
        }

        List<PreparedEcShard> orderedShards = preparedShards.stream().sorted().toList();
        long distinctIndices = orderedShards.stream()
            .map(PreparedEcShard::shardIndex)
            .distinct()
            .count();
        if (distinctIndices != geometry.totalShards()) {
            throw new ControlPlaneException(
                ControlPlaneException.Code.UNSUPPORTED_EC_GEOMETRY,
                "placement requires every canonical shard index exactly once");
        }

        boolean uniformWeights = activeMembers.stream()
            .mapToInt(ClusterMember::capacityWeight)
            .distinct()
            .count() == 1;
        if (activeMembers.size() == 3 && distinctDomains == 3 && uniformWeights) {
            return orderedShards.stream()
                .map(shard -> shard.placedAt(
                    activeMembers.get(shard.shardIndex() % 3).identity()))
                .toList();
        }

        // Smooth Weighted Round-Robin across active members with per-failure-domain cap <= parityShards
        int n = activeMembers.size();
        long[] currentWeights = new long[n];
        Map<String, Integer> domainCounts = new HashMap<>();
        // Deterministic rotation seed from first shard artifactId so stripes spread evenly across N>=4 voters
        String seedStr = orderedShards.get(0).artifact().artifactId();
        int seedOffset = Math.floorMod(seedStr.hashCode(), n);

        List<EcShardReference> placed = new ArrayList<>(orderedShards.size());
        for (PreparedEcShard shard : orderedShards) {
            long totalEligibleWeight = 0L;
            int bestIdx = -1;
            long bestCurrent = Long.MIN_VALUE;

            for (int step = 0; step < n; step++) {
                int idx = (seedOffset + step) % n;
                ClusterMember candidate = activeMembers.get(idx);
                int assignedInDomain = domainCounts.getOrDefault(candidate.failureDomain(), 0);
                if (assignedInDomain >= maxPerDomainCap) {
                    continue;
                }
                int w = candidate.capacityWeight();
                totalEligibleWeight += w;
                currentWeights[idx] += w;
                if (bestIdx < 0 || currentWeights[idx] > bestCurrent) {
                    bestIdx = idx;
                    bestCurrent = currentWeights[idx];
                }
            }
            if (bestIdx < 0) {
                throw new ControlPlaneException(
                    ControlPlaneException.Code.INVALID_MEMBERSHIP,
                    "unable to satisfy single-domain survivability cap for " + geometry.identity());
            }
            currentWeights[bestIdx] -= totalEligibleWeight;
            ClusterMember chosen = activeMembers.get(bestIdx);
            domainCounts.merge(chosen.failureDomain(), 1, Integer::sum);
            placed.add(shard.placedAt(chosen.identity()));
        }
        return List.copyOf(placed);
    }
}
