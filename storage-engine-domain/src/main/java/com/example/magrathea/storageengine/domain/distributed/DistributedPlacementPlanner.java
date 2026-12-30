package com.example.magrathea.storageengine.domain.distributed;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Pure deterministic placement planner for Phase 6 distributed-readiness simulation.
 */
public class DistributedPlacementPlanner {

    public PlacementDecision plan(String bucket, String key, int replicationFactor, DistributedTopology topology) {
        requireNonBlank(bucket, "bucket");
        requireNonBlank(key, "key");
        Objects.requireNonNull(topology, "topology must not be null");
        if (replicationFactor < 1) {
            throw new IllegalArgumentException("replicationFactor must be positive");
        }
        boolean hasCustomWeights = topology.nodesById().stream()
            .anyMatch(node -> node.capacityWeight() != DistributedNode.DEFAULT_CAPACITY_WEIGHT);
        if (hasCustomWeights) {
            return planWeighted(bucket, key, replicationFactor, topology);
        }
        return planUniform(replicationFactor, topology);
    }

    private PlacementDecision planUniform(int replicationFactor, DistributedTopology topology) {
        Map<String, String> exclusions = new LinkedHashMap<>();
        Map<String, String> risks = new LinkedHashMap<>();
        topology.nodesById().stream()
                .filter(DistributedNode::isDown)
                .forEach(node -> exclusions.put(node.nodeId(), PlacementDecision.NODE_HEALTH_DOWN));

        long availableHealthyFailureDomains = topology.nodesById().stream()
                .filter(DistributedNode::isHealthy)
                .map(DistributedNode::failureDomain)
                .distinct()
                .count();

        if (availableHealthyFailureDomains == 0) {
            return new PlacementDecision(
                    PlacementDecision.NO_HEALTHY_NODES,
                    List.of(),
                    exclusions,
                    risks,
                    replicationFactor,
                    0,
                    false);
        }

        LinkedHashSet<String> usedFailureDomains = new LinkedHashSet<>();
        List<ReplicaTarget> healthyTargets = topology.nodesById().stream()
                .filter(DistributedNode::isHealthy)
                .filter(node -> usedFailureDomains.add(node.failureDomain()))
                .map(ReplicaTarget::from)
                .limit(replicationFactor)
                .toList();

        if (healthyTargets.size() == replicationFactor) {
            return new PlacementDecision(
                    PlacementDecision.PLACEMENT_PLAN_CREATED,
                    healthyTargets,
                    exclusions,
                    risks,
                    replicationFactor,
                    Math.toIntExact(availableHealthyFailureDomains),
                    true);
        }

        List<ReplicaTarget> selected = new java.util.ArrayList<>(healthyTargets);
        Set<String> selectedFailureDomains = new LinkedHashSet<>(
                healthyTargets.stream().map(ReplicaTarget::failureDomain).toList());
        for (DistributedNode node : topology.nodesById()) {
            if (selected.size() == replicationFactor) {
                break;
            }
            if (node.isDegraded() && selectedFailureDomains.add(node.failureDomain())) {
                selected.add(ReplicaTarget.from(node));
                risks.put(node.nodeId(), PlacementDecision.DEGRADED_FALLBACK_RISK);
            }
        }

        if (selected.size() == replicationFactor) {
            return new PlacementDecision(
                    PlacementDecision.PLACEMENT_PLAN_CREATED_WITH_RISK,
                    selected,
                    exclusions,
                    risks,
                    replicationFactor,
                    Math.toIntExact(availableHealthyFailureDomains),
                    true);
        }

        return new PlacementDecision(
                PlacementDecision.INSUFFICIENT_FAILURE_DOMAINS,
                List.of(),
                exclusions,
                risks,
                replicationFactor,
                Math.toIntExact(availableHealthyFailureDomains),
                false);
    }

    /**
     * Plans replica placement across {@code N >= replicationFactor} nodes using deterministic
     * Weighted Rendezvous Hashing (HRW: {@code -ln(u) / capacityWeight}) while enforcing distinct
     * failure domains. Heterogeneous disks/nodes (e.g. {@code 1 TB} weight {@code 100} vs
     * {@code 4 TB} weight {@code 400}) receive write traffic proportional to their capacity weight
     * with minimal key movement ({@code ~1/N}) during live cluster membership expansion or drain.
     */
    public PlacementDecision planWeighted(
            String bucket, String key, int replicationFactor, DistributedTopology topology) {
        requireNonBlank(bucket, "bucket");
        requireNonBlank(key, "key");
        Objects.requireNonNull(topology, "topology must not be null");
        if (replicationFactor < 1) {
            throw new IllegalArgumentException("replicationFactor must be positive");
        }
        String compositeKey = bucket + "\u0000" + key;
        Map<String, String> exclusions = new LinkedHashMap<>();
        Map<String, String> risks = new LinkedHashMap<>();
        topology.nodesById().stream()
            .filter(DistributedNode::isDown)
            .forEach(node -> exclusions.put(node.nodeId(), PlacementDecision.NODE_HEALTH_DOWN));

        long availableHealthyFailureDomains = topology.nodesById().stream()
            .filter(DistributedNode::isHealthy)
            .map(DistributedNode::failureDomain)
            .distinct()
            .count();

        if (availableHealthyFailureDomains == 0) {
            return new PlacementDecision(
                PlacementDecision.NO_HEALTHY_NODES,
                List.of(),
                exclusions,
                risks,
                replicationFactor,
                0,
                false);
        }

        List<DistributedNode> rankedHealthy = topology.nodesById().stream()
            .filter(DistributedNode::isHealthy)
            .sorted(java.util.Comparator.comparingDouble(
                node -> hrwScore(compositeKey, node.nodeId(), node.capacityWeight())))
            .toList();

        LinkedHashSet<String> usedFailureDomains = new LinkedHashSet<>();
        List<ReplicaTarget> healthyTargets = rankedHealthy.stream()
            .filter(node -> usedFailureDomains.add(node.failureDomain()))
            .map(ReplicaTarget::from)
            .limit(replicationFactor)
            .toList();

        if (healthyTargets.size() == replicationFactor) {
            return new PlacementDecision(
                PlacementDecision.PLACEMENT_PLAN_CREATED,
                healthyTargets,
                exclusions,
                risks,
                replicationFactor,
                Math.toIntExact(availableHealthyFailureDomains),
                true);
        }
        return planUniform(replicationFactor, topology);
    }

    private static double hrwScore(String compositeKey, String nodeId, int weight) {
        long h = 0x9E3779B97F4A7C15L;
        for (int i = 0; i < compositeKey.length(); i++) {
            h = (h ^ compositeKey.charAt(i)) * 0xBF58476D1CE4E5B9L;
        }
        h ^= 0xC4CEB9FE1A85EC53L;
        for (int i = 0; i < nodeId.length(); i++) {
            h = (h ^ nodeId.charAt(i)) * 0x94D049BB133111EBL;
        }
        h ^= (h >>> 33);
        h *= 0xFF51AFD7ED558CCDL;
        h ^= (h >>> 33);
        double u = ((h >>> 11) + 1.0d) / ((1L << 53) + 2.0d);
        return -Math.log(u) / Math.max(1.0d, (double) weight);
    }

    private static void requireNonBlank(String value, String fieldName) {
        Objects.requireNonNull(value, fieldName + " must not be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
    }
}
