package com.example.magrathea.storageengine.cluster.application;

import java.util.List;

/** One bounded placement-change request for an observed fixed EC 4+2 generation. */
public record EcRebalanceRequest(
        String operationId,
        ObjectReferenceGeneration observed,
        List<EcShardReference> targetShards) {

    public EcRebalanceRequest {
        if (operationId == null || operationId.isBlank()) {
            throw new IllegalArgumentException("rebalance operation ID is required");
        }
        if (observed == null) throw new IllegalArgumentException("observed reference is required");
        if (targetShards == null) throw new IllegalArgumentException("target shards are required");
        targetShards = targetShards.stream().sorted().toList();
    }
}
