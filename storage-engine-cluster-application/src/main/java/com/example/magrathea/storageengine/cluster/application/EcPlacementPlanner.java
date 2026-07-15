package com.example.magrathea.storageengine.cluster.application;

import java.util.List;

/** Transport-neutral placement strategy for one prepared bounded EC stripe. */
@FunctionalInterface
public interface EcPlacementPlanner {
    List<EcShardReference> plan(
            MembershipSnapshot membership, List<PreparedEcShard> preparedShards);
}
