package com.example.magrathea.storageengine.cluster.application;

import com.example.magrathea.storageengine.domain.valueobject.EcShardLayout;
import com.example.magrathea.storageengine.domain.valueobject.ErasureCodingConfig;

/** Canonical bounded EC geometry identity evaluated for fixed three-node placement. */
public record ClusterEcGeometry(int dataShards, int parityShards)
        implements Comparable<ClusterEcGeometry> {

    public ClusterEcGeometry {
        ErasureCodingConfig.of(dataShards, parityShards);
    }

    public static ClusterEcGeometry of(int dataShards, int parityShards) {
        return new ClusterEcGeometry(dataShards, parityShards);
    }

    public int totalShards() {
        return dataShards + parityShards;
    }

    public long stripeBytes() {
        return Math.multiplyExact((long) dataShards, EcShardLayout.SHARD_SIZE_BYTES);
    }

    public String identity() {
        return "EC_" + dataShards + "_" + parityShards;
    }

    public boolean fixedEc42() {
        return dataShards == ErasureCodingConfig.FIXED_DATA_BLOCKS
                && parityShards == ErasureCodingConfig.FIXED_PARITY_BLOCKS;
    }

    /** Balanced round-robin placement survives one of three node losses iff this holds. */
    public boolean survivesAnyOneOfThreeNodes() {
        return maximumBalancedObligationsPerNode() <= parityShards;
    }

    public int maximumBalancedObligationsPerNode() {
        return Math.ceilDiv(totalShards(), 3);
    }

    public ClusterEcGeometry requireThreeNodeSurvivability() {
        if (!survivesAnyOneOfThreeNodes()) {
            throw new ControlPlaneException(
                    ControlPlaneException.Code.UNSUPPORTED_EC_GEOMETRY,
                    identity() + " cannot retain k=" + dataShards
                            + " shards after any one balanced three-node loss");
        }
        return this;
    }

    @Override
    public int compareTo(ClusterEcGeometry other) {
        int data = Integer.compare(dataShards, other.dataShards);
        return data != 0 ? data : Integer.compare(parityShards, other.parityShards);
    }
}
