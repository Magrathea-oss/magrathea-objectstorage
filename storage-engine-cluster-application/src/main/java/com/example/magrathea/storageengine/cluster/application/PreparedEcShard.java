package com.example.magrathea.storageengine.cluster.application;

/** One locally prepared schema-3 shard awaiting distributed placement. */
public record PreparedEcShard(
        PreparedArtifact artifact,
        long stripeIndex,
        int shardIndex,
        int dataShards,
        int parityShards,
        boolean parity,
        long stripeLogicalLength,
        long logicalDataLength) implements Comparable<PreparedEcShard> {

    public PreparedEcShard {
        if (artifact == null) throw new IllegalArgumentException("prepared artifact is required");
        new EcShardReference(stripeIndex, shardIndex, dataShards, parityShards, parity,
                stripeLogicalLength, logicalDataLength, artifact.artifactId(),
                artifact.length(), artifact.sha256(), artifact.localNode());
    }

    /** Compatibility constructor for fixed EC 4+2 callers. */
    public PreparedEcShard(
            PreparedArtifact artifact,
            long stripeIndex,
            int shardIndex,
            boolean parity,
            long stripeLogicalLength,
            long logicalDataLength) {
        this(artifact, stripeIndex, shardIndex,
                EcShardReference.DATA_SHARDS, EcShardReference.PARITY_SHARDS,
                parity, stripeLogicalLength, logicalDataLength);
    }

    public ClusterEcGeometry geometry() {
        return ClusterEcGeometry.of(dataShards, parityShards);
    }

    public EcShardReference placedAt(NodeIdentity location) {
        return new EcShardReference(stripeIndex, shardIndex, dataShards, parityShards,
                parity, stripeLogicalLength, logicalDataLength, artifact.artifactId(),
                artifact.length(), artifact.sha256(), location);
    }

    @Override
    public int compareTo(PreparedEcShard other) {
        int stripe = Long.compare(stripeIndex, other.stripeIndex);
        return stripe != 0 ? stripe : Integer.compare(shardIndex, other.shardIndex);
    }
}
