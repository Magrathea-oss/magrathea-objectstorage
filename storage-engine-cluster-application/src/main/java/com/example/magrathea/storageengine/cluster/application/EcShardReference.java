package com.example.magrathea.storageengine.cluster.application;

/** One schema-3 EC shard obligation and transport-neutral location; publication grants authority. */
public record EcShardReference(
        long stripeIndex,
        int shardIndex,
        int dataShards,
        int parityShards,
        boolean parity,
        long stripeLogicalLength,
        long logicalDataLength,
        String artifactId,
        long storedLength,
        String sha256,
        NodeIdentity location) implements Comparable<EcShardReference> {

    /** Compatibility constants for the currently published clustered lifecycle. */
    public static final int DATA_SHARDS = 4;
    public static final int PARITY_SHARDS = 2;
    public static final int TOTAL_SHARDS = DATA_SHARDS + PARITY_SHARDS;
    public static final long SHARD_BYTES = 1024L * 1024;
    public static final long STRIPE_BYTES = DATA_SHARDS * SHARD_BYTES;

    public EcShardReference {
        ClusterEcGeometry geometry = ClusterEcGeometry.of(dataShards, parityShards);
        if (stripeIndex < 0) throw new IllegalArgumentException("stripe index must be non-negative");
        if (shardIndex < 0 || shardIndex >= geometry.totalShards()) {
            throw new IllegalArgumentException("shard index must be between 0 and "
                    + (geometry.totalShards() - 1) + " for " + geometry.identity());
        }
        if (parity != (shardIndex >= dataShards)) {
            throw new IllegalArgumentException(
                    "parity role contradicts " + geometry.identity() + " shard index");
        }
        if (stripeLogicalLength < 1 || stripeLogicalLength > geometry.stripeBytes()) {
            throw new IllegalArgumentException("stripe logical length must be between 1 and "
                    + geometry.stripeBytes() + " for " + geometry.identity());
        }
        long expectedLogicalLength = parity ? 0 : Math.max(0L, Math.min(
                SHARD_BYTES, stripeLogicalLength - (long) shardIndex * SHARD_BYTES));
        if (logicalDataLength != expectedLogicalLength) {
            throw new IllegalArgumentException(
                    "shard logical data length contradicts " + geometry.identity());
        }
        if (artifactId == null || artifactId.isBlank()) {
            throw new IllegalArgumentException("artifact ID is required");
        }
        if (storedLength != SHARD_BYTES) {
            throw new IllegalArgumentException("EC stored shard length must be 1 MiB");
        }
        if (sha256 == null || !sha256.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("lowercase SHA-256 is required");
        }
        if (location == null) throw new IllegalArgumentException("shard location is required");
    }

    /** Compatibility constructor for the fixed 4+2 clustered lifecycle. */
    public EcShardReference(
            long stripeIndex,
            int shardIndex,
            boolean parity,
            long stripeLogicalLength,
            long logicalDataLength,
            String artifactId,
            long storedLength,
            String sha256,
            NodeIdentity location) {
        this(stripeIndex, shardIndex, DATA_SHARDS, PARITY_SHARDS, parity,
                stripeLogicalLength, logicalDataLength, artifactId, storedLength,
                sha256, location);
    }

    public ClusterEcGeometry geometry() {
        return ClusterEcGeometry.of(dataShards, parityShards);
    }

    public boolean fixedEc42() {
        return dataShards == DATA_SHARDS && parityShards == PARITY_SHARDS;
    }

    @Override
    public int compareTo(EcShardReference other) {
        int stripe = Long.compare(stripeIndex, other.stripeIndex);
        return stripe != 0 ? stripe : Integer.compare(shardIndex, other.shardIndex);
    }
}
