package com.example.magrathea.storageengine.domain.valueobject;

public record ErasureCodingConfig(int dataBlocks, int parityBlocks) {
    public static final int FIXED_DATA_BLOCKS = 4;
    public static final int FIXED_PARITY_BLOCKS = 2;
    public static final int FIXED_TOTAL_BLOCKS = FIXED_DATA_BLOCKS + FIXED_PARITY_BLOCKS;
    public static final int MIN_DATA_BLOCKS = 2;
    public static final int MAX_DATA_BLOCKS = 8;
    public static final int MIN_PARITY_BLOCKS = 1;
    public static final int MAX_PARITY_BLOCKS = 8;
    public static final int MAX_TOTAL_BLOCKS = 12;

    public ErasureCodingConfig {
        boolean supported = dataBlocks >= MIN_DATA_BLOCKS
                && dataBlocks <= MAX_DATA_BLOCKS
                && parityBlocks >= MIN_PARITY_BLOCKS
                && parityBlocks <= MAX_PARITY_BLOCKS
                && dataBlocks + parityBlocks <= MAX_TOTAL_BLOCKS;
        if (!supported) {
            throw new IllegalArgumentException(
                    "unsupported bounded EC geometry: k=" + dataBlocks + ", m="
                            + parityBlocks + "; require 2<=k<=8, 1<=m<=8, k+m<=12");
        }
    }

    public static ErasureCodingConfig of(int dataBlocks, int parityBlocks) {
        return new ErasureCodingConfig(dataBlocks, parityBlocks);
    }

    public int totalBlocks() { return dataBlocks + parityBlocks; }

    public long stripeSizeBytes() {
        return Math.multiplyExact((long) dataBlocks, EcShardLayout.SHARD_SIZE_BYTES);
    }

    public boolean fixedClusterGeometry() {
        return dataBlocks == FIXED_DATA_BLOCKS && parityBlocks == FIXED_PARITY_BLOCKS;
    }
}
