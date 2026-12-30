package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.domain.valueobject.ErasureCodingConfig;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Shared systematic GF(256) codec used by bounded EC encoding and reconstruction.
 *
 * <p>Uses a 64 KiB L1-cache-resident precomputed multiplication table ({@code MUL_TABLE[256][256]})
 * over {@code x^8 + x^4 + x^3 + x^2 + 1} ({@code 0x11d}) paired with 64-bit word-strided
 * {@link VarHandle} XOR (auto-vectorized by HotSpot C2 into SIMD {@code VPXOR}) for unit
 * coefficients and 4-way unrolled zero-branch table lookups for non-unit coefficients.</p>
 */
public final class GaloisField256Codec {
    private static final ConcurrentMap<Geometry, int[][]> GENERATORS =
            new ConcurrentHashMap<>();
    private static final VarHandle LONG_VIEW =
            MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
    private static final byte[][] MUL_TABLE = buildMultiplicationTable();

    private GaloisField256Codec() {
    }

    private static byte[][] buildMultiplicationTable() {
        byte[][] table = new byte[256][256];
        for (int left = 0; left < 256; left++) {
            byte[] row = table[left];
            for (int right = 0; right < 256; right++) {
                row[right] = (byte) polynomialMultiply(left, right);
            }
        }
        return table;
    }

    private static void xorScaled(byte[] dst, byte[] src, int coefficient, int length) {
        int coeff = coefficient & 0xff;
        if (coeff == 0) {
            return;
        }
        if (coeff == 1) {
            int limit = length & ~7;
            for (int offset = 0; offset < limit; offset += 8) {
                long d = (long) LONG_VIEW.get(dst, offset);
                long s = (long) LONG_VIEW.get(src, offset);
                LONG_VIEW.set(dst, offset, d ^ s);
            }
            for (int offset = limit; offset < length; offset++) {
                dst[offset] ^= src[offset];
            }
            return;
        }
        byte[] row = MUL_TABLE[coeff];
        int limit = length - 3;
        int offset = 0;
        for (; offset < limit; offset += 4) {
            dst[offset] ^= row[src[offset] & 0xff];
            dst[offset + 1] ^= row[src[offset + 1] & 0xff];
            dst[offset + 2] ^= row[src[offset + 2] & 0xff];
            dst[offset + 3] ^= row[src[offset + 3] & 0xff];
        }
        for (; offset < length; offset++) {
            dst[offset] ^= row[src[offset] & 0xff];
        }
    }

    public static byte[][] encodeParity(byte[][] dataShards, int parityBlocks) {
        return encodeParity(dataShards, parityBlocks, null);
    }

    public static byte[][] encodeParity(byte[][] dataShards, int parityBlocks, long[] logicalSizes) {
        validateDataShards(dataShards);
        ErasureCodingConfig.of(dataShards.length, parityBlocks);
        byte[][] parity = new byte[parityBlocks][];
        for (int parityIndex = 0; parityIndex < parityBlocks; parityIndex++) {
            parity[parityIndex] = encodeShard(dataShards,
                    dataShards.length + parityIndex, dataShards.length, parityBlocks, logicalSizes);
        }
        return parity;
    }

    /**
     * Compact systematic parity encoder for partial stripes whose active bytes are shorter than
     * the physical shard size (for example small objects under 1 MiB).
     *
     * <p>Because {@code GF(256)} multiplication by zero is identically zero, every parity byte at
     * offset {@code >= activePrefixLength} is mathematically guaranteed to be {@code 0x00}.
     * Returning {@code new byte[activePrefixLength]} instead of {@code new byte[1 MiB]} eliminates
     * multi-MiB per-object heap churn while callers emit the trailing zero bytes zero-copy from a
     * shared immutable zero buffer.</p>
     */
    public static byte[][] encodeParityCompact(
            byte[][] dataShards, int parityBlocks, long[] logicalSizes, int activePrefixLength) {
        if (dataShards == null || dataShards.length == 0) {
            throw new IllegalArgumentException("data shards are required");
        }
        if (activePrefixLength < 0) {
            throw new IllegalArgumentException("activePrefixLength must be >= 0");
        }
        ErasureCodingConfig.of(dataShards.length, parityBlocks);
        int dataBlocks = dataShards.length;
        byte[][] parity = new byte[parityBlocks][];
        for (int parityIndex = 0; parityIndex < parityBlocks; parityIndex++) {
            int shardIndex = dataBlocks + parityIndex;
            byte[] encoded = new byte[activePrefixLength];
            for (int dataIndex = 0; dataIndex < dataBlocks; dataIndex++) {
                byte[] src = dataShards[dataIndex];
                if (src == null || src.length == 0) {
                    continue;
                }
                int activeLen = (logicalSizes != null && dataIndex < logicalSizes.length)
                        ? (int) Math.max(0L, Math.min(Math.min(activePrefixLength, src.length),
                                logicalSizes[dataIndex]))
                        : Math.min(activePrefixLength, src.length);
                if (activeLen <= 0) {
                    continue;
                }
                int coefficient = generatorCoefficient(shardIndex, dataIndex, dataBlocks,
                        parityBlocks);
                xorScaled(encoded, src, coefficient, activeLen);
            }
            parity[parityIndex] = encoded;
        }
        return parity;
    }

    public static void reconstructMissingData(
            byte[][] shards,
            int[] selectedShardIndices,
            int dataBlocks,
            int shardSize) {
        if (shards == null) throw new IllegalArgumentException("shards are required");
        int parityBlocks = shards.length - dataBlocks;
        ErasureCodingConfig.of(dataBlocks, parityBlocks);
        if (selectedShardIndices == null || selectedShardIndices.length != dataBlocks) {
            throw new IllegalArgumentException(
                    "selected shard count must equal dataBlocks");
        }
        if (shardSize < 1) throw new IllegalArgumentException("shard size must be positive");
        Set<Integer> distinct = Arrays.stream(selectedShardIndices).boxed()
                .collect(java.util.stream.Collectors.toSet());
        if (distinct.size() != dataBlocks || distinct.stream().anyMatch(index ->
                index < 0 || index >= shards.length)) {
            throw new IllegalArgumentException(
                    "selected shard indices must be distinct and in range");
        }

        byte[][] selected = new byte[dataBlocks][];
        int[][] matrix = new int[dataBlocks][dataBlocks];
        for (int row = 0; row < dataBlocks; row++) {
            int shardIndex = selectedShardIndices[row];
            byte[] shard = shards[shardIndex];
            if (shard == null || shard.length != shardSize) {
                throw new IllegalArgumentException(
                        "selected shard " + shardIndex + " does not have the committed shard size");
            }
            selected[row] = shard;
            for (int column = 0; column < dataBlocks; column++) {
                matrix[row][column] = generatorCoefficient(shardIndex, column,
                        dataBlocks, parityBlocks);
            }
        }

        int[][] inverse = invert(matrix);
        for (int dataIndex = 0; dataIndex < dataBlocks; dataIndex++) {
            if (shards[dataIndex] != null) {
                continue;
            }
            byte[] reconstructed = new byte[shardSize];
            for (int selectedIndex = 0; selectedIndex < dataBlocks; selectedIndex++) {
                int coefficient = inverse[dataIndex][selectedIndex];
                if (coefficient == 0) {
                    continue;
                }
                byte[] input = selected[selectedIndex];
                xorScaled(reconstructed, input, coefficient, shardSize);
            }
            shards[dataIndex] = reconstructed;
        }
    }

    static byte[] encodeShard(byte[][] dataShards, int shardIndex, int dataBlocks,
                              int parityBlocks) {
        return encodeShard(dataShards, shardIndex, dataBlocks, parityBlocks, null);
    }

    static byte[] encodeShard(byte[][] dataShards, int shardIndex, int dataBlocks,
                              int parityBlocks, long[] logicalSizes) {
        validateDataShards(dataShards);
        if (dataShards.length != dataBlocks) {
            throw new IllegalArgumentException(
                    "data shard count does not match dataBlocks: " + dataShards.length);
        }
        ErasureCodingConfig config = ErasureCodingConfig.of(dataBlocks, parityBlocks);
        if (shardIndex < 0 || shardIndex >= config.totalBlocks()) {
            throw new IllegalArgumentException("shard index is outside configured geometry: "
                    + shardIndex);
        }
        if (shardIndex < dataBlocks) {
            return Arrays.copyOf(dataShards[shardIndex], dataShards[shardIndex].length);
        }

        int shardSize = dataShards[0].length;
        byte[] encoded = new byte[shardSize];
        for (int dataIndex = 0; dataIndex < dataBlocks; dataIndex++) {
            int activeLen = (logicalSizes != null && dataIndex < logicalSizes.length)
                    ? (int) Math.max(0L, Math.min(shardSize, logicalSizes[dataIndex]))
                    : shardSize;
            if (activeLen <= 0) {
                continue;
            }
            int coefficient = generatorCoefficient(shardIndex, dataIndex, dataBlocks,
                    parityBlocks);
            xorScaled(encoded, dataShards[dataIndex], coefficient, activeLen);
        }
        return encoded;
    }

    private static int generatorCoefficient(int shardIndex, int dataIndex,
                                            int dataBlocks, int parityBlocks) {
        ErasureCodingConfig.of(dataBlocks, parityBlocks);
        return generator(dataBlocks, dataBlocks + parityBlocks)[shardIndex][dataIndex];
    }

    private static int[][] generator(int dataBlocks, int totalBlocks) {
        Geometry geometry = new Geometry(dataBlocks, totalBlocks - dataBlocks);
        return GENERATORS.computeIfAbsent(geometry,
                ignored -> buildGenerator(dataBlocks, totalBlocks));
    }

    private static int[][] buildGenerator(int dataBlocks, int totalBlocks) {
        ErasureCodingConfig config = ErasureCodingConfig.of(
                dataBlocks, totalBlocks - dataBlocks);
        if (config.fixedClusterGeometry()) {
            int[][] legacy = new int[totalBlocks][dataBlocks];
            for (int row = 0; row < dataBlocks; row++) legacy[row][row] = 1;
            for (int column = 0; column < dataBlocks; column++) {
                legacy[dataBlocks][column] = 1;
                legacy[dataBlocks + 1][column] = column + 1;
            }
            return legacy;
        }
        int[][] vandermonde = new int[totalBlocks][dataBlocks];
        for (int row = 0; row < totalBlocks; row++) {
            int x = row + 1;
            for (int column = 0; column < dataBlocks; column++) {
                vandermonde[row][column] = power(x, column);
            }
        }
        int[][] top = new int[dataBlocks][dataBlocks];
        for (int row = 0; row < dataBlocks; row++) {
            top[row] = Arrays.copyOf(vandermonde[row], dataBlocks);
        }
        int[][] topInverse = invert(top);
        int[][] systematic = new int[totalBlocks][dataBlocks];
        for (int row = 0; row < totalBlocks; row++) {
            for (int column = 0; column < dataBlocks; column++) {
                int coefficient = 0;
                for (int inner = 0; inner < dataBlocks; inner++) {
                    coefficient ^= multiply(vandermonde[row][inner],
                            topInverse[inner][column]);
                }
                systematic[row][column] = coefficient;
            }
        }
        return systematic;
    }

    private static int[][] invert(int[][] matrix) {
        int size = matrix.length;
        int[][] augmented = new int[size][size * 2];
        for (int row = 0; row < size; row++) {
            if (matrix[row].length != size) {
                throw new IllegalArgumentException("GF(256) matrix must be square");
            }
            System.arraycopy(matrix[row], 0, augmented[row], 0, size);
            augmented[row][size + row] = 1;
        }

        for (int column = 0; column < size; column++) {
            int pivot = column;
            while (pivot < size && augmented[pivot][column] == 0) {
                pivot++;
            }
            if (pivot == size) {
                throw new IllegalArgumentException("Selected EC survivor matrix is singular");
            }
            if (pivot != column) {
                int[] swap = augmented[pivot];
                augmented[pivot] = augmented[column];
                augmented[column] = swap;
            }

            int pivotInverse = inverse(augmented[column][column]);
            for (int index = 0; index < size * 2; index++) {
                augmented[column][index] = multiply(augmented[column][index], pivotInverse);
            }

            for (int row = 0; row < size; row++) {
                if (row == column) {
                    continue;
                }
                int factor = augmented[row][column];
                if (factor == 0) {
                    continue;
                }
                for (int index = 0; index < size * 2; index++) {
                    augmented[row][index] ^=
                            multiply(factor, augmented[column][index]);
                }
            }
        }

        int[][] inverse = new int[size][size];
        for (int row = 0; row < size; row++) {
            System.arraycopy(augmented[row], size, inverse[row], 0, size);
        }
        return inverse;
    }

    private static int inverse(int value) {
        if (value == 0) {
            throw new IllegalArgumentException("Zero has no GF(256) inverse");
        }
        return power(value, 254);
    }

    private static int power(int value, int exponent) {
        int result = 1;
        for (int i = 0; i < exponent; i++) {
            result = multiply(result, value);
        }
        return result;
    }

    /** O(1) L1-table multiplication modulo x^8+x^4+x^3+x^2+1 (0x11d). */
    private static int multiply(int left, int right) {
        return MUL_TABLE[left & 0xff][right & 0xff] & 0xff;
    }

    /** Reference polynomial multiplication used once at class initialization to build MUL_TABLE. */
    private static int polynomialMultiply(int left, int right) {
        int result = 0;
        int a = left;
        int b = right;
        while (b != 0) {
            if ((b & 1) != 0) {
                result ^= a;
            }
            boolean high = (a & 0x80) != 0;
            a = (a << 1) & 0xff;
            if (high) {
                a ^= 0x1d;
            }
            b >>>= 1;
        }
        return result;
    }

    private record Geometry(int dataBlocks, int parityBlocks) { }

    private static void validateDataShards(byte[][] dataShards) {
        if (dataShards == null || dataShards.length == 0 || dataShards[0] == null) {
            throw new IllegalArgumentException("dataShards must contain at least one shard");
        }
        int shardSize = dataShards[0].length;
        for (int index = 0; index < dataShards.length; index++) {
            if (dataShards[index] == null || dataShards[index].length != shardSize) {
                throw new IllegalArgumentException(
                        "data shard " + index + " has inconsistent size");
            }
        }
    }
}
