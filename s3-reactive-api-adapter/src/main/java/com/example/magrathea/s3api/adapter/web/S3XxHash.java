package com.example.magrathea.s3api.adapter.web;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Base64;

/**
 * Pure-Java implementation of Cyan4973 {@code XXHASH64}, {@code XXH3_64bits} ({@code XXHASH3}),
 * and {@code XXH3_128bits} ({@code XXHASH128}) for S3 flexible object checksums.
 */
final class S3XxHash {

    private static final long PRIME64_1 = 0x9E3779B185EBCA87L;
    private static final long PRIME64_2 = 0xC2B2AE3D27D4EB4FL;
    private static final long PRIME64_3 = 0x165667B19E3779F9L;
    private static final long PRIME64_4 = 0x85EBCA77C2B2AE63L;
    private static final long PRIME64_5 = 0x27D4EB2F165667C5L;

    private static final long PRIME32_1 = 0x9E3779B1L;
    private static final long PRIME32_2 = 0x85EBCA77L;
    private static final long PRIME32_3 = 0xC2B2AE3DL;

    private static final long PRIME_MX1 = 0x165667919E3779F9L;
    private static final long PRIME_MX2 = 0x9FB21C651E98DF25L;

    private static final byte[] DEFAULT_SECRET = new byte[] {
        (byte) 0xb8, (byte) 0xfe, (byte) 0x6c, (byte) 0x39, (byte) 0x23, (byte) 0xa4, (byte) 0x4b, (byte) 0xbe,
        (byte) 0x7c, (byte) 0x01, (byte) 0x81, (byte) 0x2c, (byte) 0xf7, (byte) 0x21, (byte) 0xad, (byte) 0x1c,
        (byte) 0xde, (byte) 0xd4, (byte) 0x6d, (byte) 0xe9, (byte) 0x83, (byte) 0x90, (byte) 0x97, (byte) 0xdb,
        (byte) 0x72, (byte) 0x40, (byte) 0xa4, (byte) 0xa4, (byte) 0xb7, (byte) 0xb3, (byte) 0x67, (byte) 0x1f,
        (byte) 0xcb, (byte) 0x79, (byte) 0xe6, (byte) 0x4e, (byte) 0xcc, (byte) 0xc0, (byte) 0xe5, (byte) 0x78,
        (byte) 0x82, (byte) 0x5a, (byte) 0xd0, (byte) 0x7d, (byte) 0xcc, (byte) 0xff, (byte) 0x72, (byte) 0x21,
        (byte) 0xb8, (byte) 0x08, (byte) 0x46, (byte) 0x74, (byte) 0xf7, (byte) 0x43, (byte) 0x24, (byte) 0x8e,
        (byte) 0xe0, (byte) 0x35, (byte) 0x90, (byte) 0xe6, (byte) 0x81, (byte) 0x3a, (byte) 0x26, (byte) 0x4c,
        (byte) 0x3c, (byte) 0x28, (byte) 0x52, (byte) 0xbb, (byte) 0x91, (byte) 0xc3, (byte) 0x00, (byte) 0xcb,
        (byte) 0x88, (byte) 0xd0, (byte) 0x65, (byte) 0x8b, (byte) 0x1b, (byte) 0x53, (byte) 0x2e, (byte) 0xa3,
        (byte) 0x71, (byte) 0x64, (byte) 0x48, (byte) 0x97, (byte) 0xa2, (byte) 0x0d, (byte) 0xf9, (byte) 0x4e,
        (byte) 0x38, (byte) 0x19, (byte) 0xef, (byte) 0x46, (byte) 0xa9, (byte) 0xde, (byte) 0xac, (byte) 0xd8,
        (byte) 0xa8, (byte) 0xfa, (byte) 0x76, (byte) 0x3f, (byte) 0xe3, (byte) 0x9c, (byte) 0x34, (byte) 0x3f,
        (byte) 0xf9, (byte) 0xdc, (byte) 0xbb, (byte) 0xc7, (byte) 0xc7, (byte) 0x0b, (byte) 0x4f, (byte) 0x1d,
        (byte) 0x8a, (byte) 0x51, (byte) 0xe0, (byte) 0x4b, (byte) 0xcd, (byte) 0xb4, (byte) 0x59, (byte) 0x31,
        (byte) 0xc8, (byte) 0x9f, (byte) 0x7e, (byte) 0xc9, (byte) 0xd9, (byte) 0x78, (byte) 0x73, (byte) 0x64,
        (byte) 0xea, (byte) 0xc5, (byte) 0xac, (byte) 0x83, (byte) 0x34, (byte) 0xd3, (byte) 0xeb, (byte) 0xc3,
        (byte) 0xc5, (byte) 0x81, (byte) 0xa0, (byte) 0xff, (byte) 0xfa, (byte) 0x13, (byte) 0x63, (byte) 0xeb,
        (byte) 0x17, (byte) 0x0d, (byte) 0xdd, (byte) 0x51, (byte) 0xb7, (byte) 0xf0, (byte) 0xda, (byte) 0x49,
        (byte) 0xd3, (byte) 0x16, (byte) 0x55, (byte) 0x26, (byte) 0x29, (byte) 0xd4, (byte) 0x68, (byte) 0x9e,
        (byte) 0x2b, (byte) 0x16, (byte) 0xbe, (byte) 0x58, (byte) 0x7d, (byte) 0x47, (byte) 0xa1, (byte) 0xfc,
        (byte) 0x8f, (byte) 0xf8, (byte) 0xb8, (byte) 0xd1, (byte) 0x7a, (byte) 0xd0, (byte) 0x31, (byte) 0xce,
        (byte) 0x45, (byte) 0xcb, (byte) 0x3a, (byte) 0x8f, (byte) 0x95, (byte) 0x16, (byte) 0x04, (byte) 0x28,
        (byte) 0xaf, (byte) 0xd7, (byte) 0xfb, (byte) 0xca, (byte) 0xbb, (byte) 0x4b, (byte) 0x40, (byte) 0x7e
    };

    private S3XxHash() {
    }

    static String base64ForAlgorithm(String algorithm, byte[] data) {
        if (algorithm == null) return null;
        return switch (algorithm.toUpperCase(java.util.Locale.ROOT)) {
            case "XXHASH64" -> Base64.getEncoder().encodeToString(longToBigEndian(xxHash64(data, 0L)));
            case "XXHASH3" -> Base64.getEncoder().encodeToString(longToBigEndian(xxh3_64bits(data)));
            case "XXHASH128" -> {
                long[] hl = xxh3_128bits(data);
                byte[] out = new byte[16];
                ByteBuffer.wrap(out).order(ByteOrder.BIG_ENDIAN).putLong(hl[0]).putLong(hl[1]);
                yield Base64.getEncoder().encodeToString(out);
            }
            default -> null;
        };
    }

    static boolean isSupported(String algorithm) {
        if (algorithm == null) return false;
        return switch (algorithm.toUpperCase(java.util.Locale.ROOT)) {
            case "XXHASH64", "XXHASH3", "XXHASH128" -> true;
            default -> false;
        };
    }

    static long xxHash64(byte[] data, long seed) {
        int len = data.length;
        int off = 0;
        long h64;
        if (len >= 32) {
            long v1 = seed + PRIME64_1 + PRIME64_2;
            long v2 = seed + PRIME64_2;
            long v3 = seed;
            long v4 = seed - PRIME64_1;
            int limit = len - 32;
            while (off <= limit) {
                v1 = round64(v1, readLE64(data, off)); off += 8;
                v2 = round64(v2, readLE64(data, off)); off += 8;
                v3 = round64(v3, readLE64(data, off)); off += 8;
                v4 = round64(v4, readLE64(data, off)); off += 8;
            }
            h64 = Long.rotateLeft(v1, 1) + Long.rotateLeft(v2, 7)
                + Long.rotateLeft(v3, 12) + Long.rotateLeft(v4, 18);
            h64 = mergeRound64(h64, v1);
            h64 = mergeRound64(h64, v2);
            h64 = mergeRound64(h64, v3);
            h64 = mergeRound64(h64, v4);
        } else {
            h64 = seed + PRIME64_5;
        }
        h64 += len;
        while (off + 8 <= len) {
            long k1 = round64(0L, readLE64(data, off));
            h64 ^= k1;
            h64 = Long.rotateLeft(h64, 27) * PRIME64_1 + PRIME64_4;
            off += 8;
        }
        if (off + 4 <= len) {
            h64 ^= (readLE32(data, off) & 0xFFFFFFFFL) * PRIME64_1;
            h64 = Long.rotateLeft(h64, 23) * PRIME64_2 + PRIME64_3;
            off += 4;
        }
        while (off < len) {
            h64 ^= (data[off++] & 0xFFL) * PRIME64_5;
            h64 = Long.rotateLeft(h64, 11) * PRIME64_1;
        }
        h64 ^= h64 >>> 33;
        h64 *= PRIME64_2;
        h64 ^= h64 >>> 29;
        h64 *= PRIME64_3;
        h64 ^= h64 >>> 32;
        return h64;
    }

    private static long round64(long acc, long input) {
        acc += input * PRIME64_2;
        acc = Long.rotateLeft(acc, 31);
        acc *= PRIME64_1;
        return acc;
    }

    private static long mergeRound64(long acc, long val) {
        val = round64(0L, val);
        acc ^= val;
        acc = acc * PRIME64_1 + PRIME64_4;
        return acc;
    }

    // ── XXH3 64-bit & 128-bit (seed = 0, default secret) ──

    static long xxh3_64bits(byte[] input) {
        int len = input.length;
        if (len <= 16) return xxh3_len0to16_64b(input, len);
        if (len <= 128) return xxh3_len17to128_64b(input, len);
        if (len <= 240) return xxh3_len129to240_64b(input, len);
        return xxh3_hashLong_64b(input, len);
    }

    static long[] xxh3_128bits(byte[] input) {
        int len = input.length;
        if (len <= 16) return xxh3_len0to16_128b(input, len);
        if (len <= 128) return xxh3_len17to128_128b(input, len);
        if (len <= 240) return xxh3_len129to240_128b(input, len);
        return xxh3_hashLong_128b(input, len);
    }

    private static long xxh3_len0to16_64b(byte[] input, int len) {
        if (len > 8) {
            long bitflip = (readLE64(DEFAULT_SECRET, 24) ^ readLE64(DEFAULT_SECRET, 32));
            long inputLo = readLE64(input, 0) ^ bitflip;
            long inputHi = readLE64(input, len - 8) ^ bitflip;
            long acc = len + Long.reverseBytes(inputLo) + inputHi + mul128Fold64(inputLo, inputHi);
            return xxh3Avalanche(acc);
        }
        if (len >= 4) {
            long input1 = readLE32(input, 0) & 0xFFFFFFFFL;
            long input2 = readLE32(input, len - 4) & 0xFFFFFFFFL;
            long bitflip = readLE64(DEFAULT_SECRET, 8) ^ readLE64(DEFAULT_SECRET, 16);
            long keyed = (input2 + (input1 << 32)) ^ bitflip;
            return xxh3Rrmxmx(keyed, len);
        }
        if (len > 0) {
            int c1 = input[0] & 0xFF;
            int c2 = input[len >>> 1] & 0xFF;
            int c3 = input[len - 1] & 0xFF;
            int combined = (c1 << 16) | (c2 << 24) | c3 | (len << 8);
            long bitflip = (readLE32(DEFAULT_SECRET, 0) ^ readLE32(DEFAULT_SECRET, 4)) & 0xFFFFFFFFL;
            return xxh64Avalanche((combined & 0xFFFFFFFFL) ^ bitflip);
        }
        return xxh64Avalanche(readLE64(DEFAULT_SECRET, 56) ^ readLE64(DEFAULT_SECRET, 64));
    }

    private static long xxh3_len17to128_64b(byte[] input, int len) {
        long acc = len * PRIME64_1;
        if (len > 32) {
            if (len > 64) {
                if (len > 96) {
                    acc += mix16B(input, 48, 96);
                    acc += mix16B(input, len - 64, 112);
                }
                acc += mix16B(input, 32, 64);
                acc += mix16B(input, len - 48, 80);
            }
            acc += mix16B(input, 16, 32);
            acc += mix16B(input, len - 32, 48);
        }
        acc += mix16B(input, 0, 0);
        acc += mix16B(input, len - 16, 16);
        return xxh3Avalanche(acc);
    }

    private static long xxh3_len129to240_64b(byte[] input, int len) {
        long acc = len * PRIME64_1;
        int nbRounds = len / 16;
        for (int i = 0; i < 8; i++) {
            acc += mix16B(input, 16 * i, 16 * i);
        }
        acc = xxh3Avalanche(acc);
        for (int i = 8; i < nbRounds; i++) {
            acc += mix16B(input, 16 * i, 16 * (i - 8) + 3);
        }
        acc += mix16B(input, len - 16, 136 - 17);
        return xxh3Avalanche(acc);
    }

    private static long xxh3_hashLong_64b(byte[] input, int len) {
        long[] acc = initAcc();
        hashLongLoop(acc, input, len);
        return mergeAccs(acc, 11, len * PRIME64_1);
    }

    private static long[] xxh3_len0to16_128b(byte[] input, int len) {
        if (len > 8) {
            long bitflipl = readLE64(DEFAULT_SECRET, 32) ^ readLE64(DEFAULT_SECRET, 40);
            long bitfliph = readLE64(DEFAULT_SECRET, 48) ^ readLE64(DEFAULT_SECRET, 56);
            long inputLo = readLE64(input, 0);
            long inputHi = readLE64(input, len - 8);
            long[] m128 = mul64To128(inputLo ^ inputHi ^ bitflipl, PRIME64_1);
            m128[1] += (long) (len - 1) << 54;
            inputHi ^= bitfliph;
            m128[0] += inputHi + ((inputHi & 0xFFFFFFFFL) * (PRIME32_2 - 1));
            m128[1] ^= Long.reverseBytes(m128[0]);
            long[] h128 = mul64To128(m128[1], PRIME64_2);
            h128[0] += m128[0] * PRIME64_2;
            return new long[] { xxh3Avalanche(h128[0]), xxh3Avalanche(h128[1]) };
        }
        if (len >= 4) {
            long inputLo = readLE32(input, 0) & 0xFFFFFFFFL;
            long inputHi = readLE32(input, len - 4) & 0xFFFFFFFFL;
            long input64 = inputLo + (inputHi << 32);
            long bitflip = readLE64(DEFAULT_SECRET, 16) ^ readLE64(DEFAULT_SECRET, 24);
            long keyed = input64 ^ bitflip;
            long[] m128 = mul64To128(keyed, PRIME64_1 + ((long) len << 2));
            m128[0] += m128[1] << 1;
            m128[1] ^= m128[0] >>> 3;
            m128[1] ^= m128[1] >>> 35;
            m128[1] *= PRIME_MX2;
            m128[1] ^= m128[1] >>> 28;
            m128[0] = xxh3Avalanche(m128[0]);
            return new long[] { m128[0], m128[1] };
        }
        if (len > 0) {
            int c1 = input[0] & 0xFF;
            int c2 = input[len >>> 1] & 0xFF;
            int c3 = input[len - 1] & 0xFF;
            int combinedl = (c1 << 16) | (c2 << 24) | c3 | (len << 8);
            int combinedh = Integer.rotateLeft(Integer.reverseBytes(combinedl), 13);
            long bitflipl = (readLE32(DEFAULT_SECRET, 0) ^ readLE32(DEFAULT_SECRET, 4)) & 0xFFFFFFFFL;
            long bitfliph = (readLE32(DEFAULT_SECRET, 8) ^ readLE32(DEFAULT_SECRET, 12)) & 0xFFFFFFFFL;
            long low = xxh64Avalanche((combinedl & 0xFFFFFFFFL) ^ bitflipl);
            long high = xxh64Avalanche((combinedh & 0xFFFFFFFFL) ^ bitfliph);
            return new long[] { high, low };
        }
        long low = xxh64Avalanche(readLE64(DEFAULT_SECRET, 64) ^ readLE64(DEFAULT_SECRET, 72));
        long high = xxh64Avalanche(readLE64(DEFAULT_SECRET, 80) ^ readLE64(DEFAULT_SECRET, 88));
        return new long[] { high, low };
    }

    private static long[] xxh3_len17to128_128b(byte[] input, int len) {
        long[] acc = new long[] { 0L, len * PRIME64_1 };
        if (len > 32) {
            if (len > 64) {
                if (len > 96) {
                    mix32B(acc, input, 48, len - 64, 96);
                }
                mix32B(acc, input, 32, len - 48, 64);
            }
            mix32B(acc, input, 16, len - 32, 32);
        }
        mix32B(acc, input, 0, len - 16, 0);
        long low = xxh3Avalanche(acc[1] + acc[0]);
        long high = -xxh3Avalanche(acc[1] * PRIME64_1 + acc[0] * PRIME64_4 + (len * PRIME64_2));
        return new long[] { high, low };
    }

    private static long[] xxh3_len129to240_128b(byte[] input, int len) {
        long[] acc = new long[] { 0L, len * PRIME64_1 };
        int nbRounds = len / 32;
        for (int i = 0; i < 4; i++) {
            mix32B(acc, input, 32 * i, 32 * i + 16, 32 * i);
        }
        acc[1] = xxh3Avalanche(acc[1]);
        acc[0] = xxh3Avalanche(acc[0]);
        for (int i = 4; i < nbRounds; i++) {
            mix32B(acc, input, 32 * i, 32 * i + 16, 3 + 32 * (i - 4));
        }
        mix32B(acc, input, len - 16, len - 32, 136 - 32 - 3);
        long low = xxh3Avalanche(acc[1] + acc[0]);
        long high = -xxh3Avalanche(acc[1] * PRIME64_1 + acc[0] * PRIME64_4 + (len * PRIME64_2));
        return new long[] { high, low };
    }

    private static long[] xxh3_hashLong_128b(byte[] input, int len) {
        long[] acc = initAcc();
        hashLongLoop(acc, input, len);
        long low = mergeAccs(acc, 11, len * PRIME64_1);
        long high = mergeAccs(acc, DEFAULT_SECRET.length - 64 - 11, ~(len * PRIME64_2));
        return new long[] { high, low };
    }

    private static long[] initAcc() {
        return new long[] {
            PRIME32_3, PRIME64_1, PRIME64_2, PRIME64_3,
            PRIME64_4, PRIME32_2, PRIME64_5, PRIME32_1
        };
    }

    private static void hashLongLoop(long[] acc, byte[] input, int len) {
        int nbStripesPerBlock = (DEFAULT_SECRET.length - 64) / 8; // 16
        int blockLen = 64 * nbStripesPerBlock; // 1024
        int nbBlocks = (len - 1) / blockLen;
        for (int n = 0; n < nbBlocks; n++) {
            for (int s = 0; s < nbStripesPerBlock; s++) {
                accumulate512(acc, input, n * blockLen + s * 64, s * 8);
            }
            scrambleAcc(acc, DEFAULT_SECRET.length - 64);
        }
        int nbStripes = ((len - 1) - (blockLen * nbBlocks)) / 64;
        for (int s = 0; s < nbStripes; s++) {
            accumulate512(acc, input, nbBlocks * blockLen + s * 64, s * 8);
        }
        accumulate512(acc, input, len - 64, DEFAULT_SECRET.length - 64 - 7);
    }

    private static void accumulate512(long[] acc, byte[] input, int inOff, int secOff) {
        for (int i = 0; i < 8; i++) {
            long dataVal = readLE64(input, inOff + i * 8);
            long dataKey = dataVal ^ readLE64(DEFAULT_SECRET, secOff + i * 8);
            acc[i ^ 1] += dataVal;
            acc[i] += (dataKey & 0xFFFFFFFFL) * (dataKey >>> 32);
        }
    }

    private static void scrambleAcc(long[] acc, int secOff) {
        for (int i = 0; i < 8; i++) {
            acc[i] ^= acc[i] >>> 47;
            acc[i] ^= readLE64(DEFAULT_SECRET, secOff + i * 8);
            acc[i] *= PRIME32_1;
        }
    }

    private static long mergeAccs(long[] acc, int secOff, long start) {
        long res = start;
        for (int i = 0; i < 4; i++) {
            res += mul128Fold64(
                acc[2 * i] ^ readLE64(DEFAULT_SECRET, secOff + i * 16),
                acc[2 * i + 1] ^ readLE64(DEFAULT_SECRET, secOff + i * 16 + 8));
        }
        return xxh3Avalanche(res);
    }

    private static long mix16B(byte[] input, int inOff, int secOff) {
        long lo = readLE64(input, inOff);
        long hi = readLE64(input, inOff + 8);
        return mul128Fold64(lo ^ readLE64(DEFAULT_SECRET, secOff), hi ^ readLE64(DEFAULT_SECRET, secOff + 8));
    }

    private static void mix32B(long[] acc, byte[] input, int off1, int off2, int secOff) {
        acc[1] += mix16B(input, off1, secOff);
        acc[1] ^= readLE64(input, off2) + readLE64(input, off2 + 8);
        acc[0] += mix16B(input, off2, secOff + 16);
        acc[0] ^= readLE64(input, off1) + readLE64(input, off1 + 8);
    }

    private static long xxh3Avalanche(long h64) {
        h64 ^= h64 >>> 37;
        h64 *= PRIME_MX1;
        h64 ^= h64 >>> 32;
        return h64;
    }

    private static long xxh64Avalanche(long h64) {
        h64 ^= h64 >>> 33;
        h64 *= PRIME64_2;
        h64 ^= h64 >>> 29;
        h64 *= PRIME64_3;
        h64 ^= h64 >>> 32;
        return h64;
    }

    private static long xxh3Rrmxmx(long h64, long len) {
        h64 ^= Long.rotateLeft(h64, 49) ^ Long.rotateLeft(h64, 24);
        h64 *= PRIME_MX2;
        h64 ^= (h64 >>> 35) + len;
        h64 *= PRIME_MX2;
        return h64 ^ (h64 >>> 28);
    }

    private static long mul128Fold64(long lhs, long rhs) {
        long lo = lhs * rhs;
        long hi = Math.unsignedMultiplyHigh(lhs, rhs);
        return lo ^ hi;
    }

    /** Returns {@code [high64, low64]}. */
    private static long[] mul64To128(long lhs, long rhs) {
        return new long[] { Math.unsignedMultiplyHigh(lhs, rhs), lhs * rhs };
    }

    private static long readLE64(byte[] b, int off) {
        return ((b[off] & 0xFFL))
            | ((b[off + 1] & 0xFFL) << 8)
            | ((b[off + 2] & 0xFFL) << 16)
            | ((b[off + 3] & 0xFFL) << 24)
            | ((b[off + 4] & 0xFFL) << 32)
            | ((b[off + 5] & 0xFFL) << 40)
            | ((b[off + 6] & 0xFFL) << 48)
            | ((b[off + 7] & 0xFFL) << 56);
    }

    private static int readLE32(byte[] b, int off) {
        return (b[off] & 0xFF)
            | ((b[off + 1] & 0xFF) << 8)
            | ((b[off + 2] & 0xFF) << 16)
            | ((b[off + 3] & 0xFF) << 24);
    }

    private static byte[] longToBigEndian(long value) {
        byte[] out = new byte[8];
        ByteBuffer.wrap(out).order(ByteOrder.BIG_ENDIAN).putLong(value);
        return out;
    }
}
