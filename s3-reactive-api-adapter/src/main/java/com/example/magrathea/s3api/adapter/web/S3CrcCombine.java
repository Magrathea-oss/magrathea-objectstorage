package com.example.magrathea.s3api.adapter.web;

/**
 * Pure-Java GF(2) reflected CRC combining utilities for AWS S3 {@code FULL_OBJECT}
 * multipart checksums ({@code CRC32}, {@code CRC32C}, {@code CRC64NVME}).
 */
final class S3CrcCombine {

    private static final int CRC32_POLY = 0xEDB88320;
    private static final int CRC32C_POLY = 0x82F63B78;
    private static final long CRC64NVME_POLY = 0x9A6C9329AC4BC9B5L;

    private static final long[] CRC64NVME_TABLE = new long[256];

    static {
        for (int i = 0; i < 256; i++) {
            long crc = i;
            for (int j = 0; j < 8; j++) {
                crc = (crc & 1L) != 0 ? ((crc >>> 1) ^ CRC64NVME_POLY) : (crc >>> 1);
            }
            CRC64NVME_TABLE[i] = crc;
        }
    }

    private S3CrcCombine() {
    }

    static long crc64Nvme(byte[] data) {
        long crc = ~0L;
        for (byte b : data) {
            crc = CRC64NVME_TABLE[(int) ((crc ^ b) & 0xFFL)] ^ (crc >>> 8);
        }
        return ~crc;
    }

    static int crc32Combine(int crc1, int crc2, long len2) {
        return crc32CombinePoly(crc1, crc2, len2, CRC32_POLY);
    }

    static int crc32cCombine(int crc1, int crc2, long len2) {
        return crc32CombinePoly(crc1, crc2, len2, CRC32C_POLY);
    }

    static long crc64NvmeCombine(long crc1, long crc2, long len2) {
        if (len2 <= 0) {
            return crc1;
        }
        long[] odd = new long[64];
        long[] even = new long[64];
        odd[0] = CRC64NVME_POLY;
        long row = 1L;
        for (int n = 1; n < 64; n++) {
            odd[n] = row;
            row <<= 1;
        }
        gf2MatrixSquare64(even, odd);
        gf2MatrixSquare64(odd, even);
        long c1 = crc1;
        long rem = len2;
        do {
            gf2MatrixSquare64(even, odd);
            if ((rem & 1L) != 0) {
                c1 = gf2MatrixTimes64(even, c1);
            }
            rem >>>= 1;
            if (rem == 0) {
                break;
            }
            gf2MatrixSquare64(odd, even);
            if ((rem & 1L) != 0) {
                c1 = gf2MatrixTimes64(odd, c1);
            }
            rem >>>= 1;
        } while (rem != 0);
        return c1 ^ crc2;
    }

    private static int crc32CombinePoly(int crc1, int crc2, long len2, int poly) {
        if (len2 <= 0) {
            return crc1;
        }
        int[] odd = new int[32];
        int[] even = new int[32];
        odd[0] = poly;
        int row = 1;
        for (int n = 1; n < 32; n++) {
            odd[n] = row;
            row <<= 1;
        }
        gf2MatrixSquare32(even, odd);
        gf2MatrixSquare32(odd, even);
        int c1 = crc1;
        long rem = len2;
        do {
            gf2MatrixSquare32(even, odd);
            if ((rem & 1L) != 0) {
                c1 = gf2MatrixTimes32(even, c1);
            }
            rem >>>= 1;
            if (rem == 0) {
                break;
            }
            gf2MatrixSquare32(odd, even);
            if ((rem & 1L) != 0) {
                c1 = gf2MatrixTimes32(odd, c1);
            }
            rem >>>= 1;
        } while (rem != 0);
        return c1 ^ crc2;
    }

    private static int gf2MatrixTimes32(int[] mat, int vec) {
        int sum = 0;
        int idx = 0;
        int v = vec;
        while (v != 0) {
            if ((v & 1) != 0) {
                sum ^= mat[idx];
            }
            v >>>= 1;
            idx++;
        }
        return sum;
    }

    private static void gf2MatrixSquare32(int[] square, int[] mat) {
        for (int n = 0; n < 32; n++) {
            square[n] = gf2MatrixTimes32(mat, mat[n]);
        }
    }

    private static long gf2MatrixTimes64(long[] mat, long vec) {
        long sum = 0L;
        int idx = 0;
        long v = vec;
        while (v != 0L) {
            if ((v & 1L) != 0L) {
                sum ^= mat[idx];
            }
            v >>>= 1;
            idx++;
        }
        return sum;
    }

    private static void gf2MatrixSquare64(long[] square, long[] mat) {
        for (int n = 0; n < 64; n++) {
            square[n] = gf2MatrixTimes64(mat, mat[n]);
        }
    }
}
