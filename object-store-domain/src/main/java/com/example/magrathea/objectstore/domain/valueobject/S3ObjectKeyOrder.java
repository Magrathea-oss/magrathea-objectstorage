package com.example.magrathea.objectstore.domain.valueobject;

import java.nio.charset.StandardCharsets;
import java.util.Comparator;

/** S3 key ordering by unsigned UTF-8 bytes, used by listing indexes and responses. */
public final class S3ObjectKeyOrder {
    public static final Comparator<String> UTF8 = S3ObjectKeyOrder::compare;

    private S3ObjectKeyOrder() {
    }

    /** Returns the least UTF-8-ordered string above every key beginning with {@code prefix}. */
    public static String prefixSuccessor(String prefix) {
        int[] codePoints = prefix.codePoints().toArray();
        for (int index = codePoints.length - 1; index >= 0; index--) {
            int current = codePoints[index];
            if (current == Character.MAX_CODE_POINT) {
                continue;
            }
            int next = current + 1;
            if (next >= Character.MIN_SURROGATE && next <= Character.MAX_SURROGATE) {
                next = Character.MAX_SURROGATE + 1;
            }
            return new String(codePoints, 0, index) + new String(Character.toChars(next));
        }
        return null;
    }

    public static int compare(String left, String right) {
        byte[] leftBytes = left.getBytes(StandardCharsets.UTF_8);
        byte[] rightBytes = right.getBytes(StandardCharsets.UTF_8);
        int commonLength = Math.min(leftBytes.length, rightBytes.length);
        for (int index = 0; index < commonLength; index++) {
            int difference = Byte.toUnsignedInt(leftBytes[index])
                    - Byte.toUnsignedInt(rightBytes[index]);
            if (difference != 0) {
                return difference;
            }
        }
        return Integer.compare(leftBytes.length, rightBytes.length);
    }
}
