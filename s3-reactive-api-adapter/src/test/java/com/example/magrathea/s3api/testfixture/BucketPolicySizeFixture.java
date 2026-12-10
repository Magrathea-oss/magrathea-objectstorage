package com.example.magrathea.s3api.testfixture;

import java.nio.charset.StandardCharsets;

/** Constructs reviewable policy documents at an exact UTF-8 byte boundary. */
public final class BucketPolicySizeFixture {
    private BucketPolicySizeFixture() {
    }

    public static String paddedPrivatePolicy(String bucket, int byteLength) {
        return paddedPrivatePolicy(bucket, "/*", byteLength);
    }

    public static String paddedUnicodePrivatePolicy(String bucket, int byteLength) {
        return paddedPrivatePolicy(bucket, "/reports/café-東京/*", byteLength);
    }

    private static String paddedPrivatePolicy(String bucket, String resourceSuffix, int byteLength) {
        String policy = "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\","
            + "\"Principal\":{\"AWS\":\"arn:aws:iam::123456789012:root\"},"
            + "\"Action\":\"s3:GetObject\",\"Resource\":\"arn:aws:s3:::" + bucket + resourceSuffix + "\"}]}";
        int padding = byteLength - policy.getBytes(StandardCharsets.UTF_8).length;
        if (padding < 0) {
            throw new IllegalArgumentException("Requested policy size is smaller than its JSON document");
        }
        return policy + " ".repeat(padding);
    }
}
