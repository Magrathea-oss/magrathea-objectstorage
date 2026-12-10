package com.example.magrathea.objectstore.domain.valueobject;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/** Immutable bucket-tag value set enforcing the S3 count and Unicode character limits. */
public record BucketTaggingConfiguration(Map<String, String> tags) {

    public static final int MAX_TAGS = 50;
    public static final int MAX_KEY_LENGTH = 128;
    public static final int MAX_VALUE_LENGTH = 256;

    public BucketTaggingConfiguration {
        Objects.requireNonNull(tags, "tags");
        if (tags.size() > MAX_TAGS) {
            throw new IllegalArgumentException("An S3 bucket may have at most " + MAX_TAGS + " tags");
        }
        var copy = new LinkedHashMap<String, String>();
        tags.forEach((key, value) -> {
            var checkedKey = Objects.requireNonNull(key, "tag key");
            var checkedValue = Objects.requireNonNull(value, "tag value");
            if (checkedKey.codePointCount(0, checkedKey.length()) > MAX_KEY_LENGTH) {
                throw new IllegalArgumentException(
                    "An S3 bucket tag key may have at most " + MAX_KEY_LENGTH + " Unicode characters");
            }
            if (checkedValue.codePointCount(0, checkedValue.length()) > MAX_VALUE_LENGTH) {
                throw new IllegalArgumentException(
                    "An S3 bucket tag value may have at most " + MAX_VALUE_LENGTH + " Unicode characters");
            }
            copy.put(checkedKey, checkedValue);
        });
        tags = Collections.unmodifiableMap(copy);
    }

    public static BucketTaggingConfiguration empty() {
        return new BucketTaggingConfiguration(Map.of());
    }
}
