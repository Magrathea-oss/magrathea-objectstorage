package com.example.magrathea.objectstore.domain.valueobject;

import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * AbacConfiguration — attribute-based access control rules for a bucket.
 * <p>
 * Each rule grants an {@code action} to a {@code principal} on a {@code resource},
 * optionally gated by tag-based {@link Condition}s. This mirrors the shape exposed by
 * the S3-compatible bucket ABAC configuration API so that the aggregate can persist and
 * return exactly what the API accepts.
 * </p>
 * Pure domain — NO framework dependencies.
 */
public record AbacConfiguration(
    List<AbacRule> rules
) {

    public AbacConfiguration {
        Objects.requireNonNull(rules);
        rules = List.copyOf(rules);
    }

    public static AbacConfiguration of(List<AbacRule> rules) {
        return new AbacConfiguration(rules);
    }

    public static AbacConfiguration empty() {
        return new AbacConfiguration(List.of());
    }

    public List<AbacRule> rules() {
        return Collections.unmodifiableList(rules);
    }

    /**
     * An individual ABAC rule: grant {@code action} to {@code principal} on
     * {@code resource}, gated by optional tag conditions.
     */
    public record AbacRule(
        String id,
        String principal,
        String resource,
        String action,
        List<Condition> conditions
    ) {

        public AbacRule {
            Objects.requireNonNull(action);
            conditions = conditions == null ? List.of() : List.copyOf(conditions);
        }

        public static AbacRule of(String id, String principal, String resource, String action,
                                  List<Condition> conditions) {
            return new AbacRule(id, principal, resource, action, conditions);
        }

        public List<Condition> conditions() {
            return Collections.unmodifiableList(conditions);
        }
    }

    /** A tag-based condition: {@code tag} must equal {@code value}. */
    public record Condition(String tag, String value) {
        public static Condition of(String tag, String value) {
            return new Condition(tag, value);
        }
    }

    /**
     * Evaluates whether any configured ABAC rule grants {@code action} to {@code principal}
     * (or {@code principalArn}) on {@code (bucketName, objectKey)} given {@code effectiveTags}.
     */
    public boolean grantsAccess(String principal,
                                String principalArn,
                                String action,
                                String bucketName,
                                String objectKey,
                                java.util.Map<String, String> effectiveTags) {
        if (rules == null || rules.isEmpty() || action == null || action.isBlank()) {
            return false;
        }
        java.util.Map<String, String> tags = effectiveTags == null ? java.util.Map.of() : effectiveTags;
        for (AbacRule rule : rules) {
            if (principalMatches(rule.principal(), principal, principalArn)
                    && actionMatches(rule.action(), action)
                    && resourceMatches(rule.resource(), bucketName, objectKey)
                    && conditionsMatch(rule.conditions(), tags)) {
                return true;
            }
        }
        return false;
    }

    private static boolean principalMatches(String pattern, String principal, String principalArn) {
        if (pattern == null || pattern.isBlank() || "*".equals(pattern.trim())) {
            return true;
        }
        String p = pattern.trim();
        if (principal != null && wildcardEquals(p, principal)) {
            return true;
        }
        return principalArn != null && wildcardEquals(p, principalArn);
    }

    private static boolean actionMatches(String pattern, String action) {
        if (pattern == null || pattern.isBlank()) {
            return false;
        }
        String p = pattern.trim();
        if ("*".equals(p) || "s3:*".equalsIgnoreCase(p)) {
            return true;
        }
        return wildcardEqualsIgnoreCase(p, action);
    }

    private static boolean resourceMatches(String pattern, String bucketName, String objectKey) {
        if (pattern == null || pattern.isBlank() || "*".equals(pattern.trim()) || "/*".equals(pattern.trim())) {
            return true;
        }
        String p = pattern.trim();
        String b = bucketName == null ? "" : bucketName;
        String k = objectKey == null ? "" : objectKey;
        if (p.startsWith("arn:aws:s3:::")) {
            String target = k.isEmpty() ? ("arn:aws:s3:::" + b) : ("arn:aws:s3:::" + b + "/" + k);
            return wildcardEquals(p, target) || (k.isEmpty() && wildcardEquals(p, "arn:aws:s3:::" + b + "/"));
        }
        String normalizedKey = "/" + k;
        return wildcardEquals(p, normalizedKey) || wildcardEquals(p, k) || wildcardEquals(p, b + "/" + k);
    }

    private static boolean conditionsMatch(List<Condition> conditions, java.util.Map<String, String> tags) {
        if (conditions == null || conditions.isEmpty()) {
            return true;
        }
        for (Condition cond : conditions) {
            if (cond == null || cond.tag() == null || cond.tag().isBlank()) {
                continue;
            }
            String rawKey = cond.tag().trim();
            String shortKey = stripTagPrefix(rawKey);
            String actual = tags.get(rawKey);
            if (actual == null) {
                actual = tags.get(shortKey);
            }
            if (actual == null) {
                for (var entry : tags.entrySet()) {
                    if (entry.getKey() != null && stripTagPrefix(entry.getKey()).equalsIgnoreCase(shortKey)) {
                        actual = entry.getValue();
                        break;
                    }
                }
            }
            if (actual == null || (cond.value() != null && !wildcardEquals(cond.value(), actual))) {
                return false;
            }
        }
        return true;
    }

    private static String stripTagPrefix(String key) {
        int slash = key.indexOf('/');
        return slash >= 0 && (key.regionMatches(true, 0, "aws:ResourceTag/", 0, 16)
                || key.regionMatches(true, 0, "s3:ExistingObjectTag/", 0, 21)
                || key.regionMatches(true, 0, "s3:RequestObjectTag/", 0, 20)
                || key.regionMatches(true, 0, "aws:RequestTag/", 0, 15))
            ? key.substring(slash + 1)
            : key;
    }

    private static boolean wildcardEquals(String pattern, String value) {
        if ("*".equals(pattern)) {
            return true;
        }
        if (!pattern.contains("*")) {
            return pattern.equals(value);
        }
        String[] parts = pattern.split("\\*", -1);
        int pos = 0;
        for (int i = 0; i < parts.length; i++) {
            String part = parts[i];
            if (i == 0) {
                if (!value.startsWith(part)) {
                    return false;
                }
                pos = part.length();
            } else if (i == parts.length - 1) {
                return value.length() >= pos + part.length() && value.endsWith(part);
            } else {
                int idx = value.indexOf(part, pos);
                if (idx < 0) {
                    return false;
                }
                pos = idx + part.length();
            }
        }
        return true;
    }

    private static boolean wildcardEqualsIgnoreCase(String pattern, String value) {
        return wildcardEquals(
            pattern.toLowerCase(java.util.Locale.ROOT),
            value.toLowerCase(java.util.Locale.ROOT));
    }
}
