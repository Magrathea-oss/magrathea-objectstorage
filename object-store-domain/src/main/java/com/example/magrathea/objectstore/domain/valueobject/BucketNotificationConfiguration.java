package com.example.magrathea.objectstore.domain.valueobject;

import java.util.List;
import java.util.Objects;

/**
 * AWS S3 bucket notification configuration — value object.
 * Pure domain — NO framework dependencies.
 */
public record BucketNotificationConfiguration(
    String bucketName,
    List<NotificationEvent> events
) {
    public BucketNotificationConfiguration {
        Objects.requireNonNull(bucketName);
        if (events != null) {
            events = List.copyOf(events);
        }
    }

    public record NotificationEvent(
        String event,
        String topicArn,
        String queueArn,
        String lambdaArn,
        List<String> filterRules
    ) {
        public NotificationEvent {
            Objects.requireNonNull(event);
        }
    }

    public boolean hasNotification() {
        return events != null && !events.isEmpty();
    }

    /**
     * Returns all configured notification rules matching the given S3 event name
     * (e.g. {@code s3:ObjectCreated:Put}) and object key against optional prefix/suffix filter rules.
     */
    public List<NotificationEvent> matchingEvents(String s3EventName, String objectKey) {
        if (!hasNotification() || s3EventName == null || s3EventName.isBlank()) {
            return List.of();
        }
        String key = objectKey == null ? "" : objectKey;
        return events.stream()
            .filter(ev -> eventPatternMatches(ev.event(), s3EventName) && keyFilterMatches(ev.filterRules(), key))
            .toList();
    }

    private static boolean eventPatternMatches(String pattern, String actualEvent) {
        if (pattern == null || pattern.isBlank()) {
            return false;
        }
        String p = pattern.trim();
        String a = actualEvent.trim();
        if ("*".equals(p) || "s3:*".equalsIgnoreCase(p) || p.equalsIgnoreCase(a)) {
            return true;
        }
        if (!p.toLowerCase(java.util.Locale.ROOT).startsWith("s3:")
                && a.toLowerCase(java.util.Locale.ROOT).startsWith("s3:")) {
            p = "s3:" + p;
            if (p.equalsIgnoreCase(a)) {
                return true;
            }
        }
        if (p.endsWith("*")) {
            String prefix = p.substring(0, p.length() - 1).toLowerCase(java.util.Locale.ROOT);
            return a.toLowerCase(java.util.Locale.ROOT).startsWith(prefix);
        }
        return false;
    }

    private static boolean keyFilterMatches(List<String> filterRules, String key) {
        if (filterRules == null || filterRules.isEmpty()) {
            return true;
        }
        for (String raw : filterRules) {
            if (raw == null || raw.isBlank()) {
                continue;
            }
            String rule = raw.trim();
            int sep = rule.indexOf(':');
            if (sep < 0) {
                sep = rule.indexOf('=');
            }
            if (sep > 0) {
                String kind = rule.substring(0, sep).trim().toLowerCase(java.util.Locale.ROOT);
                String val = rule.substring(sep + 1);
                if ("prefix".equals(kind) && !key.startsWith(val)) {
                    return false;
                }
                if ("suffix".equals(kind) && !key.endsWith(val)) {
                    return false;
                }
            }
        }
        return true;
    }
}
