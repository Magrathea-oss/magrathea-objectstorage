package com.example.magrathea.tablestore.domain;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Multi-level or single-level Apache Iceberg / S3 Tables namespace inside a {@link TableBucket}.
 */
public record TableNamespace(
        String tableBucketName,
        List<String> levels,
        Map<String, String> properties,
        Instant createdAt) {

    private static final Pattern LEVEL_PATTERN = Pattern.compile("^[A-Za-z0-9_][A-Za-z0-9_-]{0,127}$");

    public TableNamespace {
        if (tableBucketName == null || tableBucketName.isBlank()) {
            throw new IllegalArgumentException("tableBucketName is required");
        }
        tableBucketName = tableBucketName.trim();
        if (levels == null || levels.isEmpty()) {
            throw new IllegalArgumentException("namespace must contain at least one level");
        }
        levels = levels.stream()
            .map(l -> {
                if (l == null || l.isBlank() || !LEVEL_PATTERN.matcher(l.trim()).matches()) {
                    throw new IllegalArgumentException("Invalid namespace level: '" + l + "'");
                }
                return l.trim();
            })
            .toList();
        properties = properties == null ? Map.of() : Map.copyOf(new LinkedHashMap<>(properties));
        createdAt = Objects.requireNonNullElseGet(createdAt, Instant::now);
    }

    /** Canonical dot-joined path for storage paths and display. */
    public String canonicalName() {
        return String.join(".", levels);
    }

    /** Iceberg REST unit-separator (`\u001F`) encoded path token. */
    public String restEncodedName() {
        return String.join("\u001F", levels);
    }

    /** Storage prefix path segments (`a/b`). */
    public String storagePathPrefix() {
        return String.join("/", levels);
    }

    public static List<String> parseRestNamespaceToken(String rawToken) {
        if (rawToken == null || rawToken.isBlank()) {
            throw new IllegalArgumentException("namespace token is required");
        }
        String decoded = rawToken.replace("%1F", "\u001F").replace("%1f", "\u001F").trim();
        if (decoded.indexOf('\u001F') >= 0) {
            return List.of(decoded.split("\u001F"));
        }
        if (decoded.indexOf('.') >= 0) {
            return List.of(decoded.split("\\."));
        }
        return List.of(decoded);
    }

    public TableNamespace updateProperties(
            Map<String, String> updates, List<String> removals) {
        Map<String, String> next = new LinkedHashMap<>(properties);
        if (removals != null) {
            for (String key : removals) {
                next.remove(key);
            }
        }
        if (updates != null) {
            next.putAll(updates);
        }
        return new TableNamespace(tableBucketName, levels, next, createdAt);
    }
}
