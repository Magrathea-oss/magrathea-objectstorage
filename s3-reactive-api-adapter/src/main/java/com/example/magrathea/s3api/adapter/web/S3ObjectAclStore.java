package com.example.magrathea.s3api.adapter.web;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;

/**
 * Durable YAML-backed object ACL sidecar store for S3 object metadata operations.
 *
 * <p>Persists each object's ACL record as a standalone {@code .yaml} document under the selected
 * storage-engine root (with transparent read fallback for legacy {@code .properties} sidecars)
 * without exposing a parallel storage-engine object API.</p>
 */
public final class S3ObjectAclStore {

    private static final String SCHEMA_VERSION_KEY = "schemaVersion";
    private static final int CURRENT_SCHEMA_VERSION = 2;
    private static final int LEGACY_PROPERTIES_SCHEMA_VERSION = 1;
    private static final int LEGACY_ZERO_SCHEMA_VERSION = 0;

    private final Path root;

    public S3ObjectAclStore(Path root) {
        this.root = root;
        try {
            Files.createDirectories(root);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to create S3 object ACL store " + root, e);
        }
    }

    public void save(String bucket, String key, String permission, String grantee) {
        try {
            Path yamlTarget = yamlPath(bucket, key);
            Files.createDirectories(yamlTarget.getParent());
            String cleanPerm = (permission == null || permission.isBlank()) ? "private" : permission;
            String cleanGrantee = (grantee == null || grantee.isBlank()) ? "owner" : grantee;
            String yaml = "# Magrathea S3 Object ACL\n"
                    + SCHEMA_VERSION_KEY + ": " + CURRENT_SCHEMA_VERSION + "\n"
                    + "bucket: " + yamlQuote(bucket) + "\n"
                    + "key: " + yamlQuote(key) + "\n"
                    + "permission: " + yamlQuote(cleanPerm) + "\n"
                    + "grantee: " + yamlQuote(cleanGrantee) + "\n";
            Files.writeString(yamlTarget, yaml, StandardCharsets.UTF_8);
            Files.deleteIfExists(legacyPropertiesPath(bucket, key));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to save S3 object ACL YAML", e);
        }
    }

    public Optional<ObjectAcl> find(String bucket, String key) {
        Path yamlFile = yamlPath(bucket, key);
        if (Files.exists(yamlFile)) {
            return readYaml(yamlFile);
        }
        Path legacyFile = legacyPropertiesPath(bucket, key);
        if (Files.exists(legacyFile)) {
            return readLegacyProperties(legacyFile);
        }
        return Optional.empty();
    }

    public void clear() {
        deleteRecursively(root);
        try {
            Files.createDirectories(root);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to recreate S3 object ACL store " + root, e);
        }
    }

    private Optional<ObjectAcl> readYaml(Path file) {
        try {
            Map<String, String> fields = new LinkedHashMap<>();
            for (String rawLine : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                String line = rawLine.trim();
                if (line.isEmpty() || line.startsWith("#")) {
                    continue;
                }
                int colon = line.indexOf(':');
                if (colon <= 0) {
                    continue;
                }
                String k = line.substring(0, colon).trim();
                String v = yamlUnquote(line.substring(colon + 1).trim());
                fields.put(k, v);
            }
            int version = Integer.parseInt(fields.getOrDefault(SCHEMA_VERSION_KEY, Integer.toString(CURRENT_SCHEMA_VERSION)));
            if (version != CURRENT_SCHEMA_VERSION && version != LEGACY_PROPERTIES_SCHEMA_VERSION) {
                throw new IllegalArgumentException("Unsupported object ACL YAML schema version: " + version);
            }
            return Optional.of(new ObjectAcl(
                    fields.getOrDefault("permission", "private"),
                    fields.getOrDefault("grantee", "owner")));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read S3 object ACL YAML", e);
        }
    }

    private Optional<ObjectAcl> readLegacyProperties(Path file) {
        try (var reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            Properties properties = new Properties();
            properties.load(reader);
            int schemaVersion = Integer.parseInt(properties.getProperty(
                    "acl.schemaVersion", Integer.toString(LEGACY_ZERO_SCHEMA_VERSION)));
            if (schemaVersion != LEGACY_ZERO_SCHEMA_VERSION && schemaVersion != LEGACY_PROPERTIES_SCHEMA_VERSION) {
                throw new IllegalArgumentException("Unsupported object ACL schema version: " + schemaVersion);
            }
            return Optional.of(new ObjectAcl(
                    properties.getProperty("permission", "private"),
                    properties.getProperty("grantee", "owner")));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read legacy S3 object ACL", e);
        }
    }

    private Path yamlPath(String bucket, String key) {
        return root.resolve(encode(bucket)).resolve(encode(key) + ".yaml");
    }

    private Path legacyPropertiesPath(String bucket, String key) {
        return root.resolve(encode(bucket)).resolve(encode(key) + ".properties");
    }

    private static String encode(String value) {
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static String yamlQuote(String s) {
        String escaped = s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "\\r");
        return "\"" + escaped + "\"";
    }

    private static String yamlUnquote(String s) {
        if (s.length() >= 2 && s.startsWith("\"") && s.endsWith("\"")) {
            String body = s.substring(1, s.length() - 1);
            return body.replace("\\r", "\r").replace("\\n", "\n").replace("\\\"", "\"").replace("\\\\", "\\");
        }
        return s;
    }

    private static void deleteRecursively(Path path) {
        if (!Files.exists(path)) {
            return;
        }
        try (var paths = Files.walk(path)) {
            paths.sorted(java.util.Comparator.reverseOrder()).forEach(entry -> {
                try {
                    Files.deleteIfExists(entry);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to clear S3 object ACL store " + path, e);
        }
    }

    public record ObjectAcl(String permission, String grantee) {
    }
}
