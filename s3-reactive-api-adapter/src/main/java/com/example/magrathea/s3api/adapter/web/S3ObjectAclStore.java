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
    private final java.util.concurrent.ConcurrentHashMap<String, String> loggingKeyFormats =
        new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.ConcurrentHashMap<String, Boolean> confirmRemoveSelfBucketAccess =
        new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.ConcurrentHashMap<String, java.time.Instant> loggingLastModified =
        new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.ConcurrentHashMap<String, Boolean> botoRolloverLogging =
        new java.util.concurrent.ConcurrentHashMap<>();

    public void saveConfirmRemoveSelfBucketAccess(String bucket, boolean confirm) {
        if (bucket == null || bucket.isBlank()) return;
        if (confirm) {
            confirmRemoveSelfBucketAccess.put(bucket, Boolean.TRUE);
        } else {
            confirmRemoveSelfBucketAccess.remove(bucket);
        }
    }

    public boolean isConfirmRemoveSelfBucketAccess(String bucket) {
        if (bucket == null || bucket.isBlank()) return false;
        return Boolean.TRUE.equals(confirmRemoveSelfBucketAccess.get(bucket));
    }

    public void saveLoggingMetadata(String bucket, java.time.Instant lastModified, boolean botoRollover) {
        if (bucket == null || bucket.isBlank()) return;
        if (lastModified != null) {
            loggingLastModified.put(bucket, lastModified);
        }
        if (botoRollover) {
            botoRolloverLogging.put(bucket, Boolean.TRUE);
        } else {
            botoRolloverLogging.remove(bucket);
        }
    }

    public Optional<java.time.Instant> findLoggingLastModified(String bucket) {
        if (bucket == null || bucket.isBlank()) return Optional.empty();
        return Optional.ofNullable(loggingLastModified.get(bucket));
    }

    public boolean isBotoRolloverLogging(String bucket) {
        if (bucket == null || bucket.isBlank()) return false;
        return Boolean.TRUE.equals(botoRolloverLogging.get(bucket));
    }

    public void clearLoggingMetadata(String bucket) {
        if (bucket == null || bucket.isBlank()) return;
        loggingKeyFormats.remove(bucket);
        loggingLastModified.remove(bucket);
        botoRolloverLogging.remove(bucket);
    }

    public void saveLoggingKeyFormat(String bucket, String keyFormatXml) {
        if (bucket == null || bucket.isBlank()) return;
        if (keyFormatXml == null || keyFormatXml.isBlank()) {
            loggingKeyFormats.remove(bucket);
        } else {
            loggingKeyFormats.put(bucket, keyFormatXml);
        }
    }

    public Optional<String> findLoggingKeyFormat(String bucket) {
        if (bucket == null || bucket.isBlank()) return Optional.empty();
        return Optional.ofNullable(loggingKeyFormats.get(bucket));
    }

    public S3ObjectAclStore(Path root) {
        this.root = root;
        try {
            Files.createDirectories(root);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to create S3 object ACL store " + root, e);
        }
        S3WebSupport.setActiveAclStore(this);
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

    public void saveAclPolicy(String bucket, String key, S3AclSupport.AclPolicy policy) {
        try {
            Path jsonTarget = policyJsonPath(bucket, key);
            Files.createDirectories(jsonTarget.getParent());
            Files.writeString(jsonTarget, S3AclSupport.serializeJson(policy), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to save S3 ACL policy JSON", e);
        }
    }

    public Optional<S3AclSupport.AclPolicy> findAclPolicy(String bucket, String key) {
        Path jsonFile = policyJsonPath(bucket, key);
        if (Files.exists(jsonFile)) {
            try {
                return Optional.of(S3AclSupport.deserializeJson(
                    Files.readString(jsonFile, StandardCharsets.UTF_8)));
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to read S3 ACL policy JSON", e);
            }
        }
        return find(bucket, key).map(legacy -> {
            if ("public-read".equals(legacy.grantee()) || "public-read-write".equals(legacy.grantee())
                    || "authenticated-read".equals(legacy.grantee())) {
                return S3AclSupport.fromCannedAcl(legacy.grantee(), S3AclSupport.MAIN_IDENTITY,
                    S3AclSupport.MAIN_IDENTITY, "__magrathea_bucket_acl__".equals(key));
            }
            var granteeId = S3AclSupport.resolveById(legacy.grantee(), false)
                .orElse(S3AclSupport.MAIN_IDENTITY);
            String perm = S3AclSupport.VALID_PERMISSIONS.contains(legacy.permission())
                ? legacy.permission() : "FULL_CONTROL";
            return new S3AclSupport.AclPolicy(
                S3AclSupport.MAIN_IDENTITY,
                java.util.List.of(S3AclSupport.Grant.canonicalUser(granteeId, perm)),
                legacy.grantee());
        });
    }

    public void saveBucketOwner(String bucket, String ownerPrincipal) {
        if (bucket == null || bucket.isBlank() || ownerPrincipal == null || ownerPrincipal.isBlank()) {
            return;
        }
        try {
            Path ownerFile = ownerPath(bucket);
            Files.createDirectories(ownerFile.getParent());
            Files.writeString(ownerFile, ownerPrincipal.trim(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to save S3 bucket owner", e);
        }
    }

    public Optional<String> findBucketOwner(String bucket) {
        if (bucket == null || bucket.isBlank()) {
            return Optional.empty();
        }
        Path ownerFile = ownerPath(bucket);
        if (!Files.exists(ownerFile)) {
            return Optional.empty();
        }
        try {
            String value = Files.readString(ownerFile, StandardCharsets.UTF_8).trim();
            return value.isEmpty() ? Optional.empty() : Optional.of(value);
        } catch (IOException e) {
            return Optional.empty();
        }
    }

    public void deleteObjectAcl(String bucket, String key, String versionId) {
        try {
            Files.deleteIfExists(policyJsonPath(bucket, key));
            Files.deleteIfExists(yamlPath(bucket, key));
            if (versionId != null && !versionId.isBlank()) {
                Files.deleteIfExists(policyJsonPath(bucket, key + "#ver#" + versionId));
            }
        } catch (IOException ignored) {
        }
    }

    public void markVersioningConfigured(String bucket) {
        if (bucket == null || bucket.isBlank()) return;
        try {
            Path marker = versioningMarkerPath(bucket);
            Files.createDirectories(marker.getParent());
            Files.writeString(marker, "configured", StandardCharsets.UTF_8);
        } catch (IOException ignored) {
        }
    }

    public boolean isVersioningConfigured(String bucket) {
        if (bucket == null || bucket.isBlank()) return false;
        return Files.exists(versioningMarkerPath(bucket));
    }

    public void markNullDeleteMarker(String bucket, String key) {
        if (bucket == null || bucket.isBlank() || key == null) return;
        try {
            Path marker = nullDeleteMarkerPath(bucket, key);
            Files.createDirectories(marker.getParent());
            Files.writeString(marker, "true", StandardCharsets.UTF_8);
        } catch (IOException ignored) {
        }
    }

    public boolean hasNullDeleteMarker(String bucket, String key) {
        if (bucket == null || bucket.isBlank() || key == null) return false;
        return Files.exists(nullDeleteMarkerPath(bucket, key));
    }

    public boolean clearNullDeleteMarker(String bucket, String key) {
        if (bucket == null || bucket.isBlank() || key == null) return false;
        try {
            return Files.deleteIfExists(nullDeleteMarkerPath(bucket, key));
        } catch (IOException ignored) {
            return false;
        }
    }

    public void saveAccountPublicAccessBlock(
            String accountId,
            com.example.magrathea.objectstore.domain.valueobject.PublicAccessBlockConfiguration cfg) {
        if (accountId == null || accountId.isBlank() || cfg == null) return;
        try {
            Path file = accountPabPath(accountId);
            Files.createDirectories(file.getParent());
            String content = cfg.blockPublicAcls() + "," + cfg.ignorePublicAcls() + ","
                + cfg.blockPublicPolicy() + "," + cfg.restrictPublicBuckets();
            Files.writeString(file, content, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to save account PublicAccessBlock", e);
        }
    }

    public Optional<com.example.magrathea.objectstore.domain.valueobject.PublicAccessBlockConfiguration>
            findAccountPublicAccessBlock(String accountId) {
        if (accountId == null || accountId.isBlank()) return Optional.empty();
        Path file = accountPabPath(accountId);
        if (!Files.exists(file)) return Optional.empty();
        try {
            String[] parts = Files.readString(file, StandardCharsets.UTF_8).trim().split(",");
            if (parts.length != 4) return Optional.empty();
            return Optional.of(new com.example.magrathea.objectstore.domain.valueobject.PublicAccessBlockConfiguration(
                accountId,
                Boolean.parseBoolean(parts[0]),
                Boolean.parseBoolean(parts[1]),
                Boolean.parseBoolean(parts[2]),
                Boolean.parseBoolean(parts[3])));
        } catch (IOException e) {
            return Optional.empty();
        }
    }

    public void deleteAccountPublicAccessBlock(String accountId) {
        if (accountId == null || accountId.isBlank()) return;
        try {
            Files.deleteIfExists(accountPabPath(accountId));
        } catch (IOException ignored) {
        }
    }

    public void deleteAllForBucket(String bucket) {
        if (bucket == null || bucket.isBlank()) {
            return;
        }
        confirmRemoveSelfBucketAccess.remove(bucket);
        clearLoggingMetadata(bucket);
        deleteRecursively(root.resolve(encode(bucket)));
    }

    private Path versioningMarkerPath(String bucket) {
        return root.resolve(encode(bucket)).resolve("__versioning_configured__.txt");
    }

    private Path nullDeleteMarkerPath(String bucket, String key) {
        return root.resolve(encode(bucket)).resolve(encode(key) + ".nulldm");
    }

    private Path accountPabPath(String accountId) {
        return root.resolve("__accounts__").resolve(encode(accountId) + ".pab");
    }

    private Path policyJsonPath(String bucket, String key) {
        return root.resolve(encode(bucket)).resolve(encode(key) + ".acl.json");
    }

    private Path ownerPath(String bucket) {
        return root.resolve(encode(bucket)).resolve("__bucket_owner__.txt");
    }

    public void clear() {
        loggingKeyFormats.clear();
        confirmRemoveSelfBucketAccess.clear();
        loggingLastModified.clear();
        botoRolloverLogging.clear();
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
