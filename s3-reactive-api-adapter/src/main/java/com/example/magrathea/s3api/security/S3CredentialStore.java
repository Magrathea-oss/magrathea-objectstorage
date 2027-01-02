package com.example.magrathea.s3api.security;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public final class S3CredentialStore {

    private final S3SecurityProperties properties;
    private final LocalS3KeyManagementService keyManagementService;
    private final Map<String, Credential> configuredCredentials;
    private final Map<String, Credential> runtimeIamCredentials = new ConcurrentHashMap<>();
    private final Map<String, Credential> temporaryStsCredentials = new ConcurrentHashMap<>();
    private volatile Map<String, Credential> fileCredentials;
    private volatile Map<String, Credential> snapshot;

    public S3CredentialStore(S3SecurityProperties properties) {
        this(properties, null);
    }

    public S3CredentialStore(S3SecurityProperties properties, LocalS3KeyManagementService keyManagementService) {
        this.properties = properties;
        this.keyManagementService = keyManagementService;
        this.configuredCredentials = configuredCredentials(properties);
        this.fileCredentials = indexByAccessKey(readFileCredentials());
        publishSnapshot();
    }

    public Optional<Credential> findByAccessKey(String accessKey) {
        Credential direct = snapshot.get(accessKey);
        if (direct != null) {
            return direct.revoked() ? Optional.empty() : Optional.of(direct);
        }
        Credential runtimeIam = runtimeIamCredentials.get(accessKey);
        if (runtimeIam != null) {
            return runtimeIam.revoked() ? Optional.empty() : Optional.of(runtimeIam);
        }
        Credential sts = temporaryStsCredentials.get(accessKey);
        if (sts == null || sts.revoked()) {
            return Optional.empty();
        }
        return Optional.of(sts);
    }

    public void upsertRuntimeIamCredential(
            String accessKey,
            String secretKey,
            String principal,
            String principalArn,
            String accountId,
            boolean active) {
        runtimeIamCredentials.put(
            accessKey,
            new Credential(accessKey, secretKey, principal, !active, principalArn, accountId, null, null));
    }

    public void setRuntimeIamCredentialActive(String accessKey, boolean active) {
        runtimeIamCredentials.computeIfPresent(accessKey, (k, v) ->
            new Credential(v.accessKey(), v.secretKey(), v.principal(), !active,
                v.principalArn(), v.accountId(), v.sessionToken(), v.expiresAt()));
    }

    public void deleteRuntimeIamCredential(String accessKey) {
        runtimeIamCredentials.remove(accessKey);
    }

    public void registerTemporaryStsCredential(
            String accessKey,
            String secretKey,
            String sessionToken,
            String principal,
            String principalArn,
            String accountId,
            Instant expiresAt) {
        Instant now = Instant.now();
        if (temporaryStsCredentials.size() > 4096) {
            temporaryStsCredentials.entrySet().removeIf(e ->
                e.getValue().expiresAt() != null && !e.getValue().expiresAt().isAfter(now));
        }
        temporaryStsCredentials.put(
            accessKey,
            new Credential(accessKey, secretKey, principal, false, principalArn, accountId, sessionToken, expiresAt));
    }

    public Optional<Credential> findIncludingRevoked(String accessKey) {
        return Optional.ofNullable(snapshot.get(accessKey));
    }

    public List<Credential> loadCredentials() {
        return List.copyOf(snapshot.values());
    }

    public synchronized void upsertCredential(String accessKey, String secretKey,
                                               String principal, boolean revoked) {
        upsertCredential(accessKey, secretKey, principal, null, null, revoked);
    }

    public synchronized void upsertCredential(String accessKey, String secretKey,
                                               String principal, String principalArn,
                                               String accountId, boolean revoked) {
        requireFileBacked();
        List<Credential> credentials = new ArrayList<>(fileCredentials.values());
        credentials.removeIf(existing -> existing.accessKey().equals(accessKey));
        credentials.add(new Credential(accessKey, secretKey, principal, revoked, principalArn, accountId));
        writeFileCredentials(credentials);
        fileCredentials = indexByAccessKey(credentials);
        publishSnapshot();
    }

    public synchronized void revoke(String accessKey) {
        Credential credential = findIncludingRevoked(accessKey)
            .orElseThrow(() -> new IllegalArgumentException("Unknown access key " + accessKey));
        upsertCredential(credential.accessKey(), credential.secretKey(), credential.principal(),
            credential.principalArn(), credential.accountId(), true);
    }

    private List<Credential> readFileCredentials() {
        if (properties.getCredentialFile() == null || properties.getCredentialFile().isBlank()) {
            return List.of();
        }
        Path file = Path.of(properties.getCredentialFile());
        if (!Files.exists(file)) {
            return List.of();
        }
        try (Stream<String> lines = Files.lines(file, StandardCharsets.UTF_8)) {
            return lines
                .filter(line -> !line.isBlank())
                .map(this::deserialize)
                .toList();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read S3 credential store " + file, e);
        }
    }

    private void writeFileCredentials(List<Credential> credentials) {
        Path file = Path.of(properties.getCredentialFile());
        try {
            Path parent = file.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            String content = credentials.stream().map(this::serialize).collect(Collectors.joining(System.lineSeparator()));
            if (!content.isEmpty()) {
                content += System.lineSeparator();
            }
            Files.writeString(file, content, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write S3 credential store " + file, e);
        }
    }

    private String serialize(Credential credential) {
        String secret = keyManagementService == null
            ? credential.secretKey()
            : "enc:" + keyManagementService.encryptSecret(credential.secretKey());
        if ((credential.principalArn() == null || credential.principalArn().isBlank())
                && (credential.accountId() == null || credential.accountId().isBlank())) {
            return String.join("\t",
                encode(credential.accessKey()),
                encode(secret),
                encode(credential.principal()),
                credential.revoked() ? "revoked" : "active");
        }
        return String.join("\t",
            encode(credential.accessKey()),
            encode(secret),
            encode(credential.principal()),
            credential.revoked() ? "revoked" : "active",
            encode(credential.principalArn()),
            encode(credential.accountId()));
    }

    private Credential deserialize(String line) {
        String[] parts = line.split("\t", -1);
        if (parts.length != 4 && parts.length != 6) {
            throw new IllegalStateException("Malformed credential store line");
        }
        String secret = decode(parts[1]);
        if (secret.startsWith("enc:")) {
            if (keyManagementService == null) {
                throw new IllegalStateException("Encrypted credential requires local key-management service");
            }
            secret = keyManagementService.decryptSecret(secret.substring("enc:".length()));
        }
        String arn = parts.length == 6 ? blankToNull(decode(parts[4])) : null;
        String acct = parts.length == 6 ? blankToNull(decode(parts[5])) : null;
        return new Credential(decode(parts[0]), secret, decode(parts[2]), "revoked".equals(parts[3]), arn, acct);
    }

    private void publishSnapshot() {
        Map<String, Credential> merged = new java.util.LinkedHashMap<>(configuredCredentials);
        merged.putAll(fileCredentials);
        snapshot = Map.copyOf(merged);
    }

    private static Map<String, Credential> configuredCredentials(S3SecurityProperties properties) {
        Map<String, Credential> configured = new java.util.LinkedHashMap<>();
        properties.getCredentials().stream()
            .filter(c -> c.getAccessKey() != null && !c.getAccessKey().isBlank())
            .filter(c -> c.getSecretKey() != null && !c.getSecretKey().isBlank())
            .forEach(c -> configured.put(c.getAccessKey(), new Credential(
                c.getAccessKey(), c.getSecretKey(),
                c.getPrincipal() == null || c.getPrincipal().isBlank()
                    ? c.getAccessKey() : c.getPrincipal(),
                c.isRevoked(),
                blankToNull(c.getPrincipalArn()),
                blankToNull(c.getAccountId()))));
        return Map.copyOf(configured);
    }

    private static Map<String, Credential> indexByAccessKey(List<Credential> credentials) {
        Map<String, Credential> indexed = new java.util.LinkedHashMap<>();
        credentials.forEach(credential -> indexed.put(credential.accessKey(), credential));
        return Map.copyOf(indexed);
    }

    private void requireFileBacked() {
        if (properties.getCredentialFile() == null || properties.getCredentialFile().isBlank()) {
            throw new IllegalStateException("s3.security.credential-file is required for durable credential mutations");
        }
    }

    private static String encode(String value) {
        return Base64.getEncoder().encodeToString((value == null ? "" : value).getBytes(StandardCharsets.UTF_8));
    }

    private static String decode(String value) {
        return new String(Base64.getDecoder().decode(value), StandardCharsets.UTF_8);
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }

    public record Credential(
            String accessKey,
            String secretKey,
            String principal,
            boolean revoked,
            String principalArn,
            String accountId,
            String sessionToken,
            Instant expiresAt) {
        public Credential {
            if ((accountId == null || accountId.isBlank())
                    && principalArn != null && principalArn.startsWith("arn:")) {
                String[] parts = principalArn.split(":", 6);
                if (parts.length >= 5 && !parts[4].isBlank()) {
                    String candidate = parts[4].trim();
                    if (candidate.startsWith("RGW") || candidate.matches("\\d{12}")) {
                        accountId = candidate;
                    }
                }
            }
        }
        public Credential(
                String accessKey,
                String secretKey,
                String principal,
                boolean revoked,
                String principalArn,
                String accountId) {
            this(accessKey, secretKey, principal, revoked, principalArn, accountId, null, null);
        }

        public Credential(String accessKey, String secretKey, String principal) {
            this(accessKey, secretKey, principal, false, null, null, null, null);
        }

        public Credential(String accessKey, String secretKey, String principal, boolean revoked) {
            this(accessKey, secretKey, principal, revoked, null, null, null, null);
        }

        public boolean isTemporarySts() {
            return sessionToken != null && !sessionToken.isBlank();
        }
    }
}
