package com.example.magrathea.s3api.security;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.Set;

/**
 * Zero-dependency first-boot S3 security bootstrapper for the standalone LAN/homelab
 * {@code developer} profile (ADR 0134).
 *
 * <p>When {@code s3.security.auto-bootstrap=true} is active and no S3 credentials exist yet in
 * configuration or the durable credential store, provisions durable local security files under
 * {@code ${storageRoot}/metadata/security/}, generates (or adopts {@code MAGRATHEA_ROOT_ACCESS_KEY}
 * / {@code MAGRATHEA_ROOT_SECRET_KEY}) an encrypted root credential {@code homelab-admin}
 * ({@code arn:aws:iam::000000000000:root}), grants it full S3 policy access, and persists an
 * owner-only ({@code 0600}) bootstrap receipt file without requiring any external IdP or KMS.</p>
 */
public final class S3DeveloperBootstrapInitializer {

    private static final Logger log = LoggerFactory.getLogger(S3DeveloperBootstrapInitializer.class);
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final String ACCESS_KEY_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    private static final String HOMELAB_PRINCIPAL = "homelab-admin";
    private static final String HOMELAB_PRINCIPAL_ARN = "arn:aws:iam::000000000000:root";
    private static final String HOMELAB_ACCOUNT_ID = "000000000000";
    private static final Set<PosixFilePermission> OWNER_ONLY = Set.of(
        PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE);

    private S3DeveloperBootstrapInitializer() {
    }

    /**
     * Resolves default file paths under {@code storageRoot/metadata/security} when
     * {@code autoBootstrap} is enabled and provisions first-boot root credentials if absent.
     */
    public static void ensureBootstrappedIfEnabled(
            S3SecurityProperties properties,
            String storageRoot,
            LocalS3KeyManagementService keyManagementService) {
        if (!properties.isEnabled() || !properties.isAutoBootstrap()) {
            return;
        }
        Path securityDir = Path.of(storageRoot).resolve("metadata/security");
        try {
            Files.createDirectories(securityDir);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to create homelab security directory: " + securityDir, e);
        }

        if (isBlank(properties.getCredentialFile())) {
            properties.setCredentialFile(securityDir.resolve("s3-credentials.tsv").toString());
        }
        if (isBlank(properties.getPolicyFile())) {
            properties.setPolicyFile(securityDir.resolve("s3-policies.tsv").toString());
        }
        if (isBlank(properties.getAuditFile())) {
            properties.setAuditFile(securityDir.resolve("s3-audit.tsv").toString());
        }
        Path receiptPath = isBlank(properties.getBootstrapReceiptFile())
            ? securityDir.resolve("homelab-root-credentials.properties")
            : Path.of(properties.getBootstrapReceiptFile());
        properties.setBootstrapReceiptFile(receiptPath.toString());

        S3CredentialStore existingStore = new S3CredentialStore(properties, keyManagementService);
        if (!existingStore.loadCredentials().isEmpty()) {
            ensureRootPolicyAllowExists(Path.of(properties.getPolicyFile()));
            return;
        }

        String accessKey = !isBlank(properties.getBootstrapRootAccessKey())
            ? properties.getBootstrapRootAccessKey().trim()
            : generateAccessKey();
        String secretKey = !isBlank(properties.getBootstrapRootSecretKey())
            ? properties.getBootstrapRootSecretKey().trim()
            : generateSecretKey();

        existingStore.upsertCredential(
            accessKey,
            secretKey,
            HOMELAB_PRINCIPAL,
            HOMELAB_PRINCIPAL_ARN,
            HOMELAB_ACCOUNT_ID,
            false);
        ensureRootPolicyAllowExists(Path.of(properties.getPolicyFile()));
        writeOwnerOnlyReceipt(receiptPath, accessKey, secretKey, properties.getRegion());

        log.info(
            "Magrathea Developer/Homelab standalone security initialized: principal={} accessKey={} receipt={}",
            HOMELAB_PRINCIPAL, accessKey, receiptPath.toAbsolutePath());
    }

    private static void ensureRootPolicyAllowExists(Path policyFile) {
        DurableS3SecurityPolicyStore policyStore = new DurableS3SecurityPolicyStore(policyFile);
        boolean hasRootAllow = policyStore.rules().stream()
            .anyMatch(r -> r.allow()
                && (HOMELAB_PRINCIPAL.equals(r.principal()) || "*".equals(r.principal()))
                && "*".equals(r.action())
                && "*".equals(r.bucket()));
        if (!hasRootAllow) {
            policyStore.append(new DurableS3SecurityPolicyStore.PolicyRule(
                "allow", HOMELAB_PRINCIPAL, "*", "*", ""));
        }
    }

    private static void writeOwnerOnlyReceipt(
            Path receiptPath, String accessKey, String secretKey, String region) {
        try {
            Path parent = receiptPath.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            String content = "principal=" + HOMELAB_PRINCIPAL + "\n"
                + "principalArn=" + HOMELAB_PRINCIPAL_ARN + "\n"
                + "accountId=" + HOMELAB_ACCOUNT_ID + "\n"
                + "accessKey=" + accessKey + "\n"
                + "secretKey=" + secretKey + "\n"
                + "region=" + (region == null ? "us-east-1" : region) + "\n";
            Files.writeString(
                receiptPath,
                content,
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE);
            try {
                Files.setPosixFilePermissions(receiptPath, OWNER_ONLY);
            } catch (UnsupportedOperationException ignored) {
                // Non-POSIX filesystem fallback
            }
            if (parent != null) {
                Path yamlReceipt = parent.resolve("homelab-root-credentials.yaml");
                String yamlContent = "# Magrathea Standalone Homelab Root Credentials\n"
                    + "principal: \"" + HOMELAB_PRINCIPAL + "\"\n"
                    + "principalArn: \"" + HOMELAB_PRINCIPAL_ARN + "\"\n"
                    + "accountId: \"" + HOMELAB_ACCOUNT_ID + "\"\n"
                    + "accessKey: \"" + accessKey + "\"\n"
                    + "secretKey: \"" + secretKey + "\"\n"
                    + "region: \"" + (region == null ? "us-east-1" : region) + "\"\n";
                Files.writeString(
                    yamlReceipt,
                    yamlContent,
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE);
                try {
                    Files.setPosixFilePermissions(yamlReceipt, OWNER_ONLY);
                } catch (UnsupportedOperationException ignored) {
                    // Non-POSIX filesystem fallback
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write homelab bootstrap credential receipt", e);
        }
    }

    private static String generateAccessKey() {
        StringBuilder sb = new StringBuilder("AKIAHOMELAB");
        while (sb.length() < 20) {
            sb.append(ACCESS_KEY_ALPHABET.charAt(RANDOM.nextInt(ACCESS_KEY_ALPHABET.length())));
        }
        return sb.toString();
    }

    private static String generateSecretKey() {
        byte[] raw = new byte[30];
        RANDOM.nextBytes(raw);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(raw);
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
