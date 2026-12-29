package com.example.magrathea.bootstrap;

import com.example.magrathea.admin.application.port.AdminS3AccessControlProvider;
import com.example.magrathea.s3api.security.DurableS3SecurityPolicyStore;
import com.example.magrathea.s3api.security.S3CredentialStore;
import com.example.magrathea.s3api.security.S3SecurityAuthorizer;
import com.example.magrathea.s3api.security.S3SecurityProperties;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;

/**
 * Bridges Admin Control Plane human user accounts, S3 access-key management,
 * console session authentication, and simple per-bucket grants to the durable
 * {@link S3CredentialStore} and {@link DurableS3SecurityPolicyStore}.
 */
public final class LocalS3AccessControlAdminAdapter implements AdminS3AccessControlProvider {

    private static final String KEY_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    private static final String SECRET_ALPHABET =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    private static final String HUMAN_ARN_PREFIX = "arn:aws:iam::000000000000:human/";
    private static final String SERVICE_ARN_PREFIX = "arn:aws:iam::000000000000:user/";

    private static final List<String> READ_ONLY_ACTIONS = List.of(
        "s3:ListAllMyBuckets",
        "s3:ListBucket",
        "s3:ListBucketVersions",
        "s3:GetBucketLocation",
        "s3:GetBucketVersioning",
        "s3:GetBucketObjectLockConfiguration",
        "s3:GetEncryptionConfiguration",
        "s3:GetLifecycleConfiguration",
        "s3:GetObject",
        "s3:GetObjectVersion",
        "s3:GetObjectTagging",
        "s3:GetObjectVersionTagging",
        "s3:GetObjectLegalHold",
        "s3:GetObjectRetention",
        "s3:GetObjectAttributes"
    );
    private static final List<String> READ_WRITE_EXTRA_ACTIONS = List.of(
        "s3:PutObject",
        "s3:PutObjectTagging",
        "s3:PutObjectLegalHold",
        "s3:DeleteObject",
        "s3:DeleteObjectVersion",
        "s3:DeleteObjectTagging",
        "s3:AbortMultipartUpload",
        "s3:ListBucketMultipartUploads",
        "s3:ListMultipartUploadParts"
    );

    private final S3CredentialStore credentialStore;
    private final S3SecurityAuthorizer authorizer;
    private final S3SecurityProperties properties;
    private final boolean developerProfileActive;
    private final SecureRandom secureRandom = new SecureRandom();

    public LocalS3AccessControlAdminAdapter(
            S3CredentialStore credentialStore,
            S3SecurityAuthorizer authorizer) {
        this(credentialStore, authorizer, false);
    }

    public LocalS3AccessControlAdminAdapter(
            S3CredentialStore credentialStore,
            S3SecurityAuthorizer authorizer,
            boolean developerProfileActive) {
        this.credentialStore = Objects.requireNonNull(credentialStore, "credentialStore");
        this.authorizer = Objects.requireNonNull(authorizer, "authorizer");
        this.properties = authorizer.properties();
        this.developerProfileActive = developerProfileActive;
    }

    @Override
    public Mono<AccessKeyInventory> listAccessKeys() {
        return Mono.fromSupplier(() -> {
            boolean mutableSupported = isDurableMutationSupported();
            List<AccessKeySummary> summaries = credentialStore.loadCredentials().stream()
                .map(cred -> toSummary(cred, mutableSupported))
                .toList();
            return new AccessKeyInventory(mutableSupported, summaries);
        });
    }

    @Override
    public Mono<CreatedAccessKey> createAccessKey(CreateAccessKeyRequest request) {
        return Mono.fromCallable(() -> {
            ensureDurableStores();
            String principal = normalizePrincipal(request.principal());
            String accessKey = (request.accessKey() == null || request.accessKey().isBlank())
                ? generateAccessKey()
                : validateCustomAccessKey(request.accessKey());
            if (credentialStore.findIncludingRevoked(accessKey).isPresent()) {
                throw new IllegalArgumentException("Access key already exists: " + accessKey);
            }
            String secretKey = generateSecretKey();
            String arn = SERVICE_ARN_PREFIX + principal;
            credentialStore.upsertCredential(accessKey, secretKey, principal, arn, "000000000000", false);

            List<DurableS3SecurityPolicyStore.PolicyRule> newRules = expandGrants(principal, request.grants());
            replacePrincipalRules(principal, newRules);

            List<PolicyRuleSummary> ruleSummaries = newRules.stream()
                .map(r -> new PolicyRuleSummary(r.effect(), r.action(), r.bucket(), r.keyPrefix()))
                .toList();
            return new CreatedAccessKey(accessKey, secretKey, principal, ruleSummaries);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<AccessKeySummary> updateGrants(String accessKey, List<BucketGrant> grants) {
        return Mono.fromCallable(() -> {
            ensureDurableStores();
            S3CredentialStore.Credential cred = credentialStore.findIncludingRevoked(accessKey)
                .orElseThrow(() -> new IllegalArgumentException("Unknown access key or user: " + accessKey));
            List<DurableS3SecurityPolicyStore.PolicyRule> newRules = expandGrants(cred.principal(), grants);
            replacePrincipalRules(cred.principal(), newRules);
            return toSummary(cred, true);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<AccessKeySummary> revokeAccessKey(String accessKey) {
        return Mono.fromCallable(() -> {
            ensureDurableStores();
            credentialStore.revoke(accessKey);
            S3CredentialStore.Credential updated = credentialStore.findIncludingRevoked(accessKey)
                .orElseThrow(() -> new IllegalArgumentException("Unknown access key: " + accessKey));
            return toSummary(updated, true);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<UserInventory> listUsers() {
        return Mono.fromSupplier(() -> {
            boolean mutableSupported = isDurableMutationSupported();
            Optional<BootstrapReceipt> receipt = readDeveloperBootstrapReceipt();
            List<UserSummary> users = credentialStore.loadCredentials().stream()
                .filter(LocalS3AccessControlAdminAdapter::isHumanAccount)
                .map(cred -> toUserSummary(cred, mutableSupported))
                .toList();
            return new UserInventory(
                mutableSupported,
                receipt.isPresent(),
                receipt.map(BootstrapReceipt::principal).orElse(""),
                users);
        });
    }

    @Override
    public Mono<UserSummary> createUser(CreateUserRequest request) {
        return Mono.fromCallable(() -> {
            ensureDurableStores();
            String username = validateUsername(request.username());
            String password = validatePassword(request.password());
            if (credentialStore.findIncludingRevoked(username).isPresent()) {
                throw new IllegalArgumentException("Username already exists: " + username);
            }
            String arn = HUMAN_ARN_PREFIX + username;
            credentialStore.upsertCredential(username, password, username, arn, "000000000000", false);

            List<BucketGrant> grants = (request.grants() == null || request.grants().isEmpty())
                ? List.of(new BucketGrant("*", "", "READ_WRITE"))
                : request.grants();
            List<DurableS3SecurityPolicyStore.PolicyRule> newRules = expandGrants(username, grants);
            replacePrincipalRules(username, newRules);

            S3CredentialStore.Credential created = credentialStore.findIncludingRevoked(username)
                .orElseThrow(() -> new IllegalStateException("Created user could not be reloaded: " + username));
            return toUserSummary(created, true);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<UserSummary> updateUserPassword(String username, String newPassword) {
        return Mono.fromCallable(() -> {
            ensureDurableStores();
            String cleanUser = validateUsername(username);
            String cleanPassword = validatePassword(newPassword);
            S3CredentialStore.Credential existing = credentialStore.findIncludingRevoked(cleanUser)
                .filter(LocalS3AccessControlAdminAdapter::isHumanAccount)
                .orElseThrow(() -> new IllegalArgumentException("Unknown human user: " + cleanUser));
            credentialStore.upsertCredential(
                existing.accessKey(),
                cleanPassword,
                existing.principal(),
                existing.principalArn(),
                existing.accountId(),
                false);
            S3CredentialStore.Credential updated = credentialStore.findIncludingRevoked(cleanUser)
                .orElseThrow(() -> new IllegalStateException("Updated user could not be reloaded: " + cleanUser));
            return toUserSummary(updated, true);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<UserSummary> revokeUser(String username) {
        return Mono.fromCallable(() -> {
            ensureDurableStores();
            String cleanUser = validateUsername(username);
            S3CredentialStore.Credential existing = credentialStore.findIncludingRevoked(cleanUser)
                .filter(LocalS3AccessControlAdminAdapter::isHumanAccount)
                .orElseThrow(() -> new IllegalArgumentException("Unknown human user: " + cleanUser));
            credentialStore.revoke(existing.accessKey());
            S3CredentialStore.Credential updated = credentialStore.findIncludingRevoked(cleanUser)
                .orElseThrow(() -> new IllegalStateException("Revoked user could not be reloaded: " + cleanUser));
            return toUserSummary(updated, true);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<AuthenticatedConsoleSession> authenticateSession(ConsoleLoginRequest request) {
        return Mono.fromCallable(() -> {
            if (request == null) {
                throw new IllegalArgumentException("Login request is required");
            }
            String region = (properties.getRegion() == null || properties.getRegion().isBlank())
                ? "us-east-1" : properties.getRegion();

            if (request.quickConnect()) {
                BootstrapReceipt receipt = readDeveloperBootstrapReceipt()
                    .orElseThrow(() -> new SecurityException("Quick-Connect is only available in developer/homelab mode"));
                S3CredentialStore.Credential active = credentialStore.findByAccessKey(receipt.accessKey())
                    .orElseThrow(() -> new SecurityException("Bootstrap root credential is no longer active"));
                return new AuthenticatedConsoleSession(
                    classifyAccountType(active),
                    active.principal(),
                    active.accessKey(),
                    active.secretKey(),
                    region,
                    rulesForPrincipal(active.principal()));
            }

            String login = request.username() == null ? "" : request.username().trim();
            String secret = request.password() == null ? "" : request.password();
            if (login.isEmpty() || secret.isEmpty()) {
                throw new IllegalArgumentException("Username and password are required");
            }

            Optional<S3CredentialStore.Credential> candidate = credentialStore.findByAccessKey(login);
            if (candidate.isEmpty()) {
                List<S3CredentialStore.Credential> byPrincipal = credentialStore.loadCredentials().stream()
                    .filter(c -> !c.revoked() && login.equals(c.principal()))
                    .toList();
                if (byPrincipal.size() == 1) {
                    candidate = Optional.of(byPrincipal.getFirst());
                }
            }

            S3CredentialStore.Credential matched = candidate
                .filter(c -> !c.revoked() && constantTimeEquals(c.secretKey(), secret))
                .orElseThrow(() -> new SecurityException("Invalid username, access key, or password"));

            return new AuthenticatedConsoleSession(
                classifyAccountType(matched),
                matched.principal(),
                matched.accessKey(),
                matched.secretKey(),
                region,
                rulesForPrincipal(matched.principal()));
        }).subscribeOn(Schedulers.boundedElastic());
    }

    private Optional<BootstrapReceipt> readDeveloperBootstrapReceipt() {
        if (!developerProfileActive || !properties.isAutoBootstrap()) {
            return Optional.empty();
        }
        String pathStr = properties.getBootstrapReceiptFile();
        if (pathStr == null || pathStr.isBlank()) {
            return Optional.empty();
        }
        Path path = Path.of(pathStr);
        if (!Files.isRegularFile(path)) {
            return Optional.empty();
        }
        try {
            Properties props = new Properties();
            props.load(new StringReader(Files.readString(path, StandardCharsets.UTF_8)));
            String accessKey = props.getProperty("accessKey", "").trim();
            String principal = props.getProperty("principal", "homelab-admin").trim();
            if (accessKey.isEmpty()) {
                return Optional.empty();
            }
            if (credentialStore.findByAccessKey(accessKey).isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(new BootstrapReceipt(principal, accessKey));
        } catch (IOException ignored) {
            return Optional.empty();
        }
    }

    private record BootstrapReceipt(String principal, String accessKey) {}

    private static boolean constantTimeEquals(String expected, String actual) {
        if (expected == null || actual == null) {
            return false;
        }
        return MessageDigest.isEqual(
            expected.getBytes(StandardCharsets.UTF_8),
            actual.getBytes(StandardCharsets.UTF_8));
    }

    private static boolean isHumanAccount(S3CredentialStore.Credential cred) {
        String arn = cred.principalArn() == null ? "" : cred.principalArn();
        return arn.contains(":human/") || arn.endsWith(":root");
    }

    private static String classifyAccountType(S3CredentialStore.Credential cred) {
        return isHumanAccount(cred) ? "HUMAN" : "SERVICE_KEY";
    }

    private boolean isDurableMutationSupported() {
        return properties.getCredentialFile() != null
            && !properties.getCredentialFile().isBlank()
            && authorizer.policyStore() != null;
    }

    private void ensureDurableStores() {
        if (!isDurableMutationSupported()) {
            throw new IllegalStateException("Durable S3 credential and policy files are not configured");
        }
    }

    private synchronized void replacePrincipalRules(
            String principal,
            List<DurableS3SecurityPolicyStore.PolicyRule> principalRules) {
        DurableS3SecurityPolicyStore store = authorizer.policyStore();
        List<DurableS3SecurityPolicyStore.PolicyRule> retained = new ArrayList<>();
        for (DurableS3SecurityPolicyStore.PolicyRule existing : store.rules()) {
            if (!principal.equals(existing.principal())) {
                retained.add(existing);
            }
        }
        retained.addAll(principalRules);
        store.write(retained);
    }

    private List<PolicyRuleSummary> rulesForPrincipal(String principal) {
        List<PolicyRuleSummary> matching = new ArrayList<>();
        properties.getAllowRules().stream()
            .filter(r -> principal.equals(r.getPrincipal()) || "*".equals(r.getPrincipal()))
            .forEach(r -> matching.add(new PolicyRuleSummary(
                "allow", r.getAction(), r.getBucket(),
                r.getKeyPrefix() == null ? "" : r.getKeyPrefix())));
        DurableS3SecurityPolicyStore store = authorizer.policyStore();
        if (store != null) {
            store.rules().stream()
                .filter(r -> principal.equals(r.principal()) || "*".equals(r.principal()))
                .forEach(r -> matching.add(new PolicyRuleSummary(
                    r.effect(), r.action(), r.bucket(),
                    r.keyPrefix() == null ? "" : r.keyPrefix())));
        }
        return List.copyOf(matching);
    }

    private AccessKeySummary toSummary(S3CredentialStore.Credential cred, boolean mutableSupported) {
        return new AccessKeySummary(
            cred.accessKey(),
            cred.principal(),
            classifyAccountType(cred),
            cred.revoked(),
            mutableSupported,
            rulesForPrincipal(cred.principal()));
    }

    private UserSummary toUserSummary(S3CredentialStore.Credential cred, boolean mutableSupported) {
        return new UserSummary(
            cred.accessKey(),
            cred.principal(),
            cred.revoked(),
            mutableSupported,
            rulesForPrincipal(cred.principal()));
    }

    private static List<DurableS3SecurityPolicyStore.PolicyRule> expandGrants(
            String principal,
            List<BucketGrant> grants) {
        if (grants == null || grants.isEmpty()) {
            return List.of();
        }
        List<DurableS3SecurityPolicyStore.PolicyRule> expanded = new ArrayList<>();
        boolean addedListBuckets = false;
        for (BucketGrant grant : grants) {
            String bucket = (grant.bucket() == null || grant.bucket().isBlank())
                ? "*" : grant.bucket().trim();
            String prefix = grant.keyPrefix() == null ? "" : grant.keyPrefix().trim();
            String perm = grant.permission() == null
                ? "READ_WRITE" : grant.permission().trim().toUpperCase(Locale.ROOT);
            if (!addedListBuckets) {
                expanded.add(new DurableS3SecurityPolicyStore.PolicyRule(
                    "allow", principal, "s3:ListAllMyBuckets", "*", ""));
                addedListBuckets = true;
            }
            switch (perm) {
                case "READ_ONLY" -> {
                    for (String action : READ_ONLY_ACTIONS) {
                        if (!"s3:ListAllMyBuckets".equals(action)) {
                            expanded.add(new DurableS3SecurityPolicyStore.PolicyRule(
                                "allow", principal, action, bucket, prefix));
                        }
                    }
                }
                case "READ_WRITE" -> {
                    for (String action : READ_ONLY_ACTIONS) {
                        if (!"s3:ListAllMyBuckets".equals(action)) {
                            expanded.add(new DurableS3SecurityPolicyStore.PolicyRule(
                                "allow", principal, action, bucket, prefix));
                        }
                    }
                    for (String action : READ_WRITE_EXTRA_ACTIONS) {
                        expanded.add(new DurableS3SecurityPolicyStore.PolicyRule(
                            "allow", principal, action, bucket, prefix));
                    }
                }
                case "OWNER", "FULL", "ADMIN" -> expanded.add(
                    new DurableS3SecurityPolicyStore.PolicyRule(
                        "allow", principal, "*", bucket, prefix));
                default -> throw new IllegalArgumentException(
                    "Unsupported permission level: " + perm + " (expected READ_ONLY, READ_WRITE, or OWNER)");
            }
        }
        return List.copyOf(expanded);
    }

    private static String normalizePrincipal(String principal) {
        if (principal == null || principal.isBlank()) {
            throw new IllegalArgumentException("Principal name is required");
        }
        String trimmed = principal.trim();
        if (!trimmed.matches("[A-Za-z0-9._@-]{2,64}")) {
            throw new IllegalArgumentException(
                "Principal must be 2..64 characters of letters, digits, '.', '_', '-', or '@'");
        }
        return trimmed;
    }

    private static String validateUsername(String username) {
        if (username == null || username.isBlank()) {
            throw new IllegalArgumentException("Username is required");
        }
        String trimmed = username.trim();
        if (!trimmed.matches("[A-Za-z0-9._@-]{2,64}")) {
            throw new IllegalArgumentException(
                "Username must be 2..64 characters of letters, digits, '.', '_', '-', or '@'");
        }
        return trimmed;
    }

    private static String validatePassword(String password) {
        if (password == null || password.length() < 8 || password.length() > 128) {
            throw new IllegalArgumentException("Password must be between 8 and 128 characters");
        }
        if (password.indexOf('\t') >= 0 || password.indexOf('\n') >= 0 || password.indexOf('\r') >= 0) {
            throw new IllegalArgumentException("Password must not contain control characters");
        }
        return password;
    }

    private static String validateCustomAccessKey(String accessKey) {
        String trimmed = accessKey.trim();
        if (!trimmed.matches("[A-Za-z0-9_-]{4,64}")) {
            throw new IllegalArgumentException("Access key must be 4..64 alphanumeric characters");
        }
        return trimmed;
    }

    private String generateAccessKey() {
        StringBuilder sb = new StringBuilder("AKIA");
        for (int i = 0; i < 16; i++) {
            sb.append(KEY_ALPHABET.charAt(secureRandom.nextInt(KEY_ALPHABET.length())));
        }
        return sb.toString();
    }

    private String generateSecretKey() {
        StringBuilder sb = new StringBuilder(40);
        for (int i = 0; i < 40; i++) {
            sb.append(SECRET_ALPHABET.charAt(secureRandom.nextInt(SECRET_ALPHABET.length())));
        }
        return sb.toString();
    }
}
