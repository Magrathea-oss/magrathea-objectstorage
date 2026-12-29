package com.example.magrathea.admin.application.port;

import reactor.core.publisher.Mono;

import java.util.List;

/**
 * Hexagonal port for human user accounts, S3 access keys, console session login,
 * and simple bucket-scoped permission administration on the dedicated Admin Control Plane.
 *
 * <p>Never exposes stored passwords or secret keys in list responses and never exposes
 * bucket contents or objects.</p>
 */
public interface AdminS3AccessControlProvider {

    Mono<AccessKeyInventory> listAccessKeys();

    Mono<CreatedAccessKey> createAccessKey(CreateAccessKeyRequest request);

    Mono<AccessKeySummary> updateGrants(String accessKey, List<BucketGrant> grants);

    Mono<AccessKeySummary> revokeAccessKey(String accessKey);

    default Mono<UserInventory> listUsers() {
        return Mono.just(new UserInventory(false, false, "", List.of()));
    }

    default Mono<UserSummary> createUser(CreateUserRequest request) {
        return Mono.error(new IllegalStateException("Human user management is not configured"));
    }

    default Mono<UserSummary> updateUserPassword(String username, String newPassword) {
        return Mono.error(new IllegalStateException("Human user management is not configured"));
    }

    default Mono<UserSummary> revokeUser(String username) {
        return Mono.error(new IllegalStateException("Human user management is not configured"));
    }

    default Mono<AuthenticatedConsoleSession> authenticateSession(ConsoleLoginRequest request) {
        return Mono.error(new SecurityException("Console session authentication is not available"));
    }

    record BucketGrant(
            String bucket,
            String keyPrefix,
            String permission) {
    }

    record PolicyRuleSummary(
            String effect,
            String action,
            String bucket,
            String keyPrefix) {
    }

    record AccessKeySummary(
            String accessKey,
            String principal,
            String accountType,
            boolean revoked,
            boolean mutable,
            List<PolicyRuleSummary> rules) {

        public AccessKeySummary(
                String accessKey,
                String principal,
                boolean revoked,
                boolean mutable,
                List<PolicyRuleSummary> rules) {
            this(accessKey, principal, "SERVICE_KEY", revoked, mutable, rules);
        }
    }

    record AccessKeyInventory(
            boolean durableMutationSupported,
            List<AccessKeySummary> accessKeys) {
    }

    record CreateAccessKeyRequest(
            String principal,
            String accessKey,
            List<BucketGrant> grants) {
    }

    record CreatedAccessKey(
            String accessKey,
            String secretKey,
            String principal,
            List<PolicyRuleSummary> rules) {
    }

    record UserSummary(
            String username,
            String principal,
            boolean revoked,
            boolean mutable,
            List<PolicyRuleSummary> rules) {
    }

    record UserInventory(
            boolean durableMutationSupported,
            boolean quickConnectAvailable,
            String quickConnectPrincipal,
            List<UserSummary> users) {
    }

    record CreateUserRequest(
            String username,
            String password,
            List<BucketGrant> grants) {
    }

    record ConsoleLoginRequest(
            String username,
            String password,
            boolean quickConnect) {
    }

    record AuthenticatedConsoleSession(
            String accountType,
            String principal,
            String accessKey,
            String secretKey,
            String region,
            List<PolicyRuleSummary> rules) {
    }
}
