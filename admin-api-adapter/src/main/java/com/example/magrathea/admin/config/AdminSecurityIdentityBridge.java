package com.example.magrathea.admin.config;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;
import reactor.core.publisher.Mono;
import works.magrathea.contracts.ServiceAuthority;
import works.magrathea.security.identity.AuthenticatedIdentity;
import works.magrathea.security.identity.AuthorizationDecision;
import works.magrathea.security.identity.IdentityProvenance;
import works.magrathea.security.ports.AuthorizationDecisionPort;
import works.magrathea.security.ports.TokenRevocationPort;

/**
 * Shared identity and authorization bridge for the Object Storage Admin API (G04, D17).
 * Enforces explicit read vs. write scope separation, revocation, and opt-in LAN/homelab
 * developer profile operation without allowing read-only callers to mutate durable state.
 */
public final class AdminSecurityIdentityBridge
        implements AuthorizationDecisionPort<String, AdminSecurityIdentityBridge.AdminAction> {

    public enum AdminAction {
        READ,
        WRITE
    }

    private final TokenRevocationPort revocationPort;
    private final boolean developerProfileEnabled;
    private final Clock clock;

    public AdminSecurityIdentityBridge(
            TokenRevocationPort revocationPort,
            boolean developerProfileEnabled,
            Clock clock) {
        this.revocationPort = Objects.requireNonNull(revocationPort, "revocationPort must not be null");
        this.developerProfileEnabled = developerProfileEnabled;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Override
    public Mono<AuthorizationDecision> evaluate(
            AuthenticatedIdentity identity,
            String resource,
            AdminAction action) {
        Instant now = clock.instant();
        if (identity == null) {
            return Mono.just(AuthorizationDecision.deny(
                    ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                    "ADMIN_AUTHENTICATION_REQUIRED",
                    now));
        }
        if (identity.provenance() == IdentityProvenance.DEVELOPER_PROFILE) {
            return Mono.just(developerProfileEnabled
                    ? AuthorizationDecision.allow(
                            ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                            "ADMIN_DEVELOPER_PROFILE_ALLOWED",
                            now)
                    : AuthorizationDecision.deny(
                            ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                            "ADMIN_DEVELOPER_PROFILE_DISABLED",
                            now));
        }
        String issuer = identity.federatedSubject()
                .map(fs -> fs.issuer())
                .orElse(ServiceAuthority.OBJECT_STORAGE.canonicalServiceName());
        String tokenId = identity.attributes().getOrDefault("token.id", identity.principalId().value());
        return revocationPort.isRevoked(issuer, tokenId)
                .map(revoked -> {
                    if (Boolean.TRUE.equals(revoked)) {
                        return AuthorizationDecision.deny(
                                ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                                "ADMIN_IDENTITY_REVOKED",
                                now);
                    }
                    Set<String> scopes = parseScopes(identity.attributes().get("scopes"));
                    boolean allowed = switch (action) {
                        case READ -> scopes.contains(AdminSecurityConfig.READ_AUTHORITY)
                                || scopes.contains(AdminSecurityConfig.WRITE_AUTHORITY);
                        case WRITE -> scopes.contains(AdminSecurityConfig.WRITE_AUTHORITY);
                    };
                    return allowed
                            ? AuthorizationDecision.allow(
                                    ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                                    "ADMIN_SCOPE_ALLOWED:" + action.name(),
                                    now)
                            : AuthorizationDecision.deny(
                                    ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                                    "ADMIN_SCOPE_DENIED:" + action.name(),
                                    now);
                });
    }

    public <T> Mono<T> guardAdminOperation(
            AuthenticatedIdentity identity,
            String resource,
            AdminAction action,
            Supplier<Mono<T>> operation) {
        return evaluate(identity, resource, action)
                .flatMap(decision -> {
                    if (!decision.isAllowed()) {
                        return Mono.error(new IllegalStateException("Admin operation denied: " + decision.reasonCode()));
                    }
                    return operation.get();
                });
    }

    private static Set<String> parseScopes(String rawScopes) {
        if (rawScopes == null || rawScopes.isBlank()) {
            return Set.of();
        }
        return Set.of(rawScopes.split("\\s*,\\s*"));
    }
}
