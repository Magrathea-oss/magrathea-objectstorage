package com.example.magrathea.identityaccess.domain;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Verified OpenID Connect (OIDC) JWT claims extracted during {@code AssumeRoleWithWebIdentity}.
 */
public record WebIdentityTokenClaims(
        String issuer,
        String subject,
        String audience,
        Instant issuedAt,
        Instant expiresAt,
        List<String> groups,
        Map<String, String> attributes) {

    public WebIdentityTokenClaims {
        if (issuer == null || issuer.isBlank()) {
            throw new IllegalArgumentException("OIDC issuer is required");
        }
        if (subject == null || subject.isBlank()) {
            throw new IllegalArgumentException("OIDC subject is required");
        }
        Objects.requireNonNull(issuedAt, "issuedAt");
        Objects.requireNonNull(expiresAt, "expiresAt");
        groups = groups == null ? List.of() : List.copyOf(groups);
        attributes = attributes == null ? Map.of() : Map.copyOf(new LinkedHashMap<>(attributes));
    }

    public boolean isExpiredAt(Instant now) {
        return !expiresAt.isAfter(now);
    }
}
