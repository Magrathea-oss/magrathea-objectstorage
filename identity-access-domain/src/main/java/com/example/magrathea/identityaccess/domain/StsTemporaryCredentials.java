package com.example.magrathea.identityaccess.domain;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Short-lived AWS STS-compatible temporary credentials ({@code ASIA...}) issued after successful
 * OIDC {@code AssumeRoleWithWebIdentity}, LDAP/AD directory bind, or Kerberos/SPNEGO ticket
 * exchange.
 */
public record StsTemporaryCredentials(
        String accessKeyId,
        String secretAccessKey,
        String sessionToken,
        String assumedRoleArn,
        String assumedRoleUserId,
        String principalSubject,
        String identityProvider,
        Map<String, String> principalTags,
        Instant issuedAt,
        Instant expiresAt) {

    public StsTemporaryCredentials {
        if (accessKeyId == null || !accessKeyId.startsWith("ASIA")) {
            throw new IllegalArgumentException("STS temporary accessKeyId must start with ASIA");
        }
        if (secretAccessKey == null || secretAccessKey.isBlank()) {
            throw new IllegalArgumentException("secretAccessKey is required");
        }
        if (sessionToken == null || sessionToken.isBlank()) {
            throw new IllegalArgumentException("sessionToken is required");
        }
        Objects.requireNonNull(assumedRoleArn, "assumedRoleArn");
        Objects.requireNonNull(principalSubject, "principalSubject");
        Objects.requireNonNull(identityProvider, "identityProvider");
        Objects.requireNonNull(issuedAt, "issuedAt");
        Objects.requireNonNull(expiresAt, "expiresAt");
        if (!expiresAt.isAfter(issuedAt)) {
            throw new IllegalArgumentException("expiresAt must be after issuedAt");
        }
        principalTags = principalTags == null
            ? Map.of() : Map.copyOf(new LinkedHashMap<>(principalTags));
    }

    public boolean isValidAt(Instant instant) {
        return !instant.isBefore(issuedAt) && instant.isBefore(expiresAt);
    }
}
