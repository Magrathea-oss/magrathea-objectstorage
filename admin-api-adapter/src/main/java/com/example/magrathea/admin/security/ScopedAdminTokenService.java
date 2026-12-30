package com.example.magrathea.admin.security;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Wave 5 ({@code KA-5}, {@code REQ-NEW-03}) scoped, TTL-bounded Admin API token issuer and verifier
 * supporting standalone LAN/homelab, {@code magrathea} CLI, and OpenTofu automation without
 * requiring an external OIDC IdP.
 *
 * <p>Supported scopes:
 * <ul>
 *   <li>{@code admin:read} — read-only inspection of {@code GET /admin/**} and {@code HEAD /admin/**}</li>
 *   <li>{@code bucket:manage} — bucket quota/capacity administration ({@code /admin/buckets/**}) and
 *       access-key lifecycle ({@code /admin/security/access-keys/**}) plus {@code admin:read}</li>
 *   <li>{@code admin:write} — full administrative read and mutation authority</li>
 * </ul>
 */
public final class ScopedAdminTokenService {

    public static final String TOKEN_PREFIX = "mgt_adm_";
    public static final String SCOPE_ADMIN_READ = "admin:read";
    public static final String SCOPE_ADMIN_WRITE = "admin:write";
    public static final String SCOPE_BUCKET_MANAGE = "bucket:manage";
    private static final Set<String> VALID_SCOPES = Set.of(
        SCOPE_ADMIN_READ, SCOPE_ADMIN_WRITE, SCOPE_BUCKET_MANAGE);

    private final byte[] hmacSecret48;
    private final Clock clock;
    private final Set<String> revokedTokenIds = ConcurrentHashMap.newKeySet();

    public ScopedAdminTokenService() {
        this(randomSecret(), Clock.systemUTC());
    }

    public ScopedAdminTokenService(Clock clock) {
        this(randomSecret(), clock);
    }

    public ScopedAdminTokenService(byte[] hmacSecret, Clock clock) {
        if (hmacSecret == null || hmacSecret.length < 32) {
            throw new IllegalArgumentException("Admin token HMAC secret must be >= 32 bytes");
        }
        this.hmacSecret48 = hmacSecret.clone();
        this.clock = Objects.requireNonNullElseGet(clock, Clock::systemUTC);
    }

    public record IssuedAdminToken(
            String token,
            String tokenId,
            String principal,
            List<String> scopes,
            Instant issuedAt,
            Instant expiresAt) {
    }

    public record VerifiedAdminToken(
            String tokenId,
            String principal,
            Set<String> scopes,
            Instant expiresAt) {

        public boolean permits(String httpMethod, String path) {
            if (scopes.contains(SCOPE_ADMIN_WRITE)) {
                return true;
            }
            boolean readVerb = "GET".equalsIgnoreCase(httpMethod) || "HEAD".equalsIgnoreCase(httpMethod);
            if (readVerb && (scopes.contains(SCOPE_ADMIN_READ) || scopes.contains(SCOPE_BUCKET_MANAGE))) {
                return true;
            }
            if (scopes.contains(SCOPE_BUCKET_MANAGE)) {
                return path.startsWith("/admin/buckets/")
                    || path.equals("/admin/security/access-keys")
                    || path.startsWith("/admin/security/access-keys/");
            }
            return false;
        }
    }

    public IssuedAdminToken issueToken(String principal, List<String> requestedScopes, Duration ttl) {
        if (principal == null || principal.isBlank()) {
            throw new IllegalArgumentException("principal is required");
        }
        Set<String> normalized = new LinkedHashSet<>();
        if (requestedScopes == null || requestedScopes.isEmpty()) {
            normalized.add(SCOPE_ADMIN_READ);
            normalized.add(SCOPE_ADMIN_WRITE);
        } else {
            for (String s : requestedScopes) {
                if (s == null || s.isBlank()) continue;
                String clean = s.trim();
                if (!VALID_SCOPES.contains(clean)) {
                    throw new IllegalArgumentException("Unsupported admin token scope: " + clean);
                }
                normalized.add(clean);
            }
        }
        if (normalized.isEmpty()) {
            throw new IllegalArgumentException("At least one valid admin scope is required");
        }
        Duration clampedTtl = clampTtl(ttl);
        Instant now = Instant.now(clock);
        Instant exp = now.plus(clampedTtl);
        String jti = UUID.randomUUID().toString();
        String scopeCsv = String.join(",", normalized);

        String payload = String.join("\t",
            jti,
            principal.trim(),
            scopeCsv,
            Long.toString(now.getEpochSecond()),
            Long.toString(exp.getEpochSecond()));
        String payloadB64 = Base64.getUrlEncoder().withoutPadding()
            .encodeToString(payload.getBytes(StandardCharsets.UTF_8));
        String macB64 = Base64.getUrlEncoder().withoutPadding()
            .encodeToString(hmacSha384(payloadB64));

        return new IssuedAdminToken(
            TOKEN_PREFIX + payloadB64 + "." + macB64,
            jti,
            principal.trim(),
            List.copyOf(normalized),
            now,
            exp);
    }

    public Optional<VerifiedAdminToken> verify(String rawToken) {
        if (rawToken == null || !rawToken.startsWith(TOKEN_PREFIX)) {
            return Optional.empty();
        }
        String body = rawToken.substring(TOKEN_PREFIX.length());
        int dot = body.indexOf('.');
        if (dot <= 0 || dot + 1 >= body.length()) {
            return Optional.empty();
        }
        String payloadB64 = body.substring(0, dot);
        String providedMacB64 = body.substring(dot + 1);
        byte[] providedMac;
        try {
            providedMac = Base64.getUrlDecoder().decode(providedMacB64);
        } catch (IllegalArgumentException e) {
            return Optional.empty();
        }
        byte[] expectedMac = hmacSha384(payloadB64);
        if (!MessageDigest.isEqual(expectedMac, providedMac)) {
            return Optional.empty();
        }
        String decoded;
        try {
            decoded = new String(Base64.getUrlDecoder().decode(payloadB64), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            return Optional.empty();
        }
        String[] fields = decoded.split("\t", -1);
        if (fields.length != 5) {
            return Optional.empty();
        }
        String jti = fields[0];
        if (revokedTokenIds.contains(jti)) {
            return Optional.empty();
        }
        Instant exp = Instant.ofEpochSecond(Long.parseLong(fields[4]));
        if (!exp.isAfter(Instant.now(clock))) {
            return Optional.empty();
        }
        Set<String> scopes = new LinkedHashSet<>(Arrays.asList(fields[2].split(",")));
        return Optional.of(new VerifiedAdminToken(jti, fields[1], Set.copyOf(scopes), exp));
    }

    public void revokeTokenId(String jti) {
        if (jti != null && !jti.isBlank()) {
            revokedTokenIds.add(jti.trim());
        }
    }

    private byte[] hmacSha384(String asciiInput) {
        try {
            Mac mac = Mac.getInstance("HmacSHA384");
            mac.init(new SecretKeySpec(hmacSecret48, "HmacSHA384"));
            return mac.doFinal(asciiInput.getBytes(StandardCharsets.US_ASCII));
        } catch (Exception e) {
            throw new IllegalStateException("HmacSHA384 unavailable", e);
        }
    }

    private static Duration clampTtl(Duration requested) {
        if (requested == null) {
            return Duration.ofHours(8);
        }
        long sec = Math.max(30L, Math.min(requested.toSeconds(), 86_400L * 30L));
        return Duration.ofSeconds(sec);
    }

    private static byte[] randomSecret() {
        byte[] s = new byte[48];
        new SecureRandom().nextBytes(s);
        return s;
    }
}
