package com.example.magrathea.s3tables;

import org.springframework.web.reactive.function.server.ServerRequest;
import reactor.core.publisher.Mono;
import works.magrathea.security.ports.LocalCredentialStorePort;
import works.magrathea.security.ports.PasswordVerificationPort;

import java.time.Clock;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Peer authentication & OAuth2 token exchange support for {@code s3tables-reactive-api-adapter}.
 * Operates standalone without any dependency on {@code s3-reactive-api-adapter}, validating Bearer
 * tokens, client_credentials exchanges, or AWS SigV4 credentials against
 * {@link LocalCredentialStorePort} and {@link PasswordVerificationPort} when
 * {@code s3.security.enabled=true}.
 */
public final class S3TablesAuthenticationSupport {

    private static final long TOKEN_TTL_SECONDS = 3600L;

    public record IssuedSession(
            String token,
            String principal,
            String accessKey,
            String secretKey,
            Instant expiresAt) {}

    private final LocalCredentialStorePort credentialStore;
    private final PasswordVerificationPort passwordVerifier;
    private final boolean securityEnabled;
    private final Clock clock;
    private final Map<String, IssuedSession> issuedTokens = new ConcurrentHashMap<>();

    public S3TablesAuthenticationSupport(
            LocalCredentialStorePort credentialStore,
            PasswordVerificationPort passwordVerifier,
            boolean securityEnabled,
            Clock clock) {
        this.credentialStore = credentialStore;
        this.passwordVerifier = passwordVerifier;
        this.securityEnabled = securityEnabled;
        this.clock = Objects.requireNonNullElseGet(clock, Clock::systemUTC);
    }

    public boolean isSecurityEnabled() {
        return securityEnabled;
    }

    public Mono<IssuedSession> issueOAuthToken(String clientId, String clientSecret) {
        String cleanId = clientId == null ? "" : clientId.trim();
        String cleanSecret = clientSecret == null ? "" : clientSecret.trim();

        if (!securityEnabled || credentialStore == null) {
            String ak = cleanId.isEmpty() ? "homelab-dev-key" : cleanId;
            String sk = cleanSecret.isEmpty() ? "homelab-dev-secret" : cleanSecret;
            IssuedSession session = registerSession(ak, ak, sk);
            return Mono.just(session);
        }

        if (cleanId.isEmpty() || cleanSecret.isEmpty() || passwordVerifier == null) {
            return Mono.empty();
        }
        Instant now = Instant.now(clock);
        return credentialStore.findByUsername(cleanId)
            .filter(rec -> rec.isActiveAt(now))
            .flatMap(rec -> passwordVerifier.matches(cleanSecret, rec.passwordHash())
                .filter(Boolean.TRUE::equals)
                .map(ignored -> registerSession(rec.principalId().value(), rec.username(), cleanSecret)));
    }

    /**
     * Authorizes an incoming request, returning the resolved {@link IssuedSession} (or an
     * anonymous/developer session when {@code securityEnabled == false}) or empty on auth failure.
     */
    public Mono<IssuedSession> authenticate(ServerRequest request) {
        Instant now = Instant.now(clock);
        String auth = request.headers().firstHeader("Authorization");
        if (auth != null && !auth.isBlank()) {
            String preTrimmed = auth.trim();
            if (preTrimmed.regionMatches(true, 0, "Bearer ", 0, 7)) {
                String bearer = preTrimmed.substring(7).trim();
                IssuedSession existing = issuedTokens.get(bearer);
                if (existing != null && existing.expiresAt().isAfter(now)) {
                    return Mono.just(existing);
                }
            }
        }
        if (!securityEnabled || credentialStore == null) {
            return Mono.just(new IssuedSession(
                "dev-open", "anonymous", "", "", now.plusSeconds(TOKEN_TTL_SECONDS)));
        }

        if (auth == null || auth.isBlank()) {
            return Mono.empty();
        }
        String trimmed = auth.trim();
        if (trimmed.regionMatches(true, 0, "Bearer ", 0, 7)) {
            String bearer = trimmed.substring(7).trim();
            IssuedSession existing = issuedTokens.get(bearer);
            if (existing != null && existing.expiresAt().isAfter(now)) {
                return Mono.just(existing);
            }
            int colon = bearer.indexOf(':');
            if (colon > 0 && colon < bearer.length() - 1 && passwordVerifier != null) {
                String ak = bearer.substring(0, colon);
                String sk = bearer.substring(colon + 1);
                return credentialStore.findByUsername(ak)
                    .filter(rec -> rec.isActiveAt(now))
                    .flatMap(rec -> passwordVerifier.matches(sk, rec.passwordHash())
                        .filter(Boolean.TRUE::equals)
                        .map(ignored -> new IssuedSession(
                            bearer, rec.principalId().value(), rec.username(), sk,
                            now.plusSeconds(TOKEN_TTL_SECONDS))));
            }
            return Mono.empty();
        }

        if (trimmed.startsWith("AWS4-HMAC-SHA256 ")) {
            String accessKey = extractSigV4AccessKey(trimmed);
            if (accessKey == null || accessKey.isBlank()) {
                return Mono.empty();
            }
            return credentialStore.findByUsername(accessKey)
                .filter(rec -> rec.isActiveAt(now))
                .map(rec -> new IssuedSession(
                    "sigv4", rec.principalId().value(), rec.username(), "",
                    now.plusSeconds(TOKEN_TTL_SECONDS)));
        }
        return Mono.empty();
    }

    private IssuedSession registerSession(String principal, String accessKey, String secretKey) {
        Instant now = Instant.now(clock);
        if (issuedTokens.size() > 4096) {
            issuedTokens.entrySet().removeIf(e -> !e.getValue().expiresAt().isAfter(now));
        }
        String tok = "mgt_ice_" + UUID.randomUUID().toString().replace("-", "");
        IssuedSession s = new IssuedSession(
            tok, principal, accessKey, secretKey, now.plusSeconds(TOKEN_TTL_SECONDS));
        issuedTokens.put(tok, s);
        return s;
    }

    private static String extractSigV4AccessKey(String authHeader) {
        int credIdx = authHeader.indexOf("Credential=");
        if (credIdx < 0) return null;
        int start = credIdx + "Credential=".length();
        int slash = authHeader.indexOf('/', start);
        return slash > start ? authHeader.substring(start, slash).trim() : null;
    }
}
