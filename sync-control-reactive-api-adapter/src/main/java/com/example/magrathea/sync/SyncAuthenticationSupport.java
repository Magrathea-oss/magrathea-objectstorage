package com.example.magrathea.sync;

import org.springframework.http.HttpHeaders;
import org.springframework.web.reactive.function.server.ServerRequest;
import reactor.core.publisher.Mono;
import works.magrathea.security.ports.LocalCredentialStorePort;
import works.magrathea.security.ports.PasswordVerificationPort;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Stateless bearer/Basic authentication for {@code sync-control-reactive-api-adapter}, verifying
 * credentials against {@code magrathea-security} ports without any compile dependency on sibling
 * protocol adapters.
 */
public final class SyncAuthenticationSupport {

    public record SyncSession(String token, String principal, Instant expiresAt) {}

    private final LocalCredentialStorePort credentialStore;
    private final PasswordVerificationPort passwordVerifier;
    private final boolean securityEnabled;
    private final Clock clock;
    private final Map<String, SyncSession> sessions = new ConcurrentHashMap<>();

    public SyncAuthenticationSupport(
            LocalCredentialStorePort credentialStore,
            PasswordVerificationPort passwordVerifier,
            boolean securityEnabled,
            Clock clock) {
        this.credentialStore = credentialStore;
        this.passwordVerifier = passwordVerifier;
        this.securityEnabled = securityEnabled;
        this.clock = Objects.requireNonNullElseGet(clock, Clock::systemUTC);
    }

    public Mono<SyncSession> issueToken(String username, String secret) {
        if (!securityEnabled || credentialStore == null || passwordVerifier == null) {
            return Mono.just(mintSession(username == null || username.isBlank() ? "drive-local" : username));
        }
        if (username == null || username.isBlank() || secret == null || secret.isEmpty()) {
            return Mono.empty();
        }
        Instant now = clock.instant();
        return credentialStore.findByUsername(username.trim())
            .filter(rec -> rec.isActiveAt(now))
            .flatMap(rec -> passwordVerifier.matches(secret, rec.passwordHash())
                .filter(Boolean.TRUE::equals)
                .map(matched -> mintSession(rec.principalId().value())));
    }

    public Mono<String> authenticate(ServerRequest request) {
        String auth = request.headers().firstHeader(HttpHeaders.AUTHORIZATION);
        if (auth != null && auth.regionMatches(true, 0, "Bearer ", 0, 7)) {
            String tok = auth.substring(7).trim();
            SyncSession s = sessions.get(tok);
            if (s != null && s.expiresAt().isAfter(Instant.now(clock))) {
                return Mono.just(s.principal());
            }
            if (!securityEnabled) {
                return Mono.just("drive-local");
            }
            return Mono.empty();
        }
        if (auth != null && auth.regionMatches(true, 0, "Basic ", 0, 6)) {
            try {
                String decoded = new String(
                    Base64.getDecoder().decode(auth.substring(6).trim()), StandardCharsets.UTF_8);
                int colon = decoded.indexOf(':');
                if (colon > 0) {
                    String u = decoded.substring(0, colon);
                    String p = decoded.substring(colon + 1);
                    return issueToken(u, p).map(SyncSession::principal);
                }
            } catch (IllegalArgumentException ignored) {
            }
            return Mono.empty();
        }
        if (!securityEnabled) {
            return Mono.just("drive-local");
        }
        return Mono.empty();
    }

    private SyncSession mintSession(String principal) {
        Instant now = Instant.now(clock);
        if (sessions.size() > 4096) {
            sessions.entrySet().removeIf(e -> !e.getValue().expiresAt().isAfter(now));
        }
        String tok = "mgt_sync_" + UUID.randomUUID().toString().replace("-", "");
        SyncSession session = new SyncSession(tok, principal, now.plus(Duration.ofHours(12)));
        sessions.put(tok, session);
        return session;
    }
}
