package com.example.magrathea.webdav;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.Base64;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.springframework.http.HttpHeaders;
import org.springframework.web.reactive.function.server.ServerRequest;
import reactor.core.publisher.Mono;
import works.magrathea.security.identity.AuthenticatedIdentity;
import works.magrathea.security.identity.CallerType;
import works.magrathea.security.identity.IdentityProvenance;
import works.magrathea.security.identity.PrincipalId;
import works.magrathea.security.ports.LocalCredentialStorePort;
import works.magrathea.security.ports.PasswordVerificationPort;

/**
 * Reactive WebDAV authentication pipeline supporting protected HTTP Basic, bounded
 * non-Servlet Kerberos/SPNEGO Negotiate, and explicit D17 developer-profile opt-in.
 *
 * <p>Consumes standard {@link LocalCredentialStorePort} and {@link PasswordVerificationPort}
 * from {@code magrathea-security-reactive-ports} so WebDAV remains a pure peer sibling adapter
 * with zero dependency on {@code s3-reactive-api-adapter} and zero modifications to
 * {@code object-store-reactive-application}.</p>
 */
public final class WebDavAuthenticationSupport {

    private final WebDavProperties properties;
    private final LocalCredentialStorePort credentialStorePort;
    private final PasswordVerificationPort passwordVerificationPort;
    private final boolean securityEnabled;
    private final BoundedSpnegoAuthenticator spnegoAuthenticator;
    private final Clock clock;

    public WebDavAuthenticationSupport(
            WebDavProperties properties,
            LocalCredentialStorePort credentialStorePort,
            PasswordVerificationPort passwordVerificationPort,
            boolean securityEnabled,
            BoundedSpnegoAuthenticator spnegoAuthenticator,
            Clock clock) {
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.credentialStorePort = credentialStorePort;
        this.passwordVerificationPort = passwordVerificationPort;
        this.securityEnabled = securityEnabled;
        this.spnegoAuthenticator = spnegoAuthenticator;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    public Mono<AuthResult> authenticate(ServerRequest request) {
        String authHeader = request.headers().firstHeader(HttpHeaders.AUTHORIZATION);
        if (authHeader == null || authHeader.isBlank()) {
            if (properties.isDeveloperProfileEnabled() || !securityEnabled) {
                Instant now = clock.instant();
                return Mono.just(AuthResult.authenticated(
                        AuthenticatedIdentity.developerProfile(
                                new PrincipalId(properties.getDeveloperPrincipal()),
                                "WebDAV Developer Profile",
                                now),
                        null));
            }
            return Mono.just(AuthResult.unauthorized("AUTHENTICATION_REQUIRED"));
        }

        String lower = authHeader.toLowerCase(Locale.ROOT);
        if (lower.startsWith("negotiate")) {
            if (!properties.isSpnegoEnabled() || spnegoAuthenticator == null) {
                return Mono.just(AuthResult.unauthorized("SPNEGO_DISABLED"));
            }
            return spnegoAuthenticator.authenticateNegotiateHeader(authHeader)
                    .map(outcome -> switch (outcome.status()) {
                        case ACCEPTED -> AuthResult.authenticated(outcome.identity(), outcome.negotiateResponseToken());
                        case REJECTED -> AuthResult.unauthorized(outcome.reason());
                        case OVERLOADED -> AuthResult.serviceUnavailable(outcome.reason());
                    });
        }

        if (lower.startsWith("basic ")) {
            if (!properties.isBasicEnabled()) {
                return Mono.just(AuthResult.unauthorized("BASIC_DISABLED"));
            }
            if (!isProtectedTransport(request)) {
                return Mono.just(AuthResult.unauthorized("BASIC_REQUIRES_PROTECTED_TRANSPORT"));
            }
            return verifyBasicCredentials(authHeader.substring("Basic ".length()).trim());
        }

        return Mono.just(AuthResult.unauthorized("UNSUPPORTED_AUTH_SCHEME"));
    }

    public String wwwAuthenticateChallenge() {
        if (properties.isSpnegoEnabled() && properties.isBasicEnabled()) {
            return "Negotiate, Basic realm=\"Magrathea WebDAV\"";
        }
        if (properties.isSpnegoEnabled()) {
            return "Negotiate";
        }
        return "Basic realm=\"Magrathea WebDAV\"";
    }

    private Mono<AuthResult> verifyBasicCredentials(String encoded) {
        if (credentialStorePort == null || passwordVerificationPort == null) {
            return Mono.just(AuthResult.unauthorized("CREDENTIAL_STORE_UNAVAILABLE"));
        }
        final String decoded;
        try {
            decoded = new String(Base64.getDecoder().decode(encoded), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException ex) {
            return Mono.just(AuthResult.unauthorized("MALFORMED_BASIC_HEADER"));
        }
        int colon = decoded.indexOf(':');
        if (colon <= 0) {
            return Mono.just(AuthResult.unauthorized("MALFORMED_BASIC_CREDENTIALS"));
        }
        String accessKey = decoded.substring(0, colon);
        String secretKey = decoded.substring(colon + 1);
        Instant now = clock.instant();
        return credentialStorePort.findByUsername(accessKey)
                .filter(record -> record.isActiveAt(now))
                .flatMap(record -> passwordVerificationPort.matches(secretKey, record.passwordHash())
                        .map(matched -> {
                            if (!Boolean.TRUE.equals(matched)) {
                                return AuthResult.unauthorized("INVALID_BASIC_CREDENTIALS");
                            }
                            String principal = record.principalId().value();
                            AuthenticatedIdentity identity = new AuthenticatedIdentity(
                                    record.principalId(),
                                    CallerType.HUMAN,
                                    IdentityProvenance.LOCAL,
                                    Optional.empty(),
                                    Optional.empty(),
                                    Optional.of(principal),
                                    now,
                                    Map.of(
                                            "auth.mechanism", "basic",
                                            "s3.principal", principal,
                                            "s3.accessKey", record.username()));
                            return AuthResult.authenticated(identity, null);
                        }))
                .defaultIfEmpty(AuthResult.unauthorized("INVALID_BASIC_CREDENTIALS"));
    }

    private boolean isProtectedTransport(ServerRequest request) {
        String scheme = request.uri().getScheme();
        if ("https".equalsIgnoreCase(scheme)) {
            return true;
        }
        if (properties.isTrustForwardedProto()) {
            String forwarded = request.headers().firstHeader("X-Forwarded-Proto");
            if (forwarded != null && "https".equalsIgnoreCase(forwarded.trim())) {
                return true;
            }
        }
        if (properties.isAllowInsecureLoopback()) {
            Optional<InetSocketAddress> remote = request.remoteAddress();
            if (remote.isPresent()) {
                InetAddress address = remote.get().getAddress();
                if (address != null && address.isLoopbackAddress()) {
                    return true;
                }
            }
        }
        return false;
    }

    public enum Status {
        AUTHENTICATED,
        UNAUTHORIZED,
        SERVICE_UNAVAILABLE
    }

    public record AuthResult(
            Status status,
            AuthenticatedIdentity identity,
            String negotiateResponseToken,
            String reason) {

        static AuthResult authenticated(AuthenticatedIdentity identity, String negotiateResponseToken) {
            return new AuthResult(Status.AUTHENTICATED, identity, negotiateResponseToken, null);
        }

        static AuthResult unauthorized(String reason) {
            return new AuthResult(Status.UNAUTHORIZED, null, null, reason);
        }

        static AuthResult serviceUnavailable(String reason) {
            return new AuthResult(Status.SERVICE_UNAVAILABLE, null, null, reason);
        }
    }
}
