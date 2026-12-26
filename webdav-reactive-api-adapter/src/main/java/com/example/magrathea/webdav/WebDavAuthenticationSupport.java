package com.example.magrathea.webdav;

import com.example.magrathea.s3api.security.S3CredentialStore;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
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

/**
 * Reactive WebDAV authentication pipeline supporting protected HTTP Basic, bounded
 * non-Servlet Kerberos/SPNEGO Negotiate, and explicit D17 developer-profile opt-in.
 */
public final class WebDavAuthenticationSupport {

    private final WebDavProperties properties;
    private final S3CredentialStore credentialStore;
    private final BoundedSpnegoAuthenticator spnegoAuthenticator;
    private final Clock clock;

    public WebDavAuthenticationSupport(
            WebDavProperties properties,
            S3CredentialStore credentialStore,
            BoundedSpnegoAuthenticator spnegoAuthenticator,
            Clock clock) {
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.credentialStore = credentialStore;
        this.spnegoAuthenticator = spnegoAuthenticator;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    public Mono<AuthResult> authenticate(ServerRequest request) {
        String authHeader = request.headers().firstHeader(HttpHeaders.AUTHORIZATION);
        if (authHeader == null || authHeader.isBlank()) {
            if (properties.isDeveloperProfileEnabled()) {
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
            return Mono.just(verifyBasicCredentials(authHeader.substring("Basic ".length()).trim()));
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

    private AuthResult verifyBasicCredentials(String encoded) {
        if (credentialStore == null) {
            return AuthResult.unauthorized("CREDENTIAL_STORE_UNAVAILABLE");
        }
        final String decoded;
        try {
            decoded = new String(Base64.getDecoder().decode(encoded), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException ex) {
            return AuthResult.unauthorized("MALFORMED_BASIC_HEADER");
        }
        int colon = decoded.indexOf(':');
        if (colon <= 0) {
            return AuthResult.unauthorized("MALFORMED_BASIC_CREDENTIALS");
        }
        String accessKey = decoded.substring(0, colon);
        String secretKey = decoded.substring(colon + 1);
        Optional<S3CredentialStore.Credential> found = credentialStore.findByAccessKey(accessKey);
        if (found.isEmpty()) {
            return AuthResult.unauthorized("INVALID_BASIC_CREDENTIALS");
        }
        S3CredentialStore.Credential credential = found.get();
        boolean secretMatches = MessageDigest.isEqual(
                credential.secretKey().getBytes(StandardCharsets.UTF_8),
                secretKey.getBytes(StandardCharsets.UTF_8));
        if (!secretMatches) {
            return AuthResult.unauthorized("INVALID_BASIC_CREDENTIALS");
        }
        Instant now = clock.instant();
        AuthenticatedIdentity identity = new AuthenticatedIdentity(
                new PrincipalId(credential.principal()),
                CallerType.HUMAN,
                IdentityProvenance.LOCAL,
                Optional.empty(),
                Optional.empty(),
                Optional.of(credential.principal()),
                now,
                Map.of(
                        "auth.mechanism", "basic",
                        "s3.principal", credential.principal(),
                        "s3.accessKey", credential.accessKey()));
        return AuthResult.authenticated(identity, null);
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
