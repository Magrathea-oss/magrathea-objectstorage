package com.example.magrathea.identityaccess.application.port;

import com.example.magrathea.identityaccess.domain.WebIdentityTokenClaims;
import reactor.core.publisher.Mono;

/**
 * Verifies signed OpenID Connect (OIDC) JWT tokens ({@code RS256}, {@code EdDSA}, or Post-Quantum
 * {@code ML-DSA-65}) for {@code AssumeRoleWithWebIdentity}.
 */
public interface OidcTokenVerifierPort {

    Mono<WebIdentityTokenClaims> verifyWebIdentityToken(String rawJwt, String expectedAudience);
}
