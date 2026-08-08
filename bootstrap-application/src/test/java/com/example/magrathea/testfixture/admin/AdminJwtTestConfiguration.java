package com.example.magrathea.testfixture.admin;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.security.oauth2.jwt.BadJwtException;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder;
import reactor.core.publisher.Mono;

import java.time.Instant;

@TestConfiguration(proxyBeanMethods = false)
public class AdminJwtTestConfiguration {

    public static final String READER_TOKEN = "ep7-reader-jwt";
    public static final String OPERATOR_TOKEN = "ep7-operator-jwt";

    @Bean
    ReactiveJwtDecoder adminTestJwtDecoder() {
        return token -> switch (token) {
            case READER_TOKEN -> Mono.just(jwt(token, "ops-reader", "magrathea.admin.read"));
            case OPERATOR_TOKEN -> Mono.just(jwt(token, "ops-operator",
                "magrathea.admin.read magrathea.admin.write"));
            default -> Mono.error(new BadJwtException("Unknown Admin test JWT"));
        };
    }

    private static Jwt jwt(String token, String subject, String scopes) {
        Instant now = Instant.now();
        return Jwt.withTokenValue(token)
            .header("alg", "RS256")
            .subject(subject)
            .claim("scope", scopes)
            .issuedAt(now.minusSeconds(1))
            .expiresAt(now.plusSeconds(300))
            .build();
    }
}
