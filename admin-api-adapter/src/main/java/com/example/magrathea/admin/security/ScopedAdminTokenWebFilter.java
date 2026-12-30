package com.example.magrathea.admin.security;

import com.example.magrathea.admin.config.AdminSecurityConfig;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.Optional;

/**
 * Enforces {@link ScopedAdminTokenService} bearer tokens ({@code mgt_adm_...}) strictly on the
 * Admin boundary ({@link AdminSecurityConfig#BOUNDARY_ATTRIBUTE}).
 *
 * <ul>
 *   <li>When {@code requireScopedTokens == true} ({@code admin.security.scoped-tokens.enabled=true}),
 *       every {@code /admin/**} route except {@code /admin/health}, {@code /admin/live},
 *       {@code /admin/ready}, {@code POST /admin/security/session}, and {@code OPTIONS} requires a
 *       valid non-expired {@code Authorization: Bearer mgt_adm_...} token with matching scope.</li>
 *   <li>Even when {@code requireScopedTokens == false}, ANY caller presenting an
 *       {@code Authorization: Bearer mgt_adm_...} token has its signature, expiry, and scope
 *       verified fail-closed ({@code 401} / {@code 403}).</li>
 * </ul>
 */
public final class ScopedAdminTokenWebFilter implements WebFilter, Ordered {

    private final ScopedAdminTokenService tokenService;
    private final boolean requireScopedTokens;

    public ScopedAdminTokenWebFilter(ScopedAdminTokenService tokenService, boolean requireScopedTokens) {
        this.tokenService = Objects.requireNonNull(tokenService, "tokenService");
        this.requireScopedTokens = requireScopedTokens;
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 25;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        if (!Boolean.TRUE.equals(exchange.getAttribute(AdminSecurityConfig.BOUNDARY_ATTRIBUTE))) {
            return chain.filter(exchange);
        }
        String path = exchange.getRequest().getPath().value();
        HttpMethod method = exchange.getRequest().getMethod();
        if (HttpMethod.OPTIONS.equals(method)
                || "/admin/health".equals(path)
                || "/admin/live".equals(path)
                || "/admin/ready".equals(path)
                || (HttpMethod.POST.equals(method) && "/admin/security/session".equals(path))
                || !path.startsWith("/admin")) {
            return chain.filter(exchange);
        }

        String auth = exchange.getRequest().getHeaders().getFirst(HttpHeaders.AUTHORIZATION);
        boolean hasBearerScopedToken = auth != null
            && auth.regionMatches(true, 0, "Bearer ", 0, 7)
            && auth.substring(7).trim().startsWith(ScopedAdminTokenService.TOKEN_PREFIX);

        if (!hasBearerScopedToken) {
            if (!requireScopedTokens) {
                return chain.filter(exchange);
            }
            return rejectJson(
                exchange,
                HttpStatus.UNAUTHORIZED,
                "Bearer realm=\"magrathea-admin\"",
                "admin-token-required",
                "Scoped Admin API bearer token (mgt_adm_...) is required");
        }

        String rawToken = auth.substring(7).trim();
        Optional<ScopedAdminTokenService.VerifiedAdminToken> verifiedOpt = tokenService.verify(rawToken);
        if (verifiedOpt.isEmpty()) {
            return rejectJson(
                exchange,
                HttpStatus.UNAUTHORIZED,
                "Bearer error=\"invalid_token\"",
                "invalid-or-expired-admin-token",
                "Scoped Admin API bearer token is invalid, revoked, or expired");
        }

        ScopedAdminTokenService.VerifiedAdminToken verified = verifiedOpt.get();
        String methodName = method != null ? method.name() : "GET";
        if (!verified.permits(methodName, path)) {
            return rejectJson(
                exchange,
                HttpStatus.FORBIDDEN,
                "Bearer error=\"insufficient_scope\"",
                "insufficient-admin-token-scope",
                "Token scopes " + verified.scopes() + " do not authorize " + methodName + " " + path);
        }

        return chain.filter(exchange);
    }

    private static Mono<Void> rejectJson(
            ServerWebExchange exchange,
            HttpStatus status,
            String wwwAuthenticate,
            String code,
            String message) {
        exchange.getResponse().setStatusCode(status);
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
        if (wwwAuthenticate != null) {
            exchange.getResponse().getHeaders().set(HttpHeaders.WWW_AUTHENTICATE, wwwAuthenticate);
        }
        String json = "{\"error\":{\"code\":\"" + code + "\",\"message\":\""
            + message.replace("\"", "'") + "\"}}";
        DataBuffer buf = exchange.getResponse().bufferFactory().wrap(json.getBytes(StandardCharsets.UTF_8));
        return exchange.getResponse().writeWith(Mono.just(buf));
    }
}
