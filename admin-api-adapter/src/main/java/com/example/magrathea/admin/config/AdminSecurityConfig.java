package com.example.magrathea.admin.config;

import com.example.magrathea.admin.security.ScopedAdminTokenService;
import com.example.magrathea.admin.security.ScopedAdminTokenWebFilter;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpMethod;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.security.web.server.context.NoOpServerSecurityContextRepository;
import org.springframework.security.web.server.util.matcher.ServerWebExchangeMatcher;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;

/** Spring Security Reactive boundary for the independently hosted Admin API. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "admin.api.enabled", havingValue = "true", matchIfMissing = true)
public class AdminSecurityConfig {

    public static final String READ_AUTHORITY = "SCOPE_magrathea.admin.read";
    public static final String WRITE_AUTHORITY = "SCOPE_magrathea.admin.write";
    public static final String BUCKET_MANAGE_AUTHORITY = "SCOPE_magrathea.bucket.manage";
    public static final String BOUNDARY_ATTRIBUTE = AdminSecurityConfig.class.getName() + ".boundary";

    private static final ServerWebExchangeMatcher ADMIN_BOUNDARY = exchange ->
        Boolean.TRUE.equals(exchange.getAttribute(BOUNDARY_ATTRIBUTE))
            ? ServerWebExchangeMatcher.MatchResult.match()
            : ServerWebExchangeMatcher.MatchResult.notMatch();

    @Bean
    @ConditionalOnMissingBean(ScopedAdminTokenService.class)
    public ScopedAdminTokenService scopedAdminTokenService(
            @Value("${admin.security.scoped-tokens.secret:}") String configuredSecret,
            ObjectProvider<Clock> clocks) {
        if (configuredSecret != null && !configuredSecret.isBlank()) {
            try {
                byte[] derived = MessageDigest.getInstance("SHA-384")
                    .digest(configuredSecret.trim().getBytes(StandardCharsets.UTF_8));
                return new ScopedAdminTokenService(derived, clocks.getIfAvailable(Clock::systemUTC));
            } catch (Exception e) {
                throw new IllegalStateException("SHA-384 unavailable", e);
            }
        }
        return new ScopedAdminTokenService(clocks.getIfAvailable(Clock::systemUTC));
    }

    @Bean
    public ScopedAdminTokenWebFilter scopedAdminTokenWebFilter(
            ScopedAdminTokenService tokenService,
            @Value("${admin.security.scoped-tokens.enabled:false}") boolean requireScopedTokens) {
        return new ScopedAdminTokenWebFilter(tokenService, requireScopedTokens);
    }

    @Bean(name = "adminSecurityWebFilterChain")
    @Order(10)
    @ConditionalOnProperty(name = "admin.security.enabled", havingValue = "false", matchIfMissing = true)
    @ConditionalOnMissingBean(name = "adminSecurityWebFilterChain")
    public SecurityWebFilterChain trustedAdminSecurityWebFilterChain() {
        return common(ServerHttpSecurity.http())
            .authorizeExchange(exchanges -> exchanges.anyExchange().permitAll())
            .build();
    }

    @Bean(name = "adminSecurityWebFilterChain")
    @Order(10)
    @ConditionalOnProperty(name = "admin.security.enabled", havingValue = "true")
    @ConditionalOnMissingBean(name = "adminSecurityWebFilterChain")
    public SecurityWebFilterChain securedAdminSecurityWebFilterChain(ReactiveJwtDecoder jwtDecoder) {
        return common(ServerHttpSecurity.http())
            .securityContextRepository(NoOpServerSecurityContextRepository.getInstance())
            .authorizeExchange(exchanges -> exchanges
                .pathMatchers(HttpMethod.OPTIONS, "/admin/**").permitAll()
                .pathMatchers("/admin/health", "/admin/live", "/admin/ready").permitAll()
                .pathMatchers(HttpMethod.GET, "/admin/**")
                    .hasAnyAuthority(READ_AUTHORITY, WRITE_AUTHORITY)
                .pathMatchers(HttpMethod.HEAD, "/admin/**")
                    .hasAnyAuthority(READ_AUTHORITY, WRITE_AUTHORITY)
                .pathMatchers("/admin/**").hasAuthority(WRITE_AUTHORITY)
                .anyExchange().permitAll())
            .oauth2ResourceServer(resourceServer ->
                resourceServer.jwt(jwt -> jwt.jwtDecoder(jwtDecoder)))
            .build();
    }

    private static ServerHttpSecurity common(ServerHttpSecurity http) {
        return http
            .securityMatcher(ADMIN_BOUNDARY)
            .csrf(ServerHttpSecurity.CsrfSpec::disable)
            .httpBasic(ServerHttpSecurity.HttpBasicSpec::disable)
            .formLogin(ServerHttpSecurity.FormLoginSpec::disable)
            .logout(ServerHttpSecurity.LogoutSpec::disable);
    }
}
