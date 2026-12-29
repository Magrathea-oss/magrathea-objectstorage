package com.example.magrathea.webdav;

import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.annotation.Order;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpMethod;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.security.web.server.context.NoOpServerSecurityContextRepository;
import org.springframework.security.web.server.firewall.ServerWebExchangeFirewall;
import org.springframework.security.web.server.firewall.StrictServerWebExchangeFirewall;
import org.springframework.security.web.server.util.matcher.ServerWebExchangeMatchers;
import org.springframework.web.reactive.function.server.RequestPredicate;
import org.springframework.web.reactive.function.server.RequestPredicates;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;
import works.magrathea.contracts.ServiceAuthority;
import works.magrathea.security.identity.AuthorizationDecision;
import works.magrathea.security.ports.AuthorizationDecisionPort;
import works.magrathea.security.ports.LocalCredentialStorePort;
import works.magrathea.security.ports.PasswordVerificationPort;

/**
 * Spring Boot auto-configuration wiring the pure peer WebDAV inbound adapter onto
 * untouched {@code object-store-reactive-application} services and {@code magrathea-security}
 * ports, with zero compile or runtime dependency on {@code s3-reactive-api-adapter}.
 */
@AutoConfiguration
@EnableConfigurationProperties(WebDavProperties.class)
public class WebDavAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(SpnegoTokenVerifier.class)
    @ConditionalOnProperty(prefix = "webdav.api", name = "enabled", havingValue = "true")
    public SpnegoTokenVerifier spnegoTokenVerifier() {
        return new GssApiSpnegoTokenVerifier();
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(BoundedSpnegoAuthenticator.class)
    @ConditionalOnProperty(prefix = "webdav.api", name = "enabled", havingValue = "true")
    public BoundedSpnegoAuthenticator boundedSpnegoAuthenticator(
            SpnegoTokenVerifier verifier,
            WebDavProperties properties) {
        return new BoundedSpnegoAuthenticator(
                verifier,
                properties.getSpnegoMaxConcurrency(),
                properties.getSpnegoMaxQueueCapacity(),
                Duration.ofMillis(properties.getSpnegoTimeoutMillis()),
                Clock.systemUTC());
    }

    @Bean
    @ConditionalOnMissingBean(WebDavPathMapper.class)
    @ConditionalOnProperty(prefix = "webdav.api", name = "enabled", havingValue = "true")
    public WebDavPathMapper webDavPathMapper(WebDavProperties properties) {
        return new WebDavPathMapper(properties.getBasePath());
    }

    @Bean
    @ConditionalOnMissingBean(WebDavAuthenticationSupport.class)
    @ConditionalOnProperty(prefix = "webdav.api", name = "enabled", havingValue = "true")
    public WebDavAuthenticationSupport webDavAuthenticationSupport(
            WebDavProperties properties,
            ObjectProvider<LocalCredentialStorePort> credentialStores,
            ObjectProvider<PasswordVerificationPort> passwordVerifiers,
            Environment environment,
            BoundedSpnegoAuthenticator spnegoAuthenticator) {
        boolean securityEnabled = environment.getProperty("s3.security.enabled", Boolean.class, false);
        return new WebDavAuthenticationSupport(
                properties,
                credentialStores.getIfAvailable(),
                passwordVerifiers.getIfAvailable(),
                securityEnabled,
                spnegoAuthenticator,
                Clock.systemUTC());
    }

    @Bean
    @ConditionalOnMissingBean(ServerWebExchangeFirewall.class)
    @ConditionalOnProperty(prefix = "webdav.api", name = "enabled", havingValue = "true")
    public ServerWebExchangeFirewall webDavServerWebExchangeFirewall() {
        StrictServerWebExchangeFirewall firewall = new StrictServerWebExchangeFirewall();
        firewall.setAllowedHttpMethods(List.of(
                HttpMethod.GET,
                HttpMethod.HEAD,
                HttpMethod.POST,
                HttpMethod.PUT,
                HttpMethod.DELETE,
                HttpMethod.PATCH,
                HttpMethod.OPTIONS,
                HttpMethod.TRACE,
                HttpMethod.valueOf("PROPFIND"),
                HttpMethod.valueOf("PROPPATCH"),
                HttpMethod.valueOf("MKCOL"),
                HttpMethod.valueOf("COPY"),
                HttpMethod.valueOf("MOVE"),
                HttpMethod.valueOf("LOCK"),
                HttpMethod.valueOf("UNLOCK")));
        return firewall;
    }

    @Bean
    @ConditionalOnMissingBean(WebDavReactiveHandler.class)
    @ConditionalOnProperty(prefix = "webdav.api", name = "enabled", havingValue = "true")
    public WebDavReactiveHandler webDavReactiveHandler(
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService,
            @Qualifier("objectStoreAuthorizationDecisionPort")
            ObjectProvider<AuthorizationDecisionPort<Map<String, String>, String>> authorizerPorts,
            WebDavAuthenticationSupport authSupport,
            WebDavPathMapper pathMapper,
            WebDavProperties properties) {
        AuthorizationDecisionPort<Map<String, String>, String> authorizer =
                authorizerPorts.getIfAvailable(() -> (identity, resource, action) -> Mono.just(
                        AuthorizationDecision.allow(
                                ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                                "DEFAULT_ALLOW",
                                Instant.now())));
        return new WebDavReactiveHandler(
                bucketService,
                objectService,
                authorizer,
                authSupport,
                pathMapper,
                properties);
    }

    @Bean(name = "webDavSecurityWebFilterChain")
    @Order(5)
    @ConditionalOnProperty(prefix = "webdav.api", name = "enabled", havingValue = "true")
    public SecurityWebFilterChain webDavSecurityWebFilterChain(
            ServerHttpSecurity http,
            WebDavProperties properties) {
        String base = properties.getBasePath();
        return http
                .securityMatcher(ServerWebExchangeMatchers.pathMatchers(base, base + "/**"))
                .securityContextRepository(NoOpServerSecurityContextRepository.getInstance())
                .requestCache(ServerHttpSecurity.RequestCacheSpec::disable)
                .csrf(ServerHttpSecurity.CsrfSpec::disable)
                .httpBasic(ServerHttpSecurity.HttpBasicSpec::disable)
                .formLogin(ServerHttpSecurity.FormLoginSpec::disable)
                .logout(ServerHttpSecurity.LogoutSpec::disable)
                .authorizeExchange(exchanges -> exchanges.anyExchange().permitAll())
                .build();
    }

    @Bean
    @Order(-10)
    @ConditionalOnProperty(prefix = "webdav.api", name = "enabled", havingValue = "true")
    public RouterFunction<ServerResponse> webDavRouterFunction(
            WebDavProperties properties,
            WebDavReactiveHandler handler) {
        String base = properties.getBasePath();
        RequestPredicate predicate = RequestPredicates.path(base)
                .or(RequestPredicates.path(base + "/"))
                .or(RequestPredicates.path(base + "/**"));
        return RouterFunctions.route(predicate, handler::handle);
    }
}
