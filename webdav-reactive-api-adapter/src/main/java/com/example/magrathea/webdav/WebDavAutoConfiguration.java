package com.example.magrathea.webdav;

import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.security.ObjectStoreApplicationAuthorizer;
import com.example.magrathea.s3api.security.S3CredentialStore;
import com.example.magrathea.s3api.security.S3SecurityAuthorizer;
import com.example.magrathea.s3api.security.S3SecurityProperties;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.annotation.Order;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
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

/**
 * Spring Boot auto-configuration wiring the reactive WebDAV adapter and shared advisory
 * lock registry onto the single {@link ObjectStoreApplicationAuthorizer} and reactive
 * S3 application services (G10, ADR 0123).
 */
@AutoConfiguration
@EnableConfigurationProperties(WebDavProperties.class)
public class WebDavAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(WebDavLockRegistry.class)
    public WebDavLockRegistry webDavLockRegistry(WebDavProperties properties) {
        return new WebDavLockRegistry(
                properties.getMaxLocks(),
                Duration.ofSeconds(properties.getDefaultLockTtlSeconds()),
                Duration.ofSeconds(properties.getMaxLockTtlSeconds()),
                Clock.systemUTC());
    }

    @Bean
    @ConditionalOnMissingBean(ObjectStoreApplicationAuthorizer.class)
    public ObjectStoreApplicationAuthorizer objectStoreApplicationAuthorizer(
            ObjectProvider<S3SecurityAuthorizer> s3AuthorizerProvider,
            ObjectProvider<S3SecurityProperties> s3PropertiesProvider,
            WebDavProperties webDavProperties,
            Environment environment) {
        S3SecurityAuthorizer s3Authorizer = s3AuthorizerProvider.getIfAvailable(() -> {
            S3SecurityProperties props = s3PropertiesProvider.getIfAvailable(S3SecurityProperties::new);
            return new S3SecurityAuthorizer(props);
        });
        boolean developerEnabled = webDavProperties.isDeveloperProfileEnabled()
                || environment.acceptsProfiles(Profiles.of("developer"));
        return new ObjectStoreApplicationAuthorizer(
                s3Authorizer,
                works.magrathea.security.ports.TokenRevocationPort.noneRevoked(),
                works.magrathea.security.ports.SecurityAuditPort.noOp(),
                developerEnabled,
                Clock.systemUTC());
    }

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
            ObjectProvider<S3CredentialStore> credentialStoreProvider,
            ObjectProvider<S3SecurityProperties> s3PropertiesProvider,
            BoundedSpnegoAuthenticator spnegoAuthenticator) {
        S3CredentialStore credentialStore = credentialStoreProvider.getIfAvailable(() -> {
            S3SecurityProperties s3Props = s3PropertiesProvider.getIfAvailable(S3SecurityProperties::new);
            return new S3CredentialStore(s3Props);
        });
        return new WebDavAuthenticationSupport(
                properties,
                credentialStore,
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
                HttpMethod.valueOf("MKCOL"),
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
            ObjectStoreApplicationAuthorizer authorizer,
            WebDavAuthenticationSupport authSupport,
            WebDavPathMapper pathMapper,
            WebDavLockRegistry lockRegistry) {
        return new WebDavReactiveHandler(
                bucketService,
                objectService,
                authorizer,
                authSupport,
                pathMapper,
                lockRegistry);
    }

    @Bean(name = "webDavSecurityWebFilterChain")
    @Order(10)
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

    @Bean(name = "webDavRoutes")
    @Order(-10)
    @ConditionalOnProperty(prefix = "webdav.api", name = "enabled", havingValue = "true")
    public RouterFunction<ServerResponse> webDavRoutes(
            WebDavProperties properties,
            WebDavReactiveHandler handler) {
        String base = properties.getBasePath();
        RequestPredicate matchesBase = RequestPredicates.path(base)
                .or(RequestPredicates.path(base + "/"))
                .or(RequestPredicates.path(base + "/**"));
        return RouterFunctions.route(matchesBase, handler::handle);
    }
}
