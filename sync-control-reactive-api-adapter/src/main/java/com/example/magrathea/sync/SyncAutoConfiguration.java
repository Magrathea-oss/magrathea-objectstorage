package com.example.magrathea.sync;

import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.annotation.Order;
import org.springframework.core.env.Environment;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.security.web.server.context.NoOpServerSecurityContextRepository;
import org.springframework.security.web.server.util.matcher.ServerWebExchangeMatchers;
import org.springframework.web.reactive.function.server.RequestPredicate;
import org.springframework.web.reactive.function.server.RequestPredicates;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;
import works.magrathea.security.ports.LocalCredentialStorePort;
import works.magrathea.security.ports.PasswordVerificationPort;

import java.time.Clock;

/**
 * Spring Boot auto-configuration wiring {@code sync-control-reactive-api-adapter}
 * (<b>Magrathea Drive</b> 5th Protocol: real-time push delta stream, Files On-Demand Range
 * hydration, zero-copy rename, and Version Rewind) onto untouched
 * {@code object-store-reactive-application} services as a strict peer sibling of S3, WebDAV,
 * Samba VFS, Time Machine, and S3 Tables.
 */
@AutoConfiguration
@ConditionalOnProperty(name = "s3.api.enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(SyncProperties.class)
public class SyncAutoConfiguration {

    @Bean(destroyMethod = "close")
    @ConditionalOnBean(ReactiveObjectService.class)
    @ConditionalOnMissingBean(SyncDeltaCursorHub.class)
    @ConditionalOnProperty(prefix = "sync.api", name = "enabled", havingValue = "true", matchIfMissing = true)
    public SyncDeltaCursorHub syncDeltaCursorHub(
            ReactiveObjectService objectService,
            SyncProperties properties,
            ObjectProvider<Clock> clocks) {
        return new SyncDeltaCursorHub(
            objectService,
            properties.getWatchIntervalMillis(),
            properties.getMaxHistoryEvents(),
            clocks.getIfAvailable(Clock::systemUTC));
    }

    @Bean
    @ConditionalOnMissingBean(SyncAuthenticationSupport.class)
    @ConditionalOnProperty(prefix = "sync.api", name = "enabled", havingValue = "true", matchIfMissing = true)
    public SyncAuthenticationSupport syncAuthenticationSupport(
            ObjectProvider<LocalCredentialStorePort> credentialStores,
            ObjectProvider<PasswordVerificationPort> passwordVerifiers,
            Environment environment,
            ObjectProvider<Clock> clocks) {
        boolean securityEnabled = environment.getProperty("s3.security.enabled", Boolean.class, false);
        return new SyncAuthenticationSupport(
            credentialStores.getIfAvailable(),
            passwordVerifiers.getIfAvailable(),
            securityEnabled,
            clocks.getIfAvailable(Clock::systemUTC));
    }

    @Bean
    @ConditionalOnBean({ReactiveBucketService.class, ReactiveObjectService.class, SyncDeltaCursorHub.class})
    @ConditionalOnMissingBean(SyncReactiveHandler.class)
    @ConditionalOnProperty(prefix = "sync.api", name = "enabled", havingValue = "true", matchIfMissing = true)
    public SyncReactiveHandler syncReactiveHandler(
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService,
            SyncDeltaCursorHub cursorHub,
            SyncAuthenticationSupport authSupport,
            SyncProperties properties) {
        return new SyncReactiveHandler(
            bucketService, objectService, cursorHub, authSupport, properties);
    }

    @Bean(name = "syncControlSecurityWebFilterChain")
    @Order(8)
    @ConditionalOnBean(SyncReactiveHandler.class)
    @ConditionalOnProperty(prefix = "sync.api", name = "enabled", havingValue = "true", matchIfMissing = true)
    public SecurityWebFilterChain syncControlSecurityWebFilterChain(
            ServerHttpSecurity http,
            SyncProperties properties) {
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
    @Order(-9)
    @ConditionalOnBean(SyncReactiveHandler.class)
    @ConditionalOnProperty(prefix = "sync.api", name = "enabled", havingValue = "true", matchIfMissing = true)
    public RouterFunction<ServerResponse> syncControlRouterFunction(
            SyncProperties properties,
            SyncReactiveHandler handler) {
        String base = properties.getBasePath();
        RequestPredicate predicate = RequestPredicates.path(base)
            .or(RequestPredicates.path(base + "/"))
            .or(RequestPredicates.path(base + "/**"));
        return RouterFunctions.route(predicate, handler::handle);
    }
}
