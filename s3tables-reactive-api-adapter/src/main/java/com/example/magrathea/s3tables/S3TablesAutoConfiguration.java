package com.example.magrathea.s3tables;

import com.example.magrathea.tablestore.application.service.ReactiveIcebergCatalogService;
import com.example.magrathea.tablestore.application.service.ReactiveTableBucketService;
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
 * Spring Boot auto-configuration wiring {@code s3tables-reactive-api-adapter} (AWS {@code s3tables}
 * + Apache Iceberg REST Catalog v1) onto {@code table-store-application} services as a strict peer
 * sibling of {@code s3-reactive-api-adapter}, {@code webdav-reactive-api-adapter},
 * {@code samba-vfs-gateway-grpc-adapter}, and {@code timemachine-reactive-api-adapter}.
 */
@AutoConfiguration
@ConditionalOnProperty(name = "s3.api.enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(S3TablesProperties.class)
public class S3TablesAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(S3TablesAuthenticationSupport.class)
    @ConditionalOnProperty(prefix = "s3tables.api", name = "enabled", havingValue = "true", matchIfMissing = true)
    public S3TablesAuthenticationSupport s3TablesAuthenticationSupport(
            ObjectProvider<LocalCredentialStorePort> credentialStores,
            ObjectProvider<PasswordVerificationPort> passwordVerifiers,
            Environment environment) {
        boolean securityEnabled = environment.getProperty("s3.security.enabled", Boolean.class, false);
        return new S3TablesAuthenticationSupport(
            credentialStores.getIfAvailable(),
            passwordVerifiers.getIfAvailable(),
            securityEnabled,
            Clock.systemUTC());
    }

    @Bean
    @ConditionalOnBean({ReactiveTableBucketService.class, ReactiveIcebergCatalogService.class})
    @ConditionalOnMissingBean(S3TablesReactiveHandler.class)
    @ConditionalOnProperty(prefix = "s3tables.api", name = "enabled", havingValue = "true", matchIfMissing = true)
    public S3TablesReactiveHandler s3TablesReactiveHandler(
            ReactiveTableBucketService tableBucketService,
            ReactiveIcebergCatalogService catalogService,
            S3TablesAuthenticationSupport authSupport,
            S3TablesProperties properties) {
        return new S3TablesReactiveHandler(
            tableBucketService, catalogService, authSupport, properties);
    }

    @Bean(name = "s3TablesSecurityWebFilterChain")
    @Order(6)
    @ConditionalOnBean(S3TablesReactiveHandler.class)
    @ConditionalOnProperty(prefix = "s3tables.api", name = "enabled", havingValue = "true", matchIfMissing = true)
    public SecurityWebFilterChain s3TablesSecurityWebFilterChain(
            ServerHttpSecurity http,
            S3TablesProperties properties) {
        String ice = stripSlash(properties.getIcebergBasePath());
        String tbl = stripSlash(properties.getTablesBasePath());
        return http
            .securityMatcher(ServerWebExchangeMatchers.pathMatchers(
                ice, ice + "/**", tbl, tbl + "/**"))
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
    @Order(-12)
    @ConditionalOnBean(S3TablesReactiveHandler.class)
    @ConditionalOnProperty(prefix = "s3tables.api", name = "enabled", havingValue = "true", matchIfMissing = true)
    public RouterFunction<ServerResponse> s3TablesRouterFunction(
            S3TablesProperties properties,
            S3TablesReactiveHandler handler) {
        String ice = stripSlash(properties.getIcebergBasePath());
        String tbl = stripSlash(properties.getTablesBasePath());
        RequestPredicate predicate = RequestPredicates.path(ice)
            .or(RequestPredicates.path(ice + "/"))
            .or(RequestPredicates.path(ice + "/**"))
            .or(RequestPredicates.path(tbl))
            .or(RequestPredicates.path(tbl + "/"))
            .or(RequestPredicates.path(tbl + "/**"));
        return RouterFunctions.route(predicate, handler::handle);
    }

    private static String stripSlash(String p) {
        return (p != null && p.endsWith("/") && p.length() > 1) ? p.substring(0, p.length() - 1) : p;
    }
}
