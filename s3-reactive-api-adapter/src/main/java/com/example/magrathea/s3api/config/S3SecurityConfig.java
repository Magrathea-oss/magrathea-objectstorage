package com.example.magrathea.s3api.config;

import com.example.magrathea.s3api.security.FileS3SecurityAuditSink;
import com.example.magrathea.s3api.security.HttpVaultTransitS3MasterKeyProvider;
import com.example.magrathea.s3api.security.InMemoryS3SecurityAuditSink;
import com.example.magrathea.s3api.security.LocalS3KeyManagementService;
import com.example.magrathea.s3api.security.S3AccessDeniedHandler;
import com.example.magrathea.s3api.security.S3AuthenticatedRequestDecorationWebFilter;
import com.example.magrathea.s3api.security.S3AuthenticationEntryPoint;
import com.example.magrathea.s3api.security.S3CredentialStore;
import com.example.magrathea.s3api.security.S3DeveloperBootstrapInitializer;
import com.example.magrathea.s3api.security.S3MasterKeyProvider;
import com.example.magrathea.s3api.security.S3ReactiveAuthenticationManager;
import com.example.magrathea.s3api.security.S3ReactiveAuthorizationManager;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.s3api.security.S3SecurityAuditSink;
import com.example.magrathea.s3api.security.S3SecurityAuthorizer;
import com.example.magrathea.s3api.security.S3SecurityProperties;
import com.example.magrathea.s3api.security.S3ServerSideEncryptionWebFilter;
import com.example.magrathea.s3api.security.S3SigV4ServerAuthenticationConverter;
import com.example.magrathea.s3api.security.S3SigV4Verifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpMethod;
import org.springframework.core.annotation.Order;
import org.springframework.security.config.web.server.SecurityWebFiltersOrder;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.core.userdetails.ReactiveUserDetailsPasswordService;
import org.springframework.security.core.userdetails.ReactiveUserDetailsService;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.security.web.server.authentication.AuthenticationWebFilter;
import org.springframework.security.web.server.authentication.ServerAuthenticationEntryPointFailureHandler;
import org.springframework.security.web.server.context.NoOpServerSecurityContextRepository;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;

import java.util.concurrent.ExecutorService;

import java.nio.file.Path;

@AutoConfiguration
@ConditionalOnProperty(name = "s3.api.enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(S3SecurityProperties.class)
public class S3SecurityConfig {

    // ADR 0023: Spring Security Reactive is the EP-1 backbone. Secured mode uses
    // durable local backing services for credentials, policies, audit, and key material;
    // in-memory audit remains a test fallback when no audit file is configured.

    @Bean
    @ConditionalOnMissingBean(ReactiveUserDetailsService.class)
    public ReactiveUserDetailsService s3NoOpReactiveUserDetailsService() {
        return username -> Mono.empty();
    }

    @Bean
    @ConditionalOnMissingBean(ReactiveUserDetailsPasswordService.class)
    public ReactiveUserDetailsPasswordService s3NoOpReactiveUserDetailsPasswordService() {
        return ReactiveUserDetailsPasswordService.NOOP;
    }

    @Bean(name = "s3SecurityWebFilterChain")
    @Order(20)
    @ConditionalOnProperty(name = "s3.security.enabled", havingValue = "false", matchIfMissing = true)
    @ConditionalOnMissingBean(name = "s3SecurityWebFilterChain")
    public SecurityWebFilterChain s3PermitAllSecurityWebFilterChain(ServerHttpSecurity http) {
        return http
            .securityContextRepository(NoOpServerSecurityContextRepository.getInstance())
            .requestCache(ServerHttpSecurity.RequestCacheSpec::disable)
            .csrf(ServerHttpSecurity.CsrfSpec::disable)
            .httpBasic(ServerHttpSecurity.HttpBasicSpec::disable)
            .formLogin(ServerHttpSecurity.FormLoginSpec::disable)
            .logout(ServerHttpSecurity.LogoutSpec::disable)
            .authorizeExchange(exchanges -> exchanges.anyExchange().permitAll())
            .build();
    }

    @Bean(name = "s3SecurityWebFilterChain")
    @Order(20)
    @ConditionalOnProperty(name = "s3.security.enabled", havingValue = "true")
    @ConditionalOnMissingBean(name = "s3SecurityWebFilterChain")
    public SecurityWebFilterChain s3SecuredSecurityWebFilterChain(ServerHttpSecurity http,
                                                                  S3SigV4ServerAuthenticationConverter authenticationConverter,
                                                                  S3ReactiveAuthenticationManager authenticationManager,
                                                                  S3ReactiveAuthorizationManager authorizationManager,
                                                                  S3AuthenticationEntryPoint authenticationEntryPoint,
                                                                  S3AccessDeniedHandler accessDeniedHandler) {
        var statelessSecurityContext =
            NoOpServerSecurityContextRepository.getInstance();
        AuthenticationWebFilter authenticationWebFilter =
            new AuthenticationWebFilter(authenticationManager);
        authenticationWebFilter.setServerAuthenticationConverter(authenticationConverter);
        authenticationWebFilter.setSecurityContextRepository(statelessSecurityContext);
        authenticationWebFilter.setAuthenticationFailureHandler(
            new ServerAuthenticationEntryPointFailureHandler(authenticationEntryPoint));

        return http
            .securityContextRepository(statelessSecurityContext)
            .requestCache(ServerHttpSecurity.RequestCacheSpec::disable)
            .csrf(ServerHttpSecurity.CsrfSpec::disable)
            .httpBasic(ServerHttpSecurity.HttpBasicSpec::disable)
            .formLogin(ServerHttpSecurity.FormLoginSpec::disable)
            .logout(ServerHttpSecurity.LogoutSpec::disable)
            .anonymous(ServerHttpSecurity.AnonymousSpec::disable)
            .exceptionHandling(exceptions -> exceptions
                .authenticationEntryPoint(authenticationEntryPoint)
                .accessDeniedHandler(accessDeniedHandler))
            .addFilterAt(authenticationWebFilter, SecurityWebFiltersOrder.AUTHENTICATION)
            .authorizeExchange(exchanges -> exchanges
                .pathMatchers(HttpMethod.OPTIONS, "/**").permitAll()
                .anyExchange().access(authorizationManager))
            .build();
    }

    @Bean
    @ConditionalOnMissingBean(S3MasterKeyProvider.class)
    public S3MasterKeyProvider s3MasterKeyProvider(S3SecurityProperties properties) {
        S3SecurityProperties.Kms kmsCfg = properties.getKms();
        String provider = kmsCfg.getProvider() == null ? "local" : kmsCfg.getProvider().trim();
        if ("vault-transit".equalsIgnoreCase(provider)) {
            return new HttpVaultTransitS3MasterKeyProvider(
                kmsCfg.getUri(), kmsCfg.getMount(), kmsCfg.getKeyName(), kmsCfg.getToken());
        }
        return S3MasterKeyProvider.local();
    }

    @Bean
    @ConditionalOnMissingBean(LocalS3KeyManagementService.class)
    public LocalS3KeyManagementService s3KeyManagementService(
            S3SecurityProperties properties,
            S3MasterKeyProvider masterKeyProvider,
            @Value("${s3.security.enabled:false}") boolean securityEnabled,
            @Value("${storage.engine.filesystem.root:${java.io.tmpdir}/magrathea-objectstorage/storage-engine}") String storageRoot) {
        String keyFile;
        if (properties.getKeyFile() != null && !properties.getKeyFile().isBlank()) {
            keyFile = properties.getKeyFile();
        } else if (securityEnabled && !properties.isAutoBootstrap()) {
            keyFile = "data/security/s3-local-master.key";
        } else {
            keyFile = Path.of(storageRoot).resolve("metadata/security/s3-local-master.key").toString();
            if (properties.isAutoBootstrap()) {
                properties.setKeyFile(keyFile);
            }
        }
        LocalS3KeyManagementService kms = new LocalS3KeyManagementService(Path.of(keyFile), masterKeyProvider);
        S3DeveloperBootstrapInitializer.ensureBootstrappedIfEnabled(properties, storageRoot, kms);
        return kms;
    }

    @Bean
    @ConditionalOnProperty(name = "s3.security.enabled", havingValue = "true")
    public S3CredentialStore s3CredentialStore(S3SecurityProperties properties,
                                               LocalS3KeyManagementService keyManagementService,
                                               @Value("${storage.engine.filesystem.root:${java.io.tmpdir}/magrathea-objectstorage/storage-engine}") String storageRoot) {
        S3DeveloperBootstrapInitializer.ensureBootstrappedIfEnabled(properties, storageRoot, keyManagementService);
        return new S3CredentialStore(properties, keyManagementService);
    }

    @Bean
    @ConditionalOnProperty(name = "s3.security.enabled", havingValue = "true")
    public S3SigV4Verifier s3SigV4Verifier(S3SecurityProperties properties,
                                           S3CredentialStore credentialStore) {
        return new S3SigV4Verifier(properties, credentialStore);
    }

    @Bean
    @ConditionalOnProperty(name = "s3.security.enabled", havingValue = "true")
    public S3SecurityAuthorizer s3SecurityAuthorizer(
            S3SecurityProperties properties,
            LocalS3KeyManagementService keyManagementService,
            @Value("${storage.engine.filesystem.root:${java.io.tmpdir}/magrathea-objectstorage/storage-engine}") String storageRoot) {
        S3DeveloperBootstrapInitializer.ensureBootstrappedIfEnabled(properties, storageRoot, keyManagementService);
        return new S3SecurityAuthorizer(properties);
    }

    @Bean(name = "s3SecurityAuditSink", destroyMethod = "close")
    @Profile("storage-engine")
    @ConditionalOnProperty(name = "s3.security.enabled", havingValue = "true")
    public S3SecurityAuditSink storageEngineS3SecurityAuditSink(
            S3SecurityProperties properties,
            @Qualifier("storageEngineAsyncFileExecutor")
            ExecutorService asyncFileExecutor) {
        if (properties.getAuditFile() != null && !properties.getAuditFile().isBlank()) {
            return new FileS3SecurityAuditSink(
                Path.of(properties.getAuditFile()), asyncFileExecutor);
        }
        return new InMemoryS3SecurityAuditSink();
    }

    @Bean(name = "s3SecurityAuditSink", destroyMethod = "close")
    @Profile("!storage-engine")
    @ConditionalOnProperty(name = "s3.security.enabled", havingValue = "true")
    public S3SecurityAuditSink nonStorageEngineS3SecurityAuditSink(
            S3SecurityProperties properties) {
        if (properties.getAuditFile() != null && !properties.getAuditFile().isBlank()) {
            return new FileS3SecurityAuditSink(Path.of(properties.getAuditFile()));
        }
        return new InMemoryS3SecurityAuditSink();
    }

    @Bean
    @ConditionalOnProperty(name = "s3.security.enabled", havingValue = "true")
    public S3SigV4ServerAuthenticationConverter s3SigV4ServerAuthenticationConverter(S3SigV4Verifier verifier,
                                                                                     S3SecurityProperties properties,
                                                                                     S3SecurityAuditSink auditSink) {
        return new S3SigV4ServerAuthenticationConverter(verifier, properties, auditSink);
    }

    @Bean
    @ConditionalOnProperty(name = "s3.security.enabled", havingValue = "true")
    public S3ReactiveAuthenticationManager s3ReactiveAuthenticationManager() {
        return new S3ReactiveAuthenticationManager();
    }

    @Bean
    @ConditionalOnProperty(name = "s3.security.enabled", havingValue = "true")
    public S3ReactiveAuthorizationManager s3ReactiveAuthorizationManager(
            S3SecurityAuthorizer authorizer,
            S3SecurityAuditSink auditSink,
            @Qualifier("s3Routes") RouterFunction<ServerResponse> s3Routes,
            ReactiveBucketService bucketService) {
        return new S3ReactiveAuthorizationManager(authorizer, auditSink, s3Routes, bucketService);
    }

    @Bean
    @ConditionalOnProperty(name = "s3.security.enabled", havingValue = "true")
    public S3AuthenticationEntryPoint s3AuthenticationEntryPoint() {
        return new S3AuthenticationEntryPoint();
    }

    @Bean
    @ConditionalOnProperty(name = "s3.security.enabled", havingValue = "true")
    public S3AccessDeniedHandler s3AccessDeniedHandler() {
        return new S3AccessDeniedHandler();
    }

    @Bean
    @ConditionalOnProperty(name = "s3.security.enabled", havingValue = "true")
    public S3AuthenticatedRequestDecorationWebFilter s3AuthenticatedRequestDecorationWebFilter() {
        return new S3AuthenticatedRequestDecorationWebFilter();
    }

    @Bean
    public S3ServerSideEncryptionWebFilter s3ServerSideEncryptionWebFilter(
            S3SecurityProperties properties,
            ObjectProvider<S3SecurityAuditSink> auditSinkProvider,
            LocalS3KeyManagementService keyManagementService,
            ObjectProvider<ReactiveBucketService> bucketServiceProvider) {
        return new S3ServerSideEncryptionWebFilter(
            properties,
            auditSinkProvider.getIfAvailable(InMemoryS3SecurityAuditSink::new),
            keyManagementService,
            bucketServiceProvider.getIfAvailable());
    }
}
