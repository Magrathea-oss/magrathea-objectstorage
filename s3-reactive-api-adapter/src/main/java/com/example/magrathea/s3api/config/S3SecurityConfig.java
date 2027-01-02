package com.example.magrathea.s3api.config;

import com.example.magrathea.s3api.security.FileS3SecurityAuditSink;
import com.example.magrathea.s3api.security.ObjectStoreApplicationAuthorizer;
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
    @ConditionalOnMissingBean(org.springframework.security.web.server.firewall.ServerWebExchangeFirewall.class)
    public org.springframework.security.web.server.firewall.ServerWebExchangeFirewall s3ServerWebExchangeFirewall() {
        var firewall = new org.springframework.security.web.server.firewall.StrictServerWebExchangeFirewall();
        firewall.setAllowUrlEncodedPercent(true);
        firewall.setAllowUrlEncodedSlash(true);
        firewall.setAllowUrlEncodedPeriod(true);
        firewall.setAllowUrlEncodedDoubleSlash(true);
        firewall.setAllowSemicolon(true);
        firewall.setAllowBackSlash(true);
        firewall.setAllowedHeaderValues(value -> true);
        return firewall;
    }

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
            .headers(headers -> headers.cache(ServerHttpSecurity.HeaderSpec.CacheSpec::disable))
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
            .headers(headers -> headers.cache(ServerHttpSecurity.HeaderSpec.CacheSpec::disable))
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
    public com.example.magrathea.s3api.security.S3AwsQueryIdentityStore s3AwsQueryIdentityStore(
            S3CredentialStore credentialStore,
            S3SecurityProperties properties) {
        return new com.example.magrathea.s3api.security.S3AwsQueryIdentityStore(credentialStore, properties);
    }

    @Bean
    @ConditionalOnProperty(name = "s3.security.enabled", havingValue = "true")
    public S3SecurityAuthorizer s3SecurityAuthorizer(
            S3SecurityProperties properties,
            LocalS3KeyManagementService keyManagementService,
            com.example.magrathea.s3api.security.S3AwsQueryIdentityStore awsQueryIdentityStore,
            @Value("${storage.engine.filesystem.root:${java.io.tmpdir}/magrathea-objectstorage/storage-engine}") String storageRoot) {
        S3DeveloperBootstrapInitializer.ensureBootstrappedIfEnabled(properties, storageRoot, keyManagementService);
        S3SecurityAuthorizer auth = new S3SecurityAuthorizer(properties);
        auth.setIdentityStore(awsQueryIdentityStore);
        return auth;
    }

    @Bean
    @ConditionalOnProperty(name = "s3.security.enabled", havingValue = "true")
    public com.example.magrathea.s3api.adapter.web.S3AwsQueryProtocolHandler s3AwsQueryProtocolHandler(
            S3SigV4Verifier verifier,
            com.example.magrathea.s3api.security.S3AwsQueryIdentityStore identityStore,
            S3SecurityAuthorizer authorizer) {
        return new com.example.magrathea.s3api.adapter.web.S3AwsQueryProtocolHandler(verifier, identityStore, authorizer);
    }

    @Bean
    @Order(-20)
    @ConditionalOnProperty(name = "s3.security.enabled", havingValue = "true")
    public org.springframework.web.server.WebFilter s3AwsQueryWebIdentityDispatchFilter(
            com.example.magrathea.s3api.security.S3AwsQueryIdentityStore identityStore) {
        return (exchange, chain) -> {
            var req = exchange.getRequest();
            if (!HttpMethod.POST.equals(req.getMethod())
                    || !"/".equals(req.getPath().pathWithinApplication().value())) {
                return chain.filter(exchange);
            }
            String auth = req.getHeaders().getFirst(org.springframework.http.HttpHeaders.AUTHORIZATION);
            if (auth != null && !auth.isBlank()) {
                return chain.filter(exchange);
            }
            String ct = req.getHeaders().getFirst(org.springframework.http.HttpHeaders.CONTENT_TYPE);
            if (ct == null || !ct.toLowerCase(java.util.Locale.ROOT).startsWith("application/x-www-form-urlencoded")) {
                return chain.filter(exchange);
            }
            return org.springframework.core.io.buffer.DataBufferUtils.join(req.getBody(), 65536)
                .map(buf -> {
                    byte[] bytes = new byte[buf.readableByteCount()];
                    try {
                        buf.read(bytes);
                    } finally {
                        org.springframework.core.io.buffer.DataBufferUtils.release(buf);
                    }
                    return bytes;
                })
                .defaultIfEmpty(new byte[0])
                .flatMap(bytes -> {
                    String formStr = new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
                    java.util.Map<String, String> params = new java.util.LinkedHashMap<>();
                    com.example.magrathea.s3api.adapter.web.S3AwsQueryProtocolHandler.parseUrlEncodedInto(formStr, params);
                    String action = params.get("Action");
                    String roleArn = params.get("RoleArn");
                    if ("AssumeRoleWithWebIdentity".equals(action) && identityStore.hasRoleArn(roleArn)) {
                        exchange.getAttributes().put(
                            com.example.magrathea.s3api.adapter.web.S3AwsQueryProtocolHandler.WEB_IDENTITY_FORM_ATTR,
                            formStr);
                        return chain.filter(exchange);
                    }
                    if (action != null && !action.isBlank() && !"AssumeRoleWithWebIdentity".equals(action)) {
                        return com.example.magrathea.s3api.security.S3XmlErrorResponse.write(
                            exchange,
                            org.springframework.http.HttpStatus.METHOD_NOT_ALLOWED,
                            "MethodNotAllowed",
                            "The specified method is not allowed against this resource.");
                    }
                    var decorated = new org.springframework.http.server.reactive.ServerHttpRequestDecorator(req) {
                        @Override
                        public reactor.core.publisher.Flux<org.springframework.core.io.buffer.DataBuffer> getBody() {
                            return reactor.core.publisher.Flux.defer(() ->
                                reactor.core.publisher.Flux.just(
                                    exchange.getResponse().bufferFactory().wrap(bytes)));
                        }
                    };
                    return chain.filter(exchange.mutate().request(decorated).build());
                });
        };
    }

    @Bean
    @Order(-12)
    @ConditionalOnProperty(name = "s3.security.enabled", havingValue = "true")
    public RouterFunction<ServerResponse> s3AwsQueryRouterFunction(
            com.example.magrathea.s3api.adapter.web.S3AwsQueryProtocolHandler handler) {
        return org.springframework.web.reactive.function.server.RouterFunctions.route()
            .POST("/", req ->
                com.example.magrathea.s3api.adapter.web.S3AwsQueryProtocolHandler.isSignedAwsQueryRequest(req)
                    || com.example.magrathea.s3api.adapter.web.S3AwsQueryProtocolHandler.isTaggedWebIdentityRequest(req),
                handler::handle)
            .build();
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
            ReactiveBucketService bucketService,
            ObjectProvider<com.example.magrathea.reactive.application.service.ReactiveObjectService> objectServiceProvider,
            ObjectProvider<com.example.magrathea.s3api.adapter.web.S3ObjectAclStore> aclStoreProvider,
            S3SecurityProperties properties) {
        if (properties != null && properties.getCredentials() != null) {
            properties.getCredentials().forEach(cred ->
                com.example.magrathea.s3api.adapter.web.S3AclSupport.registerCredentialPrincipal(cred.getPrincipal()));
        }
        return new S3ReactiveAuthorizationManager(
            authorizer, auditSink, s3Routes, bucketService,
            objectServiceProvider.getIfAvailable(),
            aclStoreProvider.getIfAvailable());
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
    @Order(org.springframework.core.Ordered.HIGHEST_PRECEDENCE + 1)
    public org.springframework.web.server.WebFilter s3RequestIdWebFilter() {
        return (exchange, chain) -> {
            String requestId = com.example.magrathea.s3api.adapter.web.S3ServerAccessLogRolloverService
                .ensureRequestId(exchange);
            exchange.getResponse().beforeCommit(() -> {
                if (!exchange.getResponse().getHeaders().containsHeader("x-amz-request-id")) {
                    exchange.getResponse().getHeaders().set("x-amz-request-id", requestId);
                }
                return Mono.empty();
            });
            return chain.filter(exchange);
        };
    }

    @Bean
    @Order(org.springframework.core.Ordered.HIGHEST_PRECEDENCE + 5)
    @ConditionalOnProperty(name = "s3.security.enabled", havingValue = "true")
    public org.springframework.web.server.WebFilter s3BrowserPostSecurityAttributesWebFilter(
            S3CredentialStore credentialStore,
            S3SecurityProperties properties,
            S3SecurityAuthorizer authorizer) {
        return (exchange, chain) -> {
            exchange.getAttributes().put("magrathea.s3.post.credentialStore", credentialStore);
            exchange.getAttributes().put("magrathea.s3.post.securityProperties", properties);
            exchange.getAttributes().put("magrathea.s3.post.securityAuthorizer", authorizer);
            return chain.filter(exchange);
        };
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

    @Bean
    public com.example.magrathea.s3api.adapter.web.S3LifecycleExpirationEngine s3LifecycleExpirationEngine(
            ObjectProvider<ReactiveBucketService> bucketServiceProvider,
            ObjectProvider<com.example.magrathea.reactive.application.service.ReactiveObjectService> objectServiceProvider,
            ObjectProvider<com.example.magrathea.reactive.application.service.ReactiveMultipartUploadService> multipartUploadServiceProvider,
            ObjectProvider<com.example.magrathea.s3api.adapter.web.S3MultipartPartStore> partStoreProvider,
            ObjectProvider<com.example.magrathea.s3api.adapter.web.S3ObjectAclStore> aclStoreProvider,
            @Value("${s3.lifecycle.debug-interval-seconds:0}") long debugIntervalSeconds) {
        ReactiveBucketService bs = bucketServiceProvider.getIfAvailable();
        var os = objectServiceProvider.getIfAvailable();
        long effectiveInterval = (bs != null && os != null) ? debugIntervalSeconds : 0L;
        return new com.example.magrathea.s3api.adapter.web.S3LifecycleExpirationEngine(
            bs,
            os,
            multipartUploadServiceProvider.getIfAvailable(),
            partStoreProvider.getIfAvailable(),
            aclStoreProvider.getIfAvailable(),
            effectiveInterval);
    }

    @Bean
    @ConditionalOnMissingBean(ObjectStoreApplicationAuthorizer.class)
    public ObjectStoreApplicationAuthorizer objectStoreApplicationAuthorizer(
            ObjectProvider<S3SecurityAuthorizer> s3AuthorizerProvider,
            ObjectProvider<ReactiveBucketService> bucketServiceProvider,
            S3SecurityProperties properties,
            org.springframework.core.env.Environment environment) {
        boolean developerActive = environment.acceptsProfiles(
            org.springframework.core.env.Profiles.of("developer"));
        S3SecurityAuthorizer s3Auth = s3AuthorizerProvider.getIfAvailable(
            () -> new S3SecurityAuthorizer(properties));
        return new ObjectStoreApplicationAuthorizer(
            s3Auth,
            works.magrathea.security.ports.TokenRevocationPort.noneRevoked(),
            works.magrathea.security.ports.SecurityAuditPort.noOp(),
            developerActive,
            java.time.Clock.systemUTC(),
            bucketServiceProvider.getIfAvailable());
    }

    @Bean(name = "objectStoreAuthorizationDecisionPort")
    public works.magrathea.security.ports.AuthorizationDecisionPort<java.util.Map<String, String>, String>
            objectStoreAuthorizationDecisionPort(
                    ObjectStoreApplicationAuthorizer applicationAuthorizer,
                    ObjectProvider<S3SecurityAuthorizer> s3AuthorizerProvider,
                    S3SecurityProperties properties,
                    @Value("${s3.security.enabled:false}") boolean securityEnabled) {
        return (identity, resource, action) -> {
            if (!securityEnabled
                    && s3AuthorizerProvider.getIfAvailable() == null
                    && properties.getAllowRules().isEmpty()
                    && properties.getDenyRules().isEmpty()) {
                return Mono.just(works.magrathea.security.identity.AuthorizationDecision.allow(
                    works.magrathea.contracts.ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                    "SECURITY_DISABLED_ALLOW",
                    java.time.Instant.now()));
            }
            java.util.Map<String, String> res = resource == null ? java.util.Map.of() : resource;
            var target = new ObjectStoreApplicationAuthorizer.Target(
                res.getOrDefault("bucket", ""),
                res.getOrDefault("key", ""),
                res.get("expectedOwner"),
                res.getOrDefault("ingressChannel", "peer-adapter"));
            return applicationAuthorizer.evaluate(identity, target, action);
        };
    }

    @Bean(name = "objectStoreLocalCredentialStorePort")
    @ConditionalOnMissingBean(works.magrathea.security.ports.LocalCredentialStorePort.class)
    public works.magrathea.security.ports.LocalCredentialStorePort objectStoreLocalCredentialStorePort(
            ObjectProvider<S3CredentialStore> credentialStoreProvider,
            S3SecurityProperties properties,
            LocalS3KeyManagementService keyManagementService) {
        return new works.magrathea.security.ports.LocalCredentialStorePort() {
            private S3CredentialStore store() {
                S3CredentialStore existing = credentialStoreProvider.getIfAvailable();
                return existing != null ? existing : new S3CredentialStore(properties, keyManagementService);
            }

            @Override
            public Mono<works.magrathea.security.ports.LocalCredentialRecord> findByUsername(String username) {
                if (username == null || username.isBlank()) {
                    return Mono.empty();
                }
                return Mono.fromSupplier(() -> {
                    S3CredentialStore s = store();
                    java.util.Optional<S3CredentialStore.Credential> found = s.findByAccessKey(username);
                    if (found.isEmpty()) {
                        java.util.List<S3CredentialStore.Credential> byPrincipal = s.loadCredentials().stream()
                            .filter(c -> !c.revoked() && username.equals(c.principal()))
                            .toList();
                        if (byPrincipal.size() == 1) {
                            found = java.util.Optional.of(byPrincipal.getFirst());
                        }
                    }
                    return found.map(S3SecurityConfig::toLocalCredentialRecord).orElse(null);
                });
            }

            @Override
            public Mono<works.magrathea.security.ports.LocalCredentialRecord> findByPrincipalId(
                    works.magrathea.security.identity.PrincipalId principalId) {
                if (principalId == null) {
                    return Mono.empty();
                }
                return findByUsername(principalId.value());
            }
        };
    }

    @Bean(name = "objectStorePasswordVerificationPort")
    @ConditionalOnMissingBean(works.magrathea.security.ports.PasswordVerificationPort.class)
    public works.magrathea.security.ports.PasswordVerificationPort objectStorePasswordVerificationPort() {
        return new works.magrathea.security.ports.PasswordVerificationPort() {
            private final java.util.concurrent.atomic.AtomicInteger inFlight =
                new java.util.concurrent.atomic.AtomicInteger();
            private final java.util.concurrent.atomic.AtomicLong completed =
                new java.util.concurrent.atomic.AtomicLong();
            private final java.util.concurrent.atomic.AtomicLong rejected =
                new java.util.concurrent.atomic.AtomicLong();

            @Override
            public Mono<Boolean> matches(CharSequence rawPassword, String encodedHash) {
                if (rawPassword == null || encodedHash == null || !encodedHash.startsWith("{s3-nt-sha256}")) {
                    return Mono.just(false);
                }
                return Mono.fromCallable(() -> {
                    inFlight.incrementAndGet();
                    try {
                        String payload = encodedHash.substring("{s3-nt-sha256}".length());
                        int sep = payload.indexOf(':');
                        if (sep <= 0) {
                            return false;
                        }
                        byte[] expectedSha256 = java.util.HexFormat.of().parseHex(payload.substring(sep + 1));
                        byte[] actualSha256 = sha256Utf8(rawPassword.toString());
                        return java.security.MessageDigest.isEqual(expectedSha256, actualSha256);
                    } finally {
                        inFlight.decrementAndGet();
                        completed.incrementAndGet();
                    }
                }).subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic());
            }

            @Override
            public works.magrathea.security.ports.BoundedExecutionStats executionStats() {
                return new works.magrathea.security.ports.BoundedExecutionStats(
                    inFlight.get(), 0, completed.get(), rejected.get(), 64, 256, false);
            }
        };
    }

    private static works.magrathea.security.ports.LocalCredentialRecord toLocalCredentialRecord(
            S3CredentialStore.Credential credential) {
        String ntHex = java.util.HexFormat.of().formatHex(
            md4(credential.secretKey().getBytes(java.nio.charset.StandardCharsets.UTF_16LE)));
        String shaHex = java.util.HexFormat.of().formatHex(sha256Utf8(credential.secretKey()));
        return new works.magrathea.security.ports.LocalCredentialRecord(
            new works.magrathea.security.identity.PrincipalId(credential.principal()),
            credential.accessKey(),
            "{s3-nt-sha256}" + ntHex + ":" + shaHex,
            works.magrathea.security.identity.CallerType.HUMAN,
            java.util.Optional.of(credential.accessKey()),
            !credential.revoked(),
            credential.revoked(),
            java.util.Optional.empty(),
            java.time.Instant.EPOCH);
    }

    private static byte[] sha256Utf8(String value) {
        try {
            return java.security.MessageDigest.getInstance("SHA-256")
                .digest(value.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    /** RFC 1320 MD4 digest used exclusively to pre-hash UTF-16LE secrets into NTOWFv2 NT hashes. */
    private static byte[] md4(byte[] input) {
        int bitLenLo = input.length << 3;
        int bitLenHi = input.length >>> 29;
        int padLen = ((56 - ((input.length + 1) & 63)) & 63) + 1;
        byte[] msg = new byte[input.length + padLen + 8];
        System.arraycopy(input, 0, msg, 0, input.length);
        msg[input.length] = (byte) 0x80;
        int lenOff = input.length + padLen;
        msg[lenOff] = (byte) bitLenLo;
        msg[lenOff + 1] = (byte) (bitLenLo >>> 8);
        msg[lenOff + 2] = (byte) (bitLenLo >>> 16);
        msg[lenOff + 3] = (byte) (bitLenLo >>> 24);
        msg[lenOff + 4] = (byte) bitLenHi;
        msg[lenOff + 5] = (byte) (bitLenHi >>> 8);
        msg[lenOff + 6] = (byte) (bitLenHi >>> 16);
        msg[lenOff + 7] = (byte) (bitLenHi >>> 24);

        int a = 0x67452301;
        int b = 0xefcdab89;
        int c = 0x98badcfe;
        int d = 0x10325476;
        int[] x = new int[16];
        int[] r1s = {3, 7, 11, 19};
        int[] r2k = {0, 4, 8, 12, 1, 5, 9, 13, 2, 6, 10, 14, 3, 7, 11, 15};
        int[] r2s = {3, 5, 9, 13};
        int[] r3k = {0, 8, 4, 12, 2, 10, 6, 14, 1, 9, 5, 13, 3, 11, 7, 15};
        int[] r3s = {3, 9, 11, 15};

        for (int off = 0; off < msg.length; off += 64) {
            for (int i = 0; i < 16; i++) {
                int p = off + (i << 2);
                x[i] = (msg[p] & 0xff)
                    | ((msg[p + 1] & 0xff) << 8)
                    | ((msg[p + 2] & 0xff) << 16)
                    | ((msg[p + 3] & 0xff) << 24);
            }
            int aa = a;
            int bb = b;
            int cc = c;
            int dd = d;
            for (int i = 0; i < 16; i++) {
                int f = (b & c) | (~b & d);
                int t = Integer.rotateLeft(a + f + x[i], r1s[i & 3]);
                a = d;
                d = c;
                c = b;
                b = t;
            }
            for (int i = 0; i < 16; i++) {
                int g = (b & c) | (b & d) | (c & d);
                int t = Integer.rotateLeft(a + g + x[r2k[i]] + 0x5A827999, r2s[i & 3]);
                a = d;
                d = c;
                c = b;
                b = t;
            }
            for (int i = 0; i < 16; i++) {
                int h = b ^ c ^ d;
                int t = Integer.rotateLeft(a + h + x[r3k[i]] + 0x6ED9EBA1, r3s[i & 3]);
                a = d;
                d = c;
                c = b;
                b = t;
            }
            a += aa;
            b += bb;
            c += cc;
            d += dd;
        }
        return new byte[]{
            (byte) a, (byte) (a >>> 8), (byte) (a >>> 16), (byte) (a >>> 24),
            (byte) b, (byte) (b >>> 8), (byte) (b >>> 16), (byte) (b >>> 24),
            (byte) c, (byte) (c >>> 8), (byte) (c >>> 16), (byte) (c >>> 24),
            (byte) d, (byte) (d >>> 8), (byte) (d >>> 16), (byte) (d >>> 24)
        };
    }
}
