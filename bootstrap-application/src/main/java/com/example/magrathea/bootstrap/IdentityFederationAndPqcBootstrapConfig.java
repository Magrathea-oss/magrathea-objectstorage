package com.example.magrathea.bootstrap;

import com.example.magrathea.identityaccess.application.port.CertificateProvisioningPort;
import com.example.magrathea.identityaccess.application.port.EnterpriseDirectoryAndKerberosPort;
import com.example.magrathea.identityaccess.application.port.OidcTokenVerifierPort;
import com.example.magrathea.identityaccess.application.port.PostQuantumTrustSealPort;
import com.example.magrathea.identityaccess.application.service.ReactiveIdentityFederationService;
import com.example.magrathea.identityaccess.domain.IdentityFederationExceptions.IdentityAccessException;
import com.example.magrathea.identityaccess.domain.KerberosServiceTicket;
import com.example.magrathea.identityaccess.domain.PostQuantumSealReceipt;
import com.example.magrathea.identityaccess.domain.StsTemporaryCredentials;
import com.example.magrathea.identityaccess.infrastructure.directory.BuiltInLdapAndKerberosKdcAdapter;
import com.example.magrathea.identityaccess.infrastructure.oidc.BuiltInOidcTokenVerifierAdapter;
import com.example.magrathea.identityaccess.infrastructure.pki.LocalCaCertificateProvisioningAdapter;
import com.example.magrathea.identityaccess.infrastructure.pki.MagratheaPkiHttpAdapter;
import com.example.magrathea.identityaccess.infrastructure.pqc.NistPostQuantumCryptoEngine;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.adapter.web.S3LocalRuntimeSideEffects;
import com.example.magrathea.s3api.security.S3CredentialStore;
import com.example.magrathea.s3api.security.S3SecurityAuditCommitSource;
import com.example.magrathea.s3api.security.S3SecurityProperties;
import com.example.magrathea.webdav.GssApiSpnegoTokenVerifier;
import com.example.magrathea.webdav.SpnegoTokenVerifier;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.security.web.server.context.NoOpServerSecurityContextRepository;
import org.springframework.security.web.server.util.matcher.OrServerWebExchangeMatcher;
import org.springframework.security.web.server.util.matcher.ServerWebExchangeMatcher;
import org.springframework.security.web.server.util.matcher.ServerWebExchangeMatchers;
import org.springframework.web.reactive.function.server.RequestPredicates;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Wave 4 ({@code KA-4} + NIST FIPS 203/204/205 Post-Quantum Cryptography, {@code ADR 0143})
 * bootstrap composition wiring:
 * <ul>
 *   <li>{@code identity-access} Bounded Context (AWS STS {@code AssumeRoleWithWebIdentity},
 *       LDAP/AD, Kerberos/SPNEGO with built-in offline KDC, and {@code LocalCaAdapter} /
 *       <b>Magrathea PKI</b> certificate provisioning).</li>
 *   <li>{@link NistPostQuantumCryptoEngine} ({@code ML-KEM-768/1024}, {@code ML-DSA-65/87},
 *       {@code SLH-DSA-SHA2-128s}) seals for Audit Logs, WORM records, Iceberg snapshots,
 *       {@code X25519MLKEM768} transport handshakes, and zero-copy DEK header re-wrapping.</li>
 *   <li>{@link DurableWanReplicationEngine} (LSM WAL multi-site WAN S3-to-S3 replicator).</li>
 *   <li>{@link IlmRemoteColdTierEngine} (Lifecycle {@code <Transition>} cold-tier stubbing &amp;
 *       {@code RestoreObject} verified rehydration).</li>
 * </ul>
 */
@Configuration(proxyBeanMethods = false)
public class IdentityFederationAndPqcBootstrapConfig {

    public static final String WAN_REPLICATION_TASK_ID = "wan-multisite-s3-replication";
    public static final String ILM_COLD_TIER_TASK_ID = "local-s3-ilm-cold-tiering";

    @Bean
    @ConditionalOnMissingBean(NistPostQuantumCryptoEngine.class)
    public NistPostQuantumCryptoEngine nistPostQuantumCryptoEngine(ObjectProvider<Clock> clocks) {
        return new NistPostQuantumCryptoEngine(new SecureRandom(), clocks.getIfAvailable(Clock::systemUTC));
    }

    @Bean
    @ConditionalOnMissingBean(BuiltInOidcTokenVerifierAdapter.class)
    public BuiltInOidcTokenVerifierAdapter builtInOidcTokenVerifierAdapter(ObjectProvider<Clock> clocks) {
        return new BuiltInOidcTokenVerifierAdapter(clocks.getIfAvailable(Clock::systemUTC));
    }

    @Bean
    @ConditionalOnMissingBean(BuiltInLdapAndKerberosKdcAdapter.class)
    public BuiltInLdapAndKerberosKdcAdapter builtInLdapAndKerberosKdcAdapter(
            ObjectProvider<Clock> clocks,
            @Value("${magrathea.federation.kerberos.realm:MAGRATHEA.LOCAL}") String realm,
            @Value("${magrathea.federation.kerberos.service-principal:HTTP/objectstorage.magrathea.local@MAGRATHEA.LOCAL}")
            String servicePrincipal,
            @Value("${magrathea.federation.ldap.url:}") String externalLdapUrl,
            @Value("${magrathea.federation.ldap.base-dn:dc=magrathea,dc=local}") String baseDn,
            @Value("${magrathea.federation.ldap.bootstrap-user:homelab-admin}") String bootstrapLdapUser,
            @Value("${magrathea.federation.ldap.bootstrap-password:homelab-ldap-secret}") String bootstrapLdapPassword) {
        BuiltInLdapAndKerberosKdcAdapter adapter = new BuiltInLdapAndKerberosKdcAdapter(
            clocks.getIfAvailable(Clock::systemUTC), realm, servicePrincipal, externalLdapUrl, baseDn);
        if (bootstrapLdapUser != null && !bootstrapLdapUser.isBlank()
                && bootstrapLdapPassword != null && !bootstrapLdapPassword.isBlank()) {
            adapter.registerEmbeddedLdapUser(
                bootstrapLdapUser, bootstrapLdapPassword, "Magrathea Homelab Directory Admin",
                List.of("storage-admins", "lakehouse-engineers"));
        }
        return adapter;
    }

    @Bean
    public SpnegoTokenVerifier kerberosBridgeSpnegoTokenVerifier(BuiltInLdapAndKerberosKdcAdapter kdcAdapter) {
        GssApiSpnegoTokenVerifier osFallback = new GssApiSpnegoTokenVerifier();
        return spnegoBytes -> {
            try {
                KerberosServiceTicket ticket = kdcAdapter.verifySpnegoTokenBytes(spnegoBytes, null);
                return SpnegoTokenVerifier.SpnegoVerificationResult.accepted(ticket.clientPrincipal(), new byte[0]);
            } catch (IdentityAccessException builtInFailure) {
                SpnegoTokenVerifier.SpnegoVerificationResult fallback = osFallback.verify(spnegoBytes);
                if (fallback.authenticated()) {
                    return fallback;
                }
                return SpnegoTokenVerifier.SpnegoVerificationResult.rejected(builtInFailure.getMessage());
            }
        };
    }

    @Bean
    @ConditionalOnMissingBean(CertificateProvisioningPort.class)
    public CertificateProvisioningPort certificateProvisioningPort(
            NistPostQuantumCryptoEngine pqcEngine,
            ObjectProvider<Clock> clocks,
            @Value("${magrathea.pki.base-url:}") String magratheaPkiBaseUrl,
            @Value("${magrathea.pki.bearer-token:}") String magratheaPkiToken) {
        LocalCaCertificateProvisioningAdapter localCa = new LocalCaCertificateProvisioningAdapter(
            pqcEngine, clocks.getIfAvailable(Clock::systemUTC));
        return new MagratheaPkiHttpAdapter(magratheaPkiBaseUrl, magratheaPkiToken, localCa);
    }

    @Bean
    @ConditionalOnMissingBean(ReactiveIdentityFederationService.class)
    public ReactiveIdentityFederationService reactiveIdentityFederationService(
            OidcTokenVerifierPort oidcVerifier,
            EnterpriseDirectoryAndKerberosPort directoryAndKerberos,
            ObjectProvider<S3CredentialStore> credentialStores,
            ObjectProvider<Clock> clocks) {
        ReactiveIdentityFederationService service = new ReactiveIdentityFederationService(
            oidcVerifier, directoryAndKerberos, clocks.getIfAvailable(Clock::systemUTC));
        service.setTemporaryCredentialRegistrar(issued -> {
            S3CredentialStore store = credentialStores.getIfAvailable();
            if (store != null) {
                store.registerTemporaryStsCredential(
                    issued.accessKeyId(),
                    issued.secretAccessKey(),
                    issued.sessionToken(),
                    issued.principalSubject(),
                    issued.assumedRoleArn(),
                    "000000000000",
                    issued.expiresAt());
            }
        });
        return service;
    }

    @Bean(destroyMethod = "close")
    public DurableWanReplicationEngine durableWanReplicationEngine(
            @Value("${storage.engine.filesystem.root:${java.io.tmpdir}/magrathea-objectstorage/storage-engine}")
            String storageRoot,
            ReactiveObjectService objectService,
            PostQuantumTrustSealPort pqcEngine,
            ObjectProvider<S3SecurityProperties> securityProperties,
            @Value("${magrathea.wan.replication.access-key:}") String configuredWanAk,
            @Value("${magrathea.wan.replication.secret-key:}") String configuredWanSk,
            ObjectProvider<Clock> clocks) {
        S3SecurityProperties sec = securityProperties.getIfAvailable();
        String ak = configuredWanAk;
        String sk = configuredWanSk;
        String region = "us-east-1";
        if (sec != null) {
            region = sec.getRegion();
            if ((ak == null || ak.isBlank()) && !sec.getCredentials().isEmpty()) {
                ak = sec.getCredentials().getFirst().getAccessKey();
                sk = sec.getCredentials().getFirst().getSecretKey();
            }
        }
        return new DurableWanReplicationEngine(
            Path.of(storageRoot).resolve("wan-replication-wal"),
            objectService,
            pqcEngine,
            ak,
            sk,
            region,
            clocks.getIfAvailable(Clock::systemUTC));
    }

    @Bean
    public IlmRemoteColdTierEngine ilmRemoteColdTierEngine(
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService,
            PostQuantumTrustSealPort pqcEngine,
            @Value("${storage.engine.filesystem.root:${java.io.tmpdir}/magrathea-objectstorage/storage-engine}")
            String storageRoot,
            @Value("${magrathea.ilm.cold-tier.archive-dir:}") String explicitColdArchiveDir,
            @Value("${magrathea.ilm.cold-tier.remote-s3-url:}") String remoteColdS3Url,
            ObjectProvider<Clock> clocks) {
        Path archiveDir = (explicitColdArchiveDir == null || explicitColdArchiveDir.isBlank())
            ? Path.of(storageRoot).resolve("cold-tier-archive")
            : Path.of(explicitColdArchiveDir);
        return new IlmRemoteColdTierEngine(
            bucketService, objectService, pqcEngine, archiveDir, remoteColdS3Url,
            clocks.getIfAvailable(Clock::systemUTC));
    }

    @Bean
    public InitializingBean registerWave4S3RuntimeSinks(
            ReactiveObjectService objectService,
            DurableWanReplicationEngine wanEngine,
            IlmRemoteColdTierEngine coldTierEngine) {
        return () -> {
            S3LocalRuntimeSideEffects.registerWanReplicationSink(objectService, wanEngine);
            S3LocalRuntimeSideEffects.registerColdTierRehydrationSink(objectService, coldTierEngine);
        };
    }

    @Bean
    public DisposableBean unregisterWave4S3RuntimeSinksOnClose(ReactiveObjectService objectService) {
        return () -> {
            S3LocalRuntimeSideEffects.registerWanReplicationSink(objectService, null);
            S3LocalRuntimeSideEffects.registerColdTierRehydrationSink(objectService, null);
        };
    }

    @Bean
    public SystemHealthTask wanMultisiteReplicationHealthTask(DurableWanReplicationEngine wanEngine) {
        return new SystemHealthTask() {
            @Override
            public String id() {
                return WAN_REPLICATION_TASK_ID;
            }

            @Override
            public int order() {
                return 74;
            }

            @Override
            public Mono<Result> run(Context context) {
                int maxBatch = Math.max(1, Math.min(context.maximumRecords(), 64));
                var report = wanEngine.drainReadyTasksNow(maxBatch, false);
                return Mono.just(new Result(
                    WAN_REPLICATION_TASK_ID,
                    "COMPLETED",
                    Math.min(context.maximumRecords(), Math.max(0L, report.scanned())),
                    Math.min(context.maximumRepairs(), Math.max(0L, report.completed())),
                    0,
                    Math.max(0L, report.deferredBackoff()),
                    0,
                    0,
                    false,
                    "NONE",
                    "NONE"));
            }
        };
    }

    @Bean
    public SystemHealthTask ilmColdTierHealthTask(IlmRemoteColdTierEngine coldTierEngine) {
        return new SystemHealthTask() {
            @Override
            public String id() {
                return ILM_COLD_TIER_TASK_ID;
            }

            @Override
            public int order() {
                return 76;
            }

            @Override
            public Mono<Result> run(Context context) {
                if (context.foregroundBusy()) {
                    return Mono.just(new Result(
                        ILM_COLD_TIER_TASK_ID, "COMPLETED", 0, 0, 0, 1, 0, 0, false, "NONE", "NONE"));
                }
                int maxInspect = Math.max(1, Math.min(context.maximumRecords(), 64));
                return coldTierEngine.runTransitionSweep(maxInspect)
                    .map(report -> new Result(
                        ILM_COLD_TIER_TASK_ID,
                        "COMPLETED",
                        Math.min(context.maximumRecords(), Math.max(0L, report.scanned())),
                        Math.min(context.maximumRepairs(), Math.max(0L, report.transitioned())),
                        0,
                        0,
                        0,
                        Math.min(context.maximumInspectedBytes(), Math.max(0L, report.bytesOffloaded())),
                        false,
                        "NONE",
                        "NONE"));
            }
        };
    }

    // ─────────────────────────────────────────────────────
    //  STS Federation & PQC Trust Endpoints (/sts/** and POST /)
    // ─────────────────────────────────────────────────────

    @Bean(name = "stsAndPqcSecurityWebFilterChain")
    @Order(7)
    @ConditionalOnProperty(name = "s3.api.enabled", havingValue = "true", matchIfMissing = true)
    public SecurityWebFilterChain stsAndPqcSecurityWebFilterChain(ServerHttpSecurity http) {
        ServerWebExchangeMatcher rootStsPost = exchange ->
            HttpMethod.POST.equals(exchange.getRequest().getMethod())
                && "/".equals(exchange.getRequest().getPath().value())
                ? ServerWebExchangeMatcher.MatchResult.match()
                : ServerWebExchangeMatcher.MatchResult.notMatch();
        ServerWebExchangeMatcher matcher = new OrServerWebExchangeMatcher(
            ServerWebExchangeMatchers.pathMatchers("/sts", "/sts/**"),
            rootStsPost);

        return http
            .securityMatcher(matcher)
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
    @Order(-11)
    @ConditionalOnProperty(name = "s3.api.enabled", havingValue = "true", matchIfMissing = true)
    public RouterFunction<ServerResponse> stsAndPqcRouterFunction(
            ReactiveIdentityFederationService federationService,
            BuiltInOidcTokenVerifierAdapter oidcAdapter,
            NistPostQuantumCryptoEngine pqcEngine,
            CertificateProvisioningPort pkiPort,
            ObjectProvider<S3SecurityAuditCommitSource> auditSources) {
        return RouterFunctions.route()
            .POST("/", req -> handleAwsStsAssumeRoleWithWebIdentity(req, federationService))
            .POST("/sts/assume-role-with-web-identity", req -> handleAwsStsAssumeRoleWithWebIdentity(req, federationService))
            .POST("/sts/ldap-token", req -> handleLdapTokenExchange(req, federationService))
            .POST("/sts/kerberos-token", req -> handleKerberosTokenExchange(req, federationService))
            .GET("/sts/.well-known/jwks.json", req -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(oidcAdapter.exportJwksJson()))
            .GET("/sts/pqc/hybrid-bundle", req -> ServerResponse.ok()
                .contentType(MediaType.TEXT_PLAIN)
                .bodyValue(Base64.getEncoder().encodeToString(pqcEngine.exportResponderHybridPublicBundle())))
            .POST("/sts/pqc/hybrid-handshake", req -> handleHybridKemVerify(req, pqcEngine))
            .POST("/sts/pqc/audit-seal", req -> handleAuditOrPayloadPqcSeal(req, pqcEngine, auditSources.getIfAvailable()))
            .POST("/sts/pqc/verify-seal", req -> handleVerifyPqcSeal(req, pqcEngine))
            .POST("/sts/pqc/keyring-rewrap", req -> handleZeroCopyKeyRingRewrap(req, pqcEngine))
            .POST("/sts/pki/provision", req -> handlePkiProvision(req, pkiPort))
            .build();
    }

    private static Mono<ServerResponse> handleAwsStsAssumeRoleWithWebIdentity(
            ServerRequest request,
            ReactiveIdentityFederationService federationService) {
        return request.bodyToMono(String.class)
            .defaultIfEmpty("")
            .flatMap(formBody -> {
                Map<String, String> params = parseFormAndQueryParams(request, formBody);
                String action = params.getOrDefault("Action", "AssumeRoleWithWebIdentity");
                if (!"AssumeRoleWithWebIdentity".equals(action)) {
                    return stsXmlError(HttpStatus.BAD_REQUEST, "InvalidAction", "Unsupported STS Action: " + action);
                }
                String token = params.get("WebIdentityToken");
                String roleArn = params.get("RoleArn");
                String sessionName = params.get("RoleSessionName");
                Integer duration = params.containsKey("DurationSeconds")
                    ? Integer.parseInt(params.get("DurationSeconds")) : 3600;
                return federationService.assumeRoleWithWebIdentity(roleArn, sessionName, token, duration)
                    .flatMap(IdentityFederationAndPqcBootstrapConfig::stsAssumeRoleXmlOk)
                    .onErrorResume(IdentityAccessException.class, e ->
                        stsXmlError(HttpStatus.FORBIDDEN, "InvalidIdentityToken", e.getMessage()));
            });
    }

    private static Mono<ServerResponse> handleLdapTokenExchange(
            ServerRequest request,
            ReactiveIdentityFederationService federationService) {
        return request.bodyToMono(Map.class)
            .flatMap(body -> {
                String username = str(body.get("username"));
                String password = str(body.get("password"));
                String roleArn = str(body.get("roleArn"));
                return federationService.assumeRoleWithLdap(username, password, roleArn, 3600)
                    .flatMap(creds -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(toStsJsonMap(creds)))
                    .onErrorResume(IdentityAccessException.class, e ->
                        ServerResponse.status(HttpStatus.UNAUTHORIZED)
                            .contentType(MediaType.APPLICATION_JSON)
                            .bodyValue(Map.of("error", "LdapAuthenticationFailed", "message", e.getMessage())));
            });
    }

    private static Mono<ServerResponse> handleKerberosTokenExchange(
            ServerRequest request,
            ReactiveIdentityFederationService federationService) {
        String authHeader = request.headers().firstHeader(HttpHeaders.AUTHORIZATION);
        return request.bodyToMono(Map.class)
            .defaultIfEmpty(Map.of())
            .flatMap(body -> {
                String token = authHeader != null && !authHeader.isBlank()
                    ? authHeader : str(body.get("spnegoToken"));
                String expectedService = str(body.get("servicePrincipal"));
                String roleArn = str(body.get("roleArn"));
                return federationService.assumeRoleWithKerberosSpnego(token, expectedService, roleArn, 3600)
                    .flatMap(creds -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(toStsJsonMap(creds)))
                    .onErrorResume(IdentityAccessException.class, e ->
                        ServerResponse.status(HttpStatus.UNAUTHORIZED)
                            .contentType(MediaType.APPLICATION_JSON)
                            .header(HttpHeaders.WWW_AUTHENTICATE, "Negotiate")
                            .bodyValue(Map.of("error", "KerberosAuthenticationFailed", "message", e.getMessage())));
            });
    }

    private static Mono<ServerResponse> handleHybridKemVerify(
            ServerRequest request,
            NistPostQuantumCryptoEngine pqcEngine) {
        return request.bodyToMono(Map.class)
            .flatMap(body -> {
                try {
                    byte[] derived = pqcEngine.decapsulateHybridX25519MlKem768(
                        str(body.get("initiatorX25519PublicB64")),
                        str(body.get("mlKem768CiphertextB64")),
                        str(body.get("channelContext")));
                    return ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(Map.of(
                            "algorithm", NistPostQuantumCryptoEngine.HYBRID_KEM_768_ALG,
                            "derivedKeySha384Hex", NistPostQuantumCryptoEngine.sha384Hex(derived),
                            "activeGeneration", pqcEngine.activeKeyGeneration()));
                } catch (IdentityAccessException e) {
                    return ServerResponse.status(HttpStatus.FORBIDDEN)
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(Map.of("error", "HybridKemVerificationFailed", "message", e.getMessage()));
                }
            });
    }

    private static Mono<ServerResponse> handleAuditOrPayloadPqcSeal(
            ServerRequest request,
            NistPostQuantumCryptoEngine pqcEngine,
            S3SecurityAuditCommitSource auditSource) {
        return request.bodyToMono(Map.class)
            .defaultIfEmpty(Map.of())
            .flatMap(body -> {
                String domain = strOrDefault(body.get("sealDomain"), "audit-log-checkpoint");
                boolean includeSlh = Boolean.TRUE.equals(body.get("includeSlhDsaAnchor"));
                String explicitPayload = str(body.get("payload"));
                String subjectId = str(body.get("subjectId"));
                if (explicitPayload == null || explicitPayload.isBlank()) {
                    String rootHash = (auditSource != null && auditSource.committedSnapshot() != null)
                        ? auditSource.committedSnapshot().committedTailSha256()
                        : S3SecurityAuditCommitSource.GENESIS_SHA256;
                    explicitPayload = "audit-chain-tip:" + rootHash;
                    if (subjectId == null || subjectId.isBlank()) {
                        subjectId = "audit-root-" + rootHash.substring(0, 16);
                    }
                } else if (subjectId == null || subjectId.isBlank()) {
                    subjectId = "subject-" + UUID.randomUUID();
                }
                PostQuantumSealReceipt receipt = pqcEngine.seal(
                    domain, subjectId, explicitPayload.getBytes(StandardCharsets.UTF_8), includeSlh);
                Map<String, Object> out = new LinkedHashMap<>();
                out.put("sealDomain", receipt.sealDomain());
                out.put("subjectId", receipt.subjectId());
                out.put("sealedPayload", explicitPayload);
                out.put("payloadSha384Hex", receipt.payloadSha384Hex());
                out.put("hybridSignatureAlgorithm", receipt.hybridSignatureAlgorithm());
                out.put("classicalEd25519SigB64", receipt.classicalEd25519SigB64());
                out.put("pqcMlDsaSigB64", receipt.pqcMlDsaSigB64());
                out.put("slhDsaAnchorSigB64", receipt.slhDsaAnchorSigB64() == null ? "" : receipt.slhDsaAnchorSigB64());
                out.put("keyGeneration", receipt.keyGeneration());
                out.put("sealedAt", receipt.sealedAt().toString());
                return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValue(out);
            });
    }

    private static Mono<ServerResponse> handleVerifyPqcSeal(
            ServerRequest request,
            NistPostQuantumCryptoEngine pqcEngine) {
        return request.bodyToMono(Map.class)
            .flatMap(body -> {
                try {
                    String slh = str(body.get("slhDsaAnchorSigB64"));
                    PostQuantumSealReceipt receipt = new PostQuantumSealReceipt(
                        str(body.get("sealDomain")),
                        str(body.get("subjectId")),
                        str(body.get("payloadSha384Hex")),
                        str(body.get("hybridSignatureAlgorithm")),
                        str(body.get("classicalEd25519SigB64")),
                        str(body.get("pqcMlDsaSigB64")),
                        (slh == null || slh.isBlank()) ? null : slh,
                        ((Number) body.get("keyGeneration")).intValue(),
                        Instant.parse(str(body.get("sealedAt"))));
                    byte[] payload = strOrDefault(body.get("sealedPayload"), "").getBytes(StandardCharsets.UTF_8);
                    pqcEngine.verifySealFailClosed(receipt, payload);
                    return ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(Map.of("verified", true, "algorithm", receipt.hybridSignatureAlgorithm()));
                } catch (Exception e) {
                    return ServerResponse.status(HttpStatus.FORBIDDEN)
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(Map.of("verified", false, "error", "PostQuantumSealRejected", "message", e.getMessage()));
                }
            });
    }

    private static Mono<ServerResponse> handleZeroCopyKeyRingRewrap(
            ServerRequest request,
            NistPostQuantumCryptoEngine pqcEngine) {
        return request.bodyToMono(Map.class)
            .flatMap(body -> {
                try {
                    boolean rotateFirst = Boolean.TRUE.equals(body.get("rotateGeneration"));
                    if (rotateFirst) {
                        pqcEngine.rotateSigningAndKemGeneration();
                    }
                    String binding = strOrDefault(body.get("resourceBinding"), "manifest-header");
                    byte[] hybridHeader;
                    String classicalHeaderB64 = str(body.get("classicalHeaderB64"));
                    if (classicalHeaderB64 != null && !classicalHeaderB64.isBlank()) {
                        hybridHeader = pqcEngine.rewrapClassicalHeaderToHybridMlKem1024ZeroCopy(
                            Base64.getDecoder().decode(classicalHeaderB64), binding);
                    } else {
                        byte[] dek32 = Base64.getDecoder().decode(str(body.get("dek32B64")));
                        byte[] classical = pqcEngine.wrapDekClassicalAes256Gcm(dek32, binding);
                        if (Boolean.TRUE.equals(body.get("emitClassicalOnly"))) {
                            return ServerResponse.ok()
                                .contentType(MediaType.APPLICATION_JSON)
                                .bodyValue(Map.of(
                                    "classicalHeaderB64", Base64.getEncoder().encodeToString(classical),
                                    "keyGeneration", pqcEngine.activeKeyGeneration()));
                        }
                        hybridHeader = pqcEngine.rewrapClassicalHeaderToHybridMlKem1024ZeroCopy(classical, binding);
                    }
                    byte[] verifiedDek = pqcEngine.unwrapHybridMlKem1024Header(hybridHeader, binding);
                    return ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(Map.of(
                            "hybridPqcHeaderB64", Base64.getEncoder().encodeToString(hybridHeader),
                            "unwrappedDekSha384Hex", NistPostQuantumCryptoEngine.sha384Hex(verifiedDek),
                            "bulkCiphertextRewrittenBytes", 0,
                            "activeGeneration", pqcEngine.activeKeyGeneration(),
                            "algorithm", "X25519+ML-KEM-1024+AES-256-GCM+ML-DSA-87"));
                } catch (Exception e) {
                    return ServerResponse.status(HttpStatus.FORBIDDEN)
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(Map.of("error", "KeyRingRewrapFailed", "message", e.getMessage()));
                }
            });
    }

    private static Mono<ServerResponse> handlePkiProvision(
            ServerRequest request,
            CertificateProvisioningPort pkiPort) {
        return request.bodyToMono(Map.class)
            .flatMap(body -> {
                String cn = strOrDefault(body.get("commonName"), "node.magrathea.local");
                @SuppressWarnings("unchecked")
                List<String> sans = body.get("subjectAltNames") instanceof List<?> list
                    ? list.stream().map(Object::toString).toList()
                    : List.of(cn, "127.0.0.1");
                return pkiPort.provisionCertificate(cn, sans, Duration.ofDays(90))
                    .flatMap(cert -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(Map.of(
                            "subjectDn", cert.subjectDn(),
                            "issuerDn", cert.issuerDn(),
                            "serialNumberHex", cert.serialNumberHex(),
                            "pemCertificate", cert.pemCertificate(),
                            "pemCaTrustAnchor", cert.pemCaTrustAnchor(),
                            "pqcBindingAlgorithm", cert.pqcBindingAlgorithm(),
                            "pqcPublicKeySha384Hex", cert.pqcPublicKeySha384Hex(),
                            "pqcSubjectSignatureB64", cert.pqcSubjectSignatureB64(),
                            "providerMode", cert.providerMode())));
            });
    }

    private static Map<String, String> parseFormAndQueryParams(ServerRequest request, String formBody) {
        Map<String, String> out = new LinkedHashMap<>();
        request.queryParams().forEach((k, vals) -> {
            if (vals != null && !vals.isEmpty()) {
                out.put(k, vals.getFirst());
            }
        });
        if (formBody != null && !formBody.isBlank()) {
            for (String pair : formBody.split("&")) {
                if (pair.isBlank()) continue;
                int eq = pair.indexOf('=');
                if (eq > 0) {
                    String k = URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8);
                    String v = URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
                    out.put(k, v);
                }
            }
        }
        return out;
    }

    private static Map<String, Object> toStsJsonMap(StsTemporaryCredentials creds) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("accessKeyId", creds.accessKeyId());
        map.put("secretAccessKey", creds.secretAccessKey());
        map.put("sessionToken", creds.sessionToken());
        map.put("assumedRoleArn", creds.assumedRoleArn());
        map.put("principalSubject", creds.principalSubject());
        map.put("identityProvider", creds.identityProvider());
        map.put("expiresAt", creds.expiresAt().toString());
        map.put("principalTags", creds.principalTags());
        return map;
    }

    private static Mono<ServerResponse> stsAssumeRoleXmlOk(StsTemporaryCredentials c) {
        String xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
            + "<AssumeRoleWithWebIdentityResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\">"
            + "<AssumeRoleWithWebIdentityResult>"
            + "<Credentials>"
            + "<AccessKeyId>" + xmlEsc(c.accessKeyId()) + "</AccessKeyId>"
            + "<SecretAccessKey>" + xmlEsc(c.secretAccessKey()) + "</SecretAccessKey>"
            + "<SessionToken>" + xmlEsc(c.sessionToken()) + "</SessionToken>"
            + "<Expiration>" + xmlEsc(c.expiresAt().toString()) + "</Expiration>"
            + "</Credentials>"
            + "<SubjectFromWebIdentityToken>" + xmlEsc(c.principalSubject()) + "</SubjectFromWebIdentityToken>"
            + "<AssumedRoleUser>"
            + "<AssumedRoleId>" + xmlEsc(c.assumedRoleUserId()) + "</AssumedRoleId>"
            + "<Arn>" + xmlEsc(c.assumedRoleArn()) + "</Arn>"
            + "</AssumedRoleUser>"
            + "<Provider>" + xmlEsc(c.identityProvider()) + "</Provider>"
            + "</AssumeRoleWithWebIdentityResult>"
            + "<ResponseMetadata><RequestId>" + UUID.randomUUID() + "</RequestId></ResponseMetadata>"
            + "</AssumeRoleWithWebIdentityResponse>";
        return ServerResponse.ok().contentType(MediaType.APPLICATION_XML).bodyValue(xml);
    }

    private static Mono<ServerResponse> stsXmlError(HttpStatus status, String code, String message) {
        String xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
            + "<ErrorResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\">"
            + "<Error><Type>Sender</Type><Code>" + xmlEsc(code) + "</Code>"
            + "<Message>" + xmlEsc(message) + "</Message></Error>"
            + "<RequestId>" + UUID.randomUUID() + "</RequestId></ErrorResponse>";
        return ServerResponse.status(status).contentType(MediaType.APPLICATION_XML).bodyValue(xml);
    }

    private static String str(Object o) {
        return o == null ? null : o.toString();
    }

    private static String strOrDefault(Object o, String fallback) {
        String s = str(o);
        return (s == null || s.isBlank()) ? fallback : s;
    }

    private static String xmlEsc(String s) {
        if (s == null) return "";
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;");
    }
}
