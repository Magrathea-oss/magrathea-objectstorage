package com.example.magrathea.sambagateway;

import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveMultipartUploadService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import reactor.core.publisher.Mono;
import works.magrathea.contracts.ServiceAuthority;
import works.magrathea.security.identity.AuthorizationDecision;
import works.magrathea.security.ports.AuthorizationDecisionPort;

/**
 * Spring Boot auto-configuration for the pure peer Samba VFS inbound adapter (G11, ADR 0124, ADR 0136).
 *
 * <p>Consumes untouched {@code object-store-reactive-application} services and
 * {@code magrathea-security} ports exclusively, with zero compile or runtime dependency on
 * {@code s3-reactive-api-adapter} or {@code webdav-reactive-api-adapter}.</p>
 */
@AutoConfiguration
@EnableConfigurationProperties(SambaGatewayProperties.class)
@ConditionalOnProperty(prefix = "samba.gateway", name = "enabled", havingValue = "true")
public class SambaVfsGatewayAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(HmacDelegatedContextVerifier.class)
    public HmacDelegatedContextVerifier hmacDelegatedContextVerifier(SambaGatewayProperties properties) {
        return new HmacDelegatedContextVerifier(properties, Clock.systemUTC());
    }

    @Bean
    @ConditionalOnMissingBean(SambaVfsGatewayServiceImpl.class)
    public SambaVfsGatewayServiceImpl sambaVfsGatewayService(
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService,
            ReactiveMultipartUploadService multipartService,
            @Qualifier("objectStoreAuthorizationDecisionPort")
            ObjectProvider<AuthorizationDecisionPort<Map<String, String>, String>> authorizerPorts,
            HmacDelegatedContextVerifier delegationVerifier,
            SambaGatewayProperties properties,
            @Value("${storage.engine.filesystem.root:${java.io.tmpdir}/magrathea-objectstorage/storage-engine}")
            String storageRoot) {
        AuthorizationDecisionPort<Map<String, String>, String> authorizer =
                authorizerPorts.getIfAvailable(() -> (identity, resource, action) -> Mono.just(
                        AuthorizationDecision.allow(
                                ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                                "DEFAULT_ALLOW",
                                Instant.now())));
        Path stagingRoot = Path.of(storageRoot).resolve("metadata/samba-multipart-parts");
        return new SambaVfsGatewayServiceImpl(
                bucketService,
                objectService,
                multipartService,
                authorizer,
                delegationVerifier,
                properties,
                stagingRoot);
    }

    @Bean
    @ConditionalOnMissingBean(SambaVfsGatewayGrpcServer.class)
    public SambaVfsGatewayGrpcServer sambaVfsGatewayGrpcServer(
            SambaGatewayProperties properties,
            SambaVfsGatewayServiceImpl service) {
        return new SambaVfsGatewayGrpcServer(properties, service);
    }

    @Bean
    @ConditionalOnMissingBean(SambaVfsBinarySocketServer.class)
    public SambaVfsBinarySocketServer sambaVfsBinarySocketServer(
            SambaGatewayProperties properties,
            SambaVfsGatewayServiceImpl service) {
        return new SambaVfsBinarySocketServer(properties, service);
    }
}
