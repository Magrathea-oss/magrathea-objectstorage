package com.example.magrathea.sambagateway;

import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.security.ObjectStoreApplicationAuthorizer;
import com.example.magrathea.webdav.WebDavLockRegistry;
import java.time.Clock;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Spring Boot auto-configuration for the dedicated Samba VFS gRPC gateway (G11, ADR 0124).
 */
@AutoConfiguration(after = com.example.magrathea.webdav.WebDavAutoConfiguration.class)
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
            ObjectStoreApplicationAuthorizer authorizer,
            HmacDelegatedContextVerifier delegationVerifier,
            WebDavLockRegistry lockRegistry,
            SambaGatewayProperties properties) {
        return new SambaVfsGatewayServiceImpl(
                bucketService,
                objectService,
                authorizer,
                delegationVerifier,
                lockRegistry,
                properties);
    }

    @Bean
    @ConditionalOnMissingBean(SambaVfsGatewayGrpcServer.class)
    public SambaVfsGatewayGrpcServer sambaVfsGatewayGrpcServer(
            SambaGatewayProperties properties,
            SambaVfsGatewayServiceImpl service) {
        return new SambaVfsGatewayGrpcServer(properties, service);
    }
}
