package com.example.magrathea.timemachine;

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
import org.springframework.core.env.Environment;
import reactor.core.publisher.Mono;
import works.magrathea.contracts.ServiceAuthority;
import works.magrathea.security.identity.AuthorizationDecision;
import works.magrathea.security.ports.AuthorizationDecisionPort;
import works.magrathea.security.ports.LocalCredentialStorePort;

/**
 * Spring Boot auto-configuration for the dedicated 4th peer inbound adapter:
 * {@code timemachine-reactive-api-adapter} (pure-Java Apple Time Machine SMB2/SMB3 + {@code AAPL}).
 *
 * <p>Points exclusively to untouched {@code object-store-reactive-application} services and
 * {@code magrathea-security} ports, with zero compile or runtime dependency on
 * {@code s3-reactive-api-adapter}, {@code webdav-reactive-api-adapter}, or
 * {@code samba-vfs-gateway-*}.</p>
 */
@AutoConfiguration
@EnableConfigurationProperties(TimeMachineProperties.class)
@ConditionalOnProperty(prefix = "timemachine.api", name = "enabled", havingValue = "true")
public class TimeMachineAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(TimeMachineS3Bridge.class)
    TimeMachineS3Bridge timeMachineS3Bridge(
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService,
            ReactiveMultipartUploadService multipartService,
            @Qualifier("objectStoreAuthorizationDecisionPort")
            ObjectProvider<AuthorizationDecisionPort<Map<String, String>, String>> authorizerPorts,
            TimeMachineProperties properties,
            @Value("${storage.engine.filesystem.root:${java.io.tmpdir}/magrathea-objectstorage/storage-engine}")
            String storageRoot) {
        AuthorizationDecisionPort<Map<String, String>, String> authorizer =
                authorizerPorts.getIfAvailable(() -> (identity, resource, action) -> Mono.just(
                        AuthorizationDecision.allow(
                                ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                                "DEFAULT_ALLOW",
                                Instant.now())));
        Path stagingRoot = Path.of(storageRoot).resolve("metadata/timemachine-staging");
        return new TimeMachineS3Bridge(
                bucketService,
                objectService,
                multipartService,
                authorizer,
                properties,
                stagingRoot);
    }

    @Bean
    @ConditionalOnMissingBean(TimeMachineSmbProtocolDispatcher.class)
    TimeMachineSmbProtocolDispatcher timeMachineSmbProtocolDispatcher(
            TimeMachineS3Bridge s3Bridge,
            ObjectProvider<LocalCredentialStorePort> credentialStores,
            Environment environment,
            TimeMachineProperties properties) {
        boolean securityEnabled = environment.getProperty("s3.security.enabled", Boolean.class, false);
        return new TimeMachineSmbProtocolDispatcher(
                s3Bridge,
                credentialStores.getIfAvailable(),
                securityEnabled,
                properties,
                Clock.systemUTC());
    }

    @Bean
    @ConditionalOnMissingBean(TimeMachineSmbServer.class)
    public TimeMachineSmbServer timeMachineSmbServer(
            TimeMachineProperties properties,
            TimeMachineSmbProtocolDispatcher dispatcher,
            TimeMachineS3Bridge s3Bridge) {
        return new TimeMachineSmbServer(properties, dispatcher, s3Bridge);
    }
}
