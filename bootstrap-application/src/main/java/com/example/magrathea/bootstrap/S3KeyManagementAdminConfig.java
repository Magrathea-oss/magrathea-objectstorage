package com.example.magrathea.bootstrap;

import com.example.magrathea.admin.application.port.AdminS3AccessControlProvider;
import com.example.magrathea.admin.application.port.AdminS3KeyManagementProvider;
import com.example.magrathea.s3api.security.LocalS3KeyManagementService;
import com.example.magrathea.s3api.security.S3CredentialStore;
import com.example.magrathea.s3api.security.S3SecurityAuthorizer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;

/** Composes the optional local S3 key ring and access-key / user control store into the separate Admin listener. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "s3.security.enabled", havingValue = "true")
@Profile("!cluster")
public class S3KeyManagementAdminConfig {

    @Bean
    @ConditionalOnMissingBean(AdminS3KeyManagementProvider.class)
    public AdminS3KeyManagementProvider adminS3KeyManagementProvider(
            LocalS3KeyManagementService keyManagementService) {
        return new LocalS3KeyManagementAdminAdapter(keyManagementService);
    }

    @Bean
    @ConditionalOnMissingBean(AdminS3AccessControlProvider.class)
    public AdminS3AccessControlProvider adminS3AccessControlProvider(
            S3CredentialStore credentialStore,
            S3SecurityAuthorizer authorizer,
            Environment environment) {
        boolean developerActive = environment.acceptsProfiles(Profiles.of("developer"));
        return new LocalS3AccessControlAdminAdapter(credentialStore, authorizer, developerActive);
    }
}
