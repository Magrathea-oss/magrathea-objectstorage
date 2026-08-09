package com.example.magrathea.bootstrap;

import com.example.magrathea.admin.application.port.AdminS3KeyManagementProvider;
import com.example.magrathea.s3api.security.LocalS3KeyManagementService;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

/** Composes the optional local S3 key ring into the separate Admin listener. */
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
}
