package com.example.magrathea.s3api.cucumber.qualityevidence;

import io.cucumber.spring.CucumberContextConfiguration;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.ContextConfiguration;

@CucumberContextConfiguration
@ContextConfiguration(classes = DependencyCheckQualityEvidenceCucumberConfig.EmptyConfiguration.class)
public class DependencyCheckQualityEvidenceCucumberConfig {
    @Configuration
    static class EmptyConfiguration {
    }
}
