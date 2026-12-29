package com.example.magrathea.s3api.cucumber.transformcomposition;

import io.cucumber.spring.CucumberContextConfiguration;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.ContextConfiguration;

@CucumberContextConfiguration
@ContextConfiguration(classes = TransformCompositionCucumberConfig.EmptyConfiguration.class)
public class TransformCompositionCucumberConfig {
    @Configuration
    static class EmptyConfiguration {
    }
}
