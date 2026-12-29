package com.example.magrathea.s3api.cucumber.transformpreflight;

import io.cucumber.spring.CucumberContextConfiguration;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.ContextConfiguration;

@CucumberContextConfiguration
@ContextConfiguration(classes = TransformPreflightCucumberConfig.EmptyConfiguration.class)
public class TransformPreflightCucumberConfig {
    @Configuration
    static class EmptyConfiguration {
    }
}
