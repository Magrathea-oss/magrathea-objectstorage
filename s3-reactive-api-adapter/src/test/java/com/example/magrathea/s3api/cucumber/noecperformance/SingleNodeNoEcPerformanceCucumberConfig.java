package com.example.magrathea.s3api.cucumber.noecperformance;

import io.cucumber.spring.CucumberContextConfiguration;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.ContextConfiguration;

@CucumberContextConfiguration
@ContextConfiguration(classes = SingleNodeNoEcPerformanceCucumberConfig.EmptyConfig.class)
public class SingleNodeNoEcPerformanceCucumberConfig {
    @Configuration
    static class EmptyConfig {
    }
}
