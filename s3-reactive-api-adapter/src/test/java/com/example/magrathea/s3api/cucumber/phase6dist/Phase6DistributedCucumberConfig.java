package com.example.magrathea.s3api.cucumber.phase6dist;

import io.cucumber.spring.CucumberContextConfiguration;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.ContextConfiguration;

@CucumberContextConfiguration
@ContextConfiguration(classes = Phase6DistributedCucumberConfig.EmptyConfiguration.class)
public class Phase6DistributedCucumberConfig {
    @Configuration
    static class EmptyConfiguration {
    }
}
