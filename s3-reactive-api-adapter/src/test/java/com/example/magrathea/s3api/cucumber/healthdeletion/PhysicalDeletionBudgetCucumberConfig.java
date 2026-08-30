package com.example.magrathea.s3api.cucumber.healthdeletion;

import io.cucumber.spring.CucumberContextConfiguration;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.ContextConfiguration;

@CucumberContextConfiguration
@ContextConfiguration(classes = PhysicalDeletionBudgetCucumberConfig.EmptyConfig.class)
public class PhysicalDeletionBudgetCucumberConfig {
    @Configuration
    static class EmptyConfig {
    }
}
