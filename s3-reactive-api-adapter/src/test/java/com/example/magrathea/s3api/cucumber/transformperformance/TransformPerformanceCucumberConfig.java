package com.example.magrathea.s3api.cucumber.transformperformance;

import io.cucumber.spring.CucumberContextConfiguration;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.ContextConfiguration;

/**
 * Cucumber context configuration for the REQ-PERF-041 transform performance runner.
 *
 * <p>This runner is an opt-in real-process measurement and does not boot a Spring context in
 * the parent JVM; the measurement harness starts a {@code RequirementsTestApp} storage-engine
 * child process per admitted mode. An empty Spring configuration keeps the cucumber-spring
 * glue wiring consistent with the other performance runners.
 */
@CucumberContextConfiguration
@ContextConfiguration(classes = TransformPerformanceCucumberConfig.EmptyConfig.class)
public class TransformPerformanceCucumberConfig {
    @Configuration
    static class EmptyConfig {
    }
}
