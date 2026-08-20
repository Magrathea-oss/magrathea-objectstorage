package com.example.magrathea.s3api.cucumber.transformperformance;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.IncludeEngines;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * Opt-in Cucumber runner for {@code REQ-PERF-041} storage-policy transform performance.
 *
 * <p>Executes the shared, read-only {@code specs/storage-policy-transform-performance.feature}
 * measurement scenario ({@code @transform-performance-required}) for the semantically
 * admitted modes {@code PLAIN (NONE)}, {@code COMPRESS}, and {@code CRYPT} on the authorized
 * {@code pop@192.168.5.161} host. The combined {@code COMPRESS_CRYPT} subset is
 * {@code @not-implemented} and EC/PARANOID subsets are gated, so the admission preflight
 * rejects them before timing and no throughput is published for them.
 *
 * <p>This runner is named {@code *CucumberIT.java} and is bound only to the opt-in
 * {@code perf-transform} Maven profile; it is never part of the default {@code test-compile}/
 * {@code test} phase. It performs a long real-process measurement on the authorized host and
 * must be invoked explicitly with {@code -Pperf-transform} on that host.
 */
@Suite
@IncludeEngines("cucumber")
@SelectClasspathResource("specs/storage-policy-transform-performance.feature")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME,
        value = "com.example.magrathea.s3api.cucumber.transformperformance")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME,
        value = "@transform-performance-required")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME,
        value = "pretty,json:target/cucumber-json/req-perf-041-transform-performance.json")
public class TransformPerformanceRequirementsCucumberIT {
}
