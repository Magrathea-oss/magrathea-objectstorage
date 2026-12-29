package com.example.magrathea.s3api.cucumber.transformpreflight;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.IncludeEngines;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * Component-spec Cucumber suite for {@code REQ-PERF-041} preflight admission matrix
 * ({@code specs/storage-policy-transform-performance.feature}).
 */
@Suite
@IncludeEngines("cucumber")
@SelectClasspathResource("specs/storage-policy-transform-performance.feature")
@ConfigurationParameter(
    key = GLUE_PROPERTY_NAME,
    value = "com.example.magrathea.s3api.cucumber.transformpreflight")
@ConfigurationParameter(
    key = FILTER_TAGS_PROPERTY_NAME,
    value = "@REQ-PERF-041 and @component-spec-required")
@ConfigurationParameter(
    key = PLUGIN_PROPERTY_NAME,
    value = "pretty,json:target/cucumber-json/req-perf-041-transform-preflight-specs.json")
public class TransformPerformancePreflightSpecsCucumberTest {
}
