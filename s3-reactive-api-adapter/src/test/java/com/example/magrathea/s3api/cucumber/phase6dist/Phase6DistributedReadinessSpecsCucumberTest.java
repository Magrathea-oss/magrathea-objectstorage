package com.example.magrathea.s3api.cucumber.phase6dist;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.IncludeEngines;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * Component-spec Cucumber suite for {@code specs/phase-6-distributed-readiness.feature}
 * ({@code REQ-DIST-001} through {@code REQ-DIST-006}).
 */
@Suite
@IncludeEngines("cucumber")
@SelectClasspathResource("specs/phase-6-distributed-readiness.feature")
@ConfigurationParameter(
    key = GLUE_PROPERTY_NAME,
    value = "com.example.magrathea.s3api.cucumber.phase6dist")
@ConfigurationParameter(
    key = PLUGIN_PROPERTY_NAME,
    value = "pretty,json:target/cucumber-json/phase-6-distributed-readiness-specs.json")
public class Phase6DistributedReadinessSpecsCucumberTest {
}
