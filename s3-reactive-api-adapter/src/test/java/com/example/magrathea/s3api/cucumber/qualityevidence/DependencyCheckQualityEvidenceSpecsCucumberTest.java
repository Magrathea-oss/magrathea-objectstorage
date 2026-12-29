package com.example.magrathea.s3api.cucumber.qualityevidence;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.IncludeEngines;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * Cucumber verification suite for {@code REQ-QUAL-003} and {@code REQ-QUAL-004}
 * ({@code specs/quality-security-evidence.feature}).
 */
@Suite
@IncludeEngines("cucumber")
@SelectClasspathResource("specs/quality-security-evidence.feature")
@ConfigurationParameter(
    key = GLUE_PROPERTY_NAME,
    value = "com.example.magrathea.s3api.cucumber.qualityevidence")
@ConfigurationParameter(
    key = FILTER_TAGS_PROPERTY_NAME,
    value = "@REQ-QUAL-003 or @REQ-QUAL-004")
@ConfigurationParameter(
    key = PLUGIN_PROPERTY_NAME,
    value = "pretty,json:target/cucumber-json/dependency-check-quality-evidence.json")
public class DependencyCheckQualityEvidenceSpecsCucumberTest {
}
