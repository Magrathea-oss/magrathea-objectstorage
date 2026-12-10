package com.example.magrathea.s3api.cucumber.requirements;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * WebTestClient runner for the shared Phase-5 S3 semantic requirements.
 * REQ-S3-017 validates nested website-document round trips; REQ-S3-018 validates
 * redirect-all-requests configuration round trips. Both remain partial and do
 * not cover website hosting behavior. REQ-S3-009-M is deliberately excluded
 * while its complete credentialed-browser CORS conformance workflow is pending.
 */
@Suite
@SelectClasspathResource("requirements/phase-5-s3-semantic-compatibility.feature")
@SelectClasspathResource("requirements/s3-bucket-lifecycle.feature")
@SelectClasspathResource("requirements/s3-bucket-cors-compatibility.feature")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME, value = "com.example.magrathea.s3api.cucumber.requirements")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value = "@phase-5 and @webclient-required and not @application-context-restart-required and not @validation-pending")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME, value = "pretty,json:target/cucumber-json/phase-5-s3-semantic-compatibility-webclient.json")
public class Phase5S3SemanticCompatibilityRequirementsCucumberTest {
}
