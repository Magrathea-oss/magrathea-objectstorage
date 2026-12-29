package com.example.magrathea.s3api.transformnone;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.OBJECT_FACTORY_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * WebTestClient runner for the REQ-TRANSFORM-001 NONE / PLAIN example (line 79).
 */
@Suite
@SelectClasspathResource(
    value = "requirements/storage-policy-transform-round-trip.feature",
    line = 79)
@ConfigurationParameter(key = GLUE_PROPERTY_NAME, value = "com.example.magrathea.s3api.transformnone")
@ConfigurationParameter(key = OBJECT_FACTORY_PROPERTY_NAME, value = "io.cucumber.core.backend.DefaultObjectFactory")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value = "@webclient-required")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME, value = "pretty,json:target/cucumber-json/transform-none-webclient.json")
public class TransformNoneWebTestClientRequirementsCucumberTest {
}
