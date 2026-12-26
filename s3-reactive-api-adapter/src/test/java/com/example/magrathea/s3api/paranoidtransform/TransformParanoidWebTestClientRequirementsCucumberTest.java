package com.example.magrathea.s3api.paranoidtransform;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * WebTestClient runner for the REQ-TRANSFORM-001 PARANOID_MODE example (line 86):
 * COMPRESS -> CRYPT -> ERASURE_CODING forward, EC_REASSEMBLY -> DECRYPT -> DECOMPRESS inverse.
 */
@Suite
@SelectClasspathResource(
    value = "requirements/storage-policy-transform-round-trip.feature",
    line = 86)
@ConfigurationParameter(key = GLUE_PROPERTY_NAME, value = "com.example.magrathea.s3api.paranoidtransform")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value = "@webclient-required")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME, value = "pretty,json:target/cucumber-json/transform-paranoid-webclient.json")
public class TransformParanoidWebTestClientRequirementsCucumberTest {
}
