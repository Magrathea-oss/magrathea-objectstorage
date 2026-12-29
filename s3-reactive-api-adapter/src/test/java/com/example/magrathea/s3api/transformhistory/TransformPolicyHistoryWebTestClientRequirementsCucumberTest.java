package com.example.magrathea.s3api.transformhistory;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.OBJECT_FACTORY_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * WebTestClient runner for REQ-TRANSFORM-002 (PARANOID_MODE v1 -> v2 with DEDUP policy evolution
 * and restart readback from the committed Schema-3 manifest).
 */
@Suite
@SelectClasspathResource("requirements/storage-policy-transform-round-trip.feature")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME, value = "com.example.magrathea.s3api.transformhistory")
@ConfigurationParameter(key = OBJECT_FACTORY_PROPERTY_NAME, value = "io.cucumber.core.backend.DefaultObjectFactory")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value = "@REQ-TRANSFORM-002 and @webclient")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME, value = "pretty,json:target/cucumber-json/transform-history-webclient.json")
public class TransformPolicyHistoryWebTestClientRequirementsCucumberTest {
}
