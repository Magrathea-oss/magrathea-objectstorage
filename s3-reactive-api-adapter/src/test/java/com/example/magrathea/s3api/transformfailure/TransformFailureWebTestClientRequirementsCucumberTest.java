package com.example.magrathea.s3api.transformfailure;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.OBJECT_FACTORY_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * WebTestClient runner for REQ-TRANSFORM-003 (all 5 fail-closed inverse transform
 * damage boundaries: DECOMPRESS, DECRYPT missing key, DECRYPT modified auth tag,
 * EC_REASSEMBLY insufficient survivors, and PARANOID_MODE combined inner damage).
 */
@Suite
@SelectClasspathResource("requirements/storage-policy-transform-round-trip.feature")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME, value = "com.example.magrathea.s3api.transformfailure")
@ConfigurationParameter(key = OBJECT_FACTORY_PROPERTY_NAME, value = "io.cucumber.core.backend.DefaultObjectFactory")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value = "@REQ-TRANSFORM-003 and @webclient")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME, value = "pretty,json:target/cucumber-json/transform-failure-webclient.json")
public class TransformFailureWebTestClientRequirementsCucumberTest {
}
