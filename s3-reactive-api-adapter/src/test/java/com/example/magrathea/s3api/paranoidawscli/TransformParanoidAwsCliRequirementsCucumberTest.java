package com.example.magrathea.s3api.paranoidawscli;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * AWS CLI runner for the REQ-TRANSFORM-001 PARANOID_MODE example (line 98):
 * COMPRESS -> CRYPT -> ERASURE_CODING forward, EC_REASSEMBLY -> DECRYPT -> DECOMPRESS inverse.
 */
@Suite
@SelectClasspathResource(
    value = "requirements/storage-policy-transform-round-trip.feature",
    line = 98)
@ConfigurationParameter(key = GLUE_PROPERTY_NAME, value = "com.example.magrathea.s3api.paranoidawscli")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value = "@awscli-required")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME, value = "pretty,json:target/cucumber-json/transform-paranoid-awscli.json")
@SpringJUnitConfig(TransformParanoidAwsCliCucumberConfig.class)
public class TransformParanoidAwsCliRequirementsCucumberTest {
}
