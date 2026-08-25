package com.example.magrathea.s3api.cryptecawscli;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * AWS CLI runner for the REQ-TRANSFORM-001 CRYPT+EC example.
 *
 * <p>Line-selects the {@code transform-crypt-ec-v1} / {@code TRANSFORM_CRYPT_EC}
 * row (line 97) of the shared {@code requirements/storage-policy-transform-round-trip.feature}
 * (the {@code @awscli} CRYPT+EC example) and drives it through {@code aws s3api} against a
 * real HTTP server started by {@link TransformCryptEcAwsCliCucumberConfig}. This is the
 * SigV4-signed validation mode for the same shared feature text used by the WebTestClient
 * companion runner.
 */
@Suite
@SelectClasspathResource(
    value = "requirements/storage-policy-transform-round-trip.feature",
    line = 97)
@ConfigurationParameter(key = GLUE_PROPERTY_NAME, value = "com.example.magrathea.s3api.cryptecawscli")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value = "@awscli-required")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME, value = "pretty,json:target/cucumber-json/transform-crypt-ec-awscli.json")
@SpringJUnitConfig(TransformCryptEcAwsCliCucumberConfig.class)
public class TransformCryptEcAwsCliRequirementsCucumberTest {
}
