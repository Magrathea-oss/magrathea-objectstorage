package com.example.magrathea.s3api.crypttransform;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * WebTestClient runner for the REQ-TRANSFORM-001 crypt example.
 *
 * <p>Line-selects the {@code transform-crypt-v1} / {@code TRANSFORM_CRYPT} row
 * (line 71) of the shared {@code requirements/storage-policy-transform-round-trip.feature}
 * (the {@code @webclient} crypt example) and drives it through the single-node
 * storage-engine backend via {@link WebTestClient}. The feature text is shared read-only
 * with the AWS CLI companion runner; runner-specific behavior lives in this glue package.
 *
 * <p>The committed non-secret CRYPT descriptor, physical authenticated ciphertext-envelope
 * artifact, nonce-uniqueness evidence, and exact plaintext round trip are verified in
 * {@link TransformCryptSteps}.
 */
@Suite
@SelectClasspathResource(
    value = "requirements/storage-policy-transform-round-trip.feature",
    line = 71)
@ConfigurationParameter(key = GLUE_PROPERTY_NAME, value = "com.example.magrathea.s3api.crypttransform")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value = "@webclient-required")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME, value = "pretty,json:target/cucumber-json/transform-crypt-webclient.json")
public class TransformCryptWebTestClientRequirementsCucumberTest {
}
