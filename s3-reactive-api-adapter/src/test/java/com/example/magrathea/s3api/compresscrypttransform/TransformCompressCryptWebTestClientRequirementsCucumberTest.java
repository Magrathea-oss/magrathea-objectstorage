package com.example.magrathea.s3api.compresscrypttransform;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * WebTestClient runner for the REQ-TRANSFORM-001 COMPRESS+CRYPT example.
 *
 * <p>Line-selects the {@code transform-compress-crypt-v1} / {@code TRANSFORM_COMPRESS_CRYPT}
 * row (line 83) of the shared {@code requirements/storage-policy-transform-round-trip.feature}
 * (the {@code @webclient} COMPRESS+CRYPT example) and drives it through the single-node
 * storage-engine backend via {@link WebTestClient}. The feature text is shared read-only
 * with the AWS CLI companion runner; runner-specific behavior lives in this glue package.
 *
 * <p>The committed manifest records the exact ordered forward chain {@code COMPRESS,CRYPT}
 * and both non-secret compression and encryption inverse descriptors; the physical
 * encrypted-compressed representation and the exact 4 MiB plaintext round trip are verified
 * in {@link TransformCompressCryptSteps}.
 */
@Suite
@SelectClasspathResource(
    value = "requirements/storage-policy-transform-round-trip.feature",
    line = 83)
@ConfigurationParameter(key = GLUE_PROPERTY_NAME, value = "com.example.magrathea.s3api.compresscrypttransform")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value = "@webclient-required")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME, value = "pretty,json:target/cucumber-json/transform-compress-crypt-webclient.json")
public class TransformCompressCryptWebTestClientRequirementsCucumberTest {
}
