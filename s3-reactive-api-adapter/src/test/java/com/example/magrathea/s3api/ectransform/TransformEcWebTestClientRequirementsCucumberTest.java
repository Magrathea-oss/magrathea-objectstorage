package com.example.magrathea.s3api.ectransform;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * WebTestClient runner for the REQ-TRANSFORM-001 erasure-coding example.
 *
 * <p>Line-selects the {@code transform-ec-4-2-v1} / {@code EC_4_2} row
 * (line 74) of the shared {@code requirements/storage-policy-transform-round-trip.feature}
 * (the {@code @webclient} EC example) and drives it through the single-node
 * storage-engine backend via {@link WebTestClient}. The feature text is shared read-only
 * with the AWS CLI companion runner; runner-specific behavior lives in this glue package.
 *
 * <p>The committed non-secret EC geometry (4 data + 2 parity shards, stripe/shard layout,
 * shard checksums), the physical explicit 4+2 shard set on the filesystem, and the exact
 * plaintext round trip through EC_REASSEMBLY are verified in {@link TransformEcSteps}.
 */
@Suite
@SelectClasspathResource(
    value = "requirements/storage-policy-transform-round-trip.feature",
    line = 78)
@ConfigurationParameter(key = GLUE_PROPERTY_NAME, value = "com.example.magrathea.s3api.ectransform")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value = "@webclient-required")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME, value = "pretty,json:target/cucumber-json/transform-ec-webclient.json")
public class TransformEcWebTestClientRequirementsCucumberTest {
}
