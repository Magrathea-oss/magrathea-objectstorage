package com.example.magrathea.s3api.compressec;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * WebTestClient runner for the REQ-TRANSFORM-001 COMPRESS+EC example.
 *
 * <p>Line-selects the {@code transform-compress-ec-v1} / {@code TRANSFORM_COMPRESS_EC}
 * row (line 84) of the shared {@code requirements/storage-policy-transform-round-trip.feature}
 * (the {@code @webclient} COMPRESS+EC example) and drives it through the single-node
 * storage-engine backend via {@link WebTestClient}. The feature text is shared read-only
 * with the AWS CLI companion runner; runner-specific behavior lives in this glue package.
 *
 * <p>The committed manifest records the exact ordered forward chain {@code COMPRESS,ERASURE_CODING}
 * and both the non-secret COMPRESS descriptor (GZIP level 6, decoded 4194304, encoded 38528)
 * and the explicit 4+2 EC shard layout; the physical representation is EC shards of the
 * compressed framed GZIP representation (never pass-through) and the exact 4 MiB plaintext
 * round trip is verified in {@link TransformCompressEcSteps}.
 */
@Suite
@SelectClasspathResource(
    value = "requirements/storage-policy-transform-round-trip.feature",
    line = 84)
@ConfigurationParameter(key = GLUE_PROPERTY_NAME, value = "com.example.magrathea.s3api.compressec")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value = "@webclient-required")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME, value = "pretty,json:target/cucumber-json/transform-compress-ec-webclient.json")
public class TransformCompressEcWebTestClientRequirementsCucumberTest {
}
