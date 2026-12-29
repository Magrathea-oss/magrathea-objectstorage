package com.example.magrathea.s3api.cucumber.transformcomposition;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.IncludeEngines;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * Component/pipeline-unit Cucumber suite for {@code specs/storage-policy-transform-composition.feature}
 * ({@code REQ-TRANSFORM-004} through {@code REQ-TRANSFORM-008}).
 */
@Suite
@IncludeEngines("cucumber")
@SelectClasspathResource("specs/storage-policy-transform-composition.feature")
@ConfigurationParameter(
    key = GLUE_PROPERTY_NAME,
    value = "com.example.magrathea.s3api.cucumber.transformcomposition")
@ConfigurationParameter(
    key = FILTER_TAGS_PROPERTY_NAME,
    value = "@REQ-TRANSFORM-004 or @REQ-TRANSFORM-005 or @REQ-TRANSFORM-006 or @REQ-TRANSFORM-007 or @REQ-TRANSFORM-008")
@ConfigurationParameter(
    key = PLUGIN_PROPERTY_NAME,
    value = "pretty,json:target/cucumber-json/storage-policy-transform-composition-specs.json")
public class StoragePolicyTransformCompositionSpecsCucumberTest {
}
