package com.example.magrathea.bootstrap.keyrotation;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

@Suite
@SelectClasspathResource("specs/ep1-security-services.feature")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME,
    value = "com.example.magrathea.bootstrap.keyrotation")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME,
    value = "@REQ-SEC-020 and @bootstrap-contract-required")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME,
    value = "pretty,json:target/cucumber-json/req-sec-020-key-profile-boundary.json")
public class S3KeyManagementProfileBoundaryCucumberTest {
}
