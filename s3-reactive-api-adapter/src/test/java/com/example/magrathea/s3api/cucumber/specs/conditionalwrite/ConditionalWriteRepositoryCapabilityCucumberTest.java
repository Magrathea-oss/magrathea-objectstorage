package com.example.magrathea.s3api.cucumber.specs.conditionalwrite;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

@Suite
@SelectClasspathResource("specs/conditional-write-repository-capability.feature")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME,
    value = "com.example.magrathea.s3api.cucumber.specs.conditionalwrite")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value = "@REQ-REPO-COND-001")
@ConfigurationParameter(key = "cucumber.object-factory", value = "io.cucumber.core.backend.DefaultObjectFactory")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME,
    value = "pretty,json:target/cucumber-json/conditional-write-repository-capability.json")
public class ConditionalWriteRepositoryCapabilityCucumberTest {
}
