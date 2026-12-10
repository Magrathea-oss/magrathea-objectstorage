package com.example.magrathea.bootstrap.lifecycle;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/** WebTestClient runner for the shared scheduled S3 lifecycle requirement. */
@Suite
@SelectClasspathResource("requirements/s3-bucket-lifecycle-enforcement.feature")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME,
        value = "com.example.magrathea.bootstrap.lifecycle")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME,
        value = "@webclient-required")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME,
        value = "pretty,json:target/cucumber-json/s3-lifecycle-expiration-webclient.json")
public class S3LifecycleExpirationWebTestClientCucumberTest { }
