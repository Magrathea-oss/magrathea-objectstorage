package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

@Suite
@SelectClasspathResource("specs/s3-object-reference-listing-pages.feature")
@ConfigurationParameter(
        key = GLUE_PROPERTY_NAME,
        value = "com.example.magrathea.objectstorage.repository.storageengine.adapter")
@ConfigurationParameter(
        key = "cucumber.object-factory",
        value = "io.cucumber.core.backend.DefaultObjectFactory")
@ConfigurationParameter(
        key = PLUGIN_PROPERTY_NAME,
        value = "pretty,json:target/cucumber-json/s3-object-reference-listing-pages.json")
public class S3ObjectReferenceListingPagesCucumberTest {
}
