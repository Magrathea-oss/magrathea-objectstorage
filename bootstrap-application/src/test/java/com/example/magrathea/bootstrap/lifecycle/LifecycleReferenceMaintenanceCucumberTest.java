package com.example.magrathea.bootstrap.lifecycle;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/** Mechanism-level Ability runner for durable and generation-fenced lifecycle maintenance. */
@Suite
@SelectClasspathResource("specs/s3-lifecycle-reference-maintenance.feature")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME,
        value = "com.example.magrathea.bootstrap.lifecycle")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME,
        value = "@REQ-SPEC-LIFECYCLE-001 or @REQ-SPEC-LIFECYCLE-002")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME,
        value = "pretty,json:target/cucumber-json/s3-lifecycle-reference-maintenance.json")
public class LifecycleReferenceMaintenanceCucumberTest { }
