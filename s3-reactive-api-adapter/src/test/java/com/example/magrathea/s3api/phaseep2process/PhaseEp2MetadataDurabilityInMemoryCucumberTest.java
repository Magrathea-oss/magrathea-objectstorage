package com.example.magrathea.s3api.phaseep2process;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * Exercises the documented durability exemption of the default in-memory backend
 * through a real S3 listener in a separately launched JVM. It reuses the shared
 * EP-2 Business Need and its process-restart steps; only runner selection and the
 * Cucumber JSON receipt are specific to this validation mode.
 */
@Suite
@SelectClasspathResource("requirements/phase-ep2-metadata-durability.feature")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME, value = "com.example.magrathea.s3api.phaseep2process")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value = "@ep2-in-memory-process-restart")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME,
    value = "pretty,json:target/cucumber-json/phase-ep2-metadata-durability-in-memory.json")
public class PhaseEp2MetadataDurabilityInMemoryCucumberTest {
}
