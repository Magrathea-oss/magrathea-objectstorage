package com.example.magrathea.bootstrap.ha3webclient;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/** Destructive opt-in 15-minute signed load validation of the packaged fixed HA3 topology. */
@Suite
@SelectClasspathResource("requirements/phase-ep10-s3-production-ha.feature")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME,
        value = "com.example.magrathea.bootstrap.ha3webclient")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value = "@ha-soak")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME,
        value = "pretty,json:target/cucumber-json/phase-ep10-production-ha-soak.json")
public class PhaseEp10ProductionHaSoakCucumberIT {
}
