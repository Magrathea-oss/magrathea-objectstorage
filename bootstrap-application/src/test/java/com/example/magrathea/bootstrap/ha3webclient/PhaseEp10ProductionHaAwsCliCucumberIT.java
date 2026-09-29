package com.example.magrathea.bootstrap.ha3webclient;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * Opt-in packaged AWS CLI execution of the shared fixed-HA3 S3 Business Need. The same
 * feature files the WebTestClient runner uses, driven here through the real {@code aws}
 * binary against the load-balanced endpoint (AGENTS.md B.4: WebTestClient and AWS CLI are
 * both agreed validation modes for shared S3 compatibility scenarios).
 */
@Suite
@SelectClasspathResource("requirements/phase-ep10-s3-production-ha.feature")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME,
        value = "com.example.magrathea.bootstrap.ha3webclient")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value = "@awscli")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME,
        value = "pretty,json:target/cucumber-json/phase-ep10-production-ha-awscli.json")
public class PhaseEp10ProductionHaAwsCliCucumberIT {
}
