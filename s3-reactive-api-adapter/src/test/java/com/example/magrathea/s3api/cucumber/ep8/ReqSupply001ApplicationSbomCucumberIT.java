package com.example.magrathea.s3api.cucumber.ep8;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.IncludeEngines;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/** Focused clean-checkout verification of REQ-SUPPLY-001 21-module application CycloneDX SBOMs. */
@Suite
@IncludeEngines("cucumber")
@SelectClasspathResource("specs/phase-ep8-cluster-architecture-supply-chain.feature")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME, value = "com.example.magrathea.s3api.cucumber.ep8")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value = "@REQ-SUPPLY-001")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME, value = "pretty,json:target/cucumber-json/req-supply-001-application-sbom.json")
public class ReqSupply001ApplicationSbomCucumberIT {
}
