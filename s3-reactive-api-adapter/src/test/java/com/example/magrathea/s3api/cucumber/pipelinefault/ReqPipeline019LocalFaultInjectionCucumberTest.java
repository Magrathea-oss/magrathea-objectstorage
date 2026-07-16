package com.example.magrathea.s3api.cucumber.pipelinefault;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/** Focused RED Story BDD gate for deterministic local fault injection REQ-PIPELINE-019. */
@Suite
@SelectClasspathResource("specs/phase-3-reactive-pipeline.feature")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME,
        value = "com.example.magrathea.s3api.cucumber.pipelinefault")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value = "@REQ-PIPELINE-019")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME,
        value = "pretty,json:target/cucumber-json/req-pipeline-019-local-fault-injection.json")
public class ReqPipeline019LocalFaultInjectionCucumberTest { }
