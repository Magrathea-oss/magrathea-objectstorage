package com.example.magrathea.s3api.cucumber.requirements;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

@Suite
@SelectClasspathResource("requirements/phase-5-s3-semantic-compatibility.feature")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME, value = "com.example.magrathea.s3api.cucumber.steps")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME,
        value = "@REQ-S3-COPY-TAGGING-001 or @REQ-S3-COPY-TAGGING-002 or @REQ-S3-COPY-TAGGING-003 or @REQ-S3-COPY-TAGGING-004 or @REQ-S3-COPY-TAGGING-005 or @REQ-S3-COPY-TAGGING-006")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME,
        value = "pretty,json:target/cucumber-json/copy-tagging-in-memory-webclient.json")
public class CopyObjectTaggingInMemoryWebClientCucumberTest { }
