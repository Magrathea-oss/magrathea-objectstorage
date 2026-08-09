package com.example.magrathea.bootstrap.admin;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

@Suite
@SelectClasspathResource("requirements/phase-ep7-admin-panel.feature")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME,
    value = "com.example.magrathea.bootstrap.admin")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME,
    value = "@REQ-ADMIN-038 or @REQ-ADMIN-039 or @REQ-ADMIN-040 or @REQ-ADMIN-041 or "
        + "@REQ-ADMIN-042 or @REQ-ADMIN-043 or @REQ-ADMIN-044 or @REQ-ADMIN-046")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME,
    value = "pretty,json:target/cucumber-json/phase-ep7-admin-server-boundary.json")
public class PhaseEp7AdminServerBoundaryCucumberTest {
}
