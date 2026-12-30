package com.example.magrathea.bootstrap.ka4;

import io.cucumber.junit.platform.engine.Constants;
import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.IncludeEngines;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

@Suite
@IncludeEngines("cucumber")
@SelectClasspathResource("requirements/phase-ka4-eventing-tiering-federation.feature")
@SelectClasspathResource("requirements/phase-ka4-post-quantum-security.feature")
@ConfigurationParameter(
    key = Constants.GLUE_PROPERTY_NAME,
    value = "com.example.magrathea.bootstrap.ka4")
@ConfigurationParameter(
    key = Constants.PLUGIN_PROPERTY_NAME,
    value = "pretty")
public class PhaseKa4AcceptanceTest {
}
