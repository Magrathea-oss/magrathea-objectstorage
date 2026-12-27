package com.example.magrathea.bootstrap.wave3;

import io.cucumber.junit.platform.engine.Constants;
import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.IncludeEngines;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

@Suite
@IncludeEngines("cucumber")
@SelectClasspathResource("requirements/wave3-paranoid-dedup-gc-and-cluster-parity.feature")
@ConfigurationParameter(
        key = Constants.GLUE_PROPERTY_NAME,
        value = "com.example.magrathea.bootstrap.wave3")
@ConfigurationParameter(
        key = Constants.OBJECT_FACTORY_PROPERTY_NAME,
        value = "io.cucumber.core.backend.DefaultObjectFactory")
public final class Wave3ParanoidAndClusterParityAcceptanceTest {
}
