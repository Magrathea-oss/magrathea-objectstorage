package com.example.magrathea.bootstrap.ep10;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/** Supplementary signed-time expiry visibility check; full REQ-CLUSTER-057 acceptance is separate. */
@Suite
@SelectClasspathResource("requirements/phase-ep10-three-node-s3-cluster.feature")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME,
        value = "com.example.magrathea.bootstrap.ep10")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME,
        value = "@REQ-CLUSTER-057 and @signed-expiry-visibility")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME,
        value = "pretty,json:target/cucumber-json/req-cluster-057-signed-expiry-visibility.json")
public class ReqCluster057SignedExpiryVisibilityRealProcessCucumberTest { }
