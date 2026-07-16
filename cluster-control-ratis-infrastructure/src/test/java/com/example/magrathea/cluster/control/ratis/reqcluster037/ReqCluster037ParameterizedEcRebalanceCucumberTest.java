package com.example.magrathea.cluster.control.ratis.reqcluster037;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/** Focused request-scoped parameterized EC 3+4 placement-rebalance gate. */
@Suite
@SelectClasspathResource("specs/phase-ep10-three-node-cluster-mechanisms.feature")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME,
        value = "com.example.magrathea.cluster.control.ratis.reqcluster037")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME, value = "@REQ-CLUSTER-037")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME,
        value = "pretty,json:target/cucumber-json/req-cluster-037-parameterized-ec-rebalance.json")
public class ReqCluster037ParameterizedEcRebalanceCucumberTest { }
