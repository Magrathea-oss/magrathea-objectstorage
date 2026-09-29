package com.example.magrathea.s3api.cucumber.ep7;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

import static io.cucumber.junit.platform.engine.Constants.FILTER_TAGS_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.GLUE_PROPERTY_NAME;
import static io.cucumber.junit.platform.engine.Constants.PLUGIN_PROPERTY_NAME;

/**
 * Admin API contract validation for the consensus multipart expiry policy
 * surface (ADR 0107 section 7, REQ-CLUSTER-056): the non-cluster boundary
 * reports the surface as unavailable without exposing object behavior.
 */
@Suite
@SelectClasspathResource("requirements/phase-ep10-admin-expiry-policy.feature")
@ConfigurationParameter(key = GLUE_PROPERTY_NAME, value = "com.example.magrathea.s3api.cucumber.ep7")
@ConfigurationParameter(key = FILTER_TAGS_PROPERTY_NAME,
    value = "@REQ-CLUSTER-056 and @admin-api-contract-required")
@ConfigurationParameter(key = PLUGIN_PROPERTY_NAME,
    value = "pretty,json:target/cucumber-json/phase-ep10-admin-expiry-policy-contract.json")
public class PhaseEp10AdminExpiryPolicyContractCucumberTest {
}
