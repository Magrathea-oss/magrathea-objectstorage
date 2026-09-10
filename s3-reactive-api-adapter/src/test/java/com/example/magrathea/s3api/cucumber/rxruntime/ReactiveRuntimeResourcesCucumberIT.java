package com.example.magrathea.s3api.cucumber.rxruntime;

import org.junit.platform.suite.api.ConfigurationParameter;
import org.junit.platform.suite.api.SelectClasspathResource;
import org.junit.platform.suite.api.Suite;

/** Opt-in packaged-process runner; select explicitly with -Dtest and rx00.runtime artifact properties. */
@Suite
@SelectClasspathResource("specs/reactive-runtime-resources.feature")
@ConfigurationParameter(key = "cucumber.glue", value = "com.example.magrathea.s3api.cucumber.rxruntime")
@ConfigurationParameter(key = "cucumber.object-factory", value = "io.cucumber.core.backend.DefaultObjectFactory")
@ConfigurationParameter(key = "cucumber.plugin", value = "pretty,json:target/cucumber-json/reactive-runtime-resources.json")
public class ReactiveRuntimeResourcesCucumberIT {
}
