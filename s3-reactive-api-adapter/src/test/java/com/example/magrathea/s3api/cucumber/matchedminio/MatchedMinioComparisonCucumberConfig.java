package com.example.magrathea.s3api.cucumber.matchedminio;

import io.cucumber.spring.CucumberContextConfiguration;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.ContextConfiguration;

@CucumberContextConfiguration
@ContextConfiguration(classes = MatchedMinioComparisonCucumberConfig.EmptyConfig.class)
public class MatchedMinioComparisonCucumberConfig {
    @Configuration
    static class EmptyConfig {
    }
}
