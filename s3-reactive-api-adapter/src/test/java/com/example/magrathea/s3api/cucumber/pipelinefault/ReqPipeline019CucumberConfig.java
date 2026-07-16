package com.example.magrathea.s3api.cucumber.pipelinefault;

import io.cucumber.spring.CucumberContextConfiguration;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.ContextConfiguration;

@CucumberContextConfiguration
@ContextConfiguration(classes = ReqPipeline019CucumberConfig.EmptyConfiguration.class)
public class ReqPipeline019CucumberConfig {
    @Configuration static class EmptyConfiguration { }
}
