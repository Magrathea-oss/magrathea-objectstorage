package com.example.magrathea.s3api.cucumber.pipelineecparam;

import com.example.magrathea.storageengine.application.pipeline.BoundedEcReconstructionPort;
import com.example.magrathea.storageengine.infrastructure.pipeline.BoundedEcReconstructionAdapter;
import io.cucumber.spring.CucumberContextConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.ContextConfiguration;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/** Production-adapter context for bounded parameterized local EC. */
@CucumberContextConfiguration
@ContextConfiguration(classes = ReqPipeline018ParameterizedEcConfig.TestConfiguration.class)
public class ReqPipeline018ParameterizedEcConfig {
    @Configuration
    static class TestConfiguration {
        @Bean(destroyMethod = "dispose")
        Scheduler reqPipeline018Scheduler() {
            return Schedulers.newBoundedElastic(1, 16, "req-pipeline-018");
        }

        @Bean
        BoundedEcReconstructionPort boundedEcReconstructionPort(
                Scheduler reqPipeline018Scheduler) {
            return new BoundedEcReconstructionAdapter(reqPipeline018Scheduler);
        }
    }
}
