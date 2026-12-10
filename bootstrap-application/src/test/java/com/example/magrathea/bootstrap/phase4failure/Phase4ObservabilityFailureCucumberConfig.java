package com.example.magrathea.bootstrap.phase4failure;

import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.bootstrap.Phase4ObservabilityTestSupport;
import com.example.magrathea.bootstrap.phase4.Phase4ObservabilityCucumberConfig;
import io.cucumber.spring.CucumberContextConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(
        classes = MagratheaApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "admin.server.port=0",
                "s3.security.enabled=false",
                "storage.engine.filesystem.node-count=1",
                "storage.engine.filesystem.fault-injection.interrupt-after-chunk-temp-write=true",
                "storage.engine.filesystem.fault-injection.leave-partial-temporary-artifacts=true"
        })
@ActiveProfiles("storage-engine")
@Import(Phase4ObservabilityTestSupport.ObservabilityProbeConfig.class)
@CucumberContextConfiguration
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
public class Phase4ObservabilityFailureCucumberConfig {

    @DynamicPropertySource
    static void storageEngineProperties(DynamicPropertyRegistry registry) {
        Phase4ObservabilityTestSupport.registerStorageEngineProperties(
                registry,
                Phase4ObservabilityCucumberConfig.STORAGE_ROOT,
                "magrathea-phase4-failure-cucumber-catalog-");
    }
}
