package com.example.magrathea.bootstrap.phase4;

import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.bootstrap.Phase4ObservabilityTestSupport;
import io.cucumber.spring.CucumberContextConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.nio.file.Files;
import java.nio.file.Path;

@SpringBootTest(
        classes = MagratheaApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "admin.server.port=0",
                "s3.security.enabled=false",
                "storage.engine.filesystem.node-count=1"
        })
@ActiveProfiles("storage-engine")
@Import(Phase4ObservabilityTestSupport.ObservabilityProbeConfig.class)
@CucumberContextConfiguration
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
public class Phase4ObservabilityCucumberConfig {

    public static final String STORAGE_ROOT_RELATIVE =
            "target/storage-engine-it/phase4-observability-cucumber";
    public static final Path STORAGE_ROOT = repositoryRoot().resolve(STORAGE_ROOT_RELATIVE).normalize();

    @DynamicPropertySource
    static void storageEngineProperties(DynamicPropertyRegistry registry) {
        Phase4ObservabilityTestSupport.registerStorageEngineProperties(
                registry, STORAGE_ROOT, "magrathea-phase4-cucumber-catalog-");
    }

    private static Path repositoryRoot() {
        Path current = Path.of("").toAbsolutePath().normalize();
        while (current != null) {
            if (Files.isRegularFile(current.resolve("s3-reactive-api-adapter/pom.xml"))) {
                return current;
            }
            current = current.getParent();
        }
        throw new IllegalStateException("Repository root not found from " + Path.of("").toAbsolutePath());
    }
}
