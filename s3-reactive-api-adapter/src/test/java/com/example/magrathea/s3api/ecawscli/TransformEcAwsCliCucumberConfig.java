package com.example.magrathea.s3api.ecawscli;

import com.example.magrathea.s3api.cucumber.requirements.RequirementsTestApp;
import io.cucumber.spring.CucumberContextConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * Cucumber context configuration for the REQ-TRANSFORM-001 AWS CLI ERASURE_CODING runner.
 *
 * <p>Starts a real HTTP server using {@link RequirementsTestApp} on a random port so that
 * {@code aws s3api} commands issued in the step definitions can target a live S3-compatible
 * endpoint, with the {@code storage-engine} profile active so every S3 operation flows through
 * the filesystem-backed storage engine pipeline and the physical ERASURE_CODING step
 * (fixed 4+2 one-MiB shard set, ADR 0095 §5 / REQ-PIPELINE-017).
 *
 * <p>The policy catalog extracts {@code transform-ec-4-2-v1.yaml} (mapping {@code EC_4_2} to
 * enabled 4 data + 2 parity erasure coding with compression and encryption disabled). No key
 * material is required for the standalone EC example; the committed EC geometry is non-secret.
 */
@SpringBootTest(
    classes = RequirementsTestApp.class,
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
        "admin.server.port=0",
        "storage.engine.filesystem.root=target/storage-engine-it/current",
        "storage.engine.filesystem.node-count=1"
    }
)
@ActiveProfiles("storage-engine")
@CucumberContextConfiguration
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
public class TransformEcAwsCliCucumberConfig {

    @LocalServerPort
    private int port;

    @DynamicPropertySource
    static void catalogProperties(DynamicPropertyRegistry registry) {
        try {
            Path catalogRoot = Files.createTempDirectory("magrathea-transform-ec-awscli-catalog-");
            registry.add("storage.engine.policies.dir",
                () -> extractCatalogDir(catalogRoot, "storage-policies",
                    List.of("minio-standard.yaml", "pipeline-streaming.yaml", "plain-streaming.yaml",
                        "transform-compress-v1.yaml", "transform-crypt-v1.yaml",
                        "transform-ec-4-2-v1.yaml"))
                    .toString());
            registry.add("storage.engine.devices.dir",
                () -> extractCatalogDir(catalogRoot, "storage-devices",
                    List.of("local-disk-0.yaml")).toString());
            registry.add("storage.engine.disksets.dir",
                () -> extractCatalogDir(catalogRoot, "disk-sets",
                    List.of("default-diskset.yaml")).toString());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Path extractCatalogDir(Path catalogRoot, String classpathDir, List<String> fileNames) {
        try {
            Path dir = catalogRoot.resolve(classpathDir);
            Files.createDirectories(dir);
            ClassLoader cl = Thread.currentThread().getContextClassLoader();
            for (String fileName : fileNames) {
                String resourcePath = classpathDir + "/" + fileName;
                try (InputStream in = cl.getResourceAsStream(resourcePath)) {
                    if (in == null) {
                        throw new IOException("Classpath resource not found: " + resourcePath);
                    }
                    Files.write(dir.resolve(fileName), in.readAllBytes());
                }
            }
            return dir;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
