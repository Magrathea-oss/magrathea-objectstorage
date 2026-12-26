package com.example.magrathea.s3api.paranoidtransform;

import com.example.magrathea.s3api.cucumber.requirements.RequirementsTestApp;
import io.cucumber.spring.CucumberContextConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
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
 * Cucumber context configuration for the REQ-TRANSFORM-001 WebTestClient PARANOID_MODE runner
 * (COMPRESS -> CRYPT -> ERASURE_CODING forward; EC_REASSEMBLY -> DECRYPT -> DECOMPRESS inverse).
 */
@SpringBootTest(
    classes = RequirementsTestApp.class,
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
        "admin.server.port=0",
        "storage.engine.filesystem.root=target/storage-engine-it/current",
        "storage.engine.filesystem.node-count=1",
        "s3.security.enabled=true",
        "s3.security.region=us-east-1",
        "s3.security.allowed-clock-skew-seconds=900",
        "s3.security.credentials[0].access-key=AKIAMAGRATHEATEST1",
        "s3.security.credentials[0].secret-key=test-secret-key",
        "s3.security.credentials[0].principal=tenant-a-writer",
        "s3.security.allow-rules[0].principal=tenant-a-writer",
        "s3.security.allow-rules[0].action=s3:CreateBucket",
        "s3.security.allow-rules[0].bucket=transform-round-trip",
        "s3.security.allow-rules[1].principal=tenant-a-writer",
        "s3.security.allow-rules[1].action=s3:PutObject",
        "s3.security.allow-rules[1].bucket=transform-round-trip",
        "s3.security.allow-rules[1].key-prefix=",
        "s3.security.allow-rules[2].principal=tenant-a-writer",
        "s3.security.allow-rules[2].action=s3:GetObject",
        "s3.security.allow-rules[2].bucket=transform-round-trip",
        "s3.security.allow-rules[2].key-prefix=",
        "s3.security.key-file=target/security-keys/REQ-TRANSFORM-001/master.key",
        "s3.security.audit-file=target/security-audit/REQ-TRANSFORM-001/events.tsv"
    }
)
@ActiveProfiles("storage-engine")
@CucumberContextConfiguration
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
public class TransformParanoidCucumberConfig {

    @DynamicPropertySource
    static void catalogProperties(DynamicPropertyRegistry registry) {
        try {
            Path catalogRoot = Files.createTempDirectory("magrathea-transform-paranoid-catalog-");
            registry.add("storage.engine.policies.dir",
                () -> extractCatalogDir(catalogRoot, "storage-policies",
                    List.of("minio-standard.yaml", "pipeline-streaming.yaml", "plain-streaming.yaml",
                        "ec-4-2.yaml", "transform-compress-v1.yaml", "transform-crypt-v1.yaml",
                        "transform-compress-crypt-v1.yaml", "transform-compress-ec-v1.yaml",
                        "transform-crypt-ec-v1.yaml", "paranoid-mode-v1.yaml"))
                    .toString());
            registry.add("storage.engine.devices.dir",
                () -> extractCatalogDir(catalogRoot, "storage-devices",
                    List.of("local-disk-0.yaml")).toString());
            registry.add("storage.engine.disksets.dir",
                () -> extractCatalogDir(catalogRoot, "disk-sets",
                    List.of("default-diskset.yaml")).toString());
            registry.add("storage.engine.crypt.key-file",
                () -> extractCatalogDir(catalogRoot, "storage-keys",
                    List.of("transform-crypt-v1.keys.properties"))
                    .resolve("transform-crypt-v1.keys.properties").toString());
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
