package com.example.magrathea.s3api.compresscrypttransform;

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
 * Cucumber context configuration for the REQ-TRANSFORM-001 WebTestClient COMPRESS+CRYPT
 * runner.
 *
 * <p>Boots the shared {@link RequirementsTestApp} on the {@code storage-engine}
 * profile so every S3 operation flows through the filesystem-backed storage-engine
 * pipeline, with both the physical COMPRESS (GZIP level 6) and CRYPT (AES-256-GCM
 * MAGCRYP1) steps wired for the {@code TRANSFORM_COMPRESS_CRYPT} storage class
 * (ADR 0095 §5).
 *
 * <p>Secured S3 mode is enabled ({@code s3.security.enabled=true}) on a real HTTP
 * server (RANDOM_PORT) so the WebTestClient runner signs every request with SigV4 and the
 * server verifies the signature before the request reaches the storage-engine pipeline,
 * matching the AWS CLI companion runner's signed validation of the shared feature.
 *
 * <p>{@code transform-compress-crypt-v1.yaml} maps {@code TRANSFORM_COMPRESS_CRYPT} to
 * enabled GZIP compression (level 6) followed by enabled AES-GCM authenticated encryption
 * with a non-secret key reference. The CRYPT key material file
 * ({@code transform-crypt-v1.keys.properties}) is extracted to a temporary directory and
 * referenced by {@code storage.engine.crypt.key-file}; the key bytes live only in this
 * runner's fixture and never enter manifests or diagnostics.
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
public class TransformCompressCryptCucumberConfig {

    @DynamicPropertySource
    static void catalogProperties(DynamicPropertyRegistry registry) {
        try {
            Path catalogRoot = Files.createTempDirectory("magrathea-transform-compress-crypt-catalog-");
            registry.add("storage.engine.policies.dir",
                () -> extractCatalogDir(catalogRoot, "storage-policies",
                    List.of("minio-standard.yaml", "pipeline-streaming.yaml", "plain-streaming.yaml",
                        "ec-4-2.yaml", "transform-compress-v1.yaml", "transform-crypt-v1.yaml",
                        "transform-compress-crypt-v1.yaml"))
                    .toString());
            registry.add("storage.engine.devices.dir",
                () -> extractCatalogDir(catalogRoot, "storage-devices",
                    List.of("local-disk-0.yaml")).toString());
            registry.add("storage.engine.disksets.dir",
                () -> extractCatalogDir(catalogRoot, "disk-sets",
                    List.of("default-diskset.yaml")).toString());
            // CRYPT key material is runner-specific glue/fixture, never shared feature text.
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
