package com.example.magrathea.bootstrap;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies SB-27 sanitized operational report providers (recovery, garbage-collection, audit,
 * metrics with live JVM heap/non-heap/direct-buffer/thread telemetry, and traces) without
 * activating background maintenance tasks or leaking paths, bucket names, or secrets.
 */
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
        "admin.server.port=0",
        "storage.engine.filesystem.node-count=1",
        "storage.health.enabled=true",
        "storage.health.cron=0 0 0 1 1 *"
    }
)
@ActiveProfiles("storage-engine")
class Sb27OperationalReportsAndJvmTelemetryTest {

    private static final Path STORAGE_ROOT = createStorageRoot();

    @DynamicPropertySource
    static void storageEngineProperties(DynamicPropertyRegistry registry) {
        registry.add("storage.engine.filesystem.root", () -> STORAGE_ROOT.toString());
        try {
            Path catalogRoot = Files.createTempDirectory("magrathea-sb27-catalog-");
            registry.add("storage.engine.policies.dir",
                () -> extractCatalogDir(catalogRoot, "storage-policies",
                    List.of("minio-standard.yaml")).toString());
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

    @Autowired
    private AdminServerConfig.AdminNettyWebServer adminWebServer;

    @Autowired
    private SystemHealthMaintenanceCoordinator coordinator;

    @Test
    void operationalReportsExposeBoundedSanitizedEvidenceAndJvmTelemetryWithoutTriggeringTasks() {
        Map<String, Object> snapshot = JvmRuntimeTelemetrySnapshot.capture();
        assertThat(((Number) snapshot.get("heapUsedBytes")).longValue()).isPositive();
        assertThat(((Number) snapshot.get("heapCommittedBytes")).longValue()).isPositive();
        assertThat(((Number) snapshot.get("nonHeapUsedBytes")).longValue()).isPositive();
        assertThat(((Number) snapshot.get("liveThreadCount")).intValue()).isPositive();

        Object cyclesBefore = coordinator.status().get("cyclesCompleted");

        WebTestClient client = WebTestClient.bindToServer()
            .baseUrl("http://127.0.0.1:" + adminWebServer.getPort())
            .build();

        for (String reportType : List.of("recovery", "garbage-collection", "audit", "metrics", "traces")) {
            byte[] raw = client.get().uri("/admin/reports/" + reportType)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentType(MediaType.APPLICATION_JSON)
                .expectBody()
                .jsonPath("$.reportType").isEqualTo(reportType)
                .jsonPath("$.requestTriggered").isEqualTo(false)
                .jsonPath("$.executionOwner").isEqualTo("system-health-calendar")
                .returnResult()
                .getResponseBody();
            String body = new String(raw);
            assertThat(body).doesNotContain(STORAGE_ROOT.toString(), "secretKey", "Authorization");
        }

        client.get().uri("/admin/reports/metrics")
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.availability").isEqualTo("available")
            .jsonPath("$.jvmMemoryAndThreads.heapUsedBytes").isNumber()
            .jsonPath("$.jvmMemoryAndThreads.heapCommittedBytes").isNumber()
            .jsonPath("$.jvmMemoryAndThreads.nonHeapUsedBytes").isNumber()
            .jsonPath("$.jvmMemoryAndThreads.directBufferUsedBytes").isNumber()
            .jsonPath("$.jvmMemoryAndThreads.liveThreadCount").isNumber();

        assertThat(coordinator.status().get("cyclesCompleted")).isEqualTo(cyclesBefore);
    }

    @Test
    @SuppressWarnings("unchecked")
    void clusterProfileRegistersAllSixOperationalReportsWithLiveJvmTelemetry() {
        org.springframework.context.annotation.AnnotationConfigApplicationContext ctx =
                new org.springframework.context.annotation.AnnotationConfigApplicationContext();
        try {
            ctx.getEnvironment().setActiveProfiles("storage-engine", "cluster");
            ClusterNodeRuntime mockRuntime = org.mockito.Mockito.mock(ClusterNodeRuntime.class,
                    org.mockito.Mockito.RETURNS_DEEP_STUBS);
            org.mockito.Mockito.when(mockRuntime.antiEntropyStatus()).thenReturn(
                    new com.example.magrathea.storageengine.cluster.application.ClusterAntiEntropyTask.Status(
                            1L, 1L, 1L, 10L, 10L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L,
                            false, false, false,
                            com.example.magrathea.storageengine.cluster.application.ClusterAntiEntropyTask.FailureStage.NONE));
            org.mockito.Mockito.when(mockRuntime.ecReadStatus()).thenReturn(
                    new com.example.magrathea.storageengine.cluster.application.ClusterEcReadMetrics.Status(
                            5L, 3L, 1L, 1L, 0L, 0L, 0L));
            org.mockito.Mockito.when(mockRuntime.ecRebalanceStatus()).thenReturn(
                    new com.example.magrathea.storageengine.cluster.application.EcRebalanceMetrics.Status(
                            2L, 1L, 1L, 1L, 0L, 0L, 0L));
            ctx.registerBean(ClusterNodeRuntime.class, () -> mockRuntime);
            ctx.registerBean(SystemHealthMaintenanceCoordinator.class, () -> coordinator);
            ctx.register(ClusterOperationalReportsConfig.class);
            ctx.refresh();

            Map<String, com.example.magrathea.admin.application.port.AdminOperationalReportProvider> beans =
                    ctx.getBeansOfType(com.example.magrathea.admin.application.port.AdminOperationalReportProvider.class);
            assertThat(beans.values().stream()
                    .map(com.example.magrathea.admin.application.port.AdminOperationalReportProvider::reportType)
                    .toList())
                    .containsExactlyInAnyOrder("recovery", "garbage-collection", "scrub", "audit", "metrics", "traces");

            Map<String, Object> metricsReport = beans.values().stream()
                    .filter(p -> "metrics".equals(p.reportType()))
                    .findFirst().orElseThrow()
                    .report().block();
            assertThat(metricsReport).containsEntry("availability", "available");
            Map<String, Object> jvm = (Map<String, Object>) metricsReport.get("jvmMemoryAndThreads");
            assertThat(jvm).isNotNull();
            assertThat(((Number) jvm.get("heapUsedBytes")).longValue()).isPositive();
            assertThat(((Number) jvm.get("liveThreadCount")).intValue()).isPositive();
        } finally {
            ctx.close();
        }
    }

    private static Path createStorageRoot() {
        try {
            return Files.createTempDirectory("magrathea-sb27-root-");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Path extractCatalogDir(Path catalogRoot, String classpathDir,
                                          List<String> fileNames) {
        try {
            Path dir = catalogRoot.resolve(classpathDir);
            Files.createDirectories(dir);
            ClassLoader cl = Thread.currentThread().getContextClassLoader();
            for (String fileName : fileNames) {
                try (InputStream in = cl.getResourceAsStream(classpathDir + "/" + fileName)) {
                    if (in == null) {
                        throw new IOException("Missing resource: " + classpathDir + "/" + fileName);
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
