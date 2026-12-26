package com.example.magrathea.bootstrap;

import com.example.magrathea.bootstrap.ObjectStoreBackendStatus.Backend;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.reactive.repository.application.BucketCapacityAuditRepository;
import com.example.magrathea.objectstore.reactive.repository.application.BucketCommandRepository;
import com.example.magrathea.objectstore.reactive.repository.application.BucketQueryRepository;
import com.example.magrathea.objectstore.reactive.repository.application.MultipartUploadCommandRepository;
import com.example.magrathea.objectstore.reactive.repository.application.MultipartUploadQueryRepository;
import com.example.magrathea.objectstore.reactive.repository.application.MultipartUploadMaintenanceRepository;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectCommandRepository;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectQueryRepository;
import com.example.magrathea.objectstorage.repository.storageengine.acl.ObjectStoreToStorageEngineTranslator;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.LocalBucketCapacityAuditTask;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveBucketRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveMultipartUploadRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveS3ObjectRepository;
import com.example.magrathea.reactive.infrastructure.adapter.persistence.InMemoryReactiveBucketRepository;
import com.example.magrathea.reactive.infrastructure.adapter.persistence.InMemoryReactiveMultipartUploadRepository;
import com.example.magrathea.reactive.infrastructure.adapter.persistence.InMemoryReactiveS3ObjectRepository;
import com.example.magrathea.s3api.adapter.web.MultipartUploadAccessFence;
import com.example.magrathea.s3api.maintenance.LocalMultipartOrphanCleanupTask;
import com.example.magrathea.s3api.maintenance.LocalMultipartUploadCleanupTask;
import com.example.magrathea.s3api.security.FileS3SecurityAuditIntegrityTask;
import com.example.magrathea.s3api.security.FileS3SecurityAuditSink;
import com.example.magrathea.s3api.security.S3SecurityAuditSink;
import com.example.magrathea.storageengine.application.observability.StorageTraceRetentionSource;
import com.example.magrathea.storageengine.application.port.ConfiguredBucketCapacityAuditSource;
import com.example.magrathea.storageengine.application.port.DiskSetCatalog;
import com.example.magrathea.storageengine.application.port.StorageDeviceCatalog;
import com.example.magrathea.storageengine.application.port.StoragePolicyCatalog;
import com.example.magrathea.storageengine.application.service.ReactiveStorageOrchestrator;
import com.example.magrathea.storageengine.domain.valueobject.StorageClassId;
import com.example.magrathea.storageengine.domain.valueobject.StorageDeviceId;
import io.micrometer.core.instrument.MeterRegistry;
import io.opentelemetry.api.trace.Tracer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.core.env.Environment;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import reactor.core.publisher.Flux;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(properties = {
    "admin.server.port=0",
    "storage.engine.filesystem.root=${java.io.tmpdir}/magrathea-objectstorage/bootstrap-storage-engine-test",
    "storage.engine.filesystem.node-count=1",
    "s3.security.enabled=true",
    "s3.security.key-file=${java.io.tmpdir}/magrathea-objectstorage/bootstrap-storage-engine-test/security/master.key",
    "s3.security.audit-file=${java.io.tmpdir}/magrathea-objectstorage/bootstrap-storage-engine-test/runtime/security-audit.tsv"
})
@ActiveProfiles("storage-engine")
class StorageEngineBackendContextTest {

    /**
     * Provision YAML catalog directories from classpath resources.
     * {@code YamlStoragePolicyCatalog} only handles {@code file:} protocol URLs when
     * scanning classpath directories; it skips {@code jar:} URLs that appear when
     * module resources are packaged as JARs. Pointing the catalogs at an extracted
     * filesystem copy avoids the issue.
     */
    @DynamicPropertySource
    static void catalogProperties(DynamicPropertyRegistry registry) {
        try {
            Path catalogRoot = Files.createTempDirectory("magrathea-backend-catalog-");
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

    private static Path extractCatalogDir(Path catalogRoot, String classpathDir, List<String> fileNames) {
        try {
            Path dir = catalogRoot.resolve(classpathDir);
            Files.createDirectories(dir);
            ClassLoader cl = Thread.currentThread().getContextClassLoader();
            for (String fileName : fileNames) {
                String resourcePath = classpathDir + "/" + fileName;
                try (InputStream in = cl.getResourceAsStream(resourcePath)) {
                    if (in == null) throw new IOException("Classpath resource not found: " + resourcePath);
                    Files.write(dir.resolve(fileName), in.readAllBytes());
                }
            }
            return dir;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Autowired
    private ApplicationContext context;

    @Autowired
    private Environment environment;

    @Autowired
    private ObjectStoreBackendStatus backendStatus;

    @Autowired
    private StoragePolicyCatalog policyCatalog;

    @Autowired
    private StorageDeviceCatalog deviceCatalog;

    @Autowired
    private DiskSetCatalog diskSetCatalog;

    @Autowired
    private S3ObjectCommandRepository objectCommandRepository;

    @Autowired
    private S3ObjectQueryRepository objectQueryRepository;

    @Test
    void storageEngineContextActivatesOnlyStorageEngineRepositories() {
        assertThat(environment.getActiveProfiles()).contains("storage-engine").doesNotContain("single-node");
        assertThat(backendStatus.backend()).isEqualTo(Backend.STORAGE_ENGINE);

        assertSingleBean(S3ObjectCommandRepository.class, StorageEngineReactiveS3ObjectRepository.class);
        assertSingleBean(S3ObjectQueryRepository.class, StorageEngineReactiveS3ObjectRepository.class);
        assertSingleBean(BucketCapacityAuditRepository.class,
            StorageEngineReactiveS3ObjectRepository.class);
        assertSingleBean(BucketCommandRepository.class, StorageEngineReactiveBucketRepository.class);
        assertSingleBean(BucketQueryRepository.class, StorageEngineReactiveBucketRepository.class);
        assertSingleBean(MultipartUploadCommandRepository.class, StorageEngineReactiveMultipartUploadRepository.class);
        assertSingleBean(MultipartUploadQueryRepository.class, StorageEngineReactiveMultipartUploadRepository.class);
        assertSingleBean(MultipartUploadMaintenanceRepository.class,
            StorageEngineReactiveMultipartUploadRepository.class);
        assertThat(context.getBeansOfType(MultipartUploadAccessFence.class)).hasSize(1);
        assertThat(context.getBeansOfType(LocalMultipartUploadCleanupTask.class)).hasSize(1);
        assertThat(context.getBeansOfType(LocalMultipartOrphanCleanupTask.class)).hasSize(1);
        assertThat(context.getBeansOfType(LocalBucketCapacityAuditTask.class)).hasSize(1);
        assertThat(context.getBeansOfType(FileS3SecurityAuditIntegrityTask.class)).hasSize(1);
        assertThat(context.getBean(S3SecurityAuditSink.class))
            .isInstanceOf(FileS3SecurityAuditSink.class);
        assertThat(context.getBeansOfType(SystemHealthTask.class).values())
            .extracting(SystemHealthTask::id)
            .contains("local-expired-multipart-cleanup",
                "local-orphan-multipart-cleanup",
                "local-referenced-capacity-audit",
                ConfiguredEmptyBucketCapacityAuditSystemTask.TASK_ID,
                AuditIntegritySystemTask.TASK_ID,
                MetricsRegistryHealthSystemTask.TASK_ID,
                TraceRetentionHealthSystemTask.TASK_ID);
        assertThat(context.getBeansOfType(MeterRegistry.class)).hasSize(1);
        assertThat(context.getBeansOfType(ConfiguredBucketCapacityAuditSource.class))
            .hasSize(1);
        assertThat(context.getBeansOfType(Tracer.class)).hasSize(1);
        assertThat(context.getBean("openTelemetryStorageEventListener"))
            .isInstanceOf(StorageTraceRetentionSource.class);

        assertNoBeans(InMemoryReactiveS3ObjectRepository.class);
        assertNoBeans(InMemoryReactiveBucketRepository.class);
        assertNoBeans(InMemoryReactiveMultipartUploadRepository.class);

        assertThat(context.getBeansOfType(ObjectStoreToStorageEngineTranslator.class)).hasSize(1);
        assertThat(context.getBeansOfType(ReactiveStorageOrchestrator.class)).hasSize(1);
    }

    @Test
    void storageEngineContextLoadsClasspathYamlCatalogDefaults() {
        var policy = policyCatalog.findById("minio-standard").block();
        assertThat(policy).isNotNull();
        assertThat(policy.id()).isEqualTo(StorageClassId.STANDARD);
        assertThat(policy.dedup()).isEmpty();
        assertThat(policy.compression()).isEmpty();
        assertThat(policy.encryption()).isEmpty();
        assertThat(policy.replication().factor()).isEqualTo(1);
        assertThat(policy.erasureCoding()).isPresent();
        assertThat(policy.erasureCoding().get().dataBlocks()).isEqualTo(4);
        assertThat(policy.erasureCoding().get().parityBlocks()).isEqualTo(2);

        assertThat(policyCatalog.findBy(StorageClassId.STANDARD).block()).isNotNull();

        var device = deviceCatalog.findById(StorageDeviceId.of("local-disk-0")).block();
        assertThat(device).isNotNull();
        assertThat(device.storagePath()).isEqualTo("/data/local/disk-0");

        var diskSet = diskSetCatalog.findById("default-diskset").block();
        assertThat(diskSet).isNotNull();
        assertThat(diskSet.devices())
            .extracting(StorageDeviceId::value)
            .containsExactly("local-disk-0");
    }

    @Test
    void storageEngineRepositorySmokeWritesAndReadsContentThroughSelectedBackend() {
        ObjectKey key = ObjectKey.of("storage-engine-smoke-bucket", "hello.txt");
        Flux<DataBuffer> content = Flux.just(
            new DefaultDataBufferFactory().wrap("hello-storage-engine".getBytes(StandardCharsets.UTF_8)));

        var pendingObject = S3Object.createPending(key, "STANDARD", Map.of(), null);
        assertThat(objectCommandRepository.saveWithContent(pendingObject, content, "STANDARD").block()).isNotNull();
        assertThat(objectQueryRepository.findByBucketAndKey(key).block())
            .extracting(foundObject -> foundObject.key())
            .isEqualTo(key);

        String readContent = objectQueryRepository.getContent(key)
            .map(buffer -> {
                try {
                    return buffer.toString(StandardCharsets.UTF_8);
                } finally {
                    DataBufferUtils.release(buffer);
                }
            })
            .collectList()
            .map(parts -> String.join("", parts))
            .block();
        assertThat(readContent).isEqualTo("hello-storage-engine");
    }

    private <T> void assertSingleBean(Class<T> portType, Class<?> implementationType) {
        Map<String, T> beans = context.getBeansOfType(portType);
        assertThat(beans).hasSize(1);
        assertThat(beans.values().iterator().next()).isInstanceOf(implementationType);
    }

    private void assertNoBeans(Class<?> beanType) {
        assertThat(((ListableBeanFactory) context).getBeansOfType(beanType)).isEmpty();
    }
}
