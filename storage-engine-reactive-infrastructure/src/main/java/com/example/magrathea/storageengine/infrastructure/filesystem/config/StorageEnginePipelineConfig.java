package com.example.magrathea.storageengine.infrastructure.filesystem.config;

import com.example.magrathea.storageengine.application.pipeline.CompressionDecoderPort;
import com.example.magrathea.storageengine.application.pipeline.CompressionStep;
import com.example.magrathea.storageengine.application.pipeline.BoundedEcReconstructionPort;
import com.example.magrathea.storageengine.application.pipeline.EncryptionDecoderPort;
import com.example.magrathea.storageengine.application.pipeline.EncryptionStep;
import com.example.magrathea.storageengine.application.pipeline.ErasureCodingStep;
import com.example.magrathea.storageengine.application.pipeline.StorePort;
import com.example.magrathea.storageengine.application.port.ContentAddressIndex;
import com.example.magrathea.storageengine.application.port.KeyProvider;
import com.example.magrathea.storageengine.domain.valueobject.CompressionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.CompressionConfig;
import com.example.magrathea.storageengine.domain.valueobject.NodeId;
import com.example.magrathea.storageengine.infrastructure.filesystem.AesGcmKeyProvider;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemStorageCluster;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemWriteFaultInjector;
import com.example.magrathea.storageengine.infrastructure.pipeline.AesGcmEncryptionDecoder;
import com.example.magrathea.storageengine.infrastructure.pipeline.BoundedEcReconstructionAdapter;
import com.example.magrathea.storageengine.infrastructure.pipeline.CompositeCompressionDecoder;
import com.example.magrathea.storageengine.infrastructure.pipeline.DataProcessingPipelineFactory;
import com.example.magrathea.storageengine.infrastructure.pipeline.DataProcessingSpecBuilder;
import com.example.magrathea.storageengine.infrastructure.pipeline.FileSystemStorePort;
import com.example.magrathea.storageengine.infrastructure.pipeline.GzipCompressionDecoder;
import com.example.magrathea.storageengine.infrastructure.pipeline.GzipCompressionStep;
import com.example.magrathea.storageengine.infrastructure.pipeline.NoOpEncryptionStep;
import com.example.magrathea.storageengine.infrastructure.pipeline.NoOpErasureCodingStep;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ExecutorService;

/**
 * Spring configuration for the DataProcessingPipeline infrastructure.
 * Compression is now a physical framed GZIP step: {@link GzipCompressionStep} encodes the
 * forward COMPRESS path and {@link GzipCompressionDecoder} decodes the DECOMPRESS read path
 * (uint32 big-endian length prefix + RFC-1952 GZIP members, never pass-through). Encryption
 * remains a pass-through NoOp implementation in this phase; deduplication and policy-derived
 * fixed-stripe erasure coding are physical steps.
 *
 * <p>There is intentionally NO singleton {@code DeduplicationStep} bean declared here.
 * Deduplication chunk size is a per-policy value carried by
 * {@link com.example.magrathea.storageengine.domain.valueobject.DedupConfig#chunkSize()}.
 * {@link DataProcessingPipelineFactory#build(com.example.magrathea.storageengine.domain.pipeline.DataProcessingSpec)}
 * creates a fresh {@link com.example.magrathea.storageengine.infrastructure.pipeline.FixedWindowDedupStep}
 * for every pipeline build, using the spec-level chunk size, so the singleton-bean approach
 * would silently hardcode a single chunk size across all policies.
 * When {@link com.example.magrathea.storageengine.application.port.ContentAddressIndex} is absent
 * (e.g. non-storage-engine profiles or tests without a real cluster), the factory falls back to
 * {@link com.example.magrathea.storageengine.infrastructure.pipeline.NoOpDeduplicationStep} automatically.
 *
 * TODO: Replace remaining NoOp transforms with real Zstd and AES-GCM implementations.
 * TODO (criticality 3): PartUnit storage is not yet implemented.
 * TODO (criticality 4): Cross-cutting cleanup on mid-pipeline failure not yet implemented.
 */
@Configuration
public class StorageEnginePipelineConfig {

    @Bean
    public CompressionStep compressionStep() {
        // Default physical GZIP step used as a fallback for legacy factory callers. The active
        // DataProcessingPipelineFactory creates a fresh {@link GzipCompressionStep} per spec from
        // the policy's CompressionConfig, so per-policy algorithm and level are honoured.
        return new GzipCompressionStep(CompressionConfig.of(CompressionAlgorithm.GZIP, 6));
    }

    @Bean
    public CompressionDecoderPort compressionDecoderPort() {
        return new CompositeCompressionDecoder();
    }

    /**
     * CRYPT key provider (ADR 0095 §5): reads non-secret key id/generations and their AES-256
     * key material from {@code storage.engine.crypt.key-file} (runner-specific fixture, never
     * in the shared feature). Retains every configured generation as decrypt-capable.
     */
    @Bean
    public KeyProvider cryptKeyProvider(
            @Value("${storage.engine.crypt.key-file:}") String keyFile) {
        if (keyFile == null || keyFile.isBlank()) {
            return new AesGcmKeyProvider(Map.of());
        }
        return new AesGcmKeyProvider(Path.of(keyFile));
    }

    @Bean
    public EncryptionDecoderPort encryptionDecoderPort(KeyProvider cryptKeyProvider) {
        return new AesGcmEncryptionDecoder(cryptKeyProvider);
    }

    /**
     * Bounded EC_REASSEMBLY scheduler (REQ-TRANSFORM-001 / REQ-PIPELINE-017): CPU-heavy
     * GF(256) reconstruction runs on this bounded scheduler, never on a Reactor caller thread.
     */
    @Bean(destroyMethod = "dispose")
    public Scheduler storageEcReconstructionScheduler() {
        return Schedulers.newBoundedElastic(
                1, 16, "storage-ec-reconstruction");
    }

    /**
     * Bounded local EC reconstruction adapter used to invert a committed ERASURE_CODING
     * boundary on the read path (EC_REASSEMBLY), driven by the committed manifest descriptor.
     */
    @Bean
    public BoundedEcReconstructionPort boundedEcReconstructionPort(
            Scheduler storageEcReconstructionScheduler) {
        return new BoundedEcReconstructionAdapter(storageEcReconstructionScheduler);
    }

    @Bean
    public EncryptionStep encryptionStep() {
        // NoOp fallback retained for legacy factory callers; the active factory creates a
        // fresh physical {@link AesGcmEncryptionStep} per enabled CRYPT spec entry.
        return new NoOpEncryptionStep();
    }

    @Bean
    public ErasureCodingStep erasureCodingStep() {
        return new NoOpErasureCodingStep();
    }

    @Bean
    public StorePort storePort(
            @Value("${storage.engine.filesystem.root:target/storage-engine}") String root,
            ObjectProvider<FileSystemStorageCluster> clusterProvider,
            @Qualifier("storageEngineAsyncFileExecutor")
            ObjectProvider<ExecutorService> asyncFileExecutors) {
        Path nodeRoot = Path.of(root).resolve("nodes/node-001");
        Path wholeObjectsDir = nodeRoot.resolve("whole-objects");
        Path chunksDir = nodeRoot.resolve("chunks");
        // Reuse the cluster's fault injector (if a cluster bean is available) so that
        // filesystem-reliability tests that enable fault injection see the same behaviour
        // in the new streaming pipeline path as in the old ChunkStorePort path.
        FileSystemStorageCluster cluster = clusterProvider.getIfAvailable();
        FileSystemWriteFaultInjector injector = cluster != null
                ? cluster.faultInjector()
                : FileSystemWriteFaultInjector.disabled();
        ExecutorService asyncFileExecutor = asyncFileExecutors.getIfAvailable();
        return asyncFileExecutor == null
                ? new FileSystemStorePort(
                    wholeObjectsDir, chunksDir, injector, NodeId.of("node-001"))
                : new FileSystemStorePort(
                    wholeObjectsDir, chunksDir, injector, NodeId.of("node-001"),
                    asyncFileExecutor);
    }

    @Bean
    public DataProcessingSpecBuilder dataProcessingSpecBuilder() {
        return new DataProcessingSpecBuilder();
    }

    @Bean
    public DataProcessingPipelineFactory dataProcessingPipelineFactory(
            ObjectProvider<ContentAddressIndex> contentAddressIndexProvider,
            CompressionStep compress,
            EncryptionStep encrypt,
            ErasureCodingStep ec,
            StorePort store,
            KeyProvider cryptKeyProvider) {
        // Pass ContentAddressIndex so build() can create FixedWindowDedupStep with
        // the chunk size from the spec (DedupConfig.chunkSize()) rather than a hardcoded default.
        // Pass the CRYPT key provider so an enabled Encrypt spec entry becomes a fresh
        // physical {@link AesGcmEncryptionStep}.
        ContentAddressIndex index = contentAddressIndexProvider.getIfAvailable();
        return new DataProcessingPipelineFactory(index, compress, encrypt, ec, store, cryptKeyProvider);
    }
}
