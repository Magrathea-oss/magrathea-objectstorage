package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.application.pipeline.CompressionStep;
import com.example.magrathea.storageengine.application.pipeline.DataProcessingPipeline;
import com.example.magrathea.storageengine.application.pipeline.DataProcessingPipelinePort;
import com.example.magrathea.storageengine.application.pipeline.DataProcessingStep;
import com.example.magrathea.storageengine.application.pipeline.DeduplicationStep;
import com.example.magrathea.storageengine.application.pipeline.EncryptionStep;
import com.example.magrathea.storageengine.application.pipeline.ErasureCodingStep;
import com.example.magrathea.storageengine.application.pipeline.StorePort;
import com.example.magrathea.storageengine.application.pipeline.TransformBoundaryEvidence;
import com.example.magrathea.storageengine.application.port.ChunkStorePort;
import com.example.magrathea.storageengine.application.port.ContentAddressIndex;
import com.example.magrathea.storageengine.application.port.KeyProvider;
import com.example.magrathea.storageengine.domain.pipeline.DataProcessingSpec;
import com.example.magrathea.storageengine.domain.pipeline.StepSpec;

import java.util.ArrayList;
import java.util.List;

/**
 * Builds a DataProcessingPipeline from a DataProcessingSpec and the configured step beans.
 *
 * When a {@link ContentAddressIndex} is provided, the deduplication step is created fresh
 * on each {@link #build(DataProcessingSpec)} call using the chunk size declared in
 * {@link com.example.magrathea.storageengine.domain.valueobject.DedupConfig#chunkSize()}.
 * This ensures that per-policy chunk sizes are honoured rather than using a single
 * hardcoded default.
 *
 * When no {@code ContentAddressIndex} is available (e.g. in tests or non-dedup contexts)
 * the legacy constructor accepts a pre-created {@link DeduplicationStep} that is used
 * as a fallback for any {@link com.example.magrathea.storageengine.domain.pipeline.StepSpec.Dedup}
 * encountered in the spec.
 *
 * Steps absent from the spec are not included in the pipeline.
 */
public class DataProcessingPipelineFactory implements DataProcessingPipelinePort {

    /**
     * Content address index used to construct a spec-configured {@link FixedWindowDedupStep}
     * on each {@link #build} call. {@code null} when falling back to the legacy constructor.
     */
    private final ContentAddressIndex contentAddressIndex;

    /**
     * Fallback step used when {@link #contentAddressIndex} is {@code null} or when the
     * spec contains no dedup entry (e.g. {@link NoOpDeduplicationStep} for non-dedup policies).
     */
    private final DeduplicationStep fallbackDeduplicationStep;
    private final CompressionStep compressionStep;
    private final EncryptionStep encryptionStep;
    private final ErasureCodingStep erasureCodingStep;
    private final StorePort storePort;
    private final KeyProvider keyProvider;
    private ChunkStorePort chunkValidator;

    public DataProcessingPipelineFactory withChunkValidator(ChunkStorePort validator) {
        this.chunkValidator = validator;
        return this;
    }

    /**
     * Primary constructor: creates a {@link FixedWindowDedupStep} per spec invocation,
     * using the chunk size from the spec's {@link com.example.magrathea.storageengine.domain.valueobject.DedupConfig},
     * and a fresh physical {@link AesGcmEncryptionStep} per spec for any enabled CRYPT step.
     *
     * @param contentAddressIndex the content address index; may be {@code null}, in which
     *                             case any dedup spec entry falls back to a NoOp step.
     * @param keyProvider         the CRYPT key provider used to build a fresh
     *                            {@link AesGcmEncryptionStep} for an enabled Encrypt spec entry
     */
    public DataProcessingPipelineFactory(
            ContentAddressIndex contentAddressIndex,
            CompressionStep compressionStep,
            EncryptionStep encryptionStep,
            ErasureCodingStep erasureCodingStep,
            StorePort storePort,
            KeyProvider keyProvider) {
        this.contentAddressIndex = contentAddressIndex;
        this.fallbackDeduplicationStep = new NoOpDeduplicationStep();
        this.compressionStep = compressionStep;
        this.encryptionStep = encryptionStep;
        this.erasureCodingStep = erasureCodingStep;
        this.storePort = storePort;
        this.keyProvider = keyProvider;
    }

    /**
     * Legacy constructor without a CRYPT key provider. Any Encrypt spec entry falls back to
     * the supplied {@link EncryptionStep} (e.g. {@link NoOpEncryptionStep}); retained for
     * test and backward-compatibility callers that never enable storage-policy CRYPT.
     */
    public DataProcessingPipelineFactory(
            ContentAddressIndex contentAddressIndex,
            CompressionStep compressionStep,
            EncryptionStep encryptionStep,
            ErasureCodingStep erasureCodingStep,
            StorePort storePort) {
        this(contentAddressIndex, compressionStep, encryptionStep, erasureCodingStep,
                storePort, null);
    }

    /**
     * Legacy constructor: uses the supplied pre-created {@link DeduplicationStep} for any
     * dedup spec entry, regardless of the spec's configured chunk size.
     * Retained for test and backward-compatibility usage where a {@link ContentAddressIndex}
     * is not available or not relevant (e.g. {@link NoOpDeduplicationStep} scenarios).
     */
    public DataProcessingPipelineFactory(
            DeduplicationStep deduplicationStep,
            CompressionStep compressionStep,
            EncryptionStep encryptionStep,
            ErasureCodingStep erasureCodingStep,
            StorePort storePort) {
        this.contentAddressIndex = null;
        this.fallbackDeduplicationStep = deduplicationStep;
        this.compressionStep = compressionStep;
        this.encryptionStep = encryptionStep;
        this.erasureCodingStep = erasureCodingStep;
        this.storePort = storePort;
        this.keyProvider = null;
    }

    public DataProcessingPipeline build(DataProcessingSpec spec) {
        List<DataProcessingStep> steps = new ArrayList<>();
        for (StepSpec stepSpec : spec.steps()) {
            DataProcessingStep step = switch (stepSpec) {
                case StepSpec.Dedup d -> {
                    if (contentAddressIndex != null) {
                        // Create a fresh step per spec so the configured chunk size is honoured.
                        int chunkSize = Math.toIntExact(d.config().chunkSize());
                        yield new FixedWindowDedupStep(contentAddressIndex, chunkSize, chunkValidator);
                    } else {
                        yield fallbackDeduplicationStep;
                    }
                }
                case StepSpec.Compress c -> switch (c.config().algorithm()) {
                    // Create a fresh physical compression step per spec so the configured
                    // algorithm (GZIP, ZSTD, or LZ4) and level are honoured.
                    case GZIP -> new GzipCompressionStep(c.config());
                    case ZSTD -> new ZstdCompressionStep(c.config());
                    case LZ4  -> new Lz4CompressionStep(c.config());
                };
                case StepSpec.Encrypt e -> {
                    // Create a fresh physical CRYPT step per spec so the configured algorithm and
                    // non-secret key reference are honoured (same per-spec pattern as dedup/compress).
                    // When no key provider is wired (legacy test constructors) the configured
                    // EncryptionStep fallback is used; production wiring always supplies a KeyProvider.
                    if (keyProvider != null) {
                        yield new AesGcmEncryptionStep(e.config(), keyProvider);
                    } else {
                        yield encryptionStep;
                    }
                }
                case StepSpec.EC ec            -> new FixedStripeErasureCodingStep(ec.config());
            };
            steps.add(step);
        }
        // A fresh TransformBoundaryEvidence is created per write (per execute) by the pipeline;
        // the factory wires the per-write supplier so each upload carries its own bounded
        // forward-boundary descriptor accumulator across the transform steps and the store.
        return new DataProcessingPipeline(steps, storePort, TransformBoundaryEvidence::new);
    }
}
