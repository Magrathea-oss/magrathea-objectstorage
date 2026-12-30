package com.example.magrathea.storageengine.application.service;

import com.example.magrathea.storageengine.application.port.ChunkStorePort;
import com.example.magrathea.storageengine.application.port.ContentAddressIndex;
import com.example.magrathea.storageengine.application.port.DedupArtifactPinRegistry;
import com.example.magrathea.storageengine.application.port.DedupTransformWindowDescriptor;
import com.example.magrathea.storageengine.application.port.DedupTransformedWindowRecipe;
import com.example.magrathea.storageengine.application.port.KeyProvider;
import com.example.magrathea.storageengine.application.port.ObjectManifestRepository;
import com.example.magrathea.storageengine.application.port.PolicyIdentity;
import com.example.magrathea.storageengine.application.port.StoragePolicyCatalog;
import com.example.magrathea.storageengine.application.port.StoredObjectRepository;
import com.example.magrathea.storageengine.application.exception.UnsupportedTransformCompositionException;
import com.example.magrathea.storageengine.application.pipeline.CompressionDecoderPort;
import com.example.magrathea.storageengine.application.pipeline.DataProcessingPipeline;
import com.example.magrathea.storageengine.application.pipeline.DataProcessingPipelinePort;
import com.example.magrathea.storageengine.application.pipeline.TransformBoundaryEvidence;
import com.example.magrathea.storageengine.application.port.FramedCompressionDescriptor;
import com.example.magrathea.storageengine.application.pipeline.StorageCleanupHandle;
import com.example.magrathea.storageengine.application.pipeline.StorageContext;
import com.example.magrathea.storageengine.application.pipeline.StorageEvent;
import com.example.magrathea.storageengine.application.pipeline.StorageEventMeasurements;
import com.example.magrathea.storageengine.application.pipeline.StorageEventPublisher;
import com.example.magrathea.storageengine.application.pipeline.StorageOperation;
import com.example.magrathea.storageengine.application.pipeline.ReadPipelineObserver;
import com.example.magrathea.storageengine.application.pipeline.StoragePipelineExecutor;
import com.example.magrathea.storageengine.application.pipeline.StorageStage;
import com.example.magrathea.storageengine.application.pipeline.StorageTrace;
import com.example.magrathea.storageengine.application.pipeline.StorageUnit;
import com.example.magrathea.storageengine.domain.aggregate.StoredObject;
import com.example.magrathea.storageengine.domain.service.CompleteUploadService;
import com.example.magrathea.storageengine.domain.service.EffectivePolicyResolver;
import com.example.magrathea.storageengine.domain.service.PersistencePlanner;
import com.example.magrathea.storageengine.domain.service.VirtualDeviceResolver;
import com.example.magrathea.storageengine.domain.valueobject.AlterationResult;
import com.example.magrathea.storageengine.domain.valueobject.ChecksumCalculationResult;
import com.example.magrathea.storageengine.domain.valueobject.ChecksumVerificationResult;
import com.example.magrathea.storageengine.domain.valueobject.ChunkId;
import com.example.magrathea.storageengine.domain.valueobject.ChunkPersistenceTrace;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactKind;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactReferenceDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.CompleteUploadCommand;
import com.example.magrathea.storageengine.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.ContentHash;
import com.example.magrathea.storageengine.domain.pipeline.DataProcessingSpec;
import com.example.magrathea.storageengine.application.pipeline.BoundedEcReconstructionPort;
import com.example.magrathea.storageengine.domain.pipeline.StepSpec;
import com.example.magrathea.storageengine.domain.valueobject.DedupConfig;
import com.example.magrathea.storageengine.domain.valueobject.EcShardLayout;
import com.example.magrathea.storageengine.domain.valueobject.EffectiveStoragePolicy;
import com.example.magrathea.storageengine.domain.valueobject.StoragePolicy;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionConfig;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionMode;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionPolicy;
import com.example.magrathea.storageengine.domain.valueobject.Fingerprint;
import com.example.magrathea.storageengine.domain.valueobject.FingerprintAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import com.example.magrathea.storageengine.domain.valueobject.ObjectId;
import com.example.magrathea.storageengine.domain.valueobject.ObjectManifest;
import com.example.magrathea.storageengine.domain.valueobject.PersistencePlan;
import com.example.magrathea.storageengine.domain.valueobject.PolicyDecision;
import com.example.magrathea.storageengine.domain.valueobject.PolicyDecisionReason;
import com.example.magrathea.storageengine.domain.valueobject.PolicyDecisionStatus;
import com.example.magrathea.storageengine.domain.valueobject.StepChecksumDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.StepExecutionRecord;
import com.example.magrathea.storageengine.domain.valueobject.StepExecutionStatus;
import com.example.magrathea.storageengine.domain.valueobject.StepConfig;
import com.example.magrathea.storageengine.domain.valueobject.StepPlan;
import com.example.magrathea.storageengine.domain.valueobject.StepId;
import com.example.magrathea.storageengine.domain.valueobject.StepOutcome;
import com.example.magrathea.storageengine.domain.valueobject.UploadCompletionTrace;
import com.example.magrathea.storageengine.domain.valueobject.VersionId;
import com.example.magrathea.storageengine.domain.valueobject.VirtualDevice;
import com.example.magrathea.storageengine.domain.valueobject.StorageUnitInfo;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

/**
 * Reactive application service orchestrating the full object storage pipeline.
 * <p>
 * All uploads are routed through the DataProcessingPipeline which handles both
 * dedup-enabled and non-dedup policies via configured DataProcessingStep implementations.
 * <p>
 * Pipeline steps per chunk (executed by DataProcessingPipeline):
 * 1. DEDUP — fingerprint + content-address lookup (when enabled)
 * 2. COMPRESS — compress data (when enabled)
 * 3. CRYPT — encrypt data (when enabled)
 * 4. ERASURE_CODING — erasure encode data (when enabled)
 * 5. REPLICATION — replicate data across nodes (when enabled)
 * 6. STORE — persist data to storage nodes (always)
 */
public class ReactiveStorageOrchestrator {

    private static final System.Logger LOGGER =
            System.getLogger(ReactiveStorageOrchestrator.class.getName());
    private static final DataBufferFactory DEFAULT_READ_BUFFER_FACTORY =
            new DefaultDataBufferFactory();

    private final CompleteUploadService completeUploadService;
    private final StoragePolicyCatalog storagePolicyCatalog;
    private final EffectivePolicyResolver effectivePolicyResolver;
    private final VirtualDeviceResolver virtualDeviceResolver;
    private final PersistencePlanner persistencePlanner;
    private final ContentAddressIndex contentAddressIndex;
    private final ChunkStorePort chunkStorePort;
    private final ObjectManifestRepository objectManifestRepository;
    private final StorageEventPublisher storageEventPublisher;
    private final StoragePipelineExecutor pipelineExecutor;
    private final ReadPipelineObserver readPipelineObserver;
    /** Required pipeline port for the DataProcessingPipeline. */
    private final DataProcessingPipelinePort dataPipelinePort;

    /** Required inverse DECOMPRESS port used to invert a committed COMPRESS boundary on reads. */
    private final CompressionDecoderPort compressionDecoderPort;

    /** Required inverse DECRYPT port used to invert a committed CRYPT boundary on reads. */
    private final com.example.magrathea.storageengine.application.pipeline.EncryptionDecoderPort encryptionDecoderPort;

    /** Required bounded EC_REASSEMBLY port used to invert a committed ERASURE_CODING boundary on reads. */
    private final BoundedEcReconstructionPort ecReconstructionPort;

    private final DedupArtifactPinRegistry dedupPinRegistry = DedupArtifactPinRegistry.shared();
    private KeyProvider cryptKeyProvider;

    private final int defaultChunkSizeBytes;

    /**
     * Legacy constructor without a compression decoder (source compatibility for focused
     * fixtures that never commit a physical COMPRESS boundary). Reads that encounter a
     * committed COMPRESS descriptor with a null decoder fail loudly as a wiring error.
     */
    public ReactiveStorageOrchestrator(
            CompleteUploadService completeUploadService,
            StoragePolicyCatalog storagePolicyCatalog,
            EffectivePolicyResolver effectivePolicyResolver,
            VirtualDeviceResolver virtualDeviceResolver,
            PersistencePlanner persistencePlanner,
            ContentAddressIndex contentAddressIndex,
            ChunkStorePort chunkStorePort,
            StoredObjectRepository storedObjectRepository,
            ObjectManifestRepository objectManifestRepository,
            int defaultChunkSizeBytes,
            StorageEventPublisher eventPublisher,
            DataProcessingPipelinePort dataPipelinePort) {
        this(completeUploadService, storagePolicyCatalog, effectivePolicyResolver, virtualDeviceResolver,
                persistencePlanner, contentAddressIndex, chunkStorePort, storedObjectRepository,
                objectManifestRepository, defaultChunkSizeBytes, eventPublisher, dataPipelinePort,
                null, null, null, ReadPipelineObserver.NO_OP);
    }

    /** Legacy constructor with a read observer but no compression decoder. */
    public ReactiveStorageOrchestrator(
            CompleteUploadService completeUploadService,
            StoragePolicyCatalog storagePolicyCatalog,
            EffectivePolicyResolver effectivePolicyResolver,
            VirtualDeviceResolver virtualDeviceResolver,
            PersistencePlanner persistencePlanner,
            ContentAddressIndex contentAddressIndex,
            ChunkStorePort chunkStorePort,
            StoredObjectRepository storedObjectRepository,
            ObjectManifestRepository objectManifestRepository,
            int defaultChunkSizeBytes,
            StorageEventPublisher eventPublisher,
            DataProcessingPipelinePort dataPipelinePort,
            ReadPipelineObserver readPipelineObserver) {
        this(completeUploadService, storagePolicyCatalog, effectivePolicyResolver, virtualDeviceResolver,
                persistencePlanner, contentAddressIndex, chunkStorePort, storedObjectRepository,
                objectManifestRepository, defaultChunkSizeBytes, eventPublisher, dataPipelinePort,
                null, null, null, readPipelineObserver);
    }

    public ReactiveStorageOrchestrator(
            CompleteUploadService completeUploadService,
            StoragePolicyCatalog storagePolicyCatalog,
            EffectivePolicyResolver effectivePolicyResolver,
            VirtualDeviceResolver virtualDeviceResolver,
            PersistencePlanner persistencePlanner,
            ContentAddressIndex contentAddressIndex,
            ChunkStorePort chunkStorePort,
            StoredObjectRepository storedObjectRepository,
            ObjectManifestRepository objectManifestRepository,
            int defaultChunkSizeBytes,
            StorageEventPublisher eventPublisher,
            DataProcessingPipelinePort dataPipelinePort,
            CompressionDecoderPort compressionDecoderPort,
            com.example.magrathea.storageengine.application.pipeline.EncryptionDecoderPort encryptionDecoderPort,
            BoundedEcReconstructionPort ecReconstructionPort,
            ReadPipelineObserver readPipelineObserver) {
        this.completeUploadService = completeUploadService;
        this.storagePolicyCatalog = storagePolicyCatalog;
        this.effectivePolicyResolver = effectivePolicyResolver;
        this.virtualDeviceResolver = virtualDeviceResolver;
        this.persistencePlanner = persistencePlanner;
        this.contentAddressIndex = contentAddressIndex;
        this.chunkStorePort = chunkStorePort;
        // Retain the constructor parameter for source compatibility while manifests and the
        // outer latest-reference repository replace its unused per-version projection. Legacy
        // focused fixtures may pass null because the port is deliberately no longer consumed.
        this.objectManifestRepository = objectManifestRepository;
        this.storageEventPublisher = eventPublisher;
        this.defaultChunkSizeBytes = defaultChunkSizeBytes;
        this.dataPipelinePort = dataPipelinePort;
        this.compressionDecoderPort = compressionDecoderPort;
        this.encryptionDecoderPort = encryptionDecoderPort;
        this.ecReconstructionPort = ecReconstructionPort;
        this.readPipelineObserver = readPipelineObserver;
        this.pipelineExecutor = new StoragePipelineExecutor(eventPublisher);
    }

    public ReactiveStorageOrchestrator withCryptKeyProvider(KeyProvider provider) {
        this.cryptKeyProvider = provider;
        return this;
    }

    private boolean hasPhysicalTransformDecoders() {
        return compressionDecoderPort != null
                || encryptionDecoderPort != null
                || ecReconstructionPort != null;
    }

    /**
     * Stores an object by completing the upload, resolving policy, planning persistence,
     * chunking the data, running the per-chunk persistence pipeline, building the manifest,
     * and publishing the aggregate through explicit reactive stages.
     *
     * @param command the complete upload command
     * @param data    the raw object data as a flux of DataBuffers
     * @return the stored StoredObject
     */
    public Mono<StoredObject> store(CompleteUploadCommand command, Flux<DataBuffer> data) {
        return Mono.defer(() -> {
            DedupArtifactPinRegistry.WritePinScope pinScope = dedupPinRegistry.openWriteScope();
            return pipelineExecutor.execute(StorageContext.write(command, data), writePipelineStages())
                    .map(context -> context.storedObject()
                            .orElseThrow(() -> new IllegalStateException(
                                    "Write pipeline completed without a stored object")))
                    .contextWrite(ctx -> ctx.put(
                            DedupArtifactPinRegistry.WRITE_SCOPE_CONTEXT_KEY, pinScope))
                    .doFinally(signal -> pinScope.close());
        });
    }

    /**
     * Checks whether an upload command resolves to a pure {@code PLAIN} storage policy (no dedup,
     * compression, encryption, or erasure coding) eligible for single-file inline packing, and
     * returns its effective {@link com.example.magrathea.storageengine.domain.valueobject.DurabilityProfile}.
     */
    public Mono<Optional<com.example.magrathea.storageengine.domain.valueobject.DurabilityProfile>>
            inlineEligibleDurabilityProfile(CompleteUploadCommand command) {
        return validateWrite(StorageContext.write(command, Flux.empty()))
            .flatMap(this::resolveWritePolicy)
            .map(context -> {
                PersistencePlan plan = context.plan().orElseThrow();
                if (stepIsExecuted(plan, StepId.DEDUP)
                        || stepIsExecuted(plan, StepId.COMPRESS)
                        || stepIsExecuted(plan, StepId.CRYPT)
                        || stepIsExecuted(plan, StepId.ERASURE_CODING)) {
                    return Optional.<com.example.magrathea.storageengine.domain.valueobject.DurabilityProfile>empty();
                }
                return Optional.of(plan.effectivePolicy().durabilityProfile());
            });
    }

    /**
     * Zero-copy multipart manifest stitching fast-path.
     *
     * <p>When the effective storage policy contains no active transform step (no dedup,
     * compression, encryption, or erasure coding — e.g. {@code PLAIN}) and the uploaded parts
     * are already durably persisted with verified SHA-256 digests, links each part into the
     * typed {@link StorageArtifactKind#MULTIPART_PART} chunk namespace in {@code O(parts)}
     * metadata operations without reading or rewriting payload bytes. Returns
     * {@link Optional#empty()} whenever any transform step is active so the caller falls back
     * to streaming the concatenated parts through {@link #store}.</p>
     */
    public Mono<Optional<StoredObject>> tryStitchMultipartParts(
            CompleteUploadCommand command,
            List< com.example.magrathea.storageengine.application.pipeline.StorePort.PrepersistedPart> parts) {
        if (parts == null || parts.isEmpty()) {
            return Mono.just(Optional.empty());
        }
        return validateWrite(StorageContext.write(command, Flux.empty()))
            .flatMap(this::resolveWritePolicy)
            .flatMap(context -> {
                PersistencePlan plan = context.plan().orElseThrow();
                if (stepIsExecuted(plan, StepId.DEDUP)
                        || stepIsExecuted(plan, StepId.COMPRESS)
                        || stepIsExecuted(plan, StepId.CRYPT)
                        || stepIsExecuted(plan, StepId.ERASURE_CODING)) {
                    return Mono.just(Optional.<StoredObject>empty());
                }
                DataProcessingPipeline pipeline = dataPipelinePort.build(
                    buildDataProcessingSpec(plan.effectivePolicy()));
                long totalSize = command.context().contentDescriptor().objectSize();
                StorageUnitInfo info = StorageUnitInfo.of(
                    command.context(), totalSize, plan.deviceHash(),
                    plan.effectivePolicy().durabilityProfile());
                return Mono.usingWhen(
                    Mono.fromSupplier(PersistedTraceState::new),
                    state -> Flux.fromIterable(parts)
                        .concatMap(part -> pipeline.linkPrepersistedPart(info, part), 1)
                        .collectList()
                        .flatMap(linkedOptionals -> {
                            if (linkedOptionals.stream().anyMatch(Optional::isEmpty)) {
                                List<StorageTrace> linkedSoFar = linkedOptionals.stream()
                                    .flatMap(Optional::stream)
                                    .toList();
                                return cleanupPersistedStorageTraces(context, linkedSoFar)
                                    .thenReturn(Optional.<StoredObject>empty());
                            }
                            List<StorageTrace> linkedTraces = linkedOptionals.stream()
                                .map(Optional::orElseThrow)
                                .toList();
                            state.traces().addAll(linkedTraces);
                            List<PersistedArtifactTrace> persistedArtifacts = linkedTraces.stream()
                                .map(trace -> toPersistedArtifactTrace(trace, plan))
                                .toList();
                            List<ChunkPersistenceTrace> chunkTraces = persistedArtifacts.stream()
                                .map(PersistedArtifactTrace::persistenceTrace)
                                .toList();
                            List<StorageArtifactReferenceDescriptor> descriptors =
                                buildDescriptors(context, persistedArtifacts, totalSize);
                            StorageContext withChunks = context
                                .withChunkTraces(chunkTraces)
                                .withChunkDescriptors(descriptors)
                                .withStageDecision("chunk-persistence",
                                    "zero-copy-multipart-stitched-parts=" + chunkTraces.size());
                            return persistManifest(withChunks)
                                .flatMap(this::persistObjectIndex)
                                .map(StorageContext::storedObject);
                        }),
                    ignored -> Mono.empty(),
                    (state, error) -> cleanupPersistedStorageTraces(context, state.traces()),
                    state -> cleanupPersistedStorageTraces(context, state.traces()));
            });
    }

    /**
     * Reads the content for a persisted manifest by assembling a staged read pipeline and
     * streaming referenced chunks in manifest order.
     */
    public Flux<byte[]> read(ManifestId manifestId) {
        return prepareRead(manifestId).flatMapMany(Function.identity());
    }

    /**
     * Loads and verifies one committed manifest plan before returning its deferred response
     * stream. The returned Flux reuses prepared artifact handles and does not repeat manifest
     * or artifact-metadata lookup when response-body demand begins.
     */
    public Mono<Flux<byte[]>> prepareRead(ManifestId manifestId) {
        return pipelineExecutor.execute(StorageContext.read(manifestId), readPipelineStages())
                .map(context -> context.responseContent()
                        .orElseThrow(() -> new IllegalStateException(
                                "Read pipeline completed without response content"))
                        .map(ReactiveStorageOrchestrator::copyAndRelease));
    }

    /**
     * Prepares response-native buffers and preserves their ownership through the staged read
     * pipeline. Filesystem implementations can fill these buffers directly under demand.
     */
    public Mono<Flux<DataBuffer>> prepareReadBuffers(
            ManifestId manifestId, DataBufferFactory responseBufferFactory) {
        return prepareReadBuffers(StorageContext.read(manifestId), responseBufferFactory);
    }

    /** Prepares a read pipeline with the S3 identity known by the repository adapter. */
    public Mono<Flux<DataBuffer>> prepareReadBuffers(
            ManifestId manifestId,
            String bucketName,
            String objectKey,
            DataBufferFactory responseBufferFactory) {
        return prepareReadBuffers(
                StorageContext.read(manifestId, bucketName, objectKey), responseBufferFactory);
    }

    private Mono<Flux<DataBuffer>> prepareReadBuffers(
            StorageContext readContext, DataBufferFactory responseBufferFactory) {
        java.util.Objects.requireNonNull(
                responseBufferFactory, "responseBufferFactory must not be null");
        return pipelineExecutor.execute(readContext, readPipelineStages(responseBufferFactory))
            .map(context -> context.responseContent()
                .orElseThrow(() -> new IllegalStateException(
                    "Read pipeline completed without response content")));
    }

    /** Streams response-native buffers for one manifest. */
    public Flux<DataBuffer> readBuffers(
            ManifestId manifestId, DataBufferFactory responseBufferFactory) {
        return prepareReadBuffers(manifestId, responseBufferFactory)
            .flatMapMany(Function.identity());
    }

    /** Streams response-native buffers while retaining the known S3 bucket/key identity. */
    public Flux<DataBuffer> readBuffers(
            ManifestId manifestId,
            String bucketName,
            String objectKey,
            DataBufferFactory responseBufferFactory) {
        return prepareReadBuffers(manifestId, bucketName, objectKey, responseBufferFactory)
            .flatMapMany(Function.identity());
    }

    /**
     * Prepares a stripe/window-targeted byte-range read {@code [startInclusive, endInclusive]}
     * across Schema-4 windowed transforms ({@code PARANOID_MODE} Post-Quantum {@code DEDUP +
     * COMPRESS + ML-KEM/ML-DSA CRYPT + EC}), multi-stripe Reed-Solomon {@code ERASURE_CODING},
     * and multi-chunk / stitched-multipart objects, reading from disk only the windows, stripes,
     * or shards that intersect the requested byte range.
     *
     * <p>Returns {@link Optional#empty()} when the committed object uses a single monolithic
     * non-windowed stream transform so the caller can fall back to full-stream prefix slicing.</p>
     */
    public Mono<Optional<Flux<DataBuffer>>> prepareTargetedRangeReadBuffers(
            ManifestId manifestId,
            String bucketName,
            String objectKey,
            long startInclusive,
            long endInclusive,
            DataBufferFactory responseBufferFactory) {
        java.util.Objects.requireNonNull(manifestId, "manifestId must not be null");
        java.util.Objects.requireNonNull(
            responseBufferFactory, "responseBufferFactory must not be null");
        if (startInclusive < 0 || endInclusive < startInclusive) {
            return Mono.error(new IllegalArgumentException(
                "Invalid byte range [" + startInclusive + ", " + endInclusive + "]"));
        }
        long wantedLength = endInclusive - startInclusive + 1L;
        StorageContext readContext = StorageContext.read(manifestId, bucketName, objectKey);
        return objectManifestRepository.findCommittedSnapshot(manifestId)
            .map(snapshot -> {
                if (hasPhysicalTransformDecoders() || !snapshot.dedupWindows().isEmpty()) {
                    ManifestTransformPlanValidator.validateSnapshot(snapshot, null);
                }
                ObjectManifest manifest = snapshot.manifest();
                StorageContext planned = readContext
                    .withManifest(manifest)
                    .withChunkDescriptors(manifest.chunks())
                    .withCompressionDescriptor(snapshot.compressionDescriptor())
                    .withEncryptionDescriptor(snapshot.encryptionDescriptor())
                    .withDedupWindows(snapshot.dedupWindows(), List.of());

                // 1. Schema-4 Windowed Transforms (PARANOID_MODE PQC, DEDUP+COMPRESS/CRYPT/EC):
                //    Decode and verify ONLY the windows intersecting [startInclusive, endInclusive].
                if (!snapshot.dedupWindows().isEmpty()) {
                    List<DedupTransformWindowDescriptor> intersecting = new ArrayList<>();
                    long cursor = 0L;
                    long firstWindowStart = -1L;
                    for (DedupTransformWindowDescriptor win : snapshot.dedupWindows()) {
                        long winLen = win.logicalLength();
                        if (winLen <= 0L) {
                            continue;
                        }
                        long winStart = cursor;
                        long winEnd = cursor + winLen - 1L;
                        cursor += winLen;
                        if (winEnd >= startInclusive && winStart <= endInclusive) {
                            if (firstWindowStart < 0L) {
                                firstWindowStart = winStart;
                            }
                            intersecting.add(win);
                        } else if (winStart > endInclusive) {
                            break;
                        }
                    }
                    if (intersecting.isEmpty()) {
                        return Optional.of(Flux.<DataBuffer>empty());
                    }
                    long relativeOffset = startInclusive - firstWindowStart;
                    List<StorageArtifactReferenceDescriptor> allArtifacts = manifest.chunks();
                    Flux<DataBuffer> windowFlux = Flux.fromIterable(intersecting)
                        .concatMap(window -> Flux.defer(() -> {
                            List<StorageArtifactReferenceDescriptor> windowArtifacts =
                                allArtifacts.subList(
                                    window.artifactStartOrdinal(),
                                    window.artifactStartOrdinal() + window.artifactCount());
                            Flux<DataBuffer> ws = isEcManifest(windowArtifacts)
                                ? buildEcStripeStream(planned, windowArtifacts, responseBufferFactory)
                                : buildOrdinaryArtifactStream(
                                    planned, windowArtifacts, responseBufferFactory);
                            if (window.encryptionDescriptor().isPresent()) {
                                if (encryptionDecoderPort == null) {
                                    return Flux.error(new IllegalStateException(
                                        "Committed windowed CRYPT descriptor requires an encryption decoder"));
                                }
                                ws = encryptionDecoderPort.decode(
                                    ws, window.encryptionDescriptor().get());
                            }
                            if (window.compressionDescriptor().isPresent()) {
                                if (compressionDecoderPort == null) {
                                    return Flux.error(new IllegalStateException(
                                        "Committed windowed COMPRESS descriptor requires a compression decoder"));
                                }
                                FramedCompressionDescriptor comp = window.compressionDescriptor().get();
                                ws = compressionDecoderPort.decode(
                                    ws, comp.algorithm(), comp.decodedLength(),
                                    comp.maxExpansionBytes(), comp.frameDecodedLimit());
                            }
                            return verifyReassembledWindowStream(window, ws);
                        }), 1);
                    return Optional.of(sliceBufferRange(windowFlux, relativeOffset, wantedLength));
                }

                // 2. Non-windowed outer COMPRESS or CRYPT: fall back to full stream + prefix cancellation
                if (snapshot.compressionDescriptor().isPresent()
                        || snapshot.encryptionDescriptor().isPresent()) {
                    return Optional.<Flux<DataBuffer>>empty();
                }

                // 3. Multi-Stripe Reed-Solomon ERASURE_CODING (e.g. STANDARD 4+2):
                //    Read ONLY intersecting stripes, and on healthy stripes read ONLY intersecting
                //    data shards (falling back to full k-survivor reconstruction if a shard fails).
                List<StorageArtifactReferenceDescriptor> descriptors = manifest.chunks();
                if (isEcManifest(descriptors)) {
                    Map<Long, List<StorageArtifactReferenceDescriptor>> byStripe = new LinkedHashMap<>();
                    for (StorageArtifactReferenceDescriptor artifact : descriptors) {
                        EcShardLayout layout = artifact.ecShardLayout().orElseThrow(() ->
                            new IllegalStateException("EC read requires explicit layout"));
                        byStripe.computeIfAbsent(layout.stripeIndex(), ignored -> new ArrayList<>())
                            .add(artifact);
                    }
                    List<Long> orderedStripes = byStripe.keySet().stream().sorted().toList();
                    record StripeSliceSpec(
                        long stripeIndex,
                        List<StorageArtifactReferenceDescriptor> artifacts,
                        long sliceOffsetInStripe,
                        long sliceLengthInStripe) {}
                    List<StripeSliceSpec> targets = new ArrayList<>();
                    long cursor = 0L;
                    for (Long stripeIdx : orderedStripes) {
                        List<StorageArtifactReferenceDescriptor> stripeArts = byStripe.get(stripeIdx);
                        long stripeLen = stripeArts.get(0).ecShardLayout().orElseThrow()
                            .stripeLogicalLength();
                        if (stripeLen <= 0L) {
                            continue;
                        }
                        long stripeStart = cursor;
                        long stripeEnd = cursor + stripeLen - 1L;
                        cursor += stripeLen;
                        if (stripeEnd >= startInclusive && stripeStart <= endInclusive) {
                            long localStart = Math.max(0L, startInclusive - stripeStart);
                            long localEnd = Math.min(stripeLen - 1L, endInclusive - stripeStart);
                            targets.add(new StripeSliceSpec(
                                stripeIdx, stripeArts, localStart, localEnd - localStart + 1L));
                        } else if (stripeStart > endInclusive) {
                            break;
                        }
                    }
                    if (targets.isEmpty()) {
                        return Optional.of(Flux.<DataBuffer>empty());
                    }
                    Flux<DataBuffer> ecSliceFlux = Flux.fromIterable(targets)
                        .concatMap(spec -> readTargetedEcStripeSlice(
                            planned,
                            spec.stripeIndex(),
                            spec.artifacts(),
                            spec.sliceOffsetInStripe(),
                            spec.sliceLengthInStripe(),
                            responseBufferFactory), 1);
                    return Optional.of(ecSliceFlux);
                }

                // 4. Multi-Chunk / Stitched-Multipart PLAIN or DEDUP-only:
                //    Open and stream ONLY the intersecting chunks/parts.
                List<StorageArtifactReferenceDescriptor> intersectingArtifacts = new ArrayList<>();
                long cursor = 0L;
                long firstArtStart = -1L;
                for (StorageArtifactReferenceDescriptor art : descriptors) {
                    if (art.artifactKind() == StorageArtifactKind.EC_PARITY_SHARD) {
                        continue;
                    }
                    long artLen = art.originalSize();
                    if (artLen <= 0L) {
                        continue;
                    }
                    long artStart = cursor;
                    long artEnd = cursor + artLen - 1L;
                    cursor += artLen;
                    if (artEnd >= startInclusive && artStart <= endInclusive) {
                        if (firstArtStart < 0L) {
                            firstArtStart = artStart;
                        }
                        intersectingArtifacts.add(art);
                    } else if (artStart > endInclusive) {
                        break;
                    }
                }
                if (intersectingArtifacts.isEmpty()) {
                    return Optional.of(Flux.<DataBuffer>empty());
                }
                long relativeOffset = startInclusive - firstArtStart;
                Flux<DataBuffer> artStream = buildOrdinaryArtifactStream(
                    planned, intersectingArtifacts, responseBufferFactory);
                return Optional.of(sliceBufferRange(artStream, relativeOffset, wantedLength));
            });
    }

    private Mono<DataBuffer> readTargetedEcStripeSlice(
            StorageContext context,
            long stripeIndex,
            List<StorageArtifactReferenceDescriptor> stripeArtifacts,
            long sliceOffsetInStripe,
            long sliceLengthInStripe,
            DataBufferFactory responseBufferFactory) {
        int shardSize = Math.toIntExact(EcShardLayout.SHARD_SIZE_BYTES);
        long sliceEndInStripe = sliceOffsetInStripe + sliceLengthInStripe - 1L;
        int firstShardIdx = Math.toIntExact(sliceOffsetInStripe / shardSize);
        int lastShardIdx = Math.toIntExact(sliceEndInStripe / shardSize);

        Map<Integer, StorageArtifactReferenceDescriptor> dataShardByIdx = new LinkedHashMap<>();
        for (StorageArtifactReferenceDescriptor art : stripeArtifacts) {
            EcShardLayout layout = art.ecShardLayout().orElseThrow();
            if (!layout.parity()) {
                dataShardByIdx.put(layout.shardIndex(), art);
            }
        }
        List<StorageArtifactReferenceDescriptor> neededShards = new ArrayList<>();
        boolean allPresent = true;
        for (int s = firstShardIdx; s <= lastShardIdx; s++) {
            StorageArtifactReferenceDescriptor desc = dataShardByIdx.get(s);
            if (desc == null || desc.storedSize() != EcShardLayout.SHARD_SIZE_BYTES) {
                allPresent = false;
                break;
            }
            neededShards.add(desc);
        }
        if (!allPresent) {
            return reconstructStripe(context, stripeIndex, stripeArtifacts)
                .map(verified -> responseBufferFactory.wrap(Arrays.copyOfRange(
                    verified.logicalBytes(),
                    Math.toIntExact(sliceOffsetInStripe),
                    Math.toIntExact(sliceOffsetInStripe + sliceLengthInStripe))));
        }

        return Flux.fromIterable(neededShards)
            .concatMap(art -> chunkStorePort.read(art)
                .map(bytes -> Map.entry(art.ecShardLayout().orElseThrow().shardIndex(), bytes)), 1)
            .collectList()
            .map(readShards -> {
                byte[] out = new byte[Math.toIntExact(sliceLengthInStripe)];
                int written = 0;
                for (Map.Entry<Integer, byte[]> entry : readShards) {
                    int sIdx = entry.getKey();
                    byte[] shardBytes = entry.getValue();
                    long shardLogicalStart = (long) sIdx * shardSize;
                    int copyFrom = Math.toIntExact(Math.max(0L, sliceOffsetInStripe - shardLogicalStart));
                    int copyToExclusive = Math.toIntExact(
                        Math.min((long) shardSize, sliceEndInStripe - shardLogicalStart + 1L));
                    int copyLen = copyToExclusive - copyFrom;
                    if (copyLen > 0) {
                        System.arraycopy(shardBytes, copyFrom, out, written, copyLen);
                        written += copyLen;
                    }
                }
                return responseBufferFactory.wrap(out);
            })
            .onErrorResume(degradedReadFailure ->
                // Healthy single-shard shortcut hit missing/corrupt shard: fall back to full
                // k-survivor Reed-Solomon reconstruction so degraded durability still holds!
                reconstructStripe(context, stripeIndex, stripeArtifacts)
                    .map(verified -> responseBufferFactory.wrap(Arrays.copyOfRange(
                        verified.logicalBytes(),
                        Math.toIntExact(sliceOffsetInStripe),
                        Math.toIntExact(sliceOffsetInStripe + sliceLengthInStripe)))));
    }

    private static Flux<DataBuffer> sliceBufferRange(
            Flux<DataBuffer> source, long skipBytes, long takeBytes) {
        if (takeBytes <= 0L) {
            return source.take(0).doOnNext(DataBufferUtils::release);
        }
        return Flux.defer(() -> {
            java.util.concurrent.atomic.AtomicLong position =
                new java.util.concurrent.atomic.AtomicLong(0L);
            long endExclusive = skipBytes + takeBytes;
            return source
                .<DataBuffer>handle((buf, sink) -> {
                    int readable = buf.readableByteCount();
                    long chunkStart = position.getAndAdd(readable);
                    long chunkEndExclusive = chunkStart + readable;
                    if (chunkEndExclusive <= skipBytes || chunkStart >= endExclusive) {
                        DataBufferUtils.release(buf);
                        return;
                    }
                    int from = Math.toIntExact(Math.max(0L, skipBytes - chunkStart));
                    int to = Math.toIntExact(Math.min((long) readable, endExclusive - chunkStart));
                    int sliceLen = to - from;
                    if (sliceLen == readable) {
                        sink.next(buf);
                    } else {
                        DataBuffer slice = buf.retainedSlice(buf.readPosition() + from, sliceLen);
                        DataBufferUtils.release(buf);
                        sink.next(slice);
                    }
                })
                .takeUntil(ignored -> position.get() >= endExclusive)
                .doOnDiscard(DataBuffer.class, DataBufferUtils::release);
        });
    }

    /**
     * Verifies a committed manifest and every referenced chunk before an HTTP adapter
     * commits a response. This bounded preflight supports the REQ-FS-003 and REQ-FS-004
     * XML error contract without recording a second staged read operation.
     */
    public Mono<Void> validateReadable(ManifestId manifestId, String bucket, String objectKey) {
        String correlationId = UUID.randomUUID().toString();
        Instant startedAt = Instant.now();
        return objectManifestRepository.findCommittedSnapshot(manifestId)
                .doOnNext(snapshot -> {
                    if (hasPhysicalTransformDecoders() || !snapshot.dedupWindows().isEmpty()) {
                        ManifestTransformPlanValidator.validateSnapshot(snapshot, null);
                    }
                })
                .flatMapMany(snapshot -> Flux.fromIterable(snapshot.manifest().artifacts()))
                .concatMap(chunkStorePort::validateMetadata, 1)
                .then()
                .onErrorResume(error -> storageEventPublisher.publish(new StorageEvent.StageFailed(
                                StorageOperation.READ,
                                correlationId,
                                "chunk-reading",
                                Optional.of(bucket),
                                Optional.of(objectKey),
                                Optional.of(manifestId.value().toString()),
                                Instant.now(),
                                Duration.between(startedAt, Instant.now()),
                                error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage(),
                                StorageEventMeasurements.failure()))
                        .then(Mono.error(error)));
    }

    List<StorageStage> writePipelineStages() {
        return List.of(
                stage("validation", StorageOperation.WRITE, this::validateWrite),
                stage("policy-resolution", StorageOperation.WRITE, this::resolveWritePolicy),
                stage("chunking", StorageOperation.WRITE, this::prepareWriteChunks),
                stage("dedup-lookup", StorageOperation.WRITE, this::prepareDedupLookup),
                stage("chunk-persistence", StorageOperation.WRITE, this::persistChunks),
                stage("manifest-persistence", StorageOperation.WRITE, this::persistManifest),
                stage("object-index-persistence", StorageOperation.WRITE, this::persistObjectIndex));
    }

    List<StorageStage> readPipelineStages() {
        return readPipelineStages(DEFAULT_READ_BUFFER_FACTORY);
    }

    private List<StorageStage> readPipelineStages(DataBufferFactory responseBufferFactory) {
        return List.of(
                stage("validation", StorageOperation.READ, this::validateRead),
                stage("policy-resolution", StorageOperation.READ, this::resolveReadPolicy),
                stage("read-planning", StorageOperation.READ, this::planRead),
                stage("chunk-reading", StorageOperation.READ,
                    context -> prepareChunkReading(context, responseBufferFactory)),
                stage("response-streaming", StorageOperation.READ, this::prepareResponseStreaming));
    }

    private StorageStage stage(
            String name,
            StorageOperation operation,
            Function<StorageContext, Mono<StorageContext>> action) {
        return new NamedStorageStage(name, operation, action);
    }

    private Mono<StorageContext> validateWrite(StorageContext context) {
        return Mono.fromCallable(() -> context
                .withUploadTrace(completeUploadService.complete(context.command().orElseThrow()))
                .withStageDecision("validation", "complete-upload-accepted"));
    }

    private static final Set<String> AWS_STANDARD_FALLBACK_STORAGE_CLASSES = Set.of(
            "GLACIER", "DEEP_ARCHIVE", "GLACIER_IR", "STANDARD_IA",
            "ONEZONE_IA", "REDUCED_REDUNDANCY", "INTELLIGENT_TIERING", "EXPRESS_ONEZONE");

    private Mono<StorageContext> resolveWritePolicy(StorageContext context) {
        CompleteUploadCommand command = context.command().orElseThrow();
        var requestedClassId = command.context().storageClassId();
        var fallbackStandardId = com.example.magrathea.storageengine.domain.valueobject.StorageClassId.of("STANDARD");
        Mono<StoragePolicy> policyMono = storagePolicyCatalog.findBy(requestedClassId)
                .switchIfEmpty(Mono.defer(() -> AWS_STANDARD_FALLBACK_STORAGE_CLASSES.contains(requestedClassId.value())
                        ? storagePolicyCatalog.findBy(fallbackStandardId)
                            .map(std -> StoragePolicy.of(
                                requestedClassId, std.dedup(), std.compression(),
                                std.encryption(), std.erasureCoding(), std.replication(),
                                std.durabilityProfile()))
                        : Mono.empty()));
        Mono<PolicyIdentity> identityMono = storagePolicyCatalog.findIdentityBy(requestedClassId)
                .switchIfEmpty(Mono.defer(() -> AWS_STANDARD_FALLBACK_STORAGE_CLASSES.contains(requestedClassId.value())
                        ? storagePolicyCatalog.findIdentityBy(fallbackStandardId)
                        : Mono.empty()));
        // Resolve both the effective policy and the declared catalog identity (policyId + version)
        // so the committed manifest can record the applied policy identity/version (REQ-TRANSFORM-001),
        // not only the storage-class id and a derived configuration fingerprint.
        return policyMono
                .zipWith(identityMono)
                .map(tuple -> {
                    StoragePolicy policy = tuple.getT1();
                    PolicyIdentity identity = tuple.getT2();
                    // ADR 0095 §5 / RQR-S2-002: a write that applies S3 SSE (SSE_S3/SSE_KMS/SSE_C)
                    // together with a storage-policy CRYPT-enabled class (AES_GCM authenticated
                    // encryption carrying a key reference) is unsupported until an explicit external
                    // requirement defines the semantics. Reject at the storage-class boundary rather
                    // than silently composing double encryption or substituting SSE for CRYPT.
                    EncryptionMode requestMode = command.context().encryptionRequest().mode();
                    boolean policyCrypt = policy.encryption().isPresent()
                            && policy.encryption().get().algorithm().isStoragePolicyCrypt()
                            && policy.encryption().get().defaultKeyReference().isPresent();
                    if (policyCrypt && requestMode != EncryptionMode.NONE) {
                        throw new UnsupportedTransformCompositionException(
                                "S3 SSE request (mode=" + requestMode
                                    + ") combined with storage-policy CRYPT ("
                                    + policy.encryption().get().algorithm() + ") is unsupported");
                    }
                    var effectivePolicy = effectivePolicyResolver.resolve(policy, command.context());
                    VirtualDevice device = virtualDeviceResolver.resolve(effectivePolicy, command.context().bucket());
                    PersistencePlan plan = persistencePlanner.createPlan(effectivePolicy, device);
                    boolean dedupEnabled = plan.steps().get(0).expectedStatus() == StepExecutionStatus.EXECUTED;
                    long chunkSize = dedupEnabled
                            ? plan.effectivePolicy().dedup().map(DedupConfig::chunkSize).orElse((long) defaultChunkSizeBytes)
                            : defaultChunkSizeBytes;
                    return context.withPolicyDecision(effectivePolicy, device, plan, Math.toIntExact(chunkSize))
                            .withPolicyIdentity(identity)
                            .withStageDecision("policy-resolution", "chunk-size-bytes=" + chunkSize);
                });
    }

    private Mono<StorageContext> prepareWriteChunks(StorageContext context) {
        PersistencePlan plan = context.plan().orElseThrow();
        CompleteUploadCommand command = context.command().orElseThrow();
        String decision;
        if (command.uploadMode() == com.example.magrathea.storageengine.domain.valueobject.UploadMode.MULTIPART) {
            decision = "multipart-part-segmentation";
        } else if (stepIsExecuted(plan, StepId.DEDUP)) {
            decision = "dedup-window-segmentation";
        } else if (stepIsExecuted(plan, StepId.ERASURE_CODING)) {
            decision = "ec-stripe-segmentation";
        } else {
            decision = "whole-object-pass-through";
        }
        return Mono.just(context
                .withStageDecision("chunking", decision)
                .addCleanupHandle(StorageCleanupHandle.named("chunking", Mono.empty())));
    }

    private static boolean stepIsExecuted(PersistencePlan plan, StepId stepId) {
        return plan.steps().stream()
                .anyMatch(step -> step.stepId() == stepId
                        && step.expectedStatus() == StepExecutionStatus.EXECUTED);
    }

    private static boolean storagePolicyCryptIsExecuted(PersistencePlan plan) {
        return plan.steps().stream()
                .anyMatch(step -> step.stepId() == StepId.CRYPT
                        && step.expectedStatus() == StepExecutionStatus.EXECUTED
                        && step.config()
                                .filter(StepConfig.CryptStepConfig.class::isInstance)
                                .map(StepConfig.CryptStepConfig.class::cast)
                                .map(c -> c.config().algorithm().isStoragePolicyCrypt())
                                .orElse(true));
    }

    private Mono<StorageContext> prepareDedupLookup(StorageContext context) {
        return Mono.just(context.withStageDecision(
                "dedup-lookup",
                "per-chunk lookup is evaluated lazily during chunk-persistence to preserve streaming demand"));
    }

    private Mono<StorageContext> persistChunks(StorageContext context) {
        PersistencePlan plan = context.plan().orElseThrow();
        if (isWindowedDedupTransformPlan(plan)) {
            return persistWindowedTransformChunks(context, plan);
        }
        // All uploads go through DataProcessingPipeline (both dedup-only and non-dedup).
        return persistChunksViaPipeline(context, plan);
    }

    private static boolean isWindowedDedupTransformPlan(PersistencePlan plan) {
        return stepIsExecuted(plan, StepId.DEDUP)
                && (stepIsExecuted(plan, StepId.COMPRESS)
                        || stepIsExecuted(plan, StepId.CRYPT)
                        || stepIsExecuted(plan, StepId.ERASURE_CODING));
    }

    /**
     * Windowed transform composition ({@code PARANOID_MODE} v2 / {@code REQ-TRANSFORM-008}):
     * segments the upload stream into bounded {@code dedup.chunkSize} windows, computes each
     * window's plaintext SHA-256 fingerprint, looks up reusable transformed artifacts under an
     * exact workflow compatibility key, pins reused or newly written artifacts in
     * {@link DedupArtifactPinRegistry} against concurrent GC, and executes the remaining
     * {@code COMPRESS -> CRYPT -> ERASURE_CODING} sub-pipeline only on cache misses.
     */
    private Mono<StorageContext> persistWindowedTransformChunks(
            StorageContext context, PersistencePlan plan) {
        EffectiveStoragePolicy effectivePolicy = plan.effectivePolicy();
        int windowSize = Math.toIntExact(effectivePolicy.dedup()
                .map(DedupConfig::chunkSize)
                .orElse((long) defaultChunkSizeBytes));
        String workflowKey = buildWorkflowCompatibilityKey(context, plan);
        DataProcessingSpec windowSubSpec = buildWindowTransformSubSpec(effectivePolicy);
        DataProcessingPipeline windowPipeline = dataPipelinePort.build(windowSubSpec);
        CompleteUploadCommand command = context.command().orElseThrow();

        return Mono.deferContextual(ctxView -> {
            DedupArtifactPinRegistry.WritePinScope pinScope = ctxView.getOrDefault(
                    DedupArtifactPinRegistry.WRITE_SCOPE_CONTEXT_KEY, null);
            return Mono.usingWhen(
                    Mono.fromSupplier(PersistedTraceState::new),
                    state -> {
                        Map<Fingerprint, DedupTransformedWindowRecipe> inFlightRecipes =
                                new LinkedHashMap<>();
                        List<DedupTransformedWindowRecipe> newRecipes = new ArrayList<>();
                        List<ChunkPersistenceTrace> allChunkTraces = new ArrayList<>();
                        List<StorageArtifactReferenceDescriptor> allDescriptors = new ArrayList<>();
                        List<DedupTransformWindowDescriptor> windowDescriptors = new ArrayList<>();

                        return splitStreamIntoBoundedWindows(
                                        context.uploadData().orElseThrow(), windowSize)
                                .index()
                                .concatMap(indexed -> {
                                    int windowOrdinal = Math.toIntExact(indexed.getT1());
                                    byte[] windowBytes = indexed.getT2();
                                    Fingerprint plainFp = Fingerprint.of(
                                            FingerprintAlgorithm.SHA256, sha256Hex(windowBytes));

                                    DedupTransformedWindowRecipe inFlightHit =
                                            inFlightRecipes.get(plainFp);
                                    if (inFlightHit != null) {
                                        recordReusedWindow(
                                                windowOrdinal,
                                                inFlightHit,
                                                plan,
                                                allChunkTraces,
                                                allDescriptors,
                                                windowDescriptors);
                                        return Mono.just(Boolean.TRUE);
                                    }

                                    return contentAddressIndex.findTransformedWindow(
                                                    workflowKey, plainFp)
                                            .flatMap(optRecipe -> {
                                                if (optRecipe.isPresent()) {
                                                    DedupTransformedWindowRecipe committedRecipe =
                                                            optRecipe.get();
                                                    List<UUID> ids = committedRecipe.artifacts()
                                                            .stream()
                                                            .map(a -> a.chunkId().value())
                                                            .toList();
                                                    DedupArtifactPinRegistry.PinHandle handle =
                                                            pinScope != null ? pinScope.pin(ids) : null;
                                                    return validateAllArtifactsExist(
                                                                    committedRecipe.artifacts())
                                                            .then(Mono.fromCallable(() -> {
                                                                inFlightRecipes.put(
                                                                        plainFp, committedRecipe);
                                                                recordReusedWindow(
                                                                        windowOrdinal,
                                                                        committedRecipe,
                                                                        plan,
                                                                        allChunkTraces,
                                                                        allDescriptors,
                                                                        windowDescriptors);
                                                                return Boolean.TRUE;
                                                            }))
                                                            .onErrorResume(stale -> {
                                                                if (handle != null) {
                                                                    handle.close();
                                                                }
                                                                return transformAndPersistFreshWindow(
                                                                        context,
                                                                        plan,
                                                                        command,
                                                                        windowPipeline,
                                                                        workflowKey,
                                                                        windowOrdinal,
                                                                        windowBytes,
                                                                        plainFp,
                                                                        pinScope,
                                                                        state,
                                                                        inFlightRecipes,
                                                                        newRecipes,
                                                                        allChunkTraces,
                                                                        allDescriptors,
                                                                        windowDescriptors);
                                                            });
                                                }
                                                return transformAndPersistFreshWindow(
                                                        context,
                                                        plan,
                                                        command,
                                                        windowPipeline,
                                                        workflowKey,
                                                        windowOrdinal,
                                                        windowBytes,
                                                        plainFp,
                                                        pinScope,
                                                        state,
                                                        inFlightRecipes,
                                                        newRecipes,
                                                        allChunkTraces,
                                                        allDescriptors,
                                                        windowDescriptors);
                                            });
                                }, 1)
                                .then(Mono.fromCallable(() -> context
                                        .withChunkTraces(allChunkTraces)
                                        .withChunkDescriptors(allDescriptors)
                                        .withDedupWindows(windowDescriptors, newRecipes)
                                        .withStageDecision("chunk-persistence",
                                                "windowed-dedup-transform-windows="
                                                        + windowDescriptors.size()
                                                        + ",chunk-trace-count="
                                                        + allChunkTraces.size())
                                        .addCleanupHandle(StorageCleanupHandle.named(
                                                "chunk-persistence",
                                                cleanupPersistedArtifacts(
                                                        context, allChunkTraces)))));
                    },
                    ignored -> Mono.empty(),
                    (state, error) -> cleanupPersistedStorageTraces(context, state.traces()),
                    state -> cleanupPersistedStorageTraces(context, state.traces()));
        });
    }

    private Mono<Boolean> transformAndPersistFreshWindow(
            StorageContext context,
            PersistencePlan plan,
            CompleteUploadCommand command,
            DataProcessingPipeline windowPipeline,
            String workflowKey,
            int windowOrdinal,
            byte[] windowBytes,
            Fingerprint plainFp,
            DedupArtifactPinRegistry.WritePinScope pinScope,
            PersistedTraceState state,
            Map<Fingerprint, DedupTransformedWindowRecipe> inFlightRecipes,
            List<DedupTransformedWindowRecipe> newRecipes,
            List<ChunkPersistenceTrace> allChunkTraces,
            List<StorageArtifactReferenceDescriptor> allDescriptors,
            List<DedupTransformWindowDescriptor> windowDescriptors) {
        EffectiveStoragePolicy effectivePolicy = plan.effectivePolicy();
        StorageUnitInfo windowInfo = StorageUnitInfo.of(
                command.context(),
                windowBytes.length,
                plan.deviceHash(),
                effectivePolicy.durabilityProfile());
        StorageUnit.FileUnit windowUnit = new StorageUnit.FileUnit(
                Flux.just(DEFAULT_READ_BUFFER_FACTORY.wrap(windowBytes)),
                windowInfo);
        String cryptBinding = buildWindowCryptBinding(workflowKey, plainFp, effectivePolicy);
        TransformBoundaryEvidence evidence =
                TransformBoundaryEvidence.forDedupWindow(cryptBinding);

        return windowPipeline.execute(windowUnit, evidence)
                .doOnNext(trace -> {
                    state.traces().add(trace);
                    if (pinScope != null && trace.storageRef().isPresent()) {
                        pinScope.pin(List.of(UUID.fromString(trace.storageRef().get())));
                    }
                })
                .collectList()
                .map(windowTraces -> {
                    List<PersistedArtifactTrace> persistedWindow = windowTraces.stream()
                            .map(trace -> toPersistedArtifactTrace(trace, plan))
                            .toList();
                    Optional<FramedCompressionDescriptor> windowComp = evidence.compressionDescriptor()
                            .or(() -> windowTraces.stream()
                                    .flatMap(t -> t.compressionDescriptor().stream())
                                    .findFirst());
                    Optional<com.example.magrathea.storageengine.application.port.EncryptionDescriptor>
                            windowEnc = evidence.encryptionDescriptor()
                            .or(() -> windowTraces.stream()
                                    .flatMap(t -> t.encryptionDescriptor().stream())
                                    .findFirst());
                    long windowEcInputLength = windowEnc
                            .map(com.example.magrathea.storageengine.application.port
                                    .EncryptionDescriptor::encodedLength)
                            .orElseGet(() -> windowComp
                                    .map(FramedCompressionDescriptor::encodedLength)
                                    .orElse((long) windowBytes.length));
                    List<StorageArtifactReferenceDescriptor> windowArtifacts =
                            buildDescriptors(context, persistedWindow, windowEcInputLength);
                    verifyPhysicalTransformEvidence(
                            plan, windowArtifacts, windowComp, windowEnc, windowBytes.length);

                    int startOrdinal = allDescriptors.size();
                    for (PersistedArtifactTrace pat : persistedWindow) {
                        allChunkTraces.add(pat.persistenceTrace());
                    }
                    allDescriptors.addAll(windowArtifacts);

                    DedupTransformWindowDescriptor windowDesc = new DedupTransformWindowDescriptor(
                            windowOrdinal,
                            plainFp,
                            windowBytes.length,
                            workflowKey,
                            startOrdinal,
                            windowArtifacts.size(),
                            windowComp,
                            windowEnc);
                    windowDescriptors.add(windowDesc);

                    DedupTransformedWindowRecipe recipe = new DedupTransformedWindowRecipe(
                            workflowKey,
                            plainFp,
                            windowBytes.length,
                            windowArtifacts,
                            windowComp,
                            windowEnc);
                    inFlightRecipes.put(plainFp, recipe);
                    newRecipes.add(recipe);
                    return Boolean.TRUE;
                });
    }

    private void recordReusedWindow(
            int windowOrdinal,
            DedupTransformedWindowRecipe recipe,
            PersistencePlan plan,
            List<ChunkPersistenceTrace> allChunkTraces,
            List<StorageArtifactReferenceDescriptor> allDescriptors,
            List<DedupTransformWindowDescriptor> windowDescriptors) {
        int startOrdinal = allDescriptors.size();
        for (StorageArtifactReferenceDescriptor existing : recipe.artifacts()) {
            allChunkTraces.add(toReusedWindowChunkTrace(existing, plan));
            allDescriptors.add(existing);
        }
        windowDescriptors.add(new DedupTransformWindowDescriptor(
                windowOrdinal,
                recipe.plaintextFingerprint(),
                recipe.logicalLength(),
                recipe.workflowCompatibilityKey(),
                startOrdinal,
                recipe.artifacts().size(),
                recipe.compressionDescriptor(),
                recipe.encryptionDescriptor()));
    }

    private ChunkPersistenceTrace toReusedWindowChunkTrace(
            StorageArtifactReferenceDescriptor existing, PersistencePlan plan) {
        ContentHash contentHash = ContentHash.of(
                ChecksumAlgorithm.SHA256, existing.fingerprint().value());
        List<StepExecutionRecord> steps = new ArrayList<>(plan.steps().size());
        for (StepPlan stepPlan : plan.steps()) {
            StepId stepId = stepPlan.stepId();
            if (stepId == StepId.DEDUP) {
                steps.add(new StepExecutionRecord(
                        StepId.DEDUP,
                        StepExecutionStatus.EXECUTED,
                        Optional.of(new StepOutcome.DedupOutcome(
                                true, Optional.of(existing.chunkId()))),
                        Optional.of(ChecksumCalculationResult.of(contentHash)),
                        Optional.of(AlterationResult.notApplied()),
                        Optional.of(ChecksumVerificationResult.verified()),
                        Optional.empty(),
                        Optional.of(contentHash),
                        Optional.of(contentHash)));
            } else if (stepPlan.expectedStatus() == StepExecutionStatus.EXECUTED) {
                steps.add(buildExecutedStep(
                        stepId,
                        noOpOutcomeForDedupReuse(stepPlan, plan, existing.locations()),
                        contentHash,
                        contentHash));
            } else {
                steps.add(buildSkippedStep(stepId, contentHash));
            }
        }
        return new ChunkPersistenceTrace(
                existing.artifactKind(),
                existing.chunkId(),
                existing.fingerprint(),
                existing.originalSize(),
                steps);
    }

    private Mono<Void> validateAllArtifactsExist(
            List<StorageArtifactReferenceDescriptor> artifacts) {
        return Flux.fromIterable(artifacts)
                .concatMap(chunkStorePort::validateMetadata, 1)
                .then();
    }

    private String buildWorkflowCompatibilityKey(
            StorageContext context, PersistencePlan plan) {
        EffectiveStoragePolicy policy = plan.effectivePolicy();
        String policyPart = context.policyIdentity()
                .map(id -> id.policyId() + "@" + id.version())
                .orElse(policy.storageClassId().value() + "@0");
        String devicePart = plan.deviceHash().value();
        String dedupPart = policy.dedup()
                .map(d -> d.algorithm().name() + ":" + d.chunkSize() + ":" + d.scope().name())
                .orElse("NONE");
        String compressPart = policy.compression()
                .map(c -> c.algorithm().name() + ":" + c.level())
                .orElse("NONE");
        String cryptPart = policy.encryption()
                .filter(ep -> ep.algorithm().isStoragePolicyCrypt()
                        && ep.defaultKeyReference().isPresent())
                .map(ep -> {
                    String keyId = ep.defaultKeyReference().orElseThrow().keyId();
                    int generation = cryptKeyProvider != null
                            ? cryptKeyProvider.resolveCurrent(keyId).generation()
                            : 1;
                    return ep.algorithm().name() + ":" + keyId + ":gen" + generation;
                })
                .orElse("NONE");
        String ecPart = policy.erasureCoding()
                .map(ec -> "RS:" + ec.dataBlocks() + "+" + ec.parityBlocks())
                .orElse("NONE");
        return "wf-v1|policy=" + policyPart
                + "|device=" + devicePart
                + "|dedup=" + dedupPart
                + "|compress=" + compressPart
                + "|crypt=" + cryptPart
                + "|ec=" + ecPart;
    }

    private static String buildWindowCryptBinding(
            String workflowKey,
            Fingerprint plainFp,
            EffectiveStoragePolicy policy) {
        EncryptionAlgorithm alg = policy.encryption()
                .map(EncryptionPolicy::algorithm)
                .orElse(EncryptionAlgorithm.AES_GCM);
        int envelopeVersion = alg.isPostQuantum() ? 2 : 1;
        String keyId = policy.encryption()
                .flatMap(EncryptionPolicy::defaultKeyReference)
                .map(com.example.magrathea.storageengine.domain.valueobject.KeyReference::keyId)
                .orElse("");
        return "envelopeVersion=" + envelopeVersion
                + ";algorithm=" + alg.name()
                + ";tagSize=128;workflow="
                + workflowKey
                + ";windowSha256=" + plainFp.value()
                + ";unit=dedup-window;keyId=" + keyId;
    }

    private static DataProcessingSpec buildWindowTransformSubSpec(
            EffectiveStoragePolicy effectivePolicy) {
        List<StepSpec> steps = new ArrayList<>(3);
        effectivePolicy.compression().ifPresent(c -> steps.add(new StepSpec.Compress(c)));
        effectivePolicy.encryption().ifPresent(ep -> {
            if (ep.algorithm().isStoragePolicyCrypt()
                    && ep.defaultKeyReference().isPresent()) {
                steps.add(new StepSpec.Encrypt(
                        new EncryptionConfig(ep.algorithm(), ep.defaultKeyReference())));
            }
        });
        effectivePolicy.erasureCoding().ifPresent(ec -> steps.add(new StepSpec.EC(ec)));
        return new DataProcessingSpec(steps);
    }

    private static Flux<byte[]> splitStreamIntoBoundedWindows(
            Flux<DataBuffer> input, int windowSize) {
        return Flux.defer(() -> {
            BoundedWindowSplitter splitter = new BoundedWindowSplitter(windowSize);
            return input
                    .concatMap(buffer -> Flux.fromIterable(splitter.append(buffer)), 1)
                    .concatWith(Mono.defer(splitter::finish))
                    .doOnDiscard(DataBuffer.class, DataBufferUtils::release);
        });
    }

    private static final class BoundedWindowSplitter {
        private final byte[] current;
        private int length;

        private BoundedWindowSplitter(int windowSize) {
            this.current = new byte[windowSize];
        }

        private List<byte[]> append(DataBuffer buffer) {
            List<byte[]> completed = new ArrayList<>();
            try {
                while (buffer.readableByteCount() > 0) {
                    int toRead = Math.min(current.length - length, buffer.readableByteCount());
                    buffer.read(current, length, toRead);
                    length += toRead;
                    if (length == current.length) {
                        completed.add(Arrays.copyOf(current, length));
                        length = 0;
                    }
                }
                return completed;
            } finally {
                DataBufferUtils.release(buffer);
            }
        }

        private Mono<byte[]> finish() {
            if (length == 0) {
                return Mono.empty();
            }
            byte[] tail = Arrays.copyOf(current, length);
            length = 0;
            return Mono.just(tail);
        }
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    /**
     * Chunk persistence via DataProcessingPipeline.
     * The object is streamed as a single FileUnit through the configured processing steps
     * (including DeduplicationStep when dedup is enabled) and written to the store.
     * <p>
     * For dedup-enabled policies, the pipeline produces multiple ChunkUnit instances —
     * one per window — each resulting in a separate StorageTrace. For non-dedup policies,
     * the pipeline produces a single StorageTrace for the whole FileUnit.
     * <p>
     * New fingerprints remain private to the pipeline until the owning object commits.
     * The content-address index is published by object-index-persistence so another upload
     * can never reuse a chunk that is still eligible for failure/cancellation cleanup.
     */
    private Mono<StorageContext> persistChunksViaPipeline(
            StorageContext context, PersistencePlan plan) {
        EffectiveStoragePolicy effectivePolicy = plan.effectivePolicy();
        DataProcessingSpec spec = buildDataProcessingSpec(effectivePolicy);
        DataProcessingPipeline pipeline = dataPipelinePort.build(spec);

        CompleteUploadCommand command = context.command().orElseThrow();
        long contentLength = command.context().contentDescriptor().objectSize();
        StorageUnitInfo info = StorageUnitInfo.of(
                command.context(), contentLength, plan.deviceHash(),
                effectivePolicy.durabilityProfile());
        StorageUnit.FileUnit fileUnit = new StorageUnit.FileUnit(
                context.uploadData().orElseThrow(), info);

        return Mono.usingWhen(
                Mono.fromSupplier(PersistedTraceState::new),
                state -> pipeline.execute(fileUnit)
                        .doOnNext(state.traces()::add)
                        .concatMap(trace -> {
                            // Reuse is possible only for entries published by an already committed object.
                            if (trace.deduplicatedReuse() && trace.fingerprint().isPresent()) {
                                Fingerprint fingerprint = trace.fingerprint().orElseThrow();
                                return contentAddressIndex.find(plan.deviceHash(), fingerprint)
                                        .map(optional -> {
                                            StorageArtifactReferenceDescriptor existing = optional.orElseThrow(() ->
                                                    new IllegalStateException(
                                                            "Dedup reuse but fingerprint not found in index"));
                                            return toPersistedArtifactTrace(
                                                    trace, plan, existing.chunkId(), existing.locations());
                                        });
                            }
                            return Mono.just(toPersistedArtifactTrace(trace, plan));
                        })
                        .collectList()
                        .map(persistedArtifacts -> {
                            List<ChunkPersistenceTrace> traces = persistedArtifacts.stream()
                                    .map(PersistedArtifactTrace::persistenceTrace)
                                    .toList();
                            // The EC input is the representation that erasure-coding consumes, not
                            // necessarily the S3 plaintext length. The forward order is COMPRESS then
                            // CRYPT then ERASURE_CODING, so the EC step shards whatever the previous
                            // enabled step emitted: for CRYPT+EC the authenticated ciphertext stream
                            // (encryption.encodedLength), for COMPRESS+EC the compressed framed stream
                            // (compression.encodedLength). The stripe-count/layout validation must use
                            // that representation length rather than the plaintext objectSize. Both
                            // descriptors are completed at their own forward boundary and carried by
                            // the persisted shard traces; CRYPT takes precedence because it follows
                            // COMPRESS in the ordered forward chain.
                            long ecInputLength = state.traces().stream()
                                    .flatMap(t -> t.encryptionDescriptor().stream())
                                    .findFirst()
                                    .map(com.example.magrathea.storageengine.application.port
                                            .EncryptionDescriptor::encodedLength)
                                    .orElseGet(() -> state.traces().stream()
                                            .flatMap(t -> t.compressionDescriptor().stream())
                                            .findFirst()
                                            .map(com.example.magrathea.storageengine.application.port
                                                    .FramedCompressionDescriptor::encodedLength)
                                            .orElseGet(() -> context.command().orElseThrow().context()
                                                    .contentDescriptor().objectSize()));
                            List<StorageArtifactReferenceDescriptor> descriptors =
                                    buildDescriptors(context, persistedArtifacts, ecInputLength);
                            // The physical COMPRESS and CRYPT boundary evidence is committed with the
                            // manifest so reads can invert them from the committed record.
                            java.util.Optional<FramedCompressionDescriptor> compressionDescriptor =
                                    state.traces().stream()
                                            .flatMap(t -> t.compressionDescriptor().stream())
                                            .findFirst();
                            java.util.Optional<com.example.magrathea.storageengine.application.port.EncryptionDescriptor>
                                    encryptionDescriptor =
                                    state.traces().stream()
                                            .flatMap(t -> t.encryptionDescriptor().stream())
                                            .findFirst();
                            verifyPhysicalTransformEvidence(
                                    plan, descriptors, compressionDescriptor, encryptionDescriptor, contentLength);
                            return context
                                    .withChunkTraces(traces)
                                    .withChunkDescriptors(descriptors)
                                    .withCompressionDescriptor(compressionDescriptor)
                                    .withEncryptionDescriptor(encryptionDescriptor)
                                    .withStageDecision("chunk-persistence",
                                            "chunk-trace-count=" + traces.size())
                                    .addCleanupHandle(StorageCleanupHandle.named(
                                            "chunk-persistence",
                                            cleanupPersistedArtifacts(context, traces)));
                        }),
                ignored -> Mono.empty(),
                (state, error) -> cleanupPersistedStorageTraces(context, state.traces()),
                state -> cleanupPersistedStorageTraces(context, state.traces()));
    }

    private void verifyPhysicalTransformEvidence(
            PersistencePlan plan,
            List<StorageArtifactReferenceDescriptor> descriptors,
            Optional<FramedCompressionDescriptor> compressionDescriptor,
            Optional<com.example.magrathea.storageengine.application.port.EncryptionDescriptor>
                    encryptionDescriptor,
            long logicalInputLength) {
        if (!hasPhysicalTransformDecoders()) {
            return;
        }
        if (compressionDecoderPort != null
                && stepIsExecuted(plan, StepId.COMPRESS)
                && compressionDescriptor.isEmpty()) {
            throw new ManifestTransformPlanValidator.TransformPlanContradictionException(
                    "ENABLED_TRANSFORM_NOT_APPLIED",
                    "Enabled COMPRESS step produced no physical framed compression evidence");
        }
        if (encryptionDecoderPort != null && storagePolicyCryptIsExecuted(plan)) {
            if (encryptionDescriptor.isEmpty()) {
                throw new ManifestTransformPlanValidator.TransformPlanContradictionException(
                        "ENABLED_TRANSFORM_NOT_APPLIED",
                        "Enabled CRYPT step produced no physical authenticated ciphertext envelope");
            }
            var enc = encryptionDescriptor.get();
            if (logicalInputLength > 0 && enc.encodedLength() <= enc.decodedLength()) {
                throw new ManifestTransformPlanValidator.TransformPlanContradictionException(
                        "ENABLED_TRANSFORM_NOT_APPLIED",
                        "Enabled CRYPT step returned pass-through length without envelope overhead");
            }
        }
        if (ecReconstructionPort != null
                && stepIsExecuted(plan, StepId.ERASURE_CODING)
                && logicalInputLength > 0) {
            boolean hasDataShard = descriptors.stream()
                    .anyMatch(d -> d.artifactKind() == StorageArtifactKind.EC_DATA_SHARD
                            && d.ecShardLayout().isPresent());
            boolean hasParityShard = descriptors.stream()
                    .anyMatch(d -> d.artifactKind() == StorageArtifactKind.EC_PARITY_SHARD
                            && d.ecShardLayout().isPresent());
            if (!hasDataShard || !hasParityShard) {
                throw new ManifestTransformPlanValidator.TransformPlanContradictionException(
                        "ENABLED_TRANSFORM_NOT_APPLIED",
                        "Enabled ERASURE_CODING step produced no policy-derived data and parity shards");
            }
        }
    }

    private Mono<Void> cleanupPersistedArtifacts(
            StorageContext context, List<ChunkPersistenceTrace> traces) {
        return Flux.fromIterable(traces)
                .filter(trace -> !isDeduplicatedReuse(trace))
                .concatMap(trace -> chunkStorePort.delete(trace.artifactKind(), trace.chunkId()))
                .then();
    }

    private Mono<Void> cleanupPersistedStorageTraces(
            StorageContext context, List<StorageTrace> traces) {
        List<StorageTrace> owned = traces.stream()
                .filter(trace -> !trace.deduplicatedReuse())
                .filter(trace -> trace.storageRef().isPresent())
                .toList();
        if (owned.isEmpty()) {
            return Mono.empty();
        }
        Instant startedAt = Instant.now();
        return Flux.fromIterable(owned)
                .concatMap(trace -> chunkStorePort.delete(artifactKindFor(trace),
                        ChunkId.of(UUID.fromString(trace.storageRef().orElseThrow()))))
                .then(storageEventPublisher.publish(
                        new com.example.magrathea.storageengine.application.pipeline.StorageEvent.CleanupCompleted(
                                context.operation(), context.correlationId(), "cleanup", context.bucketName(),
                                context.objectKey(), manifestIdValue(context), Instant.now(),
                                Duration.between(startedAt, Instant.now()), "chunk-persistence")));
    }

    /**
     * Builds a DataProcessingSpec from the effective policy.
     * Includes all processing steps that are enabled in the policy.
     * Fixed order: Dedup → Compress → Encrypt → EC.
     */
    private static DataProcessingSpec buildDataProcessingSpec(EffectiveStoragePolicy effectivePolicy) {
        List<StepSpec> steps = new ArrayList<>();
        effectivePolicy.dedup().ifPresent(d ->
                steps.add(new StepSpec.Dedup(d)));
        effectivePolicy.compression().ifPresent(c ->
                steps.add(new StepSpec.Compress(c)));
        effectivePolicy.encryption().ifPresent(ep -> {
            if (ep.algorithm().isStoragePolicyCrypt() && ep.defaultKeyReference().isPresent()) {
                steps.add(new StepSpec.Encrypt(
                        new EncryptionConfig(ep.algorithm(), ep.defaultKeyReference())));
            }
        });
        effectivePolicy.erasureCoding().ifPresent(ec ->
                steps.add(new StepSpec.EC(ec)));
        return new DataProcessingSpec(steps);
    }

    /**
     * Converts a StorageTrace produced by the DataProcessingPipeline into persistence
     * evidence while preserving any explicit EC layout through descriptor construction.
     * For dedup reuse, the existing chunk identifier and locations come from the committed
     * content-address entry.
     */
    private PersistedArtifactTrace toPersistedArtifactTrace(
            StorageTrace storageTrace, PersistencePlan plan) {
        return toPersistedArtifactTrace(storageTrace, plan, null, List.of());
    }

    private PersistedArtifactTrace toPersistedArtifactTrace(
            StorageTrace storageTrace,
            PersistencePlan plan,
            ChunkId existingChunkId,
            List<com.example.magrathea.storageengine.domain.valueobject.NodeId> existingLocations) {
        // Extract fingerprint from trace — always present for both FileUnit and ChunkUnit paths.
        // The pipeline guarantees a fingerprint on every StorageTrace; absence is a pipeline bug.
        Fingerprint fingerprint = storageTrace.fingerprint()
                .orElseThrow(() -> new IllegalStateException(
                        "Pipeline StorageTrace is missing a fingerprint — "
                        + "every pipeline step must produce a fingerprint on the StorageTrace"));
        ContentHash contentHash = ContentHash.of(ChecksumAlgorithm.SHA256, fingerprint.value());

        // Build chunkId: use existingChunkId for dedup reuse, or storageRef for new chunks
        ChunkId chunkId;
        if (existingChunkId != null) {
            chunkId = existingChunkId;
        } else if (storageTrace.storageRef().isPresent()) {
            chunkId = ChunkId.of(UUID.fromString(storageTrace.storageRef().get()));
        } else {
            chunkId = ChunkId.generate();
        }

        List<StepExecutionRecord> steps = new ArrayList<>();
        for (StepPlan stepPlan : plan.steps()) {
            StepId stepId = stepPlan.stepId();
            StepExecutionStatus expectedStatus = stepPlan.expectedStatus();

            if (storageTrace.deduplicatedReuse() && stepId == StepId.DEDUP) {
                // Dedup hit: emit DedupOutcome with matched=true
                steps.add(new StepExecutionRecord(
                        StepId.DEDUP, StepExecutionStatus.EXECUTED,
                        Optional.of(new StepOutcome.DedupOutcome(true, Optional.of(chunkId))),
                        Optional.of(ChecksumCalculationResult.of(contentHash)),
                        Optional.of(AlterationResult.notApplied()),
                        Optional.of(ChecksumVerificationResult.verified()),
                        Optional.empty(),
                        Optional.of(contentHash),
                        Optional.of(contentHash)));
                continue;
            }

            if (storageTrace.deduplicatedReuse()) {
                // For deduplicated chunks, all subsequent steps are synthesised
                // without actual data transformation.
                if (expectedStatus == StepExecutionStatus.EXECUTED) {
                    steps.add(buildExecutedStep(stepId,
                            noOpOutcomeForDedupReuse(stepPlan, plan, existingLocations),
                            contentHash, contentHash));
                } else {
                    steps.add(buildSkippedStep(stepId, contentHash));
                }
                continue;
            }

            if (stepId == StepId.STORE) {
                // STORE is always EXECUTED; storedSize from the trace.
                steps.add(buildExecutedStep(
                        StepId.STORE,
                        new StepOutcome.StoreOutcome(
                                plan.targetDevice(),
                                storageTrace.locations(),
                                storageTrace.storedSize()),
                        contentHash, contentHash));
            } else if (expectedStatus == StepExecutionStatus.EXECUTED) {
                // EXECUTED step: synthesise a NoOp outcome (pipeline handles real transforms).
                steps.add(buildExecutedStep(stepId,
                        noOpPipelineOutcomeFor(stepPlan, plan),
                        contentHash, contentHash));
            } else {
                // SKIPPED step (DEDUP, COMPRESS, CRYPT, ERASURE_CODING for a minimal policy).
                steps.add(buildSkippedStep(stepId, contentHash));
            }
        }

        StorageArtifactKind artifactKind = artifactKindFor(storageTrace);
        Optional<EcShardLayout> explicitLayout = validatedEcShardLayout(
                storageTrace, plan, artifactKind);
        ChunkPersistenceTrace persistenceTrace = new ChunkPersistenceTrace(
                artifactKind, chunkId, fingerprint, storageTrace.originalSize(), steps);
        return new PersistedArtifactTrace(persistenceTrace, explicitLayout);
    }

    /**
     * Synthesises a NoOp StepOutcome for EXECUTED steps in the pipeline path.
     * Data is unmodified (all pipeline steps are currently NoOp), so sizes and locations
     * carry zero/empty values.
     */
    private StepOutcome noOpPipelineOutcomeFor(StepPlan stepPlan, PersistencePlan plan) {
        return switch (stepPlan.stepId()) {
            case REPLICATION -> {
                int factor = stepPlan.config()
                        .map(c -> ((StepConfig.ReplicationStepConfig) c).config().factor())
                        .orElse(1);
                yield new StepOutcome.ReplicationOutcome(factor, List.of());
            }
            case COMPRESS -> new StepOutcome.CompressOutcome(
                    com.example.magrathea.storageengine.domain.valueobject.CompressionAlgorithm.GZIP, 0, 0);
            case CRYPT -> new StepOutcome.CryptOutcome(
                    com.example.magrathea.storageengine.domain.valueobject.EncryptionAlgorithm.SSE_S3,
                    Optional.empty());
            case ERASURE_CODING -> {
                var ecConfig = stepPlan.config()
                        .map(c -> ((StepConfig.ECStepConfig) c).config())
                        .orElseThrow();
                yield new StepOutcome.ErasureCodingOutcome(
                        ecConfig.dataBlocks(), ecConfig.parityBlocks(), List.of(), List.of());
            }
            case DEDUP -> new StepOutcome.DedupOutcome(false, Optional.empty());
            case STORE -> new StepOutcome.StoreOutcome(plan.targetDevice(), List.of(), 0);
        };
    }

    /**
     * Synthesises a NoOp StepOutcome for EXECUTED steps when a chunk is deduplicated.
     * Locations from the existing chunk are reused for REPLICATION and STORE.
     */
    private StepOutcome noOpOutcomeForDedupReuse(
            StepPlan stepPlan,
            PersistencePlan plan,
            List<com.example.magrathea.storageengine.domain.valueobject.NodeId> existingLocations) {
        return switch (stepPlan.stepId()) {
            case COMPRESS -> new StepOutcome.CompressOutcome(
                    com.example.magrathea.storageengine.domain.valueobject.CompressionAlgorithm.GZIP, 0, 0);
            case CRYPT -> new StepOutcome.CryptOutcome(
                    com.example.magrathea.storageengine.domain.valueobject.EncryptionAlgorithm.SSE_S3,
                    Optional.empty());
            case ERASURE_CODING -> {
                var ecConfig = stepPlan.config()
                        .map(c -> ((StepConfig.ECStepConfig) c).config())
                        .orElseThrow();
                yield new StepOutcome.ErasureCodingOutcome(
                        ecConfig.dataBlocks(), ecConfig.parityBlocks(), List.of(), List.of());
            }
            case REPLICATION -> {
                int factor = stepPlan.config()
                        .map(c -> ((StepConfig.ReplicationStepConfig) c).config())
                        .orElseThrow().factor();
                yield new StepOutcome.ReplicationOutcome(factor, List.of());
            }
            case STORE -> new StepOutcome.StoreOutcome(
                    plan.targetDevice(), existingLocations, 0);
            case DEDUP -> new StepOutcome.DedupOutcome(true, Optional.empty());
        };
    }

    private static boolean isDeduplicatedReuse(ChunkPersistenceTrace trace) {
        return trace.steps().stream()
                .flatMap(step -> step.operationOutcome().stream())
                .filter(StepOutcome.DedupOutcome.class::isInstance)
                .map(StepOutcome.DedupOutcome.class::cast)
                .anyMatch(StepOutcome.DedupOutcome::matched);
    }

    private Mono<StorageContext> persistManifest(StorageContext context) {
        return Mono.fromCallable(() -> {
                    List<StorageArtifactReferenceDescriptor> descriptors = context.chunkDescriptors();
                    if (descriptors.size() != context.chunkTraces().size()) {
                        throw new IllegalStateException(
                                "Persisted artifact descriptors do not match persistence traces");
                    }
                    long totalOriginalSize = !context.dedupWindows().isEmpty()
                            ? context.dedupWindows().stream()
                                    .mapToLong(DedupTransformWindowDescriptor::logicalLength)
                                    .sum()
                            : descriptors.stream()
                                    .mapToLong(StorageArtifactReferenceDescriptor::originalSize)
                                    .sum();
                    long totalStoredSize = descriptors.stream()
                            .mapToLong(StorageArtifactReferenceDescriptor::storedSize)
                            .sum();

                    List<PolicyDecision> policyDecisions = buildPolicyDecisions(context.plan().orElseThrow());
                    ManifestId manifestId = ManifestId.generate();
                    CompleteUploadCommand command = context.command().orElseThrow();
                    ObjectId objectId = ObjectId.of(
                            command.context().objectKey().bucket() + "/" + command.context().objectKey().key());
                    VersionId versionId = VersionId.of(java.util.UUID.randomUUID().toString());
                    ObjectManifest manifest = new ObjectManifest(
                            manifestId,
                            objectId,
                            versionId,
                            command.context().storageClassId(),
                            context.device().orElseThrow(),
                            context.plan().orElseThrow().deviceHash(),
                            context.uploadTrace().orElseThrow(),
                            policyDecisions,
                            descriptors.size(),
                            totalOriginalSize,
                            totalStoredSize,
                            descriptors);
                    persistencePlanner.validateManifest(manifest, context.plan().orElseThrow());

                    StoredObject storedObject = StoredObject.create(
                            objectId,
                            versionId,
                            command.context().bucket(),
                            command.context().storageClassId(),
                            context.device().orElseThrow());
                    storedObject.attachManifest(manifestId);
                    storedObject.withDurabilityProfile(
                            context.plan().orElseThrow().effectivePolicy().durabilityProfile());

                    return context
                            .withChunkDescriptors(descriptors)
                            .withManifestIdentity(manifestId, objectId, versionId)
                            .withManifest(manifest)
                            .withStoredObject(storedObject);
                })
                .flatMap(prepared -> objectManifestRepository.save(
                                prepared.manifest().orElseThrow(),
                                prepared.compressionDescriptor(),
                                prepared.encryptionDescriptor(),
                                prepared.dedupWindows(),
                                prepared.policyIdentity(),
                                prepared.plan().orElseThrow().effectivePolicy().durabilityProfile())
                        .thenReturn(prepared
                                .withStageDecision("manifest-persistence", "manifest-committed")
                                .addCleanupHandle(StorageCleanupHandle.named("manifest-persistence", Mono.empty()))));
    }

    private Mono<StorageContext> persistObjectIndex(StorageContext context) {
        // The immutable manifest already contains object/version identity and the outer S3
        // repository publishes the authoritative latest reference after store() returns.
        // Persist only an enabled dedup optimization index here; a second per-version
        // StoredObject file is reconstructible, unused by production reads, and unbounded.
        return publishContentAddressEntries(context)
                .thenReturn(context.withStageDecision(
                        "object-index-persistence",
                        "manifest-authoritative-content-address-index-committed-if-enabled"));
    }

    private Mono<Void> publishContentAddressEntries(StorageContext context) {
        PersistencePlan plan = context.plan().orElseThrow();
        if (!stepIsExecuted(plan, StepId.DEDUP)) {
            return Mono.empty();
        }
        Mono<Void> publication = !context.newDedupWindowRecipes().isEmpty()
                ? Flux.fromIterable(context.newDedupWindowRecipes())
                        .concatMap(contentAddressIndex::recordTransformedWindow, 1)
                        .then()
                : isWindowedDedupTransformPlan(plan)
                        ? Mono.empty()
                        : Flux.fromIterable(context.chunkTraces())
                                .filter(trace -> !isDeduplicatedReuse(trace))
                                .concatMap(trace -> contentAddressIndex.record(
                                        plan.deviceHash(), trace.fingerprint(), trace.chunkId()))
                                .then();
        return publication
                .onErrorResume(error -> {
                    // The object and manifest are already committed. A missing dedup entry reduces
                    // future reuse but must not turn a durable object into a failed PutObject.
                    LOGGER.log(System.Logger.Level.WARNING,
                            "Committed object without content-address optimization index manifestId="
                                    + context.manifestId().map(id -> id.value().toString()).orElse("none")
                                    + " reason=" + error.getMessage());
                    return Mono.empty();
                });
    }

    private record PersistedArtifactTrace(
            ChunkPersistenceTrace persistenceTrace,
            Optional<EcShardLayout> ecShardLayout) {
        private PersistedArtifactTrace {
            java.util.Objects.requireNonNull(
                    persistenceTrace, "persistenceTrace must not be null");
            java.util.Objects.requireNonNull(
                    ecShardLayout, "ecShardLayout must not be null");
        }
    }

    private record PersistedTraceState(List<StorageTrace> traces) {
        private PersistedTraceState() {
            this(new CopyOnWriteArrayList<>());
        }
    }

    private Mono<StorageContext> validateRead(StorageContext context) {
        return Mono.just(context.withStageDecision("validation", "manifest-id-accepted"));
    }

    private Mono<StorageContext> resolveReadPolicy(StorageContext context) {
        return Mono.just(context.withStageDecision(
                "policy-resolution",
                "read policy is derived from committed manifest during read-planning"));
    }

    private Mono<StorageContext> planRead(StorageContext context) {
        ManifestId manifestId = context.requestedManifestId().orElseThrow();
        // The inverse DECOMPRESS boundary is driven by the committed manifest record, never the
        // current policy catalog: the committed COMPRESS descriptor is loaded with the manifest
        // and carried into the response-streaming stage to invert the framed artifact stream.
        return objectManifestRepository.findCommittedSnapshot(manifestId)
                .map(snapshot -> {
                    if (hasPhysicalTransformDecoders() || !snapshot.dedupWindows().isEmpty()) {
                        ManifestTransformPlanValidator.validateSnapshot(snapshot, null);
                    }
                    ObjectManifest manifest = snapshot.manifest();
                    java.util.Optional<FramedCompressionDescriptor> descriptor =
                            snapshot.compressionDescriptor();
                    java.util.Optional<com.example.magrathea.storageengine.application.port.EncryptionDescriptor>
                            encryption = snapshot.encryptionDescriptor();
                    return context
                            .withManifest(manifest)
                            .withChunkDescriptors(manifest.chunks())
                            .withCompressionDescriptor(descriptor)
                            .withEncryptionDescriptor(encryption)
                            .withDedupWindows(snapshot.dedupWindows(), List.of())
                            .withStageDecision("read-planning",
                                    "manifest-chunk-count=" + manifest.chunks().size()
                                            + ",dedup-windows=" + snapshot.dedupWindows().size()
                                            + ",compress-boundary=" + descriptor.isPresent()
                                            + ",crypt-boundary=" + encryption.isPresent());
                });
    }

    private Mono<StorageContext> prepareChunkReading(
            StorageContext context, DataBufferFactory responseBufferFactory) {
        if (!context.dedupWindows().isEmpty()) {
            return prepareWindowedTransformReading(context, responseBufferFactory);
        }
        // A committed ERASURE_CODING boundary is inverted by EC_REASSEMBLY: every stripe is
        // reconstructed from k checksum-valid survivors driven by the committed manifest
        // descriptor (never the current catalog), before any DECRYPT/DECOMPRESS. Non-EC reads
        // stream the referenced artifacts directly (parity shards are never emitted).
        if (isEcManifest(context.chunkDescriptors())) {
            return prepareEcChunkReading(context, responseBufferFactory);
        }
        return prepareOrdinaryChunkReading(context, responseBufferFactory);
    }

    /**
     * Inverts a committed Schema-4 windowed {@code DEDUP + COMPRESS/CRYPT/EC} manifest:
     * processes one window at a time in exact inverse order
     * ({@code EC_REASSEMBLY -> DECRYPT -> DECOMPRESS -> DEDUP_REASSEMBLY}) and verifies each
     * reconstructed window's plaintext length and SHA-256 fingerprint against its committed
     * {@link DedupTransformWindowDescriptor}.
     */
    private Mono<StorageContext> prepareWindowedTransformReading(
            StorageContext context, DataBufferFactory responseBufferFactory) {
        List<StorageArtifactReferenceDescriptor> allArtifacts = context.chunkDescriptors();
        Flux<DataBuffer> assembled = Flux.fromIterable(context.dedupWindows())
                .concatMap(window -> Flux.defer(() -> {
                    List<StorageArtifactReferenceDescriptor> windowArtifacts = allArtifacts.subList(
                            window.artifactStartOrdinal(),
                            window.artifactStartOrdinal() + window.artifactCount());
                    Flux<DataBuffer> windowStream = isEcManifest(windowArtifacts)
                            ? buildEcStripeStream(context, windowArtifacts, responseBufferFactory)
                            : buildOrdinaryArtifactStream(
                                    context, windowArtifacts, responseBufferFactory);
                    if (window.encryptionDescriptor().isPresent()) {
                        if (encryptionDecoderPort == null) {
                            return Flux.error(new IllegalStateException(
                                    "Committed windowed CRYPT descriptor requires an encryption decoder (wiring error)"));
                        }
                        windowStream = encryptionDecoderPort.decode(
                                windowStream, window.encryptionDescriptor().get());
                    }
                    if (window.compressionDescriptor().isPresent()) {
                        if (compressionDecoderPort == null) {
                            return Flux.error(new IllegalStateException(
                                    "Committed windowed COMPRESS descriptor requires a compression decoder (wiring error)"));
                        }
                        FramedCompressionDescriptor comp = window.compressionDescriptor().get();
                        windowStream = compressionDecoderPort.decode(
                                windowStream,
                                comp.algorithm(),
                                comp.decodedLength(),
                                comp.maxExpansionBytes(),
                                comp.frameDecodedLimit());
                    }
                    return verifyReassembledWindowStream(window, windowStream);
                }), 1)
                .doOnRequest(requested -> readPipelineObserver.downstreamRequested(
                        context.correlationId(), requested));

        return Mono.just(context
                .withResponseContent(assembled)
                .withStageDecision("chunk-reading",
                        "windowed-dedup-reassembly-windows=" + context.dedupWindows().size()
                                + ",manifest-schema-4-driven=true"));
    }

    private Flux<DataBuffer> buildOrdinaryArtifactStream(
            StorageContext context,
            List<StorageArtifactReferenceDescriptor> artifacts,
            DataBufferFactory responseBufferFactory) {
        return Flux.fromIterable(artifacts)
                .filter(artifact -> artifact.artifactKind() != StorageArtifactKind.EC_PARITY_SHARD)
                .index()
                .concatMap(indexed -> {
                    int ordinal = Math.toIntExact(indexed.getT1());
                    StorageArtifactReferenceDescriptor artifact = indexed.getT2();
                    return chunkStorePort.prepareReadBufferStream(artifact, responseBufferFactory)
                            .flatMapMany(content -> {
                                readPipelineObserver.chunkReadRequested(
                                        context.correlationId(), ordinal, artifact.chunkId());
                                java.util.concurrent.atomic.AtomicBoolean firstBlock =
                                        new java.util.concurrent.atomic.AtomicBoolean();
                                return limitArtifactBuffers(content, artifact)
                                        .doOnComplete(() -> readPipelineObserver.chunkVerified(
                                                context.correlationId(), ordinal, artifact.chunkId()))
                                        .doOnNext(ignored -> {
                                            if (firstBlock.compareAndSet(false, true)) {
                                                readPipelineObserver.responseChunkEmitted(
                                                        context.correlationId(), ordinal, artifact.chunkId());
                                            }
                                        });
                            });
                }, 1);
    }

    private Flux<DataBuffer> buildEcStripeStream(
            StorageContext context,
            List<StorageArtifactReferenceDescriptor> descriptors,
            DataBufferFactory responseBufferFactory) {
        Map<Long, List<StorageArtifactReferenceDescriptor>> byStripe = new LinkedHashMap<>();
        Set<Long> stripeIndices = new HashSet<>();
        for (StorageArtifactReferenceDescriptor artifact : descriptors) {
            if (!isEcShard(artifact)) {
                throw new IllegalStateException(
                        "EC read requires every manifest artifact to be a shard: "
                                + artifact.artifactKind());
            }
            EcShardLayout layout = artifact.ecShardLayout().orElseThrow(() ->
                    new IllegalStateException(
                            "EC read requires explicit layout; artifact order is not inferred"));
            stripeIndices.add(layout.stripeIndex());
            byStripe.computeIfAbsent(layout.stripeIndex(), ignored -> new ArrayList<>())
                    .add(artifact);
        }
        List<Long> orderedStripes = stripeIndices.stream().sorted().toList();
        return Flux.fromIterable(orderedStripes)
                .concatMap(stripeIndex -> {
                    List<StorageArtifactReferenceDescriptor> stripe = byStripe.get(stripeIndex);
                    ChunkId firstChunk = stripe.get(0).chunkId();
                    int ordinal = Math.toIntExact(stripeIndex);
                    readPipelineObserver.chunkReadRequested(
                            context.correlationId(), ordinal, firstChunk);
                    java.util.concurrent.atomic.AtomicBoolean firstBlock =
                            new java.util.concurrent.atomic.AtomicBoolean();
                    return reconstructStripe(context, stripeIndex, stripe)
                            .flatMapMany(result -> Flux.fromIterable(
                                    bufferForVerifiedStripe(responseBufferFactory, result)))
                            .doOnNext(ignored -> {
                                if (firstBlock.compareAndSet(false, true)) {
                                    readPipelineObserver.responseChunkEmitted(
                                            context.correlationId(), ordinal, firstChunk);
                                }
                            })
                            .doOnComplete(() -> readPipelineObserver.chunkVerified(
                                    context.correlationId(), ordinal, firstChunk));
                }, 1);
    }

    private static Flux<DataBuffer> verifyReassembledWindowStream(
            DedupTransformWindowDescriptor window, Flux<DataBuffer> decodedStream) {
        return Flux.defer(() -> {
            MessageDigest digest;
            try {
                digest = MessageDigest.getInstance("SHA-256");
            } catch (NoSuchAlgorithmException e) {
                return Flux.error(new IllegalStateException("SHA-256 unavailable", e));
            }
            java.util.concurrent.atomic.AtomicLong emittedLength =
                    new java.util.concurrent.atomic.AtomicLong();
            return decodedStream
                    .doOnNext(buffer -> {
                        emittedLength.addAndGet(buffer.readableByteCount());
                        try (DataBuffer.ByteBufferIterator it = buffer.readableByteBuffers()) {
                            while (it.hasNext()) {
                                digest.update(it.next());
                            }
                        }
                    })
                    .concatWith(Mono.defer(() -> {
                        long actualLength = emittedLength.get();
                        if (actualLength != window.logicalLength()) {
                            return Mono.error(new IllegalStateException(
                                    "DEDUP_REASSEMBLY length mismatch on window "
                                            + window.windowOrdinal()
                                            + ": expected " + window.logicalLength()
                                            + " but decoded " + actualLength));
                        }
                        String actualHex = HexFormat.of().formatHex(digest.digest());
                        if (!actualHex.equals(window.plaintextFingerprint().value())) {
                            return Mono.error(new IllegalStateException(
                                    "DEDUP_REASSEMBLY SHA-256 mismatch on window "
                                            + window.windowOrdinal()));
                        }
                        return Mono.empty();
                    }))
                    .doOnDiscard(DataBuffer.class, DataBufferUtils::release);
        });
    }

    private Mono<StorageContext> prepareOrdinaryChunkReading(
            StorageContext context, DataBufferFactory responseBufferFactory) {
        return Flux.fromIterable(context.chunkDescriptors())
                .filter(artifact -> artifact.artifactKind() != StorageArtifactKind.EC_PARITY_SHARD)
                .index()
                .concatMap(indexed -> {
                    int ordinal = Math.toIntExact(indexed.getT1());
                    StorageArtifactReferenceDescriptor artifact = indexed.getT2();
                    return chunkStorePort.prepareReadBufferStream(
                            artifact, responseBufferFactory)
                        .map(content -> new PreparedArtifactRead(ordinal, artifact, content));
                }, 1)
                .collect(java.util.stream.Collectors.toUnmodifiableList())
                .map(prepared -> {
                    Flux<DataBuffer> readableChunks = Flux.fromIterable(prepared)
                            .concatMap(artifactRead -> Flux.defer(() -> {
                                StorageArtifactReferenceDescriptor artifact = artifactRead.artifact();
                                readPipelineObserver.chunkReadRequested(
                                        context.correlationId(), artifactRead.ordinal(), artifact.chunkId());
                                java.util.concurrent.atomic.AtomicBoolean firstBlock =
                                        new java.util.concurrent.atomic.AtomicBoolean();
                                return limitArtifactBuffers(artifactRead.content(), artifact)
                                        .doOnComplete(() -> readPipelineObserver.chunkVerified(
                                                context.correlationId(), artifactRead.ordinal(), artifact.chunkId()))
                                        .doOnNext(ignored -> {
                                            if (firstBlock.compareAndSet(false, true)) {
                                                readPipelineObserver.responseChunkEmitted(
                                                        context.correlationId(), artifactRead.ordinal(), artifact.chunkId());
                                            }
                                        });
                            }), 1)
                            .doOnRequest(requested -> readPipelineObserver.downstreamRequested(
                                    context.correlationId(), requested));
                    return context
                            .withResponseContent(readableChunks)
                            .withStageDecision("chunk-reading",
                                    "prepared-artifact-handles=" + prepared.size()
                                            + ",manifest-order-prefetch=1");
                });
    }

    private boolean isEcManifest(List<StorageArtifactReferenceDescriptor> descriptors) {
        return descriptors.stream().anyMatch(ReactiveStorageOrchestrator::isEcShard);
    }

    private static boolean isEcShard(StorageArtifactReferenceDescriptor artifact) {
        return isEcShard(artifact.artifactKind());
    }

    /**
     * Inverts a committed ERASURE_CODING boundary (REQ-TRANSFORM-001 EC_REASSEMBLY).
     * Every stripe is reconstructed from exactly k checksum-valid survivors driven by the
     * committed schema-3 manifest descriptor (never the current catalog), before any
     * DECRYPT/DECOMPRESS step. Reads only the k data shards per stripe as survivors and lets
     * the bounded decoder regenerate/verify the m parity shards, so each stripe stays bounded
     * and the whole object is never materialized.
     */
    private Mono<StorageContext> prepareEcChunkReading(
            StorageContext context, DataBufferFactory responseBufferFactory) {
        List<StorageArtifactReferenceDescriptor> descriptors = context.chunkDescriptors();
        if (descriptors.isEmpty()) {
            throw new IllegalStateException(
                    "Committed EC manifest has no referenced artifacts");
        }
        Map<Long, List<StorageArtifactReferenceDescriptor>> byStripe = new LinkedHashMap<>();
        Set<Long> stripeIndices = new HashSet<>();
        for (StorageArtifactReferenceDescriptor artifact : descriptors) {
            if (!isEcShard(artifact)) {
                throw new IllegalStateException(
                        "EC read requires every manifest artifact to be a shard: "
                                + artifact.artifactKind());
            }
            EcShardLayout layout = artifact.ecShardLayout().orElseThrow(() ->
                    new IllegalStateException(
                            "EC read requires explicit schema-3 layout; artifact order is not inferred"));
            stripeIndices.add(layout.stripeIndex());
            byStripe.computeIfAbsent(layout.stripeIndex(), ignored -> new ArrayList<>()).add(artifact);
        }
        List<Long> orderedStripes = stripeIndices.stream().sorted().toList();
        Flux<DataBuffer> logicalStream = Flux.fromIterable(orderedStripes)
                .concatMap(stripeIndex -> {
                    List<StorageArtifactReferenceDescriptor> stripe = byStripe.get(stripeIndex);
                    ChunkId firstChunk = stripe.get(0).chunkId();
                    int ordinal = Math.toIntExact(stripeIndex);
                    readPipelineObserver.chunkReadRequested(
                            context.correlationId(), ordinal, firstChunk);
                    java.util.concurrent.atomic.AtomicBoolean firstBlock =
                            new java.util.concurrent.atomic.AtomicBoolean();
                    return reconstructStripe(context, stripeIndex, stripe)
                            .flatMapMany(result -> Flux.fromIterable(
                                    bufferForVerifiedStripe(responseBufferFactory, result)))
                            .doOnNext(ignored -> {
                                if (firstBlock.compareAndSet(false, true)) {
                                    readPipelineObserver.responseChunkEmitted(
                                            context.correlationId(), ordinal, firstChunk);
                                }
                            })
                            .doOnComplete(() -> readPipelineObserver.chunkVerified(
                                    context.correlationId(), ordinal, firstChunk));
                }, 1)
                .doOnRequest(requested -> readPipelineObserver.downstreamRequested(
                        context.correlationId(), requested));
        return Mono.just(context
                .withResponseContent(logicalStream)
                .withStageDecision("chunk-reading",
                        "ec-reassembly-stripes=" + orderedStripes.size()
                                + ",manifest-schema-3-driven=true"));
    }

    /**
     * Reconstructs one stripe from its committed schema-3 shard set. The k data shards are
     * read as survivors (each checksum-validated by the decoder) and the m parity shards are
     * declared unavailable so the bounded decoder regenerates and verifies them against the
     * committed checksums before returning the logical stripe bytes.
     */
    private Mono<BoundedEcReconstructionPort.VerifiedStripe> reconstructStripe(
            StorageContext context,
            long stripeIndex,
            List<StorageArtifactReferenceDescriptor> stripeArtifacts) {
        EcShardLayout layout = stripeArtifacts.get(0).ecShardLayout().orElseThrow(() ->
                new IllegalStateException(
                        "EC stripe is missing explicit schema-3 layout"));
        int dataBlocks = layout.dataBlocks();
        int parityBlocks = layout.parityBlocks();
        int exactShardSet = dataBlocks + parityBlocks;
        // Bounded-read guard (RQR-S3-003): reject a committed EC stripe whose descriptor set
        // exceeds the exact k+m shard set BEFORE any unbounded materialization. The survivors
        // collectList() below is therefore bounded to at most k shards per stripe (k * 1 MiB).
        if (stripeArtifacts.size() > exactShardSet) {
            throw new IllegalStateException(
                    "Committed EC stripe " + stripeIndex + " exceeds the exact bounded k+m="
                            + exactShardSet + " shard set (" + stripeArtifacts.size()
                            + "); bounded read rejects oversized EC shard sets before materialization");
        }
        // RQR-S3-004 per-shard byte-size gate: reject any committed shard whose stored size is
        // not the bounded 1-MiB shard size BEFORE reading/allocating any bytes, so the read path
        // never allocates more than the committed bounded shard size (k * 1 MiB per stripe).
        for (StorageArtifactReferenceDescriptor artifact : stripeArtifacts) {
            if (artifact.storedSize() != EcShardLayout.SHARD_SIZE_BYTES) {
                throw new IllegalStateException(
                        "Committed EC shard " + artifact.ecShardLayout().orElseThrow().shardIndex()
                                + " stored length " + artifact.storedSize()
                                + " != bounded 1-MiB shard size " + EcShardLayout.SHARD_SIZE_BYTES
                                + "; read path rejects an oversized shard before any byte allocation");
            }
        }
        // RQR-S3-004 survivor-cap gate: reject a stripe whose data-shard survivor count is not
        // exactly k BEFORE building survivor arrays, so an inconsistent layout can never retain
        // up to k+m survivor arrays before decoder rejection.
        int survivorCandidateCount = (int) stripeArtifacts.stream()
                .filter(artifact -> !artifact.ecShardLayout().orElseThrow().parity())
                .count();
        if (survivorCandidateCount != dataBlocks) {
            throw new IllegalStateException(
                    "Committed EC stripe " + stripeIndex + " declares " + survivorCandidateCount
                            + " data-shard survivors, not exactly k=" + dataBlocks
                            + "; read path rejects an inconsistent survivor set before materialization");
        }
        Set<Integer> unavailable = stripeArtifacts.stream()
                .filter(artifact -> artifact.ecShardLayout().orElseThrow().parity())
                .map(artifact -> artifact.ecShardLayout().orElseThrow().shardIndex())
                .collect(java.util.stream.Collectors.toSet());
        return Flux.fromIterable(stripeArtifacts)
                .concatMap(artifact -> {
                    EcShardLayout shardLayout = artifact.ecShardLayout().orElseThrow();
                    int shardIndex = shardLayout.shardIndex();
                    if (unavailable.contains(shardIndex)) {
                        // Parity shard is regenerated and checksum-validated by the decoder; it is
                        // not a survivor for the healthy k-data-shard stripe read.
                        return Mono.empty();
                    }
                    return chunkStorePort.read(artifact)
                            .map(bytes -> new BoundedEcReconstructionPort.ShardSurvivor(
                                    shardIndex, bytes));
                }, 1)
                .collectList()
                .flatMap(survivors -> {
                    if (survivors.size() != dataBlocks) {
                        return Mono.error(new com.example.magrathea.storageengine.application.exception.EcReconstructionException(
                                com.example.magrathea.storageengine.application.exception.EcReconstructionException.Reason.INSUFFICIENT_SURVIVORS,
                                "EC stripe " + stripeIndex + " requires k=" + dataBlocks
                                        + " checksum-valid survivors; found " + survivors.size()));
                    }
                    if (ecReconstructionPort == null) {
                        return Mono.error(new IllegalStateException(
                                "Committed ERASURE_CODING descriptor requires an EC reconstruction port (wiring error)"));
                    }
                    BoundedEcReconstructionPort.VerifiedStripe healthyFastPath =
                            tryAssembleHealthyDataStripe(
                                    stripeIndex, layout.stripeLogicalLength(), dataBlocks, survivors);
                    if (healthyFastPath != null) {
                        return Mono.just(healthyFastPath);
                    }
                    BoundedEcReconstructionPort.ReconstructionRequest request =
                            new BoundedEcReconstructionPort.ReconstructionRequest(
                                    3,
                                    stripeIndex,
                                    stripeArtifacts,
                                    survivors,
                                    unavailable);
                    return ecReconstructionPort.reconstruct(request)
                            .map(BoundedEcReconstructionPort.ReconstructionResult::verifiedStripe);
                });
    }

    private static List<DataBuffer> bufferForVerifiedStripe(
            DataBufferFactory responseBufferFactory,
            BoundedEcReconstructionPort.VerifiedStripe result) {
        // The logical stripe is a bounded per-stripe output (at most k shard sizes); it is
        // emitted as one response-native buffer per stripe without whole-object materialization.
        return List.of(responseBufferFactory.wrap(result.logicalBytes()));
    }

    private static BoundedEcReconstructionPort.VerifiedStripe tryAssembleHealthyDataStripe(
            long stripeIndex,
            long stripeLogicalLength,
            int dataBlocks,
            List<BoundedEcReconstructionPort.ShardSurvivor> survivors) {
        int shardSize = Math.toIntExact(EcShardLayout.SHARD_SIZE_BYTES);
        byte[][] orderedData = new byte[dataBlocks][];
        long snapshotBytes = 0L;
        for (BoundedEcReconstructionPort.ShardSurvivor survivor : survivors) {
            int idx = survivor.shardIndex();
            if (idx < 0 || idx >= dataBlocks || orderedData[idx] != null) {
                return null;
            }
            byte[] bytes = survivor.bytes();
            if (bytes == null || bytes.length != shardSize) {
                return null;
            }
            orderedData[idx] = bytes;
            snapshotBytes += bytes.length;
        }
        int logicalLen = Math.toIntExact(stripeLogicalLength);
        byte[] logicalStripe = new byte[logicalLen];
        int outOffset = 0;
        for (int i = 0; i < dataBlocks && outOffset < logicalLen; i++) {
            int copied = Math.min(shardSize, logicalLen - outOffset);
            System.arraycopy(orderedData[i], 0, logicalStripe, outOffset, copied);
            outOffset += copied;
        }
        BoundedEcReconstructionPort.WorkspaceUsage workspace =
                new BoundedEcReconstructionPort.WorkspaceUsage(
                        dataBlocks,
                        shardSize,
                        logicalLen,
                        dataBlocks,
                        dataBlocks,
                        snapshotBytes,
                        logicalLen,
                        0,
                        0);
        return new BoundedEcReconstructionPort.VerifiedStripe(
                stripeIndex, stripeLogicalLength, logicalStripe, workspace);
    }

    private Mono<StorageContext> prepareResponseStreaming(StorageContext context) {
        // Invert a committed COMPRESS boundary on the read path, driven by the committed
        // descriptor recorded with the manifest (never the current catalog). The framed artifact
        // stream is decoded before response emission; logical length and plaintext ETag remain
        // distinct from the stored encoded length.
        Flux<DataBuffer> stream = context.responseContent().orElseThrow();
        if (!context.dedupWindows().isEmpty()) {
            Flux<DataBuffer> observedWindowed = stream
                    .onErrorResume(error -> storageEventPublisher.publish(
                                    lazyReadFailed(context, error))
                            .thenMany(Flux.error(error)));
            return Mono.just(context
                    .withResponseContent(observedWindowed)
                    .withStageDecision("response-streaming",
                            "deferred-flux,windowed-dedup-reassembly="
                                    + context.dedupWindows().size()));
        }
        // Inverse CRYPT (ADR 0095 §5): authenticated decryption precedes decompression, driven
        // by the committed encryption descriptor (never the current catalog). A committed CRYPT
        // descriptor with a missing decoder fails loudly as a wiring error.
        java.util.Optional<com.example.magrathea.storageengine.application.port.EncryptionDescriptor> encryption =
                context.encryptionDescriptor();
        if (encryption.isPresent()) {
            if (encryptionDecoderPort == null) {
                throw new IllegalStateException(
                        "Committed CRYPT descriptor requires an encryption decoder (wiring error)");
            }
            stream = encryptionDecoderPort.decode(stream, encryption.get());
        }
        java.util.Optional<FramedCompressionDescriptor> compression = context.compressionDescriptor();
        if (compression.isPresent()) {
            FramedCompressionDescriptor descriptor = compression.get();
            stream = compressionDecoderPort.decode(
                    stream,
                    descriptor.algorithm(),
                    descriptor.decodedLength(),
                    descriptor.maxExpansionBytes(),
                    descriptor.frameDecodedLimit());
        }
        Flux<DataBuffer> observedResponse = stream
                .onErrorResume(error -> storageEventPublisher.publish(lazyReadFailed(context, error))
                        .thenMany(Flux.error(error)));
        return Mono.just(context
                .withResponseContent(observedResponse)
                .withStageDecision("response-streaming",
                        "deferred-flux"
                                + (encryption.isPresent()
                                        ? ",decrypt=" + encryption.get().algorithm() : "")
                                + (compression.isPresent()
                                        ? ",decompress=" + compression.get().algorithm() : "")));
    }

    private static Optional<String> manifestIdValue(StorageContext context) {
        return context.manifestId().map(manifestId -> manifestId.value().toString());
    }

    private static com.example.magrathea.storageengine.application.pipeline.StorageEvent.StageFailed lazyReadFailed(
            StorageContext context,
            Throwable error) {
        return new com.example.magrathea.storageengine.application.pipeline.StorageEvent.StageFailed(
                context.operation(),
                context.correlationId(),
                "chunk-reading",
                context.bucketName(),
                context.objectKey(),
                manifestIdValue(context),
                java.time.Instant.now(),
                java.time.Duration.ZERO,
                error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage(),
                StorageEventMeasurements.failure());
    }

    private record PreparedArtifactRead(
            int ordinal,
            StorageArtifactReferenceDescriptor artifact,
            Flux<DataBuffer> content) {
    }

    private record NamedStorageStage(
            String name,
            StorageOperation operation,
            Function<StorageContext, Mono<StorageContext>> action) implements StorageStage {
        @Override
        public Mono<StorageContext> execute(StorageContext context) {
            return action.apply(context);
        }
    }

    private static Flux<DataBuffer> limitArtifactBuffers(
            Flux<DataBuffer> content, StorageArtifactReferenceDescriptor artifact) {
        if (artifact.artifactKind() != StorageArtifactKind.EC_DATA_SHARD) {
            return content;
        }
        return Flux.defer(() -> {
            java.util.concurrent.atomic.AtomicLong remaining =
                    new java.util.concurrent.atomic.AtomicLong(artifact.originalSize());
            return content.<DataBuffer>handle((block, sink) -> {
                long available = remaining.get();
                if (available <= 0) {
                    DataBufferUtils.release(block);
                    return;
                }
                int readable = block.readableByteCount();
                int emitted = Math.toIntExact(Math.min(available, readable));
                remaining.addAndGet(-emitted);
                if (emitted == readable) {
                    sink.next(block);
                } else {
                    DataBuffer slice = block.retainedSlice(block.readPosition(), emitted);
                    DataBufferUtils.release(block);
                    sink.next(slice);
                }
            }).doOnDiscard(DataBuffer.class, DataBufferUtils::release);
        });
    }

    private static byte[] copyAndRelease(DataBuffer buffer) {
        try {
            byte[] bytes = new byte[buffer.readableByteCount()];
            buffer.read(bytes);
            return bytes;
        } finally {
            DataBufferUtils.release(buffer);
        }
    }

    private StepExecutionRecord buildExecutedStep(
            StepId stepId, StepOutcome outcome,
            ContentHash inputHash, ContentHash outputHash) {
        return new StepExecutionRecord(
                stepId, StepExecutionStatus.EXECUTED,
                Optional.of(outcome),
                Optional.of(ChecksumCalculationResult.of(inputHash)),
                Optional.of(AlterationResult.notApplied()),
                Optional.of(ChecksumVerificationResult.verified()),
                Optional.empty(),
                Optional.of(inputHash),
                Optional.of(outputHash));
    }

    private StepExecutionRecord buildSkippedStep(StepId stepId, ContentHash inputHash) {
        return new StepExecutionRecord(
                stepId, StepExecutionStatus.SKIPPED,
                Optional.empty(),
                Optional.of(ChecksumCalculationResult.of(inputHash)),
                Optional.of(AlterationResult.notApplied()),
                Optional.of(ChecksumVerificationResult.verified()),
                Optional.empty(),
                Optional.of(inputHash),
                Optional.of(inputHash));
    }

    private List<StorageArtifactReferenceDescriptor> buildDescriptors(
            StorageContext context,
            List<PersistedArtifactTrace> persistedArtifacts,
            long ecInputLength) {
        validateEcTraceSet(
                context.plan().orElseThrow(),
                ecInputLength,
                persistedArtifacts);
        List<StorageArtifactReferenceDescriptor> descriptors = new ArrayList<>();
        for (PersistedArtifactTrace persistedArtifact : persistedArtifacts) {
            ChunkPersistenceTrace trace = persistedArtifact.persistenceTrace();
            List<StepChecksumDescriptor> stepChecksums = new ArrayList<>();
            for (StepExecutionRecord step : trace.steps()) {
                stepChecksums.add(StepChecksumDescriptor.of(
                        step.stepId(),
                        step.inputChecksum().orElseThrow(),
                        step.outputChecksum().orElseThrow()));
            }
            ContentHash finalChecksum = trace.finalChecksum();
            List<com.example.magrathea.storageengine.domain.valueobject.NodeId> locations =
                    trace.steps().get(5)
                            .operationOutcome()
                            .filter(o -> o instanceof StepOutcome.StoreOutcome)
                            .map(o -> ((StepOutcome.StoreOutcome) o).locations())
                            .orElse(List.of());

            long storedSize = trace.steps().get(5)
                    .operationOutcome()
                    .filter(o -> o instanceof StepOutcome.StoreOutcome)
                    .map(o -> ((StepOutcome.StoreOutcome) o).storedSize())
                    .orElse(trace.originalSize());

            descriptors.add(new StorageArtifactReferenceDescriptor(
                    trace.artifactKind(),
                    trace.chunkId(),
                    trace.fingerprint(),
                    trace.originalSize(),
                    storedSize,
                    stepChecksums,
                    finalChecksum,
                    locations,
                    persistedArtifact.ecShardLayout()));
        }
        return List.copyOf(descriptors);
    }

    private Optional<EcShardLayout> validatedEcShardLayout(
            StorageTrace storageTrace,
            PersistencePlan plan,
            StorageArtifactKind artifactKind) {
        boolean ecShard = isEcShard(artifactKind);
        if (!ecShard) {
            if (storageTrace.ecShardLayout().isPresent()) {
                throw new IllegalStateException(
                        "Non-EC storage trace carries EC shard layout: " + artifactKind);
            }
            return Optional.empty();
        }

        EcShardLayout layout = storageTrace.ecShardLayout().orElseThrow(() ->
                new IllegalStateException(
                        "Persisted EC shard is missing explicit layout; emission order is not inferred"));
        var config = plan.effectivePolicy().erasureCoding().orElseThrow(() ->
                new IllegalStateException(
                        "Persisted EC shard has no effective erasure-coding policy"));
        if (layout.dataBlocks() != config.dataBlocks()
                || layout.parityBlocks() != config.parityBlocks()) {
            throw new IllegalStateException(
                    "Persisted EC shard layout contradicts the effective k+m policy");
        }

        StorageArtifactKind expectedKind = layout.parity()
                ? StorageArtifactKind.EC_PARITY_SHARD
                : StorageArtifactKind.EC_DATA_SHARD;
        if (artifactKind != expectedKind) {
            throw new IllegalStateException(
                    "Persisted EC shard layout contradicts its artifact kind");
        }
        long expectedOriginalSize = layout.parity()
                ? 0L
                : Math.max(0L, Math.min(
                        EcShardLayout.SHARD_SIZE_BYTES,
                        layout.stripeLogicalLength()
                                - (long) layout.shardIndex()
                                * EcShardLayout.SHARD_SIZE_BYTES));
        if (storageTrace.originalSize() != expectedOriginalSize) {
            throw new IllegalStateException(
                    "Persisted EC shard logical size contradicts its explicit stripe layout");
        }
        if (storageTrace.storedSize() != EcShardLayout.SHARD_SIZE_BYTES) {
            throw new IllegalStateException(
                    "Persisted EC shard stored size contradicts the fixed shard geometry");
        }
        if (storageTrace.locations().isEmpty()) {
            throw new IllegalStateException(
                    "Persisted EC shard has no ordered node or device identity");
        }
        return Optional.of(layout);
    }

    private void validateEcTraceSet(
            PersistencePlan plan,
            long objectLogicalLength,
            List<PersistedArtifactTrace> persistedArtifacts) {
        List<PersistedArtifactTrace> ecArtifacts = persistedArtifacts.stream()
                .filter(artifact -> isEcShard(artifact.persistenceTrace().artifactKind()))
                .toList();
        if (ecArtifacts.isEmpty()) {
            return;
        }
        if (ecArtifacts.size() != persistedArtifacts.size()) {
            throw new IllegalStateException(
                    "EC persistence produced a mixture of shard and non-shard traces");
        }

        var config = plan.effectivePolicy().erasureCoding().orElseThrow(() ->
                new IllegalStateException(
                        "Persisted EC shards have no effective erasure-coding policy"));
        int artifactsPerStripe = config.dataBlocks() + config.parityBlocks();
        long stripeCapacity = Math.multiplyExact(
                (long) config.dataBlocks(), EcShardLayout.SHARD_SIZE_BYTES);
        // The HTTP adapter currently uses 0 when Content-Length is absent, while a true
        // empty upload produces no EC traces. For a non-empty EC trace set, only a positive
        // request length is authoritative; otherwise the explicit stripe layouts own length.
        boolean objectLogicalLengthKnown = objectLogicalLength > 0;
        long expectedStripeCount = objectLogicalLengthKnown
                ? (objectLogicalLength == 0
                        ? 0
                        : Math.addExact(objectLogicalLength, stripeCapacity - 1) / stripeCapacity)
                : -1;
        Map<Long, List<PersistedArtifactTrace>> byStripe = new LinkedHashMap<>();
        for (PersistedArtifactTrace artifact : ecArtifacts) {
            EcShardLayout layout = artifact.ecShardLayout().orElseThrow(() ->
                    new IllegalStateException(
                            "Persisted EC shard is missing explicit layout"));
            byStripe.computeIfAbsent(layout.stripeIndex(), ignored -> new ArrayList<>())
                    .add(artifact);
        }

        if (objectLogicalLengthKnown && byStripe.size() != expectedStripeCount) {
            throw new IllegalStateException(
                    "Persisted EC stripe count contradicts the object's logical length");
        }
        long validatedStripeCount = objectLogicalLengthKnown
                ? expectedStripeCount
                : byStripe.size();
        for (Map.Entry<Long, List<PersistedArtifactTrace>> stripeEntry : byStripe.entrySet()) {
            long stripeIndex = stripeEntry.getKey();
            if (stripeIndex < 0 || stripeIndex >= validatedStripeCount) {
                throw new IllegalStateException(
                        "Persisted EC stripe index contradicts the object's logical length: "
                                + stripeIndex);
            }
            List<PersistedArtifactTrace> stripe = stripeEntry.getValue();
            if (stripe.size() != artifactsPerStripe) {
                throw new IllegalStateException(
                        "Persisted EC stripe " + stripeEntry.getKey()
                                + " does not contain exactly k+m=" + artifactsPerStripe + " shards");
            }
            Set<Integer> shardIndices = new HashSet<>();
            long stripeLogicalLength = -1;
            long declaredDataLength = 0;
            for (PersistedArtifactTrace artifact : stripe) {
                EcShardLayout layout = artifact.ecShardLayout().orElseThrow();
                if (!shardIndices.add(layout.shardIndex())) {
                    throw new IllegalStateException(
                            "Persisted EC stripe contains duplicate shard index "
                                    + layout.shardIndex());
                }
                if (stripeLogicalLength < 0) {
                    stripeLogicalLength = layout.stripeLogicalLength();
                } else if (stripeLogicalLength != layout.stripeLogicalLength()) {
                    throw new IllegalStateException(
                            "Persisted EC stripe carries contradictory logical lengths");
                }
                if (!layout.parity()) {
                    declaredDataLength += artifact.persistenceTrace().originalSize();
                }
            }
            for (int shardIndex = 0; shardIndex < artifactsPerStripe; shardIndex++) {
                if (!shardIndices.contains(shardIndex)) {
                    throw new IllegalStateException(
                            "Persisted EC stripe is missing explicit shard index " + shardIndex);
                }
            }
            if (declaredDataLength != stripeLogicalLength) {
                throw new IllegalStateException(
                        "Persisted EC stripe logical length contradicts its data-shard sizes");
            }
            if (objectLogicalLengthKnown) {
                long expectedStripeLogicalLength = Math.min(
                        stripeCapacity,
                        objectLogicalLength - Math.multiplyExact(stripeIndex, stripeCapacity));
                if (stripeLogicalLength != expectedStripeLogicalLength) {
                    throw new IllegalStateException(
                            "Persisted EC stripe logical length contradicts its explicit stripe index");
                }
            } else if (stripeIndex < validatedStripeCount - 1
                    && stripeLogicalLength != stripeCapacity) {
                throw new IllegalStateException(
                        "Non-final EC stripe is short while object length is streaming-unknown");
            }
        }
        if (!objectLogicalLengthKnown) {
            for (long stripeIndex = 0; stripeIndex < validatedStripeCount; stripeIndex++) {
                if (!byStripe.containsKey(stripeIndex)) {
                    throw new IllegalStateException(
                            "Persisted streaming EC layout is missing stripe index " + stripeIndex);
                }
            }
        }
    }

    private static boolean isEcShard(StorageArtifactKind artifactKind) {
        return artifactKind == StorageArtifactKind.EC_DATA_SHARD
                || artifactKind == StorageArtifactKind.EC_PARITY_SHARD;
    }

    private StorageArtifactKind artifactKindFor(StorageTrace trace) {
        return switch (trace.unitKind()) {
            case "file", "whole-object" -> StorageArtifactKind.WHOLE_OBJECT;
            case "chunk" -> StorageArtifactKind.DEDUP_CHUNK;
            case "ec-stripe" -> StorageArtifactKind.EC_STRIPE;
            case "ec-data-shard" -> StorageArtifactKind.EC_DATA_SHARD;
            case "ec-parity-shard" -> StorageArtifactKind.EC_PARITY_SHARD;
            case "part" -> StorageArtifactKind.MULTIPART_PART;
            default -> throw new IllegalArgumentException(
                    "Unsupported storage trace unit kind: " + trace.unitKind());
        };
    }

    private StorageArtifactKind artifactKindFor(StorageContext context) {
        CompleteUploadCommand command = context.command().orElseThrow();
        PersistencePlan plan = context.plan().orElseThrow();
        if (command.uploadMode() == com.example.magrathea.storageengine.domain.valueobject.UploadMode.MULTIPART) {
            return StorageArtifactKind.MULTIPART_PART;
        }
        if (stepIsExecuted(plan, StepId.DEDUP)) {
            return StorageArtifactKind.DEDUP_CHUNK;
        }
        if (stepIsExecuted(plan, StepId.ERASURE_CODING)) {
            return StorageArtifactKind.EC_STRIPE;
        }
        return StorageArtifactKind.WHOLE_OBJECT;
    }

    private List<PolicyDecision> buildPolicyDecisions(PersistencePlan plan) {
        List<PolicyDecision> decisions = new ArrayList<>();
        for (var step : plan.steps()) {
            PolicyDecisionStatus status;
            PolicyDecisionReason reason;
            switch (step.expectedStatus()) {
                case EXECUTED -> {
                    status = PolicyDecisionStatus.ENABLED;
                    boolean s3EnvelopeSseOnly = step.stepId() == StepId.CRYPT
                            && step.config()
                                    .filter(StepConfig.CryptStepConfig.class::isInstance)
                                    .map(StepConfig.CryptStepConfig.class::cast)
                                    .map(c -> !c.config().algorithm().isStoragePolicyCrypt()
                                            || c.config().keyReference().isEmpty())
                                    .orElse(false);
                    reason = s3EnvelopeSseOnly
                            ? PolicyDecisionReason.of(
                                    "S3_SSE_DELEGATED",
                                    "S3 envelope encryption applied outside storage-policy CRYPT")
                            : PolicyDecisionReason.of("ENABLED", "Feature is enabled in policy");
                }
                case SKIPPED -> {
                    status = PolicyDecisionStatus.DISABLED;
                    reason = PolicyDecisionReason.of("DISABLED", "Feature is disabled in policy");
                }
                case BYPASSED -> {
                    status = PolicyDecisionStatus.BYPASSED;
                    reason = PolicyDecisionReason.of("BYPASSED", "Feature bypassed by request context");
                }
                default -> throw new IllegalStateException("Unknown status: " + step.expectedStatus());
            }
            decisions.add(PolicyDecision.of(step.stepId(), status, reason));
        }
        return decisions;
    }

}
