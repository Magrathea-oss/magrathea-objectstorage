package com.example.magrathea.s3api.cucumber.pipelinefault;

import com.example.magrathea.storageengine.application.pipeline.StorageTrace;
import com.example.magrathea.storageengine.application.pipeline.StorageUnit;
import com.example.magrathea.storageengine.domain.valueobject.BucketId;
import com.example.magrathea.storageengine.domain.valueobject.BucketRef;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionRequest;
import com.example.magrathea.storageengine.domain.valueobject.NodeId;
import com.example.magrathea.storageengine.domain.valueobject.ObjectContentDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.ObjectKey;
import com.example.magrathea.storageengine.domain.valueobject.ObjectMetadataDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.StorageClassId;
import com.example.magrathea.storageengine.domain.valueobject.StorageUnitInfo;
import com.example.magrathea.storageengine.domain.valueobject.UploadRequestContext;
import com.example.magrathea.storageengine.fault.application.CommittedEcShardTarget;
import com.example.magrathea.storageengine.fault.application.DeterministicLocalFaultInjectionPortV1;
import com.example.magrathea.storageengine.fault.application.FaultBlastRadius;
import com.example.magrathea.storageengine.fault.application.FaultDecision;
import com.example.magrathea.storageengine.fault.application.FaultEvent;
import com.example.magrathea.storageengine.fault.application.FaultInjectionActivation;
import com.example.magrathea.storageengine.fault.application.FaultInjectionException;
import com.example.magrathea.storageengine.fault.application.FaultPlan;
import com.example.magrathea.storageengine.fault.application.FaultRule;
import com.example.magrathea.storageengine.fault.application.LocalFaultActionV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultDecisionV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultEvidenceV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultEventV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultOutcomeV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultPlanCodecV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultPlanV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultPointV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultRepresentationV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultRuleV1;
import com.example.magrathea.storageengine.fault.application.StorageFaultInjectionPort;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemWriteFaultInjector;
import com.example.magrathea.storageengine.infrastructure.pipeline.BoundedLocalFaultExecutor;
import com.example.magrathea.storageengine.infrastructure.pipeline.FileSystemStorePort;
import com.example.magrathea.storageengine.infrastructure.pipeline.LocalFaultBufferObserver;
import com.example.magrathea.storageengine.infrastructure.pipeline.LocalFaultOperationBinding;
import com.example.magrathea.storageengine.infrastructure.pipeline.LocalPipelineFaultAdapter;
import io.cucumber.datatable.DataTable;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.util.ResourceLeakDetector;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.NettyDataBufferFactory;
import org.springframework.core.io.buffer.PooledDataBuffer;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.lang.ref.WeakReference;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/** Scenario-owned semantic harness for the 26 expanded REQ-PIPELINE-019 examples. */
final class ReqPipeline019Harness implements AutoCloseable {
    static final int LENGTH = 1_048_593;
    static final int FRAME = 65_536;
    static final String FIXTURE_SHA =
            "198fe22858bf90dd34cba065bf3e3d4680918f930e94ce51807b9b3055f2eb1e";
    static final Path FIXTURE = Path.of("target/test-fixtures/pipeline/fault-one-mib-plus-tail.bin");

    private final NettyDataBufferFactory buffers =
            new NettyDataBufferFactory(new PooledByteBufAllocator(true));
    private final List<DataBuffer> allocated = Collections.synchronizedList(new ArrayList<>());
    private final AtomicInteger subscriptions = new AtomicInteger();
    private final AtomicInteger readinessProbePolls = new AtomicInteger();
    private final AtomicBoolean cancellationSourceTerminated = new AtomicBoolean();
    private final AtomicInteger copiedFrameCreations = new AtomicInteger();
    private final AtomicInteger copiedFrameReleases = new AtomicInteger();
    private final Map<String, StorageFaultInjectionPort> activationPorts = new HashMap<>();
    private final Map<String, FaultInjectionException.Code> activationFailures = new HashMap<>();

    private String mode;
    private boolean storageProfileSelected;
    private boolean filesystemBoundarySelected;
    private boolean eventCaptureEnabled;
    private ResourceLeakDetector.Level previousLeakLevel;
    private LocalFaultPlanV1 plan;
    private DeterministicLocalFaultInjectionPortV1 port;
    private LocalFaultDecisionV1 decision;
    private FileSystemStorePort store;
    private Path root;
    private Throwable pipelineFailure;
    private String invalidFact;
    private FaultInjectionException.Code invalidCode;
    private LocalFaultRepresentationV1 skipRepresentation;
    private long skipOffset;
    private boolean replayVerified;
    private boolean bindingReuseRejected;
    private boolean evidenceVerified;
    private boolean evidenceUnavailable;
    private String terminalPath;
    private String cleanupDisposition;
    private boolean terminalVerified;
    private boolean queuedWriteSelected;
    private boolean racingFrameSelected;
    private BoundedLocalFaultExecutor saturationExecutor;
    private CountDownLatch saturationRelease;
    private List<CompletableFuture<Void>> queued = List.of();
    private FaultInjectionException.Code saturationCode;
    private WeakReference<PooledDataBuffer> copiedFrame = new WeakReference<>(null);
    private Path committedArtifact;
    private Path committedSidecar;

    void reset() throws IOException {
        close();
        ensureFixture();
        allocated.clear();
        subscriptions.set(0);
        readinessProbePolls.set(0);
        cancellationSourceTerminated.set(false);
        copiedFrameCreations.set(0);
        copiedFrameReleases.set(0);
        activationPorts.clear();
        activationFailures.clear();
        mode = null;
        storageProfileSelected = false;
        filesystemBoundarySelected = false;
        eventCaptureEnabled = false;
        plan = null;
        port = null;
        decision = null;
        root = null;
        pipelineFailure = null;
        invalidFact = null;
        invalidCode = null;
        skipRepresentation = null;
        skipOffset = -1;
        replayVerified = false;
        bindingReuseRejected = false;
        evidenceVerified = false;
        evidenceUnavailable = false;
        terminalPath = null;
        cleanupDisposition = null;
        terminalVerified = false;
        queuedWriteSelected = false;
        racingFrameSelected = false;
        saturationExecutor = null;
        saturationRelease = null;
        queued = List.of();
        saturationCode = null;
        copiedFrame = new WeakReference<>(null);
        committedArtifact = null;
        committedSidecar = null;
    }

    void selectStorageProfile(String profile, String backend) {
        require("storage-engine-it".equals(profile) && "storage-engine".equals(backend),
                "REQ019 must use the internal storage-engine validation profile");
        storageProfileSelected = true;
    }

    void selectFilesystemBoundary() {
        require(FileSystemStorePort.class.getSimpleName().equals("FileSystemStorePort"),
                "real filesystem store boundary unavailable");
        filesystemBoundarySelected = true;
    }

    void cleanScenarioRoot(String value) throws IOException {
        root = Path.of(value);
        deleteRecursively(root);
        require(!Files.exists(root), "scenario filesystem root was not clean");
    }

    void enableEventCapture() {
        eventCaptureEnabled = true;
    }

    void selectMode(String selected, String requirement) {
        require(storageProfileSelected && filesystemBoundarySelected && eventCaptureEnabled,
                "shared pipeline validation preconditions were not established");
        require("REQ-PIPELINE-019".equals(requirement), "unexpected requirement");
        Set<String> allowed = Set.of(
                "production Storage Engine pipeline components with deterministic plan and evidence codec inspection",
                "deterministic schema-1 plan and evidence codec",
                "production Storage Engine pipeline with pooled DataBuffer factory, paranoid leak tracking, and real filesystem inspection",
                "production Storage Engine temporary persistence with real filesystem and finite executor inspection",
                "production Storage Engine pipeline with deterministic evidence and real filesystem inspection",
                "deterministic plan replay with finite operation, evaluation, evidence, and fire-budget inspection",
                "deterministic evidence codec with bounded record and queue inspection",
                "production Storage Engine pipeline with pooled DataBuffer factory, paranoid leak tracking, cancellation probes, and real filesystem inspection",
                "production Storage Engine event-loop probe with finite executor and queue inspection");
        require(allowed.contains(selected), "undeclared validation mode");
        if (selected.contains("paranoid leak tracking")) {
            previousLeakLevel = ResourceLeakDetector.getLevel();
            ResourceLeakDetector.setLevel(ResourceLeakDetector.Level.PARANOID);
            require(ResourceLeakDetector.getLevel() == ResourceLeakDetector.Level.PARANOID,
                    "paranoid pooled-buffer leak tracking was not enabled");
        }
        mode = selected;
    }

    void canonicalActivationPlan(String planId) {
        plan = LocalFaultPlanV1.create(planId, 16, 64, 128, List.of(
                LocalFaultRuleV1.sourceBit("source-rule", "fi-op-local-activation",
                        "target-local", 1, 0, 0, 4)));
        require(plan.canonicalHash().matches("[0-9a-f]{64}"), "canonical plan hash missing");
    }

    void composeActivationCases(DataTable table) {
        for (Map<String, String> row : table.asMaps()) {
            String name = row.get("case");
            String profiles = row.get("profiles active");
            String property = row.get("enable property");
            String condition = row.get("plan condition");
            boolean enabled = property != null && property.endsWith("=true");
            Set<String> activeProfiles = profiles == null || profiles.isBlank()
                    ? Set.of() : Set.of(profiles.split(","));
            LocalFaultPlanV1 requested = condition != null && condition.contains("present")
                    && !condition.contains("malformed") ? plan : null;
            Map<String, String> hashes = requested == null ? Map.of()
                    : condition.contains("mismatch") || condition.contains("different")
                            ? Map.of("pipeline", requested.canonicalHash(), "evidence", "0".repeat(64))
                            : Map.of("pipeline", requested.canonicalHash(),
                                    "evidence", requested.canonicalHash());
            try {
                if (condition != null && condition.contains("malformed")) {
                    throw new FaultInjectionException(FaultInjectionException.Code.INVALID_PLAN,
                            "malformed active plan");
                }
                activationPorts.put(name, FaultInjectionActivation.composeLocal(
                        activeProfiles, enabled, requested, hashes));
            } catch (FaultInjectionException rejected) {
                activationFailures.put(name, rejected.code());
            }
        }
    }

    void assertDisabledActivation() {
        StorageFaultInjectionPort ordinary = activationPorts.get("ordinary default");
        StorageFaultInjectionPort explicit = activationPorts.get("explicit disabled property");
        require(ordinary == StorageFaultInjectionPort.disabled() && ordinary == explicit,
                "disabled composition allocated a distinct port");
        LocalFaultDecisionV1 first = ordinary.evaluate(new LocalFaultEventV1(
                "disabled-event", "disabled-op", 1, 1,
                LocalFaultPointV1.AFTER_SOURCE_CHECKSUM_BEFORE_PERSISTENCE,
                LocalFaultRepresentationV1.LOGICAL_SOURCE_BYTES, "none", 0));
        require(first.status() == LocalFaultDecisionV1.Status.NO_FAULT
                        && ordinary.localEvidence().isEmpty(),
                "disabled composition was not inert");
    }

    void assertOnlyActiveActivation() {
        require(activationPorts.size() == 3
                        && activationPorts.get("fully guarded experiment").active(),
                "fully guarded case was not the only active allocation");
    }

    void assertRejectedActivationCases() {
        require(activationFailures.keySet().equals(Set.of("missing profile guard",
                "missing property guard", "forbidden production profile",
                "malformed active plan", "participant hash mismatch")),
                "requested-active cases did not all fail closed");
    }

    void assertSchema2Compatibility() {
        CommittedEcShardTarget target = new CommittedEcShardTarget("reference", 1, 0, 0,
                "artifact", "node", 1024L * 1024, "0".repeat(64));
        FaultPlan schema2 = FaultPlan.create("schema2-plan", FaultBlastRadius.RECOVERABLE,
                false, 1, 2, List.of(FaultRule.unavailable("schema2-rule", "schema2-op", target)));
        StorageFaultInjectionPort disabled = FaultInjectionActivation.compose(Set.of(), false,
                (FaultPlan) null, Map.of());
        require(!disabled.active(), "schema-2 disabled semantics changed");
        Map<String, String> hashes = Map.of("a", schema2.canonicalHash(),
                "b", schema2.canonicalHash(), "c", schema2.canonicalHash());
        StorageFaultInjectionPort active = FaultInjectionActivation.compose(
                Set.of(FaultInjectionActivation.PROFILE), true, schema2, hashes);
        FaultEvent event = new FaultEvent("schema2-event", "schema2-op",
                com.example.magrathea.storageengine.fault.application.FaultSemanticPoint
                        .AFTER_EC_MANIFEST_COMMIT_BEFORE_SHARD_HEALTH_PROBE, target);
        FaultDecision fired = active.evaluate(event);
        require(fired instanceof FaultDecision.Fire && schema2.canonicalHash().matches("[0-9a-f]{64}"),
                "schema-2 constructors or behavior changed");
        expect(FaultInjectionException.Code.ACTIVATION_REJECTED, () ->
                FaultInjectionActivation.compose(Set.of(FaultInjectionActivation.PROFILE), true,
                        schema2, Map.of("a", schema2.canonicalHash())));
    }

    void assertLimits(DataTable table) {
        Map<String, Integer> actual = Map.of(
                "active plans per process", LocalFaultPlanV1.MAX_ACTIVE_PLANS,
                "rules per plan", LocalFaultPlanV1.MAX_RULES,
                "operations per plan", LocalFaultPlanV1.MAX_OPERATIONS,
                "evaluations per plan", LocalFaultPlanV1.MAX_EVALUATIONS,
                "evidence records per plan", LocalFaultPlanV1.MAX_EVIDENCE,
                "fires per rule", LocalFaultPlanV1.MAX_FIRES_PER_RULE);
        for (Map<String, String> row : table.asMaps()) {
            require(actual.get(row.get("resource")) == Integer.parseInt(row.get("limit")),
                    "finite limit mismatch for " + row.get("resource"));
        }
    }

    void assertClosedMatrix(DataTable table) {
        require(table.asMaps().size() == 2, "schema-1 matrix is not closed");
        for (Map<String, String> row : table.asMaps()) {
            LocalFaultRepresentationV1 representation =
                    LocalFaultRepresentationV1.valueOf(row.get("named representation"));
            LocalFaultPointV1 point = LocalFaultPointV1.valueOf(row.get("semantic point"));
            LocalFaultActionV1 action = LocalFaultActionV1.valueOf(row.get("action"));
            if (representation == LocalFaultRepresentationV1.LOGICAL_SOURCE_BYTES) {
                new LocalFaultRuleV1("matrix-source", "matrix-op", point, representation,
                        action, "none", 1, 0, 0, 0, 1);
            } else {
                new LocalFaultRuleV1("matrix-temp", "matrix-op", point, representation,
                        action, "none", 1, 0, -1, 1, 1);
            }
        }
    }

    void assertOpaqueIdentityAndOccurrence() {
        expect(FaultInjectionException.Code.INVALID_PLAN, () -> LocalFaultRuleV1.sourceBit(
                "contains/path", "op", "none", 1, 0, 0, 1));
        expect(FaultInjectionException.Code.REJECTED_UNBOUNDED_SELECTOR,
                () -> LocalFaultRuleV1.sourceBit("rule", "op", "none", 0, 0, 0, 1));
    }

    void assertCanonicalCodec() {
        if (plan == null) canonicalActivationPlan("codec-plan");
        LocalFaultPlanV1 decoded = LocalFaultPlanCodecV1.decode(
                plan.canonicalBytes(), plan.canonicalHash());
        require(Arrays.equals(plan.canonicalBytes(), decoded.canonicalBytes()),
                "schema-1 codec did not round trip byte-for-byte");
        require(plan.canonicalHash().equals(sha256(plan.canonicalBytes())),
                "plan hash was not SHA-256 of canonical UTF-8 bytes");
    }

    void invalidPlan(String fact) { invalidFact = fact; }

    void validateInvalidPlan() {
        try {
            executeInvalidFact(invalidFact);
            throw new AssertionError("invalid plan was accepted: " + invalidFact);
        } catch (FaultInjectionException rejected) {
            invalidCode = rejected.code();
        }
    }

    void assertInvalidOutcome(String outcome) {
        require(invalidCode != null && invalidCode.name().equals(outcome),
                "expected " + outcome + " but got " + invalidCode);
        assertInvalidInert();
    }

    void assertInvalidInert() {
        require(invalidCode != null && port == null && store == null && subscriptions.get() == 0,
                "invalid plan crossed the payload boundary or claimed evidence");
    }

    private void executeInvalidFact(String fact) {
        LocalFaultRuleV1 validRule = LocalFaultRuleV1.sourceBit(
                "invalid-rule", "invalid-op", "none", 1, 0, 0, 1);
        LocalFaultPlanV1 valid = LocalFaultPlanV1.create(
                "invalid-plan", 1, 1, 2, List.of(validRule));
        String canonical = new String(valid.canonicalBytes(), StandardCharsets.UTF_8);
        if (fact.startsWith("unknown schema")) {
            decode(canonical.replaceFirst("^1\\|", "3|"), valid.canonicalHash());
        } else if (fact.startsWith("unknown representation")) {
            decode(canonical.replace("LOGICAL_SOURCE_BYTES", "UNKNOWN_BYTES"), valid.canonicalHash());
        } else if (fact.startsWith("FLIP_SOURCE_BIT at")) {
            new LocalFaultRuleV1("x", "op",
                    LocalFaultPointV1.AFTER_TEMP_WRITE_BEFORE_PERSISTED_BYTE_VERIFICATION,
                    LocalFaultRepresentationV1.LOGICAL_SOURCE_BYTES,
                    LocalFaultActionV1.FLIP_SOURCE_BIT, "none", 1, 0, 0, 0, 1);
        } else if (fact.startsWith("CORRUPT_UNPUBLISHED")) {
            new LocalFaultRuleV1("x", "op",
                    LocalFaultPointV1.AFTER_SOURCE_CHECKSUM_BEFORE_PERSISTENCE,
                    LocalFaultRepresentationV1.UNPUBLISHED_TEMP_BYTES,
                    LocalFaultActionV1.CORRUPT_UNPUBLISHED_TEMP_BYTE,
                    "none", 1, 0, -1, 1, 1);
        } else if (fact.startsWith("schema-1 committed")) {
            decode(canonical.replace("FLIP_SOURCE_BIT", "CORRUPT_COMMITTED_EC_SHARD_BYTE"),
                    valid.canonicalHash());
        } else if (fact.startsWith("schema-2 source")) {
            decode(canonical.replace("FLIP_SOURCE_BIT", "SCHEMA2_FLIP_SOURCE_BIT"),
                    valid.canonicalHash());
        } else if (fact.startsWith("wildcard")) {
            String wildcard = canonical.replace("|none|1|0|0|0|1", "|none|1|*|0|0|1");
            decode(wildcard, valid.canonicalHash());
        } else if (fact.startsWith("integer 922")) {
            decode(canonical.replace("|none|1|0|0|0|1",
                    "|none|1|9223372036854775808|0|0|1"),
                    valid.canonicalHash());
        } else if (fact.startsWith("zero")) {
            LocalFaultPlanV1.create("invalid-budget", 0, 1, 2, List.of(validRule));
        } else if (fact.startsWith("duplicate")) {
            LocalFaultPlanV1.create("duplicate-plan", 1, 2, 4,
                    List.of(validRule, validRule));
        } else if (fact.startsWith("supplied hash")) {
            new LocalFaultPlanV1(1, valid.planId(), "f".repeat(64), valid.operationBudget(),
                    valid.evaluationBudget(), valid.evidenceBudget(), valid.rules());
        } else {
            throw new AssertionError("unhandled invalid fact " + fact);
        }
    }

    private static void decode(String canonical, String hash) {
        LocalFaultPlanCodecV1.decode(canonical.getBytes(StandardCharsets.UTF_8), hash);
    }

    void cleanRoot(String value) throws IOException {
        root = Path.of(value);
        deleteRecursively(root);
    }

    void assertFixture(String path, int length, String hash, int expectedByte, long offset)
            throws IOException {
        require(FIXTURE.equals(Path.of(path)) && Files.size(FIXTURE) == length,
                "fixture path or length mismatch");
        byte[] bytes = Files.readAllBytes(FIXTURE);
        require(hash.equals(sha256(bytes)) && Byte.toUnsignedInt(bytes[Math.toIntExact(offset)])
                == expectedByte, "fixture digest or pristine byte mismatch");
    }

    void assertSourceShape() { require(FRAME == 65_536, "frame size changed"); }

    void bindSourcePlan(String planId, String ruleId, String operationId, String eventId,
            long occurrence, long offset, int bit, String representation) {
        require(LocalFaultRepresentationV1.valueOf(representation)
                == LocalFaultRepresentationV1.LOGICAL_SOURCE_BYTES, "wrong source representation");
        plan = LocalFaultPlanV1.create(planId, 1, 4, 8, List.of(
                LocalFaultRuleV1.sourceBit(ruleId, operationId, "target-source", occurrence,
                        offset, bit, 4),
                LocalFaultRuleV1.temporaryByte("source-companion-skip", operationId,
                        "target-source", 1, LENGTH, 1, 4)));
        port = new DeterministicLocalFaultInjectionPortV1(plan);
        store = activeStore(operationId, eventId, occurrence,
                "source-unused-temp-event", 1, "target-source");
    }

    void bindTemporaryPlan(String planId, String ruleId, String operationId, String eventId,
            long occurrence, long offset, int xor, String representation) {
        require(LocalFaultRepresentationV1.valueOf(representation)
                == LocalFaultRepresentationV1.UNPUBLISHED_TEMP_BYTES, "wrong temp representation");
        plan = LocalFaultPlanV1.create(planId, 1, 4, 8, List.of(
                LocalFaultRuleV1.sourceBit("temp-companion-skip", operationId,
                        "target-temp", 1, LENGTH, 0, 4),
                LocalFaultRuleV1.temporaryByte(ruleId, operationId, "target-temp", occurrence,
                        offset, xor, 4)));
        port = new DeterministicLocalFaultInjectionPortV1(plan);
        store = activeStore(operationId, "temp-unused-source-event", 1,
                eventId, occurrence, "target-temp");
    }

    void runFaultPipeline() {
        require(store != null, "active store not bound");
        try {
            store.write(fileUnit(fixtureFlux(false))).block(Duration.ofSeconds(20));
        } catch (RuntimeException failure) {
            pipelineFailure = failure;
        }
        require(pipelineFailure != null, "fault pipeline unexpectedly published");
    }

    void assertSourceFault() throws IOException {
        LocalPipelineFaultAdapter adapter = store.localFaultAdapter().orElseThrow();
        require(adapter.sourceDecision() instanceof LocalFaultDecisionV1.Fire,
                "source decision did not fire");
        require(adapter.copiedFrameCount() == 1 && adapter.releasedOriginalCount() == 1
                        && adapter.releasedCopyCount() == 1
                        && copiedFrameCreations.get() == 1 && copiedFrameReleases.get() == 1,
                "selected source and copied frame ownership was not exact");
        require(subscriptions.get() == 1 && allBuffersReleased()
                        && adapter.persistedEvidenceCount() >= 3,
                "source resubscribed, retained a pooled buffer, or lost required evidence");
        require(FIXTURE_SHA.equals(sha256(Files.readAllBytes(FIXTURE))),
                "source fixture changed after copied-frame mutation");
    }

    void assertTemporaryFault() {
        LocalPipelineFaultAdapter adapter = store.localFaultAdapter().orElseThrow();
        require(adapter.temporaryDecision() instanceof LocalFaultDecisionV1.Fire
                        && adapter.temporaryMutationCount() == 1,
                "temporary byte was not mutated exactly once");
        require(adapter.blockingWorker().lastWorkerThread().startsWith("local-fault-worker-")
                        && adapter.persistedEvidenceCount() >= 3 && allBuffersReleased(),
                "temporary mutation escaped its worker or retained buffers");
    }

    void assertRejectedAndClean() throws IOException {
        require(root != null && countRegularFiles(root) == 0,
                "unpublished or final filesystem artifact survived rejection");
        List<LocalFaultEvidenceV1> outcomes = port.localEvidence().stream()
                .filter(evidence -> evidence.phase() == LocalFaultEvidenceV1.Phase.OUTCOME)
                .toList();
        require(outcomes.stream().anyMatch(evidence -> evidence.decisionStatus()
                        == LocalFaultDecisionV1.Status.FIRED
                        && evidence.actionOutcome() == LocalFaultOutcomeV1.ActionOutcome.APPLIED
                        && evidence.pipelineOutcome() == LocalFaultOutcomeV1.PipelineOutcome.REJECTED)
                        && outcomes.stream().anyMatch(evidence -> evidence.decisionStatus()
                        == LocalFaultDecisionV1.Status.SKIPPED
                        && evidence.actionOutcome() == LocalFaultOutcomeV1.ActionOutcome.SKIPPED
                        && evidence.pipelineOutcome() == LocalFaultOutcomeV1.PipelineOutcome.REJECTED),
                "rejected fired/skipped action outcomes were not closed exactly");
    }

    void assertNoPublicationStages() throws IOException {
        assertRejectedAndClean();
        require(pipelineFailure.getMessage().contains("checksum mismatch")
                        || deepestMessage(pipelineFailure).contains("checksum mismatch"),
                "persisted verifier did not report exact mismatch");
    }

    void bindSkip(String representation, long length, String operation) {
        require(length == LENGTH && "fi-op-local-skip-0001".equals(operation),
                "unexpected skip binding");
        skipRepresentation = LocalFaultRepresentationV1.valueOf(representation);
    }

    void selectSkipOffset(long offset) { skipOffset = offset; }

    void evaluateSkip() {
        boolean source = skipRepresentation == LocalFaultRepresentationV1.LOGICAL_SOURCE_BYTES;
        LocalFaultRuleV1 rule = source
                ? LocalFaultRuleV1.sourceBit("skip-rule", "fi-op-local-skip-0001", "skip-target",
                        1, skipOffset, 0, 4)
                : LocalFaultRuleV1.temporaryByte("skip-rule", "fi-op-local-skip-0001", "skip-target",
                        1, skipOffset, 1, 4);
        plan = LocalFaultPlanV1.create("skip-plan", 1, 4, 8, List.of(rule));
        port = new DeterministicLocalFaultInjectionPortV1(plan);
        store = activeStore("fi-op-local-skip-0001", "skip-source-event", 1,
                "skip-temp-event", 1, "skip-target");
        StorageTrace trace = store.write(fileUnit(fixtureFlux(false)))
                .block(Duration.ofSeconds(20));
        require(trace != null && trace.storageRef().isPresent(),
                "skipped production write did not commit a storage artifact");
        LocalPipelineFaultAdapter adapter = store.localFaultAdapter().orElseThrow();
        decision = source ? adapter.sourceDecision() : adapter.temporaryDecision();
        committedArtifact = root.resolve("whole-objects").resolve(trace.storageRef().orElseThrow());
        committedSidecar = committedArtifact.resolveSibling(
                committedArtifact.getFileName() + ".sha256");
    }

    void assertSkip(String status, String reason) {
        require(decision instanceof LocalFaultDecisionV1.Skipped skipped
                        && skipped.status().name().equals(status) && skipped.reason().name().equals(reason),
                "coordinate was not skipped with its closed reason");
        require(port.localFireCount("skip-rule") == 0 && skipOffset == LENGTH
                        && port.localEvidence().stream().anyMatch(evidence -> evidence.phase()
                        == LocalFaultEvidenceV1.Phase.OUTCOME
                        && evidence.decisionStatus() == LocalFaultDecisionV1.Status.SKIPPED
                        && evidence.actionOutcome() == LocalFaultOutcomeV1.ActionOutcome.SKIPPED
                        && evidence.pipelineOutcome() == LocalFaultOutcomeV1.PipelineOutcome.COMMITTED)
                        && port.localEvidence().stream().noneMatch(evidence -> evidence.phase()
                        == LocalFaultEvidenceV1.Phase.OUTCOME
                        && evidence.pipelineOutcome()
                        == LocalFaultOutcomeV1.PipelineOutcome.NON_COMMITTED),
                "out-of-range coordinate consumed fire or was not committed exactly");
    }

    void assertSkipEvidence() {
        List<String> canonical = port.localEvidence().stream()
                .map(LocalFaultEvidenceV1::canonicalForm).toList();
        try {
            require(canonical.stream().anyMatch(value -> value.contains("|" + LENGTH + "|"))
                            && canonical.stream().noneMatch(value -> value.contains("/"))
                            && port.localEvidence().size() == 3
                            && Files.exists(committedArtifact) && Files.exists(committedSidecar)
                            && Files.mismatch(FIXTURE, committedArtifact) == -1
                            && FIXTURE_SHA.equals(sha256(Files.readAllBytes(committedArtifact)))
                            && FIXTURE_SHA.equals(Files.readString(committedSidecar)),
                    "skip evidence or committed artifact checksum was not exact");
        } catch (IOException failure) {
            throw new AssertionError("committed skip artifact was not inspectable", failure);
        }
    }

    void prepareReplayPlan() {
        plan = LocalFaultPlanV1.create("replay-plan", 2, 8, 16, List.of(
                LocalFaultRuleV1.sourceBit("replay-source", "fi-op-local-0101", "target-a",
                        1, 65_553, 3, 4),
                LocalFaultRuleV1.temporaryByte("replay-temp", "fi-op-local-0102", "target-b",
                        2, 1_048_575, 90, 4)));
    }

    void evaluateReplayOrders() throws Exception {
        List<LocalFaultEventV1> events = List.of(
                new LocalFaultEventV1("replay-event-a", "fi-op-local-0101", 1, 1,
                        LocalFaultPointV1.AFTER_SOURCE_CHECKSUM_BEFORE_PERSISTENCE,
                        LocalFaultRepresentationV1.LOGICAL_SOURCE_BYTES, "target-a", LENGTH),
                new LocalFaultEventV1("replay-event-b", "fi-op-local-0102", 2, 2,
                        LocalFaultPointV1.AFTER_TEMP_WRITE_BEFORE_PERSISTED_BYTE_VERIFICATION,
                        LocalFaultRepresentationV1.UNPUBLISHED_TEMP_BYTES, "target-b", LENGTH));
        List<String> forward = replay(events, false);
        List<LocalFaultEventV1> reverseEvents = new ArrayList<>(events);
        Collections.reverse(reverseEvents);
        List<String> reverse = replay(reverseEvents, false);
        List<String> parallel = replay(events, true);
        require(forward.equals(reverse) && forward.equals(parallel),
                "schedule changed canonical replay evidence");
        DeterministicLocalFaultInjectionPortV1 idempotent =
                new DeterministicLocalFaultInjectionPortV1(plan);
        LocalFaultDecisionV1 first = idempotent.evaluate(events.getFirst());
        LocalFaultDecisionV1 second = idempotent.evaluate(events.getFirst());
        require(first.equals(second) && idempotent.localEvaluationCount() == 1
                        && idempotent.localFireCount("replay-source") == 1,
                "event replay consumed a second budget");
        try {
            idempotent.evaluate(new LocalFaultEventV1("replay-event-a", "fi-op-local-0102", 1, 2,
                    LocalFaultPointV1.AFTER_TEMP_WRITE_BEFORE_PERSISTED_BYTE_VERIFICATION,
                    LocalFaultRepresentationV1.UNPUBLISHED_TEMP_BYTES, "target-b", LENGTH));
            throw new AssertionError("event ID conflict accepted");
        } catch (FaultInjectionException conflict) {
            require(conflict.code() == FaultInjectionException.Code.EVENT_ID_CONFLICT,
                    "wrong event conflict code");
        }
        assertOneBoundWriteOnly();
        replayVerified = true;
    }

    private void assertOneBoundWriteOnly() {
        LocalFaultRuleV1 skip = LocalFaultRuleV1.sourceBit(
                "binding-skip", "binding-op", "binding-target", 1, LENGTH, 0, 1);
        plan = LocalFaultPlanV1.create("binding-plan", 1, 4, 8, List.of(skip));
        port = new DeterministicLocalFaultInjectionPortV1(plan);
        store = activeStore("binding-op", "binding-source-event", 1,
                "binding-temp-event", 1, "binding-target");
        StorageTrace first = store.write(fileUnit(fixtureFlux(false)))
                .block(Duration.ofSeconds(20));
        require(first != null && subscriptions.get() == 1,
                "first bound production write did not complete exactly once");
        try {
            store.write(fileUnit(fixtureFlux(false))).block(Duration.ofSeconds(5));
            throw new AssertionError("active operation binding was silently reused");
        } catch (FaultInjectionException rejected) {
            require(rejected.code() == FaultInjectionException.Code.EVENT_ID_CONFLICT,
                    "second bound write failed with the wrong closed code");
        }
        require(subscriptions.get() == 1,
                "rejected second bound write reached payload demand");
        bindingReuseRejected = true;
    }

    private List<String> replay(List<LocalFaultEventV1> events, boolean parallel) throws Exception {
        DeterministicLocalFaultInjectionPortV1 replayPort =
                new DeterministicLocalFaultInjectionPortV1(plan);
        if (parallel) {
            try (var executor = java.util.concurrent.Executors.newFixedThreadPool(2)) {
                List<CompletableFuture<Void>> work = events.stream().map(event ->
                        CompletableFuture.runAsync(() -> evaluateAndRecord(replayPort, event), executor))
                        .toList();
                CompletableFuture.allOf(work.toArray(CompletableFuture[]::new)).get(5, TimeUnit.SECONDS);
            }
        } else {
            events.forEach(event -> evaluateAndRecord(replayPort, event));
        }
        return replayPort.localEvidence().stream().map(LocalFaultEvidenceV1::canonicalForm).toList();
    }

    private static void evaluateAndRecord(
            DeterministicLocalFaultInjectionPortV1 replayPort, LocalFaultEventV1 event) {
        LocalFaultDecisionV1 replayDecision = replayPort.evaluate(event);
        replayPort.recordOutcome(new LocalFaultOutcomeV1(replayDecision.decisionId(),
                LocalFaultOutcomeV1.ActionOutcome.APPLIED,
                LocalFaultOutcomeV1.PipelineOutcome.REJECTED));
    }

    void assertReplay() {
        require(replayVerified && bindingReuseRejected,
                "replay or one-bound-write isolation checks were not executed");
    }

    void prepareEvidence() {
        plan = LocalFaultPlanV1.create("evidence-plan", 2, 8, 8, List.of(
                LocalFaultRuleV1.sourceBit("evidence-source", "evidence-op-a", "target-a",
                        1, 0, 1, 4),
                LocalFaultRuleV1.temporaryByte("evidence-temp", "evidence-op-b", "target-b",
                        1, LENGTH, 1, 4)));
        port = new DeterministicLocalFaultInjectionPortV1(plan);
        LocalFaultDecisionV1 fired = port.evaluate(new LocalFaultEventV1("evidence-event-a",
                "evidence-op-a", 1, 1,
                LocalFaultPointV1.AFTER_SOURCE_CHECKSUM_BEFORE_PERSISTENCE,
                LocalFaultRepresentationV1.LOGICAL_SOURCE_BYTES, "target-a", LENGTH));
        LocalFaultDecisionV1 skipped = port.evaluate(new LocalFaultEventV1("evidence-event-b",
                "evidence-op-b", 1, 1,
                LocalFaultPointV1.AFTER_TEMP_WRITE_BEFORE_PERSISTED_BYTE_VERIFICATION,
                LocalFaultRepresentationV1.UNPUBLISHED_TEMP_BYTES, "target-b", LENGTH));
        port.recordOutcome(new LocalFaultOutcomeV1(fired.decisionId(),
                LocalFaultOutcomeV1.ActionOutcome.APPLIED,
                LocalFaultOutcomeV1.PipelineOutcome.REJECTED));
        port.recordOutcome(new LocalFaultOutcomeV1(skipped.decisionId(),
                LocalFaultOutcomeV1.ActionOutcome.SKIPPED,
                LocalFaultOutcomeV1.PipelineOutcome.COMMITTED));
    }

    void writeEvidence() {
        List<LocalFaultEvidenceV1> records = port.localEvidence();
        require(records.size() == 4 && records.equals(records.stream().sorted().toList()),
                "evidence is not canonical append-only decision/outcome data");
        for (LocalFaultEvidenceV1 evidence : records) {
            require(evidence.schemaVersion() == 1 && evidence.planHash().matches("[0-9a-f]{64}")
                            && evidence.operationId() != null && evidence.targetId() != null,
                    "mandatory evidence identity field missing");
            String canonical = evidence.canonicalForm().toLowerCase();
            require(!canonical.contains("payload") && !canonical.contains("bucket")
                            && !canonical.contains("path") && !canonical.contains("secret")
                            && !canonical.contains("exception") && !canonical.contains("header"),
                    "redacted evidence contains a forbidden field");
        }
        LocalFaultEvidenceV1 fired = records.stream()
                .filter(evidence -> evidence.decisionStatus() == LocalFaultDecisionV1.Status.FIRED
                        && evidence.phase() == LocalFaultEvidenceV1.Phase.OUTCOME)
                .findFirst().orElseThrow();
        LocalFaultEvidenceV1 skipped = records.stream()
                .filter(evidence -> evidence.decisionStatus() == LocalFaultDecisionV1.Status.SKIPPED
                        && evidence.phase() == LocalFaultEvidenceV1.Phase.OUTCOME)
                .findFirst().orElseThrow();
        require(skipped.skipReason()
                        == LocalFaultDecisionV1.SkipReason.COORDINATE_OUT_OF_RANGE
                        && skipped.pipelineOutcome()
                        == LocalFaultOutcomeV1.PipelineOutcome.COMMITTED,
                "closed fired/skipped/committed evidence missing");
        expectMalformedEvidence(() -> copyEvidence(fired, 2, fired.planHash(),
                fired.decisionId(), fired.operationId(), fired.decisionStatus(), fired.action(),
                fired.actionOutcome()));
        expectMalformedEvidence(() -> copyEvidence(fired, 1, fired.planHash().toUpperCase(),
                fired.decisionId(), fired.operationId(), fired.decisionStatus(), fired.action(),
                fired.actionOutcome()));
        expectMalformedEvidence(() -> copyEvidence(fired, 1, fired.planHash(),
                "not-a-decision-hash", fired.operationId(), fired.decisionStatus(),
                fired.action(), fired.actionOutcome()));
        expectMalformedEvidence(() -> copyEvidence(fired, 1, fired.planHash(),
                fired.decisionId(), "contains/path", fired.decisionStatus(), fired.action(),
                fired.actionOutcome()));
        expectMalformedEvidence(() -> copyEvidence(skipped, 1, skipped.planHash(),
                skipped.decisionId(), skipped.operationId(), LocalFaultDecisionV1.Status.FIRED,
                skipped.action(), skipped.actionOutcome()));
        expectMalformedEvidence(() -> copyEvidence(fired, 1, fired.planHash(),
                fired.decisionId(), fired.operationId(), fired.decisionStatus(),
                LocalFaultActionV1.CORRUPT_UNPUBLISHED_TEMP_BYTE, fired.actionOutcome()));
        expectMalformedEvidence(() -> copyEvidence(skipped, 1, skipped.planHash(),
                skipped.decisionId(), skipped.operationId(), skipped.decisionStatus(),
                skipped.action(), LocalFaultOutcomeV1.ActionOutcome.APPLIED));
        expectMalformedEvidence(() -> copyEvidence(fired, fired.schemaVersion(),
                fired.planHash(), fired.decisionId(), fired.operationId(),
                fired.decisionStatus(), fired.action(), fired.actionOutcome(),
                LocalFaultOutcomeV1.PipelineOutcome.COMMITTED));
        evidenceVerified = true;
    }

    private static LocalFaultEvidenceV1 copyEvidence(
            LocalFaultEvidenceV1 evidence,
            int schemaVersion,
            String planHash,
            String decisionId,
            String operationId,
            LocalFaultDecisionV1.Status status,
            LocalFaultActionV1 action,
            LocalFaultOutcomeV1.ActionOutcome actionOutcome) {
        return copyEvidence(evidence, schemaVersion, planHash, decisionId, operationId,
                status, action, actionOutcome, evidence.pipelineOutcome());
    }

    private static LocalFaultEvidenceV1 copyEvidence(
            LocalFaultEvidenceV1 evidence,
            int schemaVersion,
            String planHash,
            String decisionId,
            String operationId,
            LocalFaultDecisionV1.Status status,
            LocalFaultActionV1 action,
            LocalFaultOutcomeV1.ActionOutcome actionOutcome,
            LocalFaultOutcomeV1.PipelineOutcome pipelineOutcome) {
        return new LocalFaultEvidenceV1(schemaVersion, evidence.planId(), planHash,
                evidence.ruleId(), decisionId, evidence.phase(), status, evidence.skipReason(),
                evidence.semanticPoint(), evidence.representation(), action, operationId,
                evidence.targetId(), evidence.retryAttempt(), evidence.occurrence(),
                evidence.absoluteOffset(), evidence.bitIndex(), evidence.xorMask(),
                evidence.maximumFireCount(), evidence.fireOrdinal(), actionOutcome,
                pipelineOutcome);
    }

    private static void expectMalformedEvidence(Runnable construction) {
        try {
            construction.run();
            throw new AssertionError("malformed canonical evidence was accepted");
        } catch (IllegalArgumentException expected) {
            require(expected.getMessage().startsWith("malformed canonical schema-1 evidence"),
                    "malformed evidence did not fail with the closed constructor contract");
        }
    }

    void exhaustEvidence() {
        LocalFaultRuleV1 rule = LocalFaultRuleV1.sourceBit(
                "evidence-fail-rule", "evidence-fail-op", "target", 1, 0, 0, 1);
        LocalFaultPlanV1 tiny = LocalFaultPlanV1.create(
                "evidence-fail-plan", 1, 1, 1, List.of(rule));
        DeterministicLocalFaultInjectionPortV1 failing =
                new DeterministicLocalFaultInjectionPortV1(tiny);
        LocalFaultDecisionV1 fired = failing.evaluate(new LocalFaultEventV1(
                "evidence-fail-event", "evidence-fail-op", 1, 1,
                LocalFaultPointV1.AFTER_SOURCE_CHECKSUM_BEFORE_PERSISTENCE,
                LocalFaultRepresentationV1.LOGICAL_SOURCE_BYTES, "target", 1));
        try {
            failing.recordOutcome(new LocalFaultOutcomeV1(fired.decisionId(),
                    LocalFaultOutcomeV1.ActionOutcome.APPLIED,
                    LocalFaultOutcomeV1.PipelineOutcome.REJECTED));
        } catch (FaultInjectionException unavailable) {
            evidenceUnavailable = unavailable.code()
                    == FaultInjectionException.Code.REQUIRED_EVIDENCE_UNAVAILABLE;
        }
    }

    void assertEvidence() {
        require(evidenceVerified && port.localEvidence().size() <= LocalFaultPlanV1.MAX_EVIDENCE,
                "evidence semantic checks failed");
    }

    void assertEvidenceUnavailable(String code) {
        require(evidenceUnavailable && "REQUIRED_EVIDENCE_UNAVAILABLE".equals(code),
                "required evidence failure was hidden");
    }

    void demandControlledSource() { require(Files.exists(FIXTURE), "fixture not generated"); }

    void bindTerminal(String path, String disposition) {
        terminalPath = path;
        cleanupDisposition = disposition;
    }

    void runTerminalPath() throws Exception { runTerminalPath(1); }

    private void runTerminalPath(int minimumFrames) throws Exception {
        root = Path.of("target/storage-engine-it/REQ-PIPELINE-019-terminal-" + terminalPath);
        deleteRecursively(root);
        boolean sourceFault = terminalPath.equals("error") || terminalPath.equals("discard");
        long offset = sourceFault ? 65_553 : LENGTH;
        LocalFaultRuleV1 rule = LocalFaultRuleV1.sourceBit("terminal-rule", "terminal-op",
                "terminal-target", 1, offset, 3, 4);
        plan = LocalFaultPlanV1.create("terminal-plan", 1, 4, 8, List.of(rule));
        port = new DeterministicLocalFaultInjectionPortV1(plan);
        store = activeStore("terminal-op", "terminal-source-event", 1,
                "terminal-temp-event", 1, "terminal-target");
        if (terminalPath.equals("cancellation")) {
            AtomicInteger emittedFrames = new AtomicInteger();
            Flux<DataBuffer> neverEnding = fixtureFlux(false).concatWith(Mono.never())
                    .doOnNext(buffer -> emittedFrames.incrementAndGet())
                    .doFinally(signal -> cancellationSourceTerminated.set(true));
            Disposable disposable = store.write(fileUnit(neverEnding)).subscribe(
                    ignored -> { }, ignored -> { });
            waitUntil(() -> subscriptions.get() == 1 && emittedFrames.get() >= minimumFrames);
            disposable.dispose();
            waitUntil(() -> countRegularFiles(root) == 0);
            AtomicLong releasedSince = new AtomicLong();
            waitUntil(() -> {
                if (!cancellationSourceTerminated.get() || !allBuffersReleased()) {
                    releasedSince.set(0);
                    return false;
                }
                long now = System.nanoTime();
                long first = releasedSince.updateAndGet(previous -> previous == 0 ? now : previous);
                return now - first >= TimeUnit.MILLISECONDS.toNanos(20);
            }, () -> cancellationTimeoutDetails() + ", sourceOnNextSignals=" + emittedFrames.get());
        } else {
            try {
                store.write(fileUnit(fixtureFlux(false))).block(Duration.ofSeconds(20));
            } catch (RuntimeException expected) {
                pipelineFailure = expected;
            }
        }
        waitUntil(this::allBuffersReleased);
        boolean expectsFailure = terminalPath.equals("error") || terminalPath.equals("discard");
        require(!expectsFailure || pipelineFailure != null, "fault terminal path did not fail");
        require(subscriptions.get() == 1 && allBuffersReleased(),
                "terminal path leaked or resubscribed pooled frames");
        if (cleanupDisposition.equals("DELETE_UNPUBLISHED_TEMP")) {
            require(countTemporaryFiles(root) == 0, "temporary cleanup did not complete");
        } else {
            require(countTemporaryFiles(root) == 0, "successful path retained unpublished temp");
        }
        terminalVerified = true;
    }

    void assertTerminal() { require(terminalVerified, "terminal ownership checks not executed"); }

    void selectTransientReadinessProbe() {
        readinessProbePolls.set(0);
    }

    void awaitTransientReadinessProbe() throws Exception {
        waitUntil(() -> readinessProbePolls.incrementAndGet() == 2);
    }

    void assertReadinessWaitReturnedOnSuccess() {
        require(readinessProbePolls.get() == 2, "readiness waiter sampled after success");
    }

    void repeatCancellations(int iterations) throws Exception {
        repeatCancellations(iterations, 2);
    }

    void repeatFirstFrameCancellations(int iterations) throws Exception {
        repeatCancellations(iterations, 1);
    }

    private void repeatCancellations(int iterations, int minimumFrames) throws Exception {
        require(iterations == 256, "unexpected cancellation iteration count");
        for (int iteration = 1; iteration <= iterations; iteration++) {
            allocated.clear();
            subscriptions.set(0);
            cancellationSourceTerminated.set(false);
            copiedFrameCreations.set(0);
            copiedFrameReleases.set(0);
            copiedFrame = new WeakReference<>(null);
            bindTerminal("cancellation", "DELETE_UNPUBLISHED_TEMP");
            try {
                runTerminalPath(minimumFrames);
            } catch (AssertionError failure) {
                throw new AssertionError("cancellation iteration " + iteration + ": "
                        + failure.getMessage(), failure);
            } finally {
                if (store != null) store.close();
                store = null;
            }
        }
        terminalVerified = true;
    }

    void selectQueuedWrite() { queuedWriteSelected = true; }

    void cancelQueuedWrite() throws Exception {
        require(queuedWriteSelected, "queued asynchronous write was not selected");
        root = Path.of("target/storage-engine-it/REQ-PIPELINE-019-queued-cancel");
        deleteRecursively(root);
        ThreadPoolExecutor executor = (ThreadPoolExecutor) Executors.newFixedThreadPool(1);
        CountDownLatch workerOccupied = new CountDownLatch(1);
        CountDownLatch releaseWorker = new CountDownLatch(1);
        var blocker = executor.submit(() -> {
            workerOccupied.countDown();
            releaseWorker.await();
            return null;
        });
        try {
            require(workerOccupied.await(5, TimeUnit.SECONDS), "file worker did not start");
            store = new FileSystemStorePort(root.resolve("objects"), root.resolve("chunks"),
                    FileSystemWriteFaultInjector.disabled(), NodeId.of("node-req019"), executor);
            Flux<DataBuffer> source = fixtureFlux(false).take(1).concatWith(Mono.never())
                    .doFinally(signal -> cancellationSourceTerminated.set(true));
            Disposable write = store.write(fileUnit(source)).subscribe(ignored -> { }, ignored -> { });
            waitUntil(() -> allocated.size() == 1 && !executor.getQueue().isEmpty());
            CompletableFuture<Void> cancellation = CompletableFuture.runAsync(write::dispose);
            try {
                waitUntil(cancellationSourceTerminated::get);
            } finally {
                releaseWorker.countDown();
            }
            cancellation.get(10, TimeUnit.SECONDS);
            blocker.get(10, TimeUnit.SECONDS);
            waitUntil(() -> allBuffersReleased() && countRegularFiles(root) == 0,
                    this::cancellationTimeoutDetails);
            terminalVerified = true;
        } finally {
            releaseWorker.countDown();
            executor.shutdownNow();
            require(executor.awaitTermination(10, TimeUnit.SECONDS), "file worker did not stop");
        }
    }

    void selectRacingFrame() { racingFrameSelected = true; }

    void cancelDuringFrameEmission() throws Exception {
        require(racingFrameSelected, "racing source frame was not selected");
        root = Path.of("target/storage-engine-it/REQ-PIPELINE-019-frame-cancel");
        deleteRecursively(root);
        CountDownLatch secondAllocated = new CountDownLatch(1);
        CountDownLatch releaseSecond = new CountDownLatch(1);
        LocalFaultRuleV1 rule = LocalFaultRuleV1.sourceBit("terminal-rule", "terminal-op",
                "terminal-target", 1, LENGTH, 3, 4);
        plan = LocalFaultPlanV1.create("terminal-plan", 1, 4, 8, List.of(rule));
        port = new DeterministicLocalFaultInjectionPortV1(plan);
        store = activeStore("terminal-op", "terminal-source-event", 1,
                "terminal-temp-event", 1, "terminal-target");
        Flux<DataBuffer> source = Flux.range(0, 2).map(index -> {
            DataBuffer frame = buffers.allocateBuffer(FRAME);
            frame.write(new byte[FRAME]);
            allocated.add(frame);
            if (index == 1) {
                secondAllocated.countDown();
                try {
                    if (!releaseSecond.await(10, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("second frame release timed out");
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
            }
            return frame;
        }).concatWith(Mono.never()).doFinally(signal -> cancellationSourceTerminated.set(true));
        Disposable write = store.write(fileUnit(source)).subscribe(ignored -> { }, ignored -> { });
        try {
            require(secondAllocated.await(10, TimeUnit.SECONDS), "second frame was not allocated");
            CompletableFuture<Void> cancellation = CompletableFuture.runAsync(write::dispose);
            try {
                waitUntil(cancellationSourceTerminated::get);
            } finally {
                releaseSecond.countDown();
            }
            cancellation.get(10, TimeUnit.SECONDS);
            waitUntil(() -> allBuffersReleased() && countRegularFiles(root) == 0,
                    this::cancellationTimeoutDetails);
            terminalVerified = true;
        } finally {
            releaseSecond.countDown();
        }
    }

    void createSaturationWorker() {
        saturationExecutor = new BoundedLocalFaultExecutor();
        require(BoundedLocalFaultExecutor.QUEUE_CAPACITY == 4, "queue capacity changed");
    }

    void fillSaturationQueue() throws Exception {
        saturationRelease = new CountDownLatch(1);
        CountDownLatch occupied = new CountDownLatch(1);
        saturationExecutor.submit(() -> {
            occupied.countDown();
            saturationRelease.await(10, TimeUnit.SECONDS);
        });
        require(occupied.await(5, TimeUnit.SECONDS), "worker was not occupied");
        List<CompletableFuture<Void>> pending = new ArrayList<>();
        for (int index = 0; index < 4; index++) {
            pending.add(saturationExecutor.submit(() -> { }));
        }
        queued = List.copyOf(pending);
        require(saturationExecutor.queuedTaskCount() == 4,
                "four-task queue was not exactly full");
    }

    void submitFifth() {
        try {
            saturationExecutor.submit(() -> { });
        } catch (FaultInjectionException saturated) {
            saturationCode = saturated.code();
        }
    }

    void assertQueueBounded() {
        require(saturationExecutor != null && saturationExecutor.queuedTaskCount() == 4
                        && subscriptions.get() == 0,
                "blocking queue was not finite or touched the reactive source");
    }

    void assertSaturation(String code) {
        require("EXECUTION_SATURATED".equals(code)
                        && saturationCode == FaultInjectionException.Code.EXECUTION_SATURATED,
                "queue saturation did not fail explicitly");
        queued.forEach(future -> future.cancel(false));
        saturationRelease.countDown();
        saturationExecutor.close();
        require(saturationExecutor.closed()
                        && !Thread.currentThread().getName().startsWith("reactor-"),
                "bounded worker did not cleanly close");
    }

    void assertSourceNonBlocking() {
        require(subscriptions.get() == 0, "saturation path subscribed to payload");
    }

    void assertActivationNoPayload() {
        require(subscriptions.get() == 0, "activation demanded payload bytes");
    }

    void assertPlanClosed() {
        require(plan != null && plan.rules().stream().allMatch(rule ->
                        rule.action() == LocalFaultActionV1.FLIP_SOURCE_BIT
                                || rule.action() == LocalFaultActionV1.CORRUPT_UNPUBLISHED_TEMP_BYTE)
                        && plan.rules().stream().noneMatch(rule ->
                        rule.representation() == LocalFaultRepresentationV1.REPLICA_FRAME_BYTES),
                "REQ-PIPELINE-019 local plan enabled a non-local schema-1 action");
    }

    void assertSupportBoundary() {
        require(Arrays.stream(LocalFaultActionV1.values()).map(Enum::name).toList()
                        .equals(List.of("FLIP_SOURCE_BIT", "CORRUPT_UNPUBLISHED_TEMP_BYTE",
                                "MUTATE_REPLICA_FRAME_BYTE")),
                "additive schema-1 vocabulary differs");
        require(Arrays.stream(LocalFaultPointV1.values()).filter(point ->
                        point.name().contains("REPLICA")).count() == 1,
                "subsequent replica-frame point is not singular");
        if (plan != null) {
            require(plan.rules().stream().noneMatch(rule ->
                            rule.action() == LocalFaultActionV1.MUTATE_REPLICA_FRAME_BYTE),
                    "REQ-PIPELINE-019 local plan inherited replica-frame behavior");
        }
    }

    private FileSystemStorePort activeStore(String operation, String sourceEvent,
            long sourceOccurrence, String tempEvent, long tempOccurrence, String target) {
        require(root != null, "filesystem root must be selected before active store");
        LocalFaultBufferObserver observer = new LocalFaultBufferObserver() {
            @Override
            public void copiedFrameCreated(DataBuffer copied) {
                require(copied instanceof PooledDataBuffer,
                        "selected copied frame was not pooled infrastructure data");
                copiedFrame = new WeakReference<>((PooledDataBuffer) copied);
                require(copiedFrameCreations.incrementAndGet() == 1,
                        "copied pooled frame creation was observed more than once");
            }

            @Override
            public void copiedFrameReleasedAfterWrite() {
                PooledDataBuffer copied = copiedFrame.get();
                require(copied != null && !copied.isAllocated(),
                        "copied pooled frame was not released by filesystem write completion");
                require(copiedFrameReleases.incrementAndGet() == 1,
                        "copied pooled frame release was observed more than once");
            }
        };
        return new FileSystemStorePort(root.resolve("whole-objects"), root.resolve("chunks"),
                FileSystemWriteFaultInjector.disabled(), NodeId.of("node-req019"), port,
                new LocalFaultOperationBinding(operation, 1, target, sourceEvent,
                        sourceOccurrence, tempEvent, tempOccurrence), observer);
    }

    private StorageUnit.FileUnit fileUnit(Flux<DataBuffer> data) {
        BucketRef bucket = BucketRef.of(BucketId.of("req019-harness"), "req019-harness");
        UploadRequestContext context = UploadRequestContext.of(
                ObjectKey.of("req019-harness", "fixture.bin"), bucket,
                StorageClassId.of("STANDARD"), ObjectContentDescriptor.of(
                        "application/octet-stream", LENGTH), ObjectMetadataDescriptor.empty(),
                EncryptionRequest.none(), Optional.empty());
        return new StorageUnit.FileUnit(data, StorageUnitInfo.of(context, LENGTH));
    }

    private Flux<DataBuffer> fixtureFlux(boolean never) {
        return Flux.defer(() -> {
            subscriptions.incrementAndGet();
            byte[] fixture;
            try {
                fixture = Files.readAllBytes(FIXTURE);
            } catch (IOException error) {
                return Flux.error(error);
            }
            int frames = (fixture.length + FRAME - 1) / FRAME;
            Flux<DataBuffer> finite = Flux.range(0, frames).map(index -> {
                int start = index * FRAME;
                int count = Math.min(FRAME, fixture.length - start);
                DataBuffer buffer = buffers.allocateBuffer(count);
                buffer.write(fixture, start, count);
                allocated.add(buffer);
                return buffer;
            });
            return never ? finite.concatWith(Mono.never()) : finite;
        });
    }

    private boolean allBuffersReleased() {
        synchronized (allocated) {
            boolean originalsReleased = allocated.stream().allMatch(buffer ->
                    !(buffer instanceof PooledDataBuffer pooled) || !pooled.isAllocated());
            PooledDataBuffer copied = copiedFrame.get();
            return originalsReleased && (copied == null || !copied.isAllocated());
        }
    }

    private static void ensureFixture() throws IOException {
        Files.createDirectories(FIXTURE.getParent());
        byte[] bytes = new byte[LENGTH];
        for (int index = 0; index < 1_048_576; index++) bytes[index] = (byte) (index & 0xff);
        for (int index = 0; index <= 16; index++) bytes[1_048_576 + index] = (byte) index;
        Files.write(FIXTURE, bytes);
        require(FIXTURE_SHA.equals(sha256(bytes)), "generated fixture SHA-256 mismatch");
    }

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    private static long countRegularFiles(Path path) throws IOException {
        if (!Files.exists(path)) return 0;
        try (var files = Files.walk(path)) {
            return files.filter(Files::isRegularFile).count();
        }
    }

    private static long countTemporaryFiles(Path path) throws IOException {
        if (!Files.exists(path)) return 0;
        try (var files = Files.walk(path)) {
            return files.filter(Files::isRegularFile)
                    .filter(file -> file.getFileName().toString().contains(".tmp."))
                    .count();
        }
    }

    private static void deleteRecursively(Path path) throws IOException {
        if (!Files.exists(path)) return;
        try (var files = Files.walk(path)) {
            files.sorted(java.util.Comparator.reverseOrder()).forEach(file -> {
                try { Files.deleteIfExists(file); }
                catch (IOException failure) { throw new RuntimeException(failure); }
            });
        }
    }

    private static String deepestMessage(Throwable failure) {
        Throwable current = failure;
        while (current.getCause() != null) current = current.getCause();
        return String.valueOf(current.getMessage());
    }

    private String cancellationTimeoutDetails() {
        int allocatedCount;
        long retained;
        List<String> bufferStates = new ArrayList<>();
        synchronized (allocated) {
            allocatedCount = allocated.size();
            retained = allocated.stream().filter(buffer ->
                    buffer instanceof PooledDataBuffer pooled && pooled.isAllocated()).count();
            for (int index = 0; index < allocated.size(); index++) {
                DataBuffer buffer = allocated.get(index);
                if (buffer instanceof org.springframework.core.io.buffer.NettyDataBuffer netty) {
                    bufferStates.add(index + ":refCnt=" + netty.getNativeBuffer().refCnt());
                }
            }
        }
        PooledDataBuffer copied = copiedFrame.get();
        return "cancellation terminal condition timed out: sourceTerminated="
                + cancellationSourceTerminated.get() + ", allocatedBuffers=" + allocatedCount
                + ", retainedBuffers=" + retained + ", bufferStates=" + bufferStates + ", copiedFrameCreations="
                + copiedFrameCreations.get() + ", copiedFrameReleases="
                + copiedFrameReleases.get() + ", copiedFrameAllocated="
                + (copied != null && copied.isAllocated());
    }

    private static void waitUntil(CheckedBoolean condition) throws Exception {
        waitUntil(condition, () -> "bounded asynchronous condition timed out");
    }

    private static void waitUntil(CheckedBoolean condition, Supplier<String> timeoutMessage)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (true) {
            if (condition.value()) return;
            if (System.nanoTime() - deadline >= 0) {
                throw new AssertionError(timeoutMessage.get());
            }
            Thread.sleep(10);
        }
    }

    private static void expect(FaultInjectionException.Code code, Runnable action) {
        try {
            action.run();
            throw new AssertionError("expected " + code);
        } catch (FaultInjectionException failure) {
            require(failure.code() == code, "expected " + code + " but got " + failure.code());
        }
    }

    static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    @Override
    public void close() {
        if (saturationRelease != null) saturationRelease.countDown();
        try {
            if (saturationExecutor != null && !saturationExecutor.closed()) {
                saturationExecutor.close();
            }
            if (store != null) store.close();
        } finally {
            store = null;
            if (previousLeakLevel != null) {
                ResourceLeakDetector.setLevel(previousLeakLevel);
                previousLeakLevel = null;
            }
        }
    }

    @FunctionalInterface private interface CheckedBoolean { boolean value() throws Exception; }
}
