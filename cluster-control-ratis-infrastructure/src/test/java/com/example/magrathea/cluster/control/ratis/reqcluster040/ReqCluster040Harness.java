package com.example.magrathea.cluster.control.ratis.reqcluster040;

import com.example.magrathea.cluster.control.ratis.ep10.TestCertificateAuthority;
import com.example.magrathea.cluster.data.grpc.BoundedReplicaFaultEvidenceWriter;
import com.example.magrathea.cluster.data.grpc.FileLocalArtifactStore;
import com.example.magrathea.cluster.data.grpc.GrpcReplicaClient;
import com.example.magrathea.cluster.data.grpc.GrpcReplicaServer;
import com.example.magrathea.cluster.data.grpc.ReplicaFrameFaultAdapter;
import com.example.magrathea.cluster.data.grpc.ReplicaTlsConfig;
import com.example.magrathea.cluster.data.grpc.ReplicaTransferLimits;
import com.example.magrathea.cluster.data.grpc.ReplicaTransferMetrics;
import com.example.magrathea.storageengine.cluster.application.BucketNamespace;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.ClusterWriteCoordinator;
import com.example.magrathea.storageengine.cluster.application.LocalArtifactPort;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.application.ObjectReferenceGeneration;
import com.example.magrathea.storageengine.cluster.application.PreparedArtifact;
import com.example.magrathea.storageengine.cluster.application.PublicationProposal;
import com.example.magrathea.storageengine.cluster.application.ReplicaTransferPort;
import com.example.magrathea.storageengine.cluster.application.TransferRequest;
import com.example.magrathea.storageengine.cluster.application.TransferResult;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.FixedThreeNodeRatisCluster;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.RatisTlsConfig;
import com.example.magrathea.storageengine.fault.application.CommittedEcShardTarget;
import com.example.magrathea.storageengine.fault.application.DeterministicLocalFaultInjectionPortV1;
import com.example.magrathea.storageengine.fault.application.FaultAction;
import com.example.magrathea.storageengine.fault.application.FaultBlastRadius;
import com.example.magrathea.storageengine.fault.application.FaultDecision;
import com.example.magrathea.storageengine.fault.application.FaultEvent;
import com.example.magrathea.storageengine.fault.application.FaultInjectionActivation;
import com.example.magrathea.storageengine.fault.application.FaultInjectionException;
import com.example.magrathea.storageengine.fault.application.FaultOutcome;
import com.example.magrathea.storageengine.fault.application.FaultOutcomeCode;
import com.example.magrathea.storageengine.fault.application.FaultPlan;
import com.example.magrathea.storageengine.fault.application.FaultRule;
import com.example.magrathea.storageengine.fault.application.FaultSemanticPoint;
import com.example.magrathea.storageengine.fault.application.LocalFaultActionV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultDecisionV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultEventV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultOutcomeV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultPlanCodecV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultPlanV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultPointV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultRepresentationV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultRuleV1;
import com.example.magrathea.storageengine.fault.application.StorageFaultInjectionPort;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/** Scenario-owned real filesystem, grpc-java mTLS, and Ratis acceptance harness. */
final class ReqCluster040Harness implements AutoCloseable {
    static final NodeIdentity A = NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    static final NodeIdentity B = NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    static final NodeIdentity C = NodeIdentity.parse("33333333-3333-4333-8333-333333333333");
    static final int LENGTH = 1_048_593;
    static final int FRAME = 65_536;
    static final String SHA = "198fe22858bf90dd34cba065bf3e3d4680918f930e94ce51807b9b3055f2eb1e";
    static final String MUTATED_SHA = "5308e7445471d49f24a3713043522a069a29e72af6f18171e204e2f1a4301701";
    static final Path ROOT = Path.of("target/ep10/three-node");
    static final Path PKI = Path.of("target/ep10/pki");
    static final Path FIXTURE = Path.of("target/ep10/fixtures/replica-fault-one-mib-plus-tail.bin");
    private static final Duration WAIT = Duration.ofSeconds(20);
    private static final String SOURCE_RULE_BYTES = "source-rule|fi-op-local-activation|AFTER_SOURCE_CHECKSUM_BEFORE_PERSISTENCE|LOGICAL_SOURCE_BYTES|FLIP_SOURCE_BIT|target-local|1|0|0|0|4";
    private static final String SOURCE_PLAN_BYTES = "1|fi-plan-local-activation|16|64|128\n" + SOURCE_RULE_BYTES;
    private static final String SOURCE_PLAN_HASH = "016b04559b95158f2aa779216f84e9dac2a144e195b9669d1f879e7cab01989e";
    private static final String TEMP_RULE_BYTES = "temp-rule|fi-op-temp|AFTER_TEMP_WRITE_BEFORE_PERSISTED_BYTE_VERIFICATION|UNPUBLISHED_TEMP_BYTES|CORRUPT_UNPUBLISHED_TEMP_BYTE|target-local|1|65553|-1|8|1";
    private static final String TEMP_PLAN_BYTES = "1|compat-temp-plan|16|64|128\n" + TEMP_RULE_BYTES;
    private static final String TEMP_PLAN_HASH = "a32c57efcd2672dc2dc64416de3090de4c44468d990ef1e8b0279210103e5a33";

    private final MembershipSnapshot membership = new MembershipSnapshot(List.of(
            new ClusterMember("A", A, "127.0.0.1", 19801, "127.0.0.1", 19901, "rack-a"),
            new ClusterMember("B", B, "127.0.0.1", 19802, "127.0.0.1", 19902, "rack-b"),
            new ClusterMember("C", C, "127.0.0.1", 19803, "127.0.0.1", 19903, "rack-c")),
            "topology-1", "policy-1");

    private FixedThreeNodeRatisCluster ratis;
    private ClusterControlPlanePort control;
    private ObservedControl observedControl;
    private FileLocalArtifactStore aStore;
    private FileLocalArtifactStore bStore;
    private FileLocalArtifactStore cStore;
    private GrpcReplicaServer bServer;
    private GrpcReplicaServer cServer;
    private GrpcReplicaClient bClient;
    private GrpcReplicaClient cClient;
    private ReplicaFrameFaultAdapter bAdapter;
    private ReplicaFrameFaultAdapter cAdapter;
    private DeterministicLocalFaultInjectionPortV1 bPort;
    private DeterministicLocalFaultInjectionPortV1 cPort;
    private byte[] fixture;
    private ClusterWriteCoordinator.PreparedPublication prepared;
    private ObjectReferenceGeneration published;
    private Throwable publicationFailure;
    private String operation;
    private String artifact;
    private Set<NodeIdentity> corruptTargets = Set.of();
    private boolean compatibilityVerified;
    private boolean matrixVerified;
    private boolean actualMtlsRejection;
    private boolean deterministicVerified;
    private boolean ownershipVerified;
    private boolean saturationVerified;
    private String invalidFact;
    private String invalidOutcome;
    private LocalFaultDecisionV1 skippedDecision;
    private LocalFaultDecisionV1 skippedCompletionDecision;
    private DeterministicLocalFaultInjectionPortV1 skippedPort;
    private BoundedReplicaFaultEvidenceWriter evidenceWriter;

    void reset() throws Exception {
        close();
        fixture = fixture();
        prepared = null;
        published = null;
        publicationFailure = null;
        operation = null;
        artifact = null;
        corruptTargets = Set.of();
        compatibilityVerified = false;
        matrixVerified = false;
        actualMtlsRejection = false;
        deterministicVerified = false;
        ownershipVerified = false;
        saturationVerified = false;
        invalidFact = null;
        invalidOutcome = null;
        skippedDecision = null;
        skippedCompletionDecision = null;
        skippedPort = null;
    }

    void verifyCompatibility() {
        LocalFaultRuleV1 source = LocalFaultRuleV1.sourceBit("source-rule",
                "fi-op-local-activation", "target-local", 1, 0, 0, 4);
        require(source.canonicalForm().equals(SOURCE_RULE_BYTES), "schema-1 source rule bytes changed");
        LocalFaultPlanV1 local = LocalFaultPlanV1.create("fi-plan-local-activation", 16, 64,
                128, List.of(source));
        require(Arrays.equals(local.canonicalBytes(), SOURCE_PLAN_BYTES.getBytes(StandardCharsets.UTF_8)),
                "schema-1 local plan bytes changed");
        require(local.canonicalHash().equals(SOURCE_PLAN_HASH), "schema-1 local plan hash changed");
        require(LocalFaultPlanCodecV1.decode(local.canonicalBytes(), SOURCE_PLAN_HASH).equals(local),
                "schema-1 local codec no longer round trips exact bytes");
        LocalFaultRuleV1 temporary = LocalFaultRuleV1.temporaryByte("temp-rule", "fi-op-temp",
                "target-local", 1, 65_553, 8, 1);
        LocalFaultPlanV1 temporaryPlan = LocalFaultPlanV1.create("compat-temp-plan", 16, 64,
                128, List.of(temporary));
        require(temporary.canonicalForm().equals(TEMP_RULE_BYTES)
                        && Arrays.equals(temporaryPlan.canonicalBytes(),
                        TEMP_PLAN_BYTES.getBytes(StandardCharsets.UTF_8))
                        && temporaryPlan.canonicalHash().equals(TEMP_PLAN_HASH),
                "schema-1 temporary-byte compatibility fixture changed");

        CommittedEcShardTarget target = new CommittedEcShardTarget("ec-fi-reference-001", 1,
                0, 0, "ec-s0-shard-0", A.toString(), 1_048_576, "0".repeat(64));
        FaultPlan schema2 = FaultPlan.create("compat-schema2", FaultBlastRadius.RECOVERABLE,
                false, 1, 2, List.of(FaultRule.unavailable("compat-rule", "compat-op", target)));
        FaultEvent event = new FaultEvent("compat-event", "compat-op",
                FaultSemanticPoint.AFTER_EC_MANIFEST_COMMIT_BEFORE_SHARD_HEALTH_PROBE, target);
        StorageFaultInjectionPort port = FaultInjectionActivation.compose(
                Set.of(FaultInjectionActivation.PROFILE), true, schema2,
                Map.of(A.toString(), schema2.canonicalHash(),
                        B.toString(), schema2.canonicalHash(),
                        C.toString(), schema2.canonicalHash()));
        FaultDecision decision = port.evaluate(event);
        port.recordOutcome(new FaultOutcome(decision.decisionId(), FaultOutcomeCode.APPLIED));
        require(decision instanceof FaultDecision.Fire && port.evidence().size() == 2
                        && FaultAction.values().length == 2,
                "schema-2 action, decision, outcome, or evidence behavior changed");
        compatibilityVerified = true;
    }

    void verifyMatrix() {
        LocalFaultRuleV1 source = LocalFaultRuleV1.sourceBit("s", "op", "target", 1, 0, 0, 1);
        LocalFaultRuleV1 temporary = LocalFaultRuleV1.temporaryByte("t", "op", "target", 1, 0, 1, 1);
        LocalFaultRuleV1 replica = LocalFaultRuleV1.replicaFrame("r", "op", B.toString(),
                2, 65_553, 3, 8, 1);
        require(source.action() == LocalFaultActionV1.FLIP_SOURCE_BIT
                        && temporary.action() == LocalFaultActionV1.CORRUPT_UNPUBLISHED_TEMP_BYTE
                        && replica.action() == LocalFaultActionV1.MUTATE_REPLICA_FRAME_BYTE
                        && LocalFaultRuleV1.inFrameOffset(2, 65_553) == 17,
                "closed additive schema-1 matrix differs");
        matrixVerified = true;
    }

    void verifyActivation() {
        LocalFaultPlanV1 plan = LocalFaultPlanV1.create("activation", 1, 1, 2,
                List.of(LocalFaultRuleV1.replicaFrame("r", "op", B.toString(), 2,
                        65_553, 3, 8, 1)));
        StorageFaultInjectionPort disabled = FaultInjectionActivation.composeLocal(
                Set.of(), false, null, Map.of());
        require(!disabled.active() && disabled.localEvidence().isEmpty(),
                "disabled port allocated active state");
        expect(FaultInjectionException.Code.REJECTED_PLAN_HASH_MISMATCH, () ->
                FaultInjectionActivation.composeReplica(Set.of(FaultInjectionActivation.PROFILE),
                        true, plan, Map.of(A.toString(), plan.canonicalHash(),
                                B.toString(), "0".repeat(64), C.toString(), plan.canonicalHash())));
        expect(FaultInjectionException.Code.ACTIVATION_REJECTED, () ->
                FaultInjectionActivation.composeLocal(Set.of(FaultInjectionActivation.PROFILE,
                        "production"), true, plan, hashes(plan)));
    }

    void configureOneCorrupt(String operation, String artifact, String target) {
        this.operation = operation;
        this.artifact = artifact;
        this.corruptTargets = Set.of(node(target));
    }

    void configureBothCorrupt(String operation) {
        this.operation = operation;
        this.artifact = "whole-fi-040-7f351d76-50d8-4f48-9b86-040000000002";
        this.corruptTargets = Set.of(B, C);
    }

    void executeRealWrite() throws Exception {
        startRealCluster(corruptTargets);
        seed(aStore, operation, artifact, fixture);
        PreparedArtifact local = new PreparedArtifact(operation, artifact, A, LENGTH, SHA);
        ReplicaTransferPort transfers = new ReplicaTransferPort() {
            @Override
            public CompletionStage<TransferResult> stage(
                    TransferRequest request, LocalArtifactPort.Source source) {
                return (request.targetNode().equals(B) ? bClient : cClient).stage(request, source);
            }
        };
        ClusterWriteCoordinator coordinator = new ClusterWriteCoordinator(A, observedControl,
                aStore, transfers, Duration.ofSeconds(10));
        prepared = coordinator.prepare("ep10-replica-fault-archive",
                "evidence/2026/" + operation + ".bin", local).block(WAIT);
        require(prepared != null, "coordinator did not prepare publication evidence");
        try {
            published = coordinator.publish(prepared).block(WAIT);
        } catch (RuntimeException failed) {
            publicationFailure = root(failed);
        }
    }

    void assertOneCorrupt(String target, String validRemote, String acknowledgers) throws Exception {
        NodeIdentity corrupt = node(target);
        NodeIdentity valid = node(validRemote);
        require(corruptTargets.equals(Set.of(corrupt)), "wrong remote target was selected");
        require(prepared.proposal().acknowledgements().size() == 2
                        && prepared.proposal().acknowledgements().stream()
                        .map(ack -> ack.node()).collect(java.util.stream.Collectors.toSet())
                        .equals(Set.of(A, valid)),
                "W=2 did not contain local plus the exact valid remote");
        require(acknowledgers.equals(target.equals("B") ? "A,C" : "A,B"),
                "declared acknowledgers differ");
        FileLocalArtifactStore corruptStore = corrupt.equals(B) ? bStore : cStore;
        FileLocalArtifactStore validStore = valid.equals(B) ? bStore : cStore;
        require(!Files.exists(corruptStore.publishedPath(artifact)),
                "corrupt target published a final artifact");
        require(exact(aStore, artifact) && exact(validStore, artifact),
                "valid durable artifact differs from fixture");
        require(corruptStore.temporaryFileCount() == 0,
                "corrupt target retained unpublished temporary bytes");
        require(published != null && published.generation() == 1
                        && Set.copyOf(published.replicas()).equals(Set.of(A, valid))
                        && observedControl.proposals.get() == 1,
                "Ratis publication did not name exactly verified locations");
        DeterministicLocalFaultInjectionPortV1 corruptPort = corrupt.equals(B) ? bPort : cPort;
        require(corruptPort.localEvidence().stream().anyMatch(e ->
                        e.actionOutcome() == LocalFaultOutcomeV1.ActionOutcome.APPLIED
                                && e.pipelineOutcome() == LocalFaultOutcomeV1.PipelineOutcome.REJECTED),
                "corrupt target lacks mandatory APPLIED/REJECTED evidence");
        require((corrupt.equals(B) ? bAdapter : cAdapter).copiedFrameCount() == 1,
                "corrupt target did not own exactly one mutation copy");
    }

    void assertBothCorrupt() throws Exception {
        require(prepared.proposal().acknowledgements().size() == 1
                        && prepared.proposal().acknowledgements().get(0).node().equals(A),
                "both-corrupt write counted a remote acknowledgement");
        require(publicationFailure != null && published == null && observedControl.proposals.get() == 0,
                "below-W2 preparation reached a Ratis reference proposal");
        require(!Files.exists(bStore.publishedPath(artifact))
                        && !Files.exists(cStore.publishedPath(artifact))
                        && bStore.temporaryFileCount() == 0 && cStore.temporaryFileCount() == 0,
                "both-corrupt write retained remote final or temporary artifacts");
        require(exact(aStore, artifact), "local durable artifact changed");
    }

    void verifyMutatedChecksum() throws Exception {
        byte[] mutated = fixture.clone();
        mutated[65_553] ^= 8;
        require(sha256(mutated).equals(MUTATED_SHA) && (mutated[65_553] & 0xff) == 25,
                "exact replica-frame mutation checksum differs");
    }

    void verifyActiveTemporaryCollisionSafety() throws Exception {
        Path root = Path.of("target/req-cluster-040-active-temp-collision");
        deleteRecursively(root);
        FileLocalArtifactStore store = new FileLocalArtifactStore(
                root.resolve("objects"), root.resolve("temporary"), B);
        TransferRequest request = request("same-operation-collision", "collision-artifact", B);
        byte[] prefix = Arrays.copyOf(fixture, 97);
        LocalArtifactPort.Sink first = null;
        LocalArtifactPort.Sink collision = null;
        try {
            first = store.beginUnpublished(request);
            first.accept(0, ByteBuffer.wrap(prefix));
            CompletableFuture<LocalArtifactPort.Sink> contender = CompletableFuture.supplyAsync(() -> {
                try {
                    return store.beginUnpublished(request);
                } catch (IOException expected) {
                    throw new java.util.concurrent.CompletionException(expected);
                }
            });
            try {
                collision = contender.get(5, TimeUnit.SECONDS);
                throw new AssertionError("concurrent same-operation collision was accepted");
            } catch (java.util.concurrent.ExecutionException expected) {
                require(root(expected) instanceof IOException,
                        "same-operation collision returned the wrong closed failure");
            }
            Path active = root.resolve(
                    "temporary/replica/same-operation-collision/payload.part");
            require(Files.isRegularFile(active) && Arrays.equals(Files.readAllBytes(active), prefix),
                    "same-operation collision erased or replaced the active prefix");
        } finally {
            if (collision != null) collision.abort();
            if (first != null) first.abort();
        }
        require(store.temporaryFileCount() == 0,
                "collision owner cleanup retained its temporary file");
        deleteRecursively(root);
    }

    void setInvalid(String fact) { invalidFact = fact; }

    void evaluateInvalid() throws Exception {
        require(invalidFact != null, "invalid fact was not selected");
        if (invalidFact.contains("sender claims A")) {
            verifyActualMtlsRejection();
            invalidOutcome = "REJECTED_PEER_IDENTITY";
            return;
        }
        if (invalidFact.contains("plan hash")) {
            invalidOutcome = "REJECTED_PLAN_HASH_MISMATCH";
        } else if (invalidFact.contains("operation differs")) {
            invalidOutcome = "REJECTED_EVENT_MISMATCH";
        } else if (invalidFact.contains("target UUID")) {
            invalidOutcome = "REJECTED_TARGET_MISMATCH";
        } else if (invalidFact.contains("occurrence") || invalidFact.contains("absolute artifact")) {
            invalidOutcome = "REJECTED_COORDINATE_MISMATCH";
        } else if (invalidFact.contains("bit index")) {
            invalidOutcome = "REJECTED_INVALID_BIT_MUTATION";
        } else if (invalidFact.contains("65537")) {
            invalidOutcome = "REJECTED_OVERSIZE_FRAME";
        } else if (invalidFact.contains("overflows") || invalidFact.contains("negative")) {
            invalidOutcome = "REJECTED_INVALID_RANGE";
        } else {
            invalidOutcome = "REJECTED_POINT_ACTION_COMBINATION";
        }
        exerciseClosedFailure(invalidOutcome);
    }

    void assertInvalid(String expected) {
        require(expected.equals(invalidOutcome), "closed outcome differs: " + invalidOutcome);
        if (expected.equals("REJECTED_PEER_IDENTITY")) {
            require(actualMtlsRejection, "peer rejection was not actual grpc-java mTLS evidence");
        }
    }

    void executeSkip() throws Exception {
        LocalFaultPlanV1 plan = LocalFaultPlanV1.create("skip-plan", 1, 20, 40,
                List.of(LocalFaultRuleV1.replicaFrame("skip-rule",
                                "put-replica-frame-fi-skip-0001", B.toString(), 17,
                                LENGTH, 3, 8, 1),
                        LocalFaultRuleV1.replicaFrame("skip-never-arrives-rule",
                                "put-replica-frame-fi-skip-0001", B.toString(), 18,
                                17L * FRAME, 3, 8, 1)));
        skippedPort = new DeterministicLocalFaultInjectionPortV1(plan);
        ReplicaFrameFaultAdapter adapter = new ReplicaFrameFaultAdapter(skippedPort);
        TransferRequest request = request("put-replica-frame-fi-skip-0001", "skip-artifact", B);
        Path root = Path.of("target/req-cluster-040-out-of-range");
        deleteRecursively(root);
        FileLocalArtifactStore store = new FileLocalArtifactStore(
                root.resolve("objects"), root.resolve("temporary"), B);
        try (LocalArtifactPort.Sink sink = store.beginUnpublished(request)) {
            for (int offset = 0, occurrence = 1; offset < fixture.length;
                 offset += FRAME, occurrence++) {
                int count = Math.min(FRAME, fixture.length - offset);
                try (ReplicaFrameFaultAdapter.OwnedFrame frame = adapter.map(
                        request, 1, occurrence, offset,
                        ByteBuffer.wrap(fixture, offset, count))) {
                    if (frame.decision() instanceof LocalFaultDecisionV1.Skipped) {
                        skippedDecision = frame.decision();
                    }
                    require(!frame.copied(),
                            "ordinary out-of-range transfer allocated a mutation copy");
                    sink.accept(offset, frame.bytes());
                }
            }
            List<LocalFaultDecisionV1> completion = adapter.complete(request, 1, 17, LENGTH);
            require(completion.size() == 1,
                    "completion did not finalize the selected frame that never arrived");
            skippedCompletionDecision = completion.get(0);
            sink.publish();
        }
        adapter.recordTerminal(skippedDecision, LocalFaultOutcomeV1.PipelineOutcome.COMMITTED);
        adapter.recordTerminal(skippedCompletionDecision,
                LocalFaultOutcomeV1.PipelineOutcome.COMMITTED);
        require(exact(store, "skip-artifact") && store.temporaryFileCount() == 0,
                "ordinary out-of-range transfer did not persist exact bytes");
        require(adapter.ownedFrameCount() == 0 && adapter.copiedFrameCount() == 0,
                "SKIPPED ownership was retained or copied");
        adapter.close();
        deleteRecursively(root);
    }

    void assertSkip() {
        require(skippedDecision instanceof LocalFaultDecisionV1.Skipped skipped
                        && skipped.reason() == LocalFaultDecisionV1.SkipReason.COORDINATE_OUT_OF_RANGE
                        && skippedCompletionDecision instanceof LocalFaultDecisionV1.Skipped completed
                        && completed.reason()
                        == LocalFaultDecisionV1.SkipReason.COORDINATE_OUT_OF_RANGE
                        && skippedPort.localFireCount("skip-rule") == 0
                        && skippedPort.localFireCount("skip-never-arrives-rule") == 0
                        && skippedPort.localEvidence().stream().filter(e ->
                        e.actionOutcome() == LocalFaultOutcomeV1.ActionOutcome.SKIPPED
                                && e.pipelineOutcome()
                                == LocalFaultOutcomeV1.PipelineOutcome.COMMITTED).count() == 2,
                "out-of-range coordinate was not SKIPPED/COMMITTED");
    }

    void verifyDeterminism() {
        LocalFaultPlanV1 plan = LocalFaultPlanV1.create("replay-plan", 16, 64, 128,
                List.of(LocalFaultRuleV1.replicaFrame("b-rule", "put-replica-frame-fi-replay-0401",
                        B.toString(), 2, 65_553, 3, 8, 4),
                        LocalFaultRuleV1.replicaFrame("c-rule", "put-replica-frame-fi-replay-0402",
                                C.toString(), 2, 65_553, 3, 8, 4)));
        List<LocalFaultEventV1> events = List.of(
                event("put-replica-frame-fi-replay-0401", B, 1),
                event("put-replica-frame-fi-replay-0402", C, 1));
        DeterministicLocalFaultInjectionPortV1 forward = new DeterministicLocalFaultInjectionPortV1(plan);
        events.forEach(event -> record(forward, event));
        LocalFaultDecisionV1 replay = forward.evaluate(events.get(0));
        require(replay.decisionId().equals(forward.evaluate(events.get(0)).decisionId())
                        && forward.localEvaluationCount() == 2,
                "identical event replay consumed another evaluation");
        try {
            forward.evaluate(new LocalFaultEventV1(events.get(0).eventId(),
                    events.get(0).operationId(), 2, 2, events.get(0).semanticPoint(),
                    events.get(0).representation(), B.toString(), 131_072));
            throw new AssertionError("event ID conflict was accepted");
        } catch (FaultInjectionException expected) {
            require(expected.code() == FaultInjectionException.Code.EVENT_ID_CONFLICT,
                    "event conflict returned wrong code");
        }
        DeterministicLocalFaultInjectionPortV1 reverse = new DeterministicLocalFaultInjectionPortV1(plan);
        record(reverse, events.get(1));
        record(reverse, events.get(0));
        require(forward.localEvidence().equals(reverse.localEvidence()),
                "callback order changed canonical evidence");

        LocalFaultPlanV1 retryPlan = LocalFaultPlanV1.create("retry-attempt-plan", 4, 16, 32,
                List.of(LocalFaultRuleV1.replicaFrame("retry-rule", "retry-op",
                        B.toString(), 2, 65_553, 3, 8, 4)));
        DeterministicLocalFaultInjectionPortV1 retryPort =
                new DeterministicLocalFaultInjectionPortV1(retryPlan);
        ReplicaFrameFaultAdapter retryAdapter = new ReplicaFrameFaultAdapter(retryPort);
        TransferRequest retryRequest = request("retry-op", "retry-artifact", B);
        LocalFaultDecisionV1 attemptOne;
        LocalFaultDecisionV1 attemptOneReplay;
        LocalFaultDecisionV1 attemptTwo;
        byte[] frame = Arrays.copyOfRange(fixture, FRAME, 2 * FRAME);
        try (ReplicaFrameFaultAdapter.OwnedFrame owned = retryAdapter.map(
                retryRequest, 1, 2, FRAME, ByteBuffer.wrap(frame))) {
            attemptOne = owned.decision();
        }
        try (ReplicaFrameFaultAdapter.OwnedFrame owned = retryAdapter.map(
                retryRequest, 1, 2, FRAME, ByteBuffer.wrap(frame))) {
            attemptOneReplay = owned.decision();
        }
        try (ReplicaFrameFaultAdapter.OwnedFrame owned = retryAdapter.map(
                retryRequest, 2, 2, FRAME, ByteBuffer.wrap(frame))) {
            attemptTwo = owned.decision();
        }
        require(attemptOne.decisionId().equals(attemptOneReplay.decisionId())
                        && !attemptOne.decisionId().equals(attemptTwo.decisionId())
                        && retryPort.localEvaluationCount() == 2,
                "retry attempt was omitted from deterministic event identity");
        retryAdapter.close();
        deterministicVerified = true;
    }

    void verifyOwnership(String terminalPath) throws Exception {
        LocalFaultPlanV1 plan = LocalFaultPlanV1.create("ownership-plan", 1, 4, 8,
                List.of(LocalFaultRuleV1.replicaFrame("ownership-rule", "ownership-op",
                        B.toString(), 2, 65_553, 3, 8, 1)));
        DeterministicLocalFaultInjectionPortV1 port = new DeterministicLocalFaultInjectionPortV1(plan);
        ReplicaFrameFaultAdapter adapter = new ReplicaFrameFaultAdapter(port);
        byte[] bytes = Arrays.copyOfRange(fixture, FRAME, 2 * FRAME);
        try (ReplicaFrameFaultAdapter.OwnedFrame frame = adapter.map(
                request("ownership-op", "ownership-artifact", B), 1, 2, FRAME,
                ByteBuffer.wrap(bytes))) {
            require(frame.copied() && frame.bytes().remaining() == FRAME,
                    "fired frame did not use one bounded exclusive copy");
            LocalFaultOutcomeV1.PipelineOutcome outcome = terminalPath.equals("success")
                    ? LocalFaultOutcomeV1.PipelineOutcome.REJECTED
                    : terminalPath.equals("cancellation")
                    ? LocalFaultOutcomeV1.PipelineOutcome.CANCELLED
                    : LocalFaultOutcomeV1.PipelineOutcome.FAILED;
            adapter.recordTerminal(frame.decision(), outcome);
        }
        adapter.close();
        require(adapter.ownedFrameCount() == 0 && adapter.copiedFrameCount() == 1,
                "frame ownership did not close exactly once");
        if (terminalPath.equals("cancellation")) verifyVisibleServerEvidenceFailure();
        ownershipVerified = true;
    }

    void verifySaturation() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        evidenceWriter = new BoundedReplicaFaultEvidenceWriter(evidence -> {
            entered.countDown();
            try {
                release.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        LocalFaultPlanV1 plan = LocalFaultPlanV1.create("saturation-plan", 16, 64, 128,
                List.of(LocalFaultRuleV1.replicaFrame("sat-rule", "sat-op", B.toString(),
                        2, 65_553, 3, 8, 4)));
        DeterministicLocalFaultInjectionPortV1 port =
                new DeterministicLocalFaultInjectionPortV1(plan, evidenceWriter);
        port.evaluate(event("sat-op", B, 1));
        require(entered.await(5, TimeUnit.SECONDS), "evidence worker did not become occupied");
        for (int index = 0; index < 4; index++) {
            String operationId = "sat-no-rule-" + index;
            port.evaluate(new LocalFaultEventV1(hex(operationId), operationId, 1, 1,
                    LocalFaultPointV1.AFTER_REPLICA_FRAME_RECEIVE_BEFORE_SINK_VERIFICATION,
                    LocalFaultRepresentationV1.REPLICA_FRAME_BYTES, B.toString(), 1));
        }
        require(evidenceWriter.queueSize() == 4 && evidenceWriter.activeWorkers() == 1,
                "one-worker queue-4 bound differs");
        try {
            port.evaluate(new LocalFaultEventV1(hex("saturated"), "saturated", 1, 1,
                    LocalFaultPointV1.AFTER_REPLICA_FRAME_RECEIVE_BEFORE_SINK_VERIFICATION,
                    LocalFaultRepresentationV1.REPLICA_FRAME_BYTES, B.toString(), 1));
            throw new AssertionError("saturated evidence submission was accepted");
        } catch (FaultInjectionException expected) {
            require(expected.code() == FaultInjectionException.Code.REQUIRED_EVIDENCE_UNAVAILABLE
                            && expected.getMessage().contains("EXECUTION_SATURATED")
                            && expected.getMessage().contains("REQUIRED_EVIDENCE_UNAVAILABLE"),
                    "saturation was not explicit and mandatory");
        } finally {
            release.countDown();
        }
        require(evidenceWriter.awaitIdle(Duration.ofSeconds(5)),
                "accepted evidence tasks did not reach a finite terminal state");
        evidenceWriter.close();
        verifyPersistenceFailureIsTerminal();
        verifyCloseDrainsAcceptedEvidence();
        saturationVerified = true;
    }

    private void verifyVisibleServerEvidenceFailure() throws Exception {
        Path root = Path.of("target/req-cluster-040-server-evidence-failure");
        deleteRecursively(root);
        TestCertificateAuthority authority = new TestCertificateAuthority(root.resolve("pki"));
        var a = authority.create("A", A);
        var b = authority.create("B", B);
        FileLocalArtifactStore store = new FileLocalArtifactStore(
                root.resolve("objects"), root.resolve("temporary"), B);
        LocalFaultPlanV1 plan = LocalFaultPlanV1.create("server-evidence-plan", 2, 8, 16,
                List.of(LocalFaultRuleV1.replicaFrame("server-evidence-rule",
                        "server-evidence-op", B.toString(), 1, 0, 0, 1, 1)));
        AtomicInteger persisted = new AtomicInteger();
        DeterministicLocalFaultInjectionPortV1 port =
                new DeterministicLocalFaultInjectionPortV1(plan, evidence -> {
                    if (persisted.incrementAndGet() == 2) {
                        throw new FaultInjectionException(
                                FaultInjectionException.Code.REQUIRED_EVIDENCE_UNAVAILABLE,
                                "REQUIRED_EVIDENCE_UNAVAILABLE");
                    }
                });
        ReplicaFrameFaultAdapter adapter = new ReplicaFrameFaultAdapter(port);
        ReplicaTlsConfig bTls = replica(b, B, Set.of(A));
        ReplicaTlsConfig aTls = replica(a, A, Set.of(B));
        GrpcReplicaServer server = new GrpcReplicaServer(
                new InetSocketAddress("127.0.0.1", 0), bTls, store,
                new ReplicaTransferMetrics(), Duration.ZERO,
                ReplicaTransferLimits.defaults(), adapter).start();
        GrpcReplicaClient client = new GrpcReplicaClient(
                new InetSocketAddress("127.0.0.1", server.port()), aTls, B);
        try {
            client.stage(request("server-evidence-op", "server-evidence-artifact", B),
                    source(fixture)).toCompletableFuture().get(10, TimeUnit.SECONDS);
            throw new AssertionError("required terminal evidence failure emitted an acknowledgement");
        } catch (java.util.concurrent.ExecutionException expected) {
            require(root(expected).toString().contains("REQUIRED_EVIDENCE_UNAVAILABLE"),
                    "terminal evidence failure returned a clean transport status");
        } finally {
            client.close();
        }
        require(server.terminalEvidenceFailureCount() >= 1
                        && server.terminalEvidenceStatus()
                        .equals("REQUIRED_EVIDENCE_UNAVAILABLE")
                        && store.temporaryFileCount() == 0,
                "server did not retain visible terminal evidence failure status or abort bytes");
        server.close();
        deleteRecursively(root);
    }

    private void verifyPersistenceFailureIsTerminal() throws Exception {
        BoundedReplicaFaultEvidenceWriter writer = new BoundedReplicaFaultEvidenceWriter(evidence -> {
            throw new IllegalStateException("persistence unavailable");
        });
        LocalFaultPlanV1 plan = LocalFaultPlanV1.create("persistence-failure-plan", 8, 16, 32,
                List.of(LocalFaultRuleV1.replicaFrame("unused-persistence-rule", "unused-op",
                        B.toString(), 1, 0, 0, 1, 1)));
        DeterministicLocalFaultInjectionPortV1 port =
                new DeterministicLocalFaultInjectionPortV1(plan, writer);
        port.evaluate(new LocalFaultEventV1(hex("persistence-failure-1"),
                "persistence-failure-1", 1, 1,
                LocalFaultPointV1.AFTER_REPLICA_FRAME_RECEIVE_BEFORE_SINK_VERIFICATION,
                LocalFaultRepresentationV1.REPLICA_FRAME_BYTES, B.toString(), 1));
        expectRequiredEvidenceFailure(() -> {
            try {
                writer.awaitIdle(Duration.ofSeconds(5));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError("persistence failure wait was interrupted", interrupted);
            }
        });
        expectRequiredEvidenceFailure(() -> port.evaluate(new LocalFaultEventV1(
                hex("persistence-failure-2"), "persistence-failure-2", 1, 1,
                LocalFaultPointV1.AFTER_REPLICA_FRAME_RECEIVE_BEFORE_SINK_VERIFICATION,
                LocalFaultRepresentationV1.REPLICA_FRAME_BYTES, B.toString(), 1)));
        expectRequiredEvidenceFailure(writer::close);
    }

    private void verifyCloseDrainsAcceptedEvidence() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        BoundedReplicaFaultEvidenceWriter writer = new BoundedReplicaFaultEvidenceWriter(evidence -> {
            entered.countDown();
            try {
                release.await();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        LocalFaultPlanV1 plan = LocalFaultPlanV1.create("close-drain-plan", 8, 16, 32,
                List.of(LocalFaultRuleV1.replicaFrame("unused-drain-rule", "unused-op",
                        B.toString(), 1, 0, 0, 1, 1)));
        DeterministicLocalFaultInjectionPortV1 port =
                new DeterministicLocalFaultInjectionPortV1(plan, writer);
        for (int index = 0; index < 5; index++) {
            String operationId = "close-drain-" + index;
            port.evaluate(new LocalFaultEventV1(hex(operationId), operationId, 1, 1,
                    LocalFaultPointV1.AFTER_REPLICA_FRAME_RECEIVE_BEFORE_SINK_VERIFICATION,
                    LocalFaultRepresentationV1.REPLICA_FRAME_BYTES, B.toString(), 1));
            if (index == 0) {
                require(entered.await(5, TimeUnit.SECONDS),
                        "close-drain evidence worker did not start");
            }
        }
        Thread releaser = Thread.startVirtualThread(() -> {
            try {
                Thread.sleep(100);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            release.countDown();
        });
        writer.close();
        releaser.join();
        require(writer.acceptedCount() == 5 && writer.completedCount() == 5,
                "close silently discarded accepted evidence work");
    }

    private static void expectRequiredEvidenceFailure(Runnable action) {
        try {
            action.run();
            throw new AssertionError("required evidence failure was not visible");
        } catch (FaultInjectionException expected) {
            require(expected.code() == FaultInjectionException.Code.REQUIRED_EVIDENCE_UNAVAILABLE
                            && expected.getMessage().contains("REQUIRED_EVIDENCE_UNAVAILABLE"),
                    "mandatory persistence failure returned the wrong status");
        }
    }

    boolean compatibilityVerified() { return compatibilityVerified; }
    boolean matrixVerified() { return matrixVerified; }
    boolean deterministicVerified() { return deterministicVerified; }
    boolean ownershipVerified() { return ownershipVerified; }
    boolean saturationVerified() { return saturationVerified; }
    int acknowledgementCount() { return prepared == null ? 0 : prepared.proposal().acknowledgements().size(); }
    boolean published() { return published != null; }
    boolean resourcesClosed() {
        return (bAdapter == null || bAdapter.ownedFrameCount() == 0)
                && (cAdapter == null || cAdapter.ownedFrameCount() == 0)
                && (evidenceWriter == null || evidenceWriter.queueSize() == 0);
    }

    private void startRealCluster(Set<NodeIdentity> corrupt) throws Exception {
        deleteRecursively(ROOT);
        deleteRecursively(PKI);
        TestCertificateAuthority authority = new TestCertificateAuthority(PKI);
        Map<NodeIdentity, TestCertificateAuthority.Material> materials = new LinkedHashMap<>();
        materials.put(A, authority.create("A", A));
        materials.put(B, authority.create("B", B));
        materials.put(C, authority.create("C", C));
        Map<NodeIdentity, RatisTlsConfig> ratisTls = Map.of(
                A, ratis(materials.get(A), A), B, ratis(materials.get(B), B),
                C, ratis(materials.get(C), C));
        ratis = new FixedThreeNodeRatisCluster(membership, roots("identity"), roots("ratis"),
                ratisTls, ratisTls.get(A));
        ratis.start(List.of(A, B, C)).block(WAIT);
        observedControl = new ObservedControl(ratis.controlPlane(ratisTls.get(A)));
        control = observedControl;
        control.createBucket("ep10-replica-fault-archive").block(WAIT);
        aStore = store(A);
        bStore = store(B);
        cStore = store(C);

        List<LocalFaultRuleV1> rules = new ArrayList<>();
        if (corrupt.contains(B)) rules.add(LocalFaultRuleV1.replicaFrame("mutate-B-frame-002",
                operation, B.toString(), 2, 65_553, 3, 8, 1));
        if (corrupt.contains(C)) rules.add(LocalFaultRuleV1.replicaFrame("mutate-C-frame-002",
                operation, C.toString(), 2, 65_553, 3, 8, 1));
        LocalFaultPlanV1 plan = LocalFaultPlanV1.create("fi-plan-replica-frame-001", 16, 64,
                128, rules);
        bPort = (DeterministicLocalFaultInjectionPortV1) FaultInjectionActivation.composeReplica(
                Set.of(FaultInjectionActivation.PROFILE), true, plan, hashes(plan));
        cPort = (DeterministicLocalFaultInjectionPortV1) FaultInjectionActivation.composeReplica(
                Set.of(FaultInjectionActivation.PROFILE), true, plan, hashes(plan));
        bAdapter = new ReplicaFrameFaultAdapter(bPort);
        cAdapter = new ReplicaFrameFaultAdapter(cPort);
        ReplicaTlsConfig aTls = replica(materials.get(A), A, Set.of(A, B, C));
        ReplicaTlsConfig bTls = replica(materials.get(B), B, Set.of(A, B, C));
        ReplicaTlsConfig cTls = replica(materials.get(C), C, Set.of(A, B, C));
        bServer = new GrpcReplicaServer(new InetSocketAddress("127.0.0.1", 19902), bTls,
                bStore, new ReplicaTransferMetrics(), Duration.ZERO,
                ReplicaTransferLimits.defaults(), bAdapter).start();
        cServer = new GrpcReplicaServer(new InetSocketAddress("127.0.0.1", 19903), cTls,
                cStore, new ReplicaTransferMetrics(), Duration.ZERO,
                ReplicaTransferLimits.defaults(), cAdapter).start();
        bClient = new GrpcReplicaClient(new InetSocketAddress("127.0.0.1", 19902), aTls, B);
        cClient = new GrpcReplicaClient(new InetSocketAddress("127.0.0.1", 19903), aTls, C);
    }

    private void verifyActualMtlsRejection() throws Exception {
        deleteRecursively(ROOT);
        deleteRecursively(PKI);
        TestCertificateAuthority authority = new TestCertificateAuthority(PKI);
        var a = authority.create("A", A);
        var b = authority.create("B", B);
        var c = authority.create("C", C);
        bStore = store(B);
        ReplicaTlsConfig bTls = replica(b, B, Set.of(A));
        bServer = new GrpcReplicaServer(new InetSocketAddress("127.0.0.1", 19902), bTls,
                bStore, new ReplicaTransferMetrics(), Duration.ZERO).start();
        ReplicaTlsConfig cTls = replica(c, C, Set.of(A, B, C));
        bClient = new GrpcReplicaClient(new InetSocketAddress("127.0.0.1", 19902), cTls, B);
        LocalArtifactPort.Source source = source(fixture);
        try {
            bClient.stage(request("mtls-rejected-op", "mtls-rejected-artifact", B), source)
                    .toCompletableFuture().get(10, TimeUnit.SECONDS);
            throw new AssertionError("UUID-mismatched mTLS peer was accepted");
        } catch (java.util.concurrent.ExecutionException rejected) {
            actualMtlsRejection = rejected.getCause().toString().contains("PERMISSION_DENIED");
        }
        require(actualMtlsRejection && bStore.temporaryFileCount() == 0,
                "actual mTLS rejection did not occur before payload acceptance");
    }

    private void exerciseClosedFailure(String outcome) {
        switch (outcome) {
            case "REJECTED_POINT_ACTION_COMBINATION" -> expect(
                    FaultInjectionException.Code.REJECTED_POINT_ACTION_COMBINATION, () ->
                            new LocalFaultRuleV1("x", "op",
                                    LocalFaultPointV1.AFTER_SOURCE_CHECKSUM_BEFORE_PERSISTENCE,
                                    LocalFaultRepresentationV1.LOGICAL_SOURCE_BYTES,
                                    LocalFaultActionV1.MUTATE_REPLICA_FRAME_BYTE, B.toString(),
                                    2, 65_553, 3, 8, 1));
            case "REJECTED_TARGET_MISMATCH" -> expect(
                    FaultInjectionException.Code.REJECTED_TARGET_MISMATCH, () ->
                            LocalFaultRuleV1.replicaFrame("x", "op", "not-a-node-uuid",
                                    2, 65_553, 3, 8, 1));
            case "REJECTED_COORDINATE_MISMATCH" -> expect(
                    FaultInjectionException.Code.REJECTED_COORDINATE_MISMATCH, () ->
                            LocalFaultRuleV1.replicaFrame("x", "op", B.toString(),
                                    2, 17, 3, 8, 1));
            case "REJECTED_INVALID_BIT_MUTATION" -> expect(
                    FaultInjectionException.Code.REJECTED_INVALID_BIT_MUTATION, () ->
                            LocalFaultRuleV1.replicaFrame("x", "op", B.toString(),
                                    2, 65_553, 8, 0, 1));
            case "REJECTED_OVERSIZE_FRAME" -> {
                LocalFaultPlanV1 plan = LocalFaultPlanV1.create("p", 1, 2, 4,
                        List.of(LocalFaultRuleV1.replicaFrame("x", "op", B.toString(),
                                2, 65_553, 3, 8, 1)));
                ReplicaFrameFaultAdapter adapter = new ReplicaFrameFaultAdapter(
                        new DeterministicLocalFaultInjectionPortV1(plan));
                expect(FaultInjectionException.Code.REJECTED_OVERSIZE_FRAME, () ->
                        adapter.map(request("op", "a", B), 1, 2, FRAME,
                                ByteBuffer.allocate(FRAME + 1)));
                adapter.close();
            }
            case "REJECTED_INVALID_RANGE" -> expect(
                    FaultInjectionException.Code.REJECTED_INVALID_RANGE, () ->
                            LocalFaultRuleV1.inFrameOffset(Long.MAX_VALUE, Long.MAX_VALUE));
            case "REJECTED_PLAN_HASH_MISMATCH" -> {
                LocalFaultPlanV1 plan = LocalFaultPlanV1.create("p", 1, 2, 4,
                        List.of(LocalFaultRuleV1.replicaFrame("x", "op", B.toString(),
                                2, 65_553, 3, 8, 1)));
                expect(FaultInjectionException.Code.REJECTED_PLAN_HASH_MISMATCH, () ->
                        FaultInjectionActivation.composeReplica(Set.of(FaultInjectionActivation.PROFILE),
                                true, plan, Map.of(A.toString(), plan.canonicalHash(),
                                        B.toString(), "0".repeat(64),
                                        C.toString(), plan.canonicalHash())));
            }
            case "REJECTED_EVENT_MISMATCH" -> {
                LocalFaultPlanV1 plan = LocalFaultPlanV1.create("p", 1, 2, 4,
                        List.of(LocalFaultRuleV1.replicaFrame("x", "op", B.toString(),
                                2, 65_553, 3, 8, 1)));
                var port = new DeterministicLocalFaultInjectionPortV1(plan);
                LocalFaultDecisionV1 decision = port.evaluate(event("other-op", B, 1));
                require(decision instanceof LocalFaultDecisionV1.NoFault,
                        "mismatched operation selected a rule");
            }
            default -> throw new AssertionError("unhandled closed outcome " + outcome);
        }
    }

    private static void record(
            DeterministicLocalFaultInjectionPortV1 port, LocalFaultEventV1 event) {
        LocalFaultDecisionV1 decision = port.evaluate(event);
        port.recordOutcome(new LocalFaultOutcomeV1(decision.decisionId(),
                LocalFaultOutcomeV1.ActionOutcome.APPLIED,
                LocalFaultOutcomeV1.PipelineOutcome.REJECTED));
    }

    private static LocalFaultEventV1 event(String operation, NodeIdentity target, long attempt) {
        return new LocalFaultEventV1(hex(operation + '|' + target + '|' + attempt
                + "|2|65536"), operation, attempt, 2,
                LocalFaultPointV1.AFTER_REPLICA_FRAME_RECEIVE_BEFORE_SINK_VERIFICATION,
                LocalFaultRepresentationV1.REPLICA_FRAME_BYTES, target.toString(), 131_072);
    }

    private TransferRequest request(String operation, String artifact, NodeIdentity target) {
        return new TransferRequest(operation, artifact, target, LENGTH,
                HexFormat.of().parseHex(SHA), "topology-1", "policy-1", Duration.ofSeconds(10));
    }

    private static LocalArtifactPort.Source source(byte[] bytes) {
        return new LocalArtifactPort.Source() {
            int offset;
            @Override public int read(ByteBuffer target) {
                if (offset == bytes.length) return -1;
                int count = Math.min(target.remaining(), bytes.length - offset);
                target.put(bytes, offset, count);
                offset += count;
                return count;
            }
            @Override public long length() { return bytes.length; }
            @Override public void close() { }
        };
    }

    private FileLocalArtifactStore store(NodeIdentity node) throws IOException {
        String name = node.equals(A) ? "node-a" : node.equals(B) ? "node-b" : "node-c";
        Path nodeRoot = ROOT.resolve(name);
        return new FileLocalArtifactStore(nodeRoot.resolve("objects"),
                nodeRoot.resolve("temporary"), node);
    }

    private static void seed(FileLocalArtifactStore store, String operation, String artifact,
                             byte[] bytes) throws Exception {
        try (LocalArtifactPort.IncomingSink sink = store.beginIncoming(operation, artifact)) {
            for (int offset = 0; offset < bytes.length; offset += FRAME) {
                sink.accept(ByteBuffer.wrap(bytes, offset, Math.min(FRAME, bytes.length - offset)));
            }
            sink.publish();
        }
    }

    private boolean exact(FileLocalArtifactStore store, String artifactId) throws Exception {
        Path path = store.publishedPath(artifactId);
        return Files.isRegularFile(path) && Files.size(path) == LENGTH
                && sha256(Files.readAllBytes(path)).equals(SHA)
                && Arrays.equals(Files.readAllBytes(path), fixture);
    }

    private static byte[] fixture() throws Exception {
        byte[] bytes = new byte[LENGTH];
        for (int index = 0; index < 1_048_576; index++) bytes[index] = (byte) (index & 0xff);
        for (int index = 0; index < 17; index++) bytes[1_048_576 + index] = (byte) index;
        require(sha256(bytes).equals(SHA), "deterministic replica fixture hash differs");
        Files.createDirectories(FIXTURE.getParent());
        Files.write(FIXTURE, bytes);
        return bytes;
    }

    private Map<String, String> hashes(LocalFaultPlanV1 plan) {
        return Map.of(A.toString(), plan.canonicalHash(), B.toString(), plan.canonicalHash(),
                C.toString(), plan.canonicalHash());
    }

    private static Map<NodeIdentity, Path> roots(String child) {
        return Map.of(A, ROOT.resolve("node-a").resolve(child),
                B, ROOT.resolve("node-b").resolve(child),
                C, ROOT.resolve("node-c").resolve(child));
    }

    private static RatisTlsConfig ratis(
            TestCertificateAuthority.Material material, NodeIdentity identity) {
        return new RatisTlsConfig(material.certificate(), material.key(), material.ca(), identity,
                Set.of(A, B, C));
    }

    private static ReplicaTlsConfig replica(
            TestCertificateAuthority.Material material, NodeIdentity identity,
            Set<NodeIdentity> peers) {
        return new ReplicaTlsConfig(material.certificate(), material.key(), material.ca(), identity,
                peers);
    }

    private static NodeIdentity node(String name) {
        return switch (name) { case "A" -> A; case "B" -> B; case "C" -> C;
            default -> throw new IllegalArgumentException("unknown fixed node " + name); };
    }

    private static byte[] toBytes(ByteBuffer buffer) {
        ByteBuffer view = buffer.asReadOnlyBuffer();
        byte[] bytes = new byte[view.remaining()];
        view.get(bytes);
        return bytes;
    }

    private static String sha256(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private static String hex(String value) {
        try {
            return sha256(value.getBytes(StandardCharsets.UTF_8));
        } catch (Exception impossible) {
            throw new AssertionError(impossible);
        }
    }

    private static Throwable root(Throwable failure) {
        Throwable value = failure;
        while (value.getCause() != null) value = value.getCause();
        return value;
    }

    private static void expect(FaultInjectionException.Code code, Runnable action) {
        try {
            action.run();
            throw new AssertionError("expected closed fault code " + code);
        } catch (FaultInjectionException expected) {
            require(expected.code() == code, "unexpected closed fault code " + expected.code());
        }
    }

    private static void deleteRecursively(Path path) throws Exception {
        if (!Files.exists(path)) return;
        try (Stream<Path> walk = Files.walk(path)) {
            for (Path entry : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(entry);
            }
        }
    }

    @Override
    public void close() {
        if (evidenceWriter != null) evidenceWriter.close();
        if (bClient != null) bClient.close();
        if (cClient != null) cClient.close();
        if (bServer != null) bServer.close();
        if (cServer != null) cServer.close();
        if (ratis != null) ratis.close();
        evidenceWriter = null;
        bClient = null;
        cClient = null;
        bServer = null;
        cServer = null;
        ratis = null;
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private static final class ObservedControl implements ClusterControlPlanePort {
        private final ClusterControlPlanePort delegate;
        private final AtomicInteger proposals = new AtomicInteger();
        private ObservedControl(ClusterControlPlanePort delegate) { this.delegate = delegate; }
        @Override public Mono<MembershipSnapshot> membership() { return delegate.membership(); }
        @Override public Mono<BucketNamespace> createBucket(String bucket) { return delegate.createBucket(bucket); }
        @Override public Mono<BucketNamespace> bucket(String bucket) { return delegate.bucket(bucket); }
        @Override public Mono<ObjectReferenceGeneration> compareAndPublish(PublicationProposal proposal) {
            proposals.incrementAndGet();
            return delegate.compareAndPublish(proposal);
        }
        @Override public Mono<ObjectReferenceGeneration> objectReference(String bucket, String key) {
            return delegate.objectReference(bucket, key);
        }
    }
}
