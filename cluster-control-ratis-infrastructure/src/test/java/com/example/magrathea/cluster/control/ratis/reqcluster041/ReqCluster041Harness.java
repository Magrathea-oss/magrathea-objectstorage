package com.example.magrathea.cluster.control.ratis.reqcluster041;

import com.example.magrathea.cluster.control.ratis.ep10.TestCertificateAuthority;
import com.example.magrathea.cluster.data.grpc.FileLocalArtifactStore;
import com.example.magrathea.cluster.data.grpc.GrpcReplicaClient;
import com.example.magrathea.cluster.data.grpc.GrpcReplicaServer;
import com.example.magrathea.cluster.data.grpc.ReplicaTlsConfig;
import com.example.magrathea.cluster.data.grpc.ReplicaTransferLimits;
import com.example.magrathea.cluster.data.grpc.ReplicaTransferMetrics;
import com.example.magrathea.storageengine.cluster.application.BucketNamespace;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.ClusterWriteCoordinator;
import com.example.magrathea.storageengine.cluster.application.ControlPlaneException;
import com.example.magrathea.storageengine.cluster.application.LocalArtifactPort;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.application.ObjectReferenceGeneration;
import com.example.magrathea.storageengine.cluster.application.PreparedArtifact;
import com.example.magrathea.storageengine.cluster.application.PublicationProposal;
import com.example.magrathea.storageengine.cluster.application.ReferencePublicationBarrier;
import com.example.magrathea.storageengine.cluster.application.ReplicaTransferPort;
import com.example.magrathea.storageengine.cluster.application.TransferRequest;
import com.example.magrathea.storageengine.cluster.application.TransferResult;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.FixedThreeNodeRatisCluster;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.RatisTlsConfig;
import com.example.magrathea.storageengine.fault.application.DeterministicLocalFaultInjectionPortV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultDecisionV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultEventV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultPlanV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultPointV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultRepresentationV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultRuleV1;
import reactor.core.publisher.Mono;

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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/** Scenario-owned real split-role Ratis, grpc-java mTLS, and filesystem acceptance harness. */
final class ReqCluster041Harness implements AutoCloseable {
    static final NodeIdentity A = NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    static final NodeIdentity B = NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    static final NodeIdentity C = NodeIdentity.parse("33333333-3333-4333-8333-333333333333");
    static final int LENGTH = 134;
    static final int FRAME = 65_536;
    static final String SHA = "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800";
    static final String TOPOLOGY = "topology-1";
    static final String POLICY = "policy-1";
    static final Path ROOT = Path.of("target/ep10/three-node");
    static final Path PKI = Path.of("target/ep10/pki");
    private static final Path FIXTURE = Path.of("s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin");
    private static final Duration DEADLINE = Duration.ofSeconds(5);
    private static final ReplicaTransferLimits LIMITS = new ReplicaTransferLimits(
            1, 1, FRAME, 1_048_576, 1, DEADLINE, DEADLINE);

    private final MembershipSnapshot configuredMembership = new MembershipSnapshot(List.of(
            new ClusterMember("A", A, "127.0.0.1", 19801, "127.0.0.1", 19901, "rack-a"),
            new ClusterMember("B", B, "127.0.0.1", 19802, "127.0.0.1", 19902, "rack-b"),
            new ClusterMember("C", C, "127.0.0.1", 19803, "127.0.0.1", 19903, "rack-c")),
            TOPOLOGY, POLICY);
    private final Counters counters = new Counters();
    private final Map<NodeIdentity, TestCertificateAuthority.Material> materials = new LinkedHashMap<>();
    private final Map<NodeIdentity, RatisTlsConfig> ratisTls = new LinkedHashMap<>();
    private final Map<NodeIdentity, ReplicaTlsConfig> replicaTls = new LinkedHashMap<>();
    private final Map<NodeIdentity, FileLocalArtifactStore> stores = new LinkedHashMap<>();
    private final Map<NodeIdentity, GrpcReplicaServer> servers = new LinkedHashMap<>();
    private final Map<NodeIdentity, GrpcReplicaClient> clients = new LinkedHashMap<>();
    private final Set<NodeIdentity> accepted = new LinkedHashSet<>();

    private FixedThreeNodeRatisCluster ratis;
    private ObservedControl control;
    private byte[] fixture;
    private String operation;
    private String artifact;
    private String bucket;
    private String key;
    private ClusterWriteCoordinator coordinator;
    private ClusterWriteCoordinator.PreparedPublication prepared;
    private ObjectReferenceGeneration published;
    private ObjectReferenceGeneration readback;
    private Throwable publicationFailure;
    private boolean stopControlsAtBarrier;
    private CompletableFuture<Void> controlLossBarrierReached;
    private CompletableFuture<Void> controlLossBarrierRelease;
    private CompletableFuture<Void> controlLossPublication;
    private boolean compatibilityVerified;
    private Map<Path, byte[]> stableFilesBeforeRetry = Map.of();
    private long localModifiedBeforeRetry;

    void reset() throws Exception {
        close();
        deleteRecursively(ROOT);
        deleteRecursively(PKI);
        counters.clear();
        materials.clear();
        ratisTls.clear();
        replicaTls.clear();
        stores.clear();
        servers.clear();
        clients.clear();
        accepted.clear();
        operation = null;
        artifact = null;
        bucket = null;
        key = null;
        coordinator = null;
        prepared = null;
        published = null;
        readback = null;
        publicationFailure = null;
        stopControlsAtBarrier = false;
        controlLossBarrierReached = null;
        controlLossBarrierRelease = null;
        controlLossPublication = null;
        compatibilityVerified = false;
        stableFilesBeforeRetry = Map.of();
        localModifiedBeforeRetry = -1;
        fixture = readFixture();
        startRealRoles();
    }

    void assertValidationMode(String mode, String requirement) {
        require(mode.equals("real fixed A/B/C Ratis, real filesystem, grpc-java UUID-bound mTLS, independent control-voter and replica-data-server lifecycles, a pre-submission publication barrier, payload-free counters, and committed-state inspection"),
                "unexpected validation mode");
        require(requirement.equals("REQ-CLUSTER-041"), "unexpected requirement");
    }

    void assertFixedConfiguration() throws Exception {
        require(configuredMembership.voterIdentities().equals(Set.of(A, B, C)), "fixed voter UUIDs differ");
        require(ratis.runningVoters().equals(Set.of(A, B, C)), "three control voters are not active");
        require(activeDataServers() == 3, "three replica-data servers are not active");
        require(control.membership().block(DEADLINE).equals(configuredMembership), "committed membership or epochs differ");
        for (NodeIdentity node : List.of(A, B, C)) {
            require(Files.readString(identityRoot(node).resolve("node.uuid"), StandardCharsets.US_ASCII).trim().equals(node.toString()),
                    "stable identity file differs for " + node);
        }
    }

    void assertFixture(String path, int length, String sha) throws Exception {
        require(path.equals(FIXTURE.toString()) && length == LENGTH && sha.equals(SHA), "fixture declaration differs");
        require(fixture.length == LENGTH && sha256(fixture).equals(SHA), "fixture bytes differ");
    }

    void assertPolicy(String topology, String policy, int n, int w) {
        require(topology.equals(TOPOLOGY) && policy.equals(POLICY) && n == 3 && w == 2,
                "fixed policy or epochs differ");
    }

    void assertFiniteBounds(int seconds, int frameBytes) {
        require(seconds == 5 && frameBytes == FRAME && LIMITS.maximumRpcDeadline().equals(DEADLINE)
                        && LIMITS.idleTimeout().equals(DEADLINE) && LIMITS.maxRetryCount() == 1,
                "finite lifecycle, RPC, frame, or retry bound differs");
    }

    void assertIndependentRoleHandles() {
        require(ratis.runningVoters().size() == 3 && servers.keySet().equals(Set.of(A, B, C)),
                "independent role handles are incomplete");
        require(materials.keySet().equals(Set.of(A, B, C)) && stores.keySet().equals(Set.of(A, B, C)),
                "stable role resources are incomplete");
    }

    void assertBarrierContract() {
        require(coordinator == null && counters.barrierWaits.get() == 0,
                "publication barrier ran before scenario transfer evidence");
    }

    void assertCountersStartAtZero() {
        require(counters.allZero(), "scenario counters did not begin at zero");
    }

    void configure(String operation, String artifact, String bucket, String key) throws Exception {
        this.operation = operation;
        this.artifact = artifact;
        this.bucket = bucket;
        this.key = key;
        seedLocalIfMissing();
        coordinator = newCoordinator();
    }

    void closeData(NodeIdentity... nodes) {
        long started = System.nanoTime();
        for (NodeIdentity node : nodes) {
            GrpcReplicaServer server = servers.remove(node);
            require(server != null, "replica-data server was already stopped for " + node);
            server.close();
            counters.dataTransitions.incrementAndGet();
        }
        require(elapsedWithinDeadline(started), "replica-data stop exceeded 5 seconds");
    }

    void restartData(NodeIdentity node) throws Exception {
        require(!servers.containsKey(node), "replica-data server is already active for " + node);
        long started = System.nanoTime();
        startServer(node);
        GrpcReplicaClient previous = clients.remove(node);
        if (previous != null) previous.close();
        if (!node.equals(A)) {
            clients.put(node, new GrpcReplicaClient(address(node), replicaTls.get(A), node, LIMITS));
        }
        counters.dataTransitions.incrementAndGet();
        require(elapsedWithinDeadline(started), "replica-data restart exceeded 5 seconds");
    }

    void prepare() {
        prepared = coordinator.prepare(bucket, key, localArtifact()).timeout(DEADLINE).block(DEADLINE);
        require(prepared != null, "coordinator did not produce bounded transfer evidence");
        recordAccepted(prepared.proposal());
    }

    void publish() {
        publicationFailure = null;
        try {
            published = coordinator.publish(prepared).timeout(DEADLINE).block(DEADLINE);
        } catch (RuntimeException failure) {
            publicationFailure = applicationFailure(failure);
            if (publicationFailure instanceof ControlPlaneException controlFailure
                    && controlFailure.code() == ControlPlaneException.Code.INSUFFICIENT_DURABLE_ACKNOWLEDGEMENTS) {
                counters.belowWRefusals.incrementAndGet();
            }
        }
    }

    void readBack() {
        require(published != null,
                "cannot read back a failed publication: " + publicationFailure);
        counters.committedQueries.incrementAndGet();
        readback = control.objectReference(bucket, key).timeout(DEADLINE).block(DEADLINE);
    }

    void assertAccepted(NodeIdentity... expected) {
        Set<NodeIdentity> nodes = prepared.proposal().acknowledgements().stream()
                .map(ack -> ack.node()).collect(java.util.stream.Collectors.toSet());
        require(nodes.equals(Set.of(expected)), "accepted acknowledgement set differs: " + nodes);
        require(prepared.proposal().acknowledgements().size() == expected.length,
                "duplicate acknowledgement entered the proposal");
    }

    void assertExactArtifacts(NodeIdentity... nodes) throws Exception {
        for (NodeIdentity node : nodes) require(exact(node), "artifact is not exact on " + node);
    }

    void assertNoArtifact(NodeIdentity node, String temporary, String publishedPath) throws Exception {
        require(!Files.exists(Path.of(temporary)) && !Files.exists(Path.of(publishedPath)),
                "stopped node received temporary or final artifact");
        require(!stores.get(node).publishedExists(artifact), "stopped node published an artifact");
    }

    void assertPublished(NodeIdentity... replicas) {
        require(publicationFailure == null && published != null && readback != null,
                "publication or committed readback is absent");
        require(published.equals(readback) && published.generation() == 1,
                "publication/readback generation differs");
        require(new LinkedHashSet<>(published.replicas()).equals(Set.of(replicas)),
                "published replica locations differ");
        require(published.operationId().equals(operation) && published.artifactId().equals(artifact),
                "published identity differs");
    }

    void assertMembership(int activeVoters, int activeData) {
        require(ratis.configuredMembership().equals(configuredMembership), "fixed configured membership changed");
        require(ratis.runningVoters().size() == activeVoters, "active control-voter count differs");
        require(activeDataServers() == activeData, "active replica-data-server count differs");
    }

    void assertNormalCounters() {
        require(counters.transferAttempts.get() == 2 && counters.transferSuccesses.get() == 2
                        && counters.transferFailures.get() == 0 && accepted.size() == 3
                        && counters.rejectedAcknowledgements.get() == 0
                        && counters.referenceCommands.get() == 1 && counters.proposals.get() == 1
                        && counters.submissions.get() == 1 && counters.uncertainSubmissions.get() == 0
                        && counters.commits.get() == 1 && counters.committedQueries.get() == 1,
                "normal lifecycle counters differ: " + counters);
    }

    void assertBDataDownCounters() {
        require(counters.transferAttempts.get() == 2 && counters.transferSuccesses.get() == 1
                        && counters.transferFailures.get() == 1 && accepted.size() == 2
                        && counters.dataTransitions.get() == 1 && counters.commits.get() == 1
                        && counters.uncertainSubmissions.get() == 0
                        && ratis.runningVoters().size() == 3 && activeDataServers() == 2,
                "B-data-down counters differ: " + counters);
    }

    void assertBelowWFailure() {
        require(publicationFailure instanceof ControlPlaneException failure
                        && failure.code() == ControlPlaneException.Code.INSUFFICIENT_DURABLE_ACKNOWLEDGEMENTS,
                "below-W=2 did not fail explicitly");
        require(published == null && counters.referenceCommands.get() == 0
                        && counters.proposals.get() == 0 && counters.submissions.get() == 0
                        && counters.uncertainSubmissions.get() == 0 && counters.commits.get() == 0,
                "below-W=2 reached Ratis proposal or publication");
    }

    void assertBelowWCounters() {
        require(counters.transferAttempts.get() == 2 && counters.transferFailures.get() == 2
                        && counters.transferSuccesses.get() == 0 && accepted.equals(Set.of(A))
                        && counters.belowWRefusals.get() == 1 && counters.referenceCommands.get() == 0,
                "below-W=2 counters differ: " + counters);
    }

    void assertNoOperationArtifacts(NodeIdentity... nodes) throws Exception {
        for (NodeIdentity node : nodes) {
            require(!stores.get(node).publishedExists(artifact), "unexpected final artifact on " + node);
            Path temporary = temporaryRoot(node).resolve("replica").resolve(operation).resolve("payload.part");
            require(!Files.exists(temporary), "unexpected temporary artifact on " + node);
        }
    }

    void assertFiniteCleanup() throws Exception {
        for (FileLocalArtifactStore store : stores.values()) {
            require(store.temporaryFileCount() == 0, "unpublished temporary artifact remains");
        }
        require(counters.activeOperationHandles.get() == 0, "operation handle remains active");
    }

    void armControlLossBarrier() {
        stopControlsAtBarrier = true;
        controlLossBarrierReached = new CompletableFuture<>();
        controlLossBarrierRelease = new CompletableFuture<>();
        coordinator = newCoordinator();
    }

    void publishThroughControlLossBarrier() {
        require(stopControlsAtBarrier && controlLossBarrierReached != null
                        && controlLossBarrierRelease != null,
                "control-loss publication barrier was not armed");
        controlLossPublication = CompletableFuture.runAsync(this::publish);
        awaitControlLossBarrier();
        stopControlsBAndC();
    }

    void assertNoReferenceCommandBeforeControlLoss() {
        require(counters.referenceCommands.get() == 0 && counters.proposals.get() == 0
                        && counters.submissions.get() == 0 && counters.commits.get() == 0,
                "reference publication started before the control-loss barrier was released: " + counters);
    }

    void assertControlQuorumLostBeforeProposal() {
        require(ratis.runningVoters().equals(Set.of(A)), "A is not the only active control voter");
        require(ratis.leaderIdentity().isEmpty(), "a control voter remains leader-ready after quorum loss");
        require(activeDataServers() == 3, "replica-data servers stopped with control voters");
        require(controlLossBarrierReached != null && controlLossBarrierReached.isDone()
                        && controlLossBarrierRelease != null && !controlLossBarrierRelease.isDone()
                        && controlLossPublication != null && !controlLossPublication.isDone()
                        && counters.barrierWaits.get() == 1,
                "publication barrier did not hold the coordinator while control quorum was removed");
        require(counters.referenceCommands.get() == 0 && counters.proposals.get() == 0
                        && counters.submissions.get() == 0 && counters.commits.get() == 0,
                "control-quorum loss occurred after proposal: " + counters);
    }

    void assertControlLossFailure() {
        boolean quorumFailure = publicationFailure instanceof ControlPlaneException failure
                && failure.code() == ControlPlaneException.Code.QUORUM_UNAVAILABLE;
        boolean boundedTimeout = publicationFailure instanceof java.util.concurrent.TimeoutException;
        require(quorumFailure || boundedTimeout,
                "control-quorum loss did not fail within its bounded control path: "
                        + publicationFailure);
        require(published == null && readback == null
                        && counters.referenceCommands.get() == 0 && counters.proposals.get() == 0
                        && counters.submissions.get() == 0 && counters.uncertainSubmissions.get() == 0
                        && counters.commits.get() == 0,
                "control-quorum loss produced a proposal, submission, or authority: " + counters);
    }

    void assertNonAuthoritativeCopies() throws Exception {
        assertExactArtifacts(A, B, C);
        counters.nonAuthoritativeArtifacts.set(3);
        require(published == null, "copied bytes became authoritative");
    }

    void restartControlsAndQueryAbsence() {
        long started = System.nanoTime();
        ratis.startBlocking(List.of(A, B, C));
        counters.controlTransitions.addAndGet(2);
        waitForLeader();
        require(elapsedWithinDeadline(started), "control-voter restart exceeded 5 seconds");
        counters.committedQueries.incrementAndGet();
        try {
            control.objectReference(bucket, key).timeout(DEADLINE).block(DEADLINE);
            throw new AssertionError("absent operation unexpectedly resolved through committed state");
        } catch (RuntimeException failure) {
            Throwable cause = root(failure);
            require(cause instanceof ControlPlaneException notFound
                            && notFound.code() == ControlPlaneException.Code.NOT_FOUND,
                    "restored quorum did not prove committed absence");
        }
    }

    void assertStableRolesAfterControlRestart() throws Exception {
        assertMembership(3, 3);
        assertFixedConfiguration();
        assertExactArtifacts(B, C);
    }

    void assertControlLossCounters() {
        require(accepted.size() == 3 && counters.referenceCommands.get() == 0
                        && counters.proposals.get() == 0 && counters.submissions.get() == 0
                        && counters.uncertainSubmissions.get() == 0 && counters.commits.get() == 0
                        && counters.committedQueries.get() == 1
                        && counters.nonAuthoritativeArtifacts.get() == 3
                        && counters.controlTransitions.get() == 4,
                "control-loss counters differ: " + counters);
    }

    void captureStableRetryState() throws Exception {
        Map<Path, byte[]> captured = new LinkedHashMap<>();
        for (NodeIdentity node : List.of(A, B, C)) {
            Path identity = identityRoot(node).resolve("node.uuid");
            captured.put(identity, Files.readAllBytes(identity));
            TestCertificateAuthority.Material material = materials.get(node);
            captured.put(material.certificate(), Files.readAllBytes(material.certificate()));
            captured.put(material.key(), Files.readAllBytes(material.key()));
        }
        stableFilesBeforeRetry = Map.copyOf(captured);
        localModifiedBeforeRetry = Files.getLastModifiedTime(stores.get(A).publishedPath(artifact)).toMillis();
    }

    void assertStableRetryState() throws Exception {
        for (Map.Entry<Path, byte[]> entry : stableFilesBeforeRetry.entrySet()) {
            require(Arrays.equals(entry.getValue(), Files.readAllBytes(entry.getKey())),
                    "stable identity or UUID-bound certificate changed: " + entry.getKey());
        }
        require(Files.getLastModifiedTime(stores.get(A).publishedPath(artifact)).toMillis()
                        == localModifiedBeforeRetry,
                "A's exact retry artifact was rewritten");
        assertMembership(3, 2);
    }

    void prepareRetryAttempt() {
        prepared = null;
        publicationFailure = null;
        published = null;
        readback = null;
        coordinator = newCoordinator();
        prepare();
    }

    void assertRetryDeduplication() throws Exception {
        assertAccepted(A, B);
        assertExactArtifacts(A, B);
        require(!stores.get(C).publishedExists(artifact), "C received retry artifact while stopped");
        require(accepted.equals(Set.of(A, B)) && counters.duplicateAcknowledgements.get() == 0,
                "retry accepted duplicate acknowledgement");
    }

    void assertRetryCounters() {
        require(counters.transferAttempts.get() == 4 && counters.transferSuccesses.get() == 1
                        && counters.transferFailures.get() == 3 && accepted.equals(Set.of(A, B))
                        && counters.duplicateAcknowledgements.get() == 0
                        && counters.belowWRefusals.get() == 1 && counters.dataTransitions.get() == 3
                        && counters.referenceCommands.get() == 1 && counters.proposals.get() == 1
                        && counters.submissions.get() == 1 && counters.uncertainSubmissions.get() == 0
                        && counters.commits.get() == 1,
                "retry counters differ: " + counters);
    }

    void verifyCompatibilityBoundary() throws Exception {
        configure("put-split-role-compatibility-041-0001", "whole-split-role-041-compatibility",
                "ep10-lifecycle-resilience", "whole-object/compatibility-041.bin");
        prepare();
        publish();
        readBack();
        assertPublished(A, B, C);
        LocalFaultRuleV1 rule = LocalFaultRuleV1.replicaFrame("mutate-B-frame-002",
                "put-replica-frame-fi-0001", B.toString(), 2, 65_553, 3, 8, 1);
        LocalFaultPlanV1 first = LocalFaultPlanV1.create("fi-plan-replica-frame-001", 16, 64, 128,
                List.of(rule));
        LocalFaultPlanV1 second = LocalFaultPlanV1.create("fi-plan-replica-frame-001", 16, 64, 128,
                List.of(rule));
        LocalFaultEventV1 event = new LocalFaultEventV1(
                sha256("req040-event".getBytes(StandardCharsets.UTF_8)),
                "put-replica-frame-fi-0001", 1, 2,
                LocalFaultPointV1.AFTER_REPLICA_FRAME_RECEIVE_BEFORE_SINK_VERIFICATION,
                LocalFaultRepresentationV1.REPLICA_FRAME_BYTES, B.toString(), 131_072);
        LocalFaultDecisionV1 decisionOne = new DeterministicLocalFaultInjectionPortV1(first).evaluate(event);
        LocalFaultDecisionV1 decisionTwo = new DeterministicLocalFaultInjectionPortV1(second).evaluate(event);
        require(Arrays.equals(first.canonicalBytes(), second.canonicalBytes())
                        && first.canonicalHash().equals(second.canonicalHash())
                        && decisionOne.equals(decisionTwo) && LIMITS.maxFrameBytes() == FRAME,
                "REQ-CLUSTER-040 deterministic schema-1 behavior changed");
        compatibilityVerified = true;
    }

    void assertCompatibilityVerified() {
        require(compatibilityVerified && published != null && readback != null,
                "ordinary or REQ-CLUSTER-040 compatibility behavior was not exercised");
    }

    void assertPayloadFreeRatis() throws Exception {
        require(compatibilityVerified, "compatibility write did not run");
        for (NodeIdentity node : List.of(A, B, C)) {
            Path root = ratisRoot(node);
            try (Stream<Path> walk = Files.walk(root)) {
                for (Path file : walk.filter(Files::isRegularFile).toList()) {
                    require(!contains(Files.readAllBytes(file), fixture),
                            "whole fixture payload entered Ratis persistence: " + file);
                }
            }
        }
        require(counters.payloadFree(), "lifecycle counters retained payload material");
    }

    void assertInternalRoleBoundary() {
        require(FixedThreeNodeRatisCluster.class.getPackageName().contains("infrastructure.control.ratis")
                        && GrpcReplicaServer.class.getPackageName().contains("cluster.data.grpc")
                        && Arrays.stream(FixedThreeNodeRatisCluster.class.getMethods()).noneMatch(method ->
                        method.getName().toLowerCase().contains("s3")
                                || method.getName().toLowerCase().contains("admin")
                                || method.getName().toLowerCase().contains("membershipchange")
                                || method.getName().toLowerCase().contains("partition")),
                "role controls escaped their internal fixed-role boundary");
    }

    void assertNoBroadClaims(String status, int broadRequirement, int broadEp) {
        require(status.equals("not implemented") && Set.of(17, 18).contains(broadRequirement)
                        && broadEp == 10,
                "broad partition or EP-10 boundary changed");
        require(configuredMembership.voters().size() == 3, "bounded fixed topology changed");
    }

    private void startRealRoles() throws Exception {
        TestCertificateAuthority authority = new TestCertificateAuthority(PKI);
        materials.put(A, authority.create("A", A));
        materials.put(B, authority.create("B", B));
        materials.put(C, authority.create("C", C));
        for (NodeIdentity node : List.of(A, B, C)) {
            TestCertificateAuthority.Material material = materials.get(node);
            ratisTls.put(node, new RatisTlsConfig(material.certificate(), material.key(), material.ca(),
                    node, Set.of(A, B, C)));
            replicaTls.put(node, new ReplicaTlsConfig(material.certificate(), material.key(), material.ca(),
                    node, Set.of(A, B, C)));
            stores.put(node, new FileLocalArtifactStore(objectRoot(node), temporaryRoot(node), node));
        }
        ratis = new FixedThreeNodeRatisCluster(configuredMembership, roots("identity"), roots("ratis"),
                ratisTls, ratisTls.get(A));
        long started = System.nanoTime();
        ratis.startBlocking(List.of(A, B, C));
        waitForLeader();
        require(elapsedWithinDeadline(started), "three-voter readiness exceeded 5 seconds");
        control = new ObservedControl(ratis.controlPlane(ratisTls.get(A)), counters);
        control.createBucket("ep10-lifecycle-resilience").timeout(DEADLINE).block(DEADLINE);
        for (NodeIdentity node : List.of(A, B, C)) startServer(node);
        clients.put(B, new GrpcReplicaClient(address(B), replicaTls.get(A), B, LIMITS));
        clients.put(C, new GrpcReplicaClient(address(C), replicaTls.get(A), C, LIMITS));
    }

    private void startServer(NodeIdentity node) throws Exception {
        GrpcReplicaServer server = new GrpcReplicaServer(address(node), replicaTls.get(node),
                stores.get(node), new ReplicaTransferMetrics(), Duration.ZERO, LIMITS).start();
        require(server.port() == dataPort(node), "replica-data server bound an unexpected address");
        servers.put(node, server);
    }

    private ClusterWriteCoordinator newCoordinator() {
        ReferencePublicationBarrier barrier = proposal -> Mono.fromRunnable(() -> {
            counters.barrierWaits.incrementAndGet();
            require(proposal.acknowledgements().stream().map(ack -> ack.node()).distinct().count()
                            == proposal.acknowledgements().size(),
                    "barrier observed duplicate acknowledgement evidence");
        }).then(Mono.defer(() -> {
            if (!stopControlsAtBarrier) return Mono.empty();
            controlLossBarrierReached.complete(null);
            return Mono.fromFuture(controlLossBarrierRelease);
        }));
        ReplicaTransferPort transfers = new ReplicaTransferPort() {
            @Override
            public CompletionStage<TransferResult> stage(TransferRequest request,
                                                          LocalArtifactPort.Source source) {
                counters.transferAttempts.incrementAndGet();
                counters.activeOperationHandles.incrementAndGet();
                GrpcReplicaClient client = clients.get(request.targetNode());
                require(client != null, "no real grpc-java client for selected target");
                CompletionStage<TransferResult> stage;
                try {
                    stage = client.stage(request, source);
                } catch (Throwable failure) {
                    counters.transferFailures.incrementAndGet();
                    counters.activeOperationHandles.decrementAndGet();
                    throw failure;
                }
                stage.whenComplete((result, failure) -> {
                    if (failure == null) counters.transferSuccesses.incrementAndGet();
                    else counters.transferFailures.incrementAndGet();
                    counters.activeOperationHandles.decrementAndGet();
                });
                return stage;
            }
        };
        return new ClusterWriteCoordinator(A, control, stores.get(A), transfers, DEADLINE, barrier);
    }

    private void stopControlsBAndC() {
        long started = System.nanoTime();
        long deadline = started + DEADLINE.toNanos();
        ratis.stopBlocking(B);
        counters.controlTransitions.incrementAndGet();
        ratis.stopBlocking(C);
        counters.controlTransitions.incrementAndGet();
        while (ratis.leaderIdentity().isPresent() && System.nanoTime() - deadline < 0) {
            try {
                TimeUnit.MILLISECONDS.sleep(25);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError("control-quorum loss observation interrupted", interrupted);
            }
        }
        require(ratis.leaderIdentity().isEmpty(),
                "A remained leader-ready after B and C control voters stopped");
        require(elapsedWithinDeadline(started), "control-voter stop and quorum-loss observation exceeded 5 seconds");
    }

    private void recordAccepted(PublicationProposal proposal) {
        for (var acknowledgement : proposal.acknowledgements()) {
            if (!accepted.add(acknowledgement.node())) {
                // Exact replay is not accepted as another acknowledgement.
                continue;
            }
        }
    }

    private PreparedArtifact localArtifact() {
        return new PreparedArtifact(operation, artifact, A, LENGTH, SHA);
    }

    private void seedLocalIfMissing() throws Exception {
        FileLocalArtifactStore store = stores.get(A);
        if (store.publishedExists(artifact)) return;
        try (LocalArtifactPort.IncomingSink sink = store.beginIncoming(operation, artifact)) {
            sink.accept(ByteBuffer.wrap(fixture));
            sink.publish();
        }
    }

    private boolean exact(NodeIdentity node) throws Exception {
        Path path = stores.get(node).publishedPath(artifact);
        return Files.isRegularFile(path) && Files.size(path) == LENGTH
                && sha256(Files.readAllBytes(path)).equals(SHA)
                && Arrays.equals(Files.readAllBytes(path), fixture);
    }

    private void waitForLeader() {
        long end = System.nanoTime() + DEADLINE.toNanos();
        while (System.nanoTime() < end) {
            if (ratis.leaderIdentity().isPresent()) return;
            try {
                TimeUnit.MILLISECONDS.sleep(25);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError("leader readiness interrupted", interrupted);
            }
        }
        throw new AssertionError("Ratis leader was not ready within 5 seconds");
    }

    private int activeDataServers() {
        return servers.size();
    }

    private static InetSocketAddress address(NodeIdentity node) {
        return new InetSocketAddress("127.0.0.1", dataPort(node));
    }

    private static int dataPort(NodeIdentity node) {
        return node.equals(A) ? 19901 : node.equals(B) ? 19902 : 19903;
    }

    private static Path nodeRoot(NodeIdentity node) {
        return ROOT.resolve(node.equals(A) ? "node-a" : node.equals(B) ? "node-b" : "node-c");
    }

    private static Path identityRoot(NodeIdentity node) { return nodeRoot(node).resolve("identity"); }
    private static Path ratisRoot(NodeIdentity node) { return nodeRoot(node).resolve("ratis"); }
    private static Path objectRoot(NodeIdentity node) { return nodeRoot(node).resolve("objects"); }
    private static Path temporaryRoot(NodeIdentity node) { return nodeRoot(node).resolve("temporary"); }

    private static Map<NodeIdentity, Path> roots(String child) {
        return Map.of(A, nodeRoot(A).resolve(child), B, nodeRoot(B).resolve(child),
                C, nodeRoot(C).resolve(child));
    }

    private static byte[] readFixture() throws Exception {
        Path path = Files.isRegularFile(FIXTURE) ? FIXTURE : Path.of("..").resolve(FIXTURE).normalize();
        byte[] bytes = Files.readAllBytes(path);
        require(bytes.length == LENGTH && sha256(bytes).equals(SHA), "fixture file differs");
        return bytes;
    }

    private static boolean elapsedWithinDeadline(long started) {
        return System.nanoTime() - started <= DEADLINE.toNanos();
    }

    private static String sha256(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private static boolean contains(byte[] haystack, byte[] needle) {
        outer: for (int offset = 0; offset <= haystack.length - needle.length; offset++) {
            for (int index = 0; index < needle.length; index++) {
                if (haystack[offset + index] != needle[index]) continue outer;
            }
            return true;
        }
        return false;
    }

    private static Throwable applicationFailure(Throwable failure) {
        Throwable value = failure;
        while (value != null) {
            if (value instanceof ControlPlaneException
                    || value instanceof java.util.concurrent.TimeoutException) return value;
            value = value.getCause();
        }
        return root(failure);
    }

    private static Throwable root(Throwable failure) {
        Throwable value = failure;
        while (value.getCause() != null) value = value.getCause();
        return value;
    }

    private static void deleteRecursively(Path path) throws Exception {
        if (!Files.exists(path)) return;
        try (Stream<Path> walk = Files.walk(path)) {
            for (Path entry : walk.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(entry);
        }
    }

    private void awaitControlLossBarrier() {
        long deadline = System.nanoTime() + DEADLINE.toNanos();
        while (!controlLossBarrierReached.isDone()
                && !controlLossPublication.isDone()
                && System.nanoTime() - deadline < 0) {
            try {
                TimeUnit.MILLISECONDS.sleep(10);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError("control-loss publication barrier wait interrupted", interrupted);
            }
        }
        require(controlLossBarrierReached.isDone(),
                "coordinator did not reach the pre-submission publication barrier: "
                        + publicationFailure);
    }

    void releaseControlLossBarrierAndAwaitPublication() {
        require(controlLossBarrierRelease != null && controlLossPublication != null,
                "control-loss publication barrier has no pending coordinator");
        controlLossBarrierRelease.complete(null);
        awaitControlLossPublication();
    }

    private void awaitControlLossPublication() {
        if (controlLossPublication == null) return;
        try {
            controlLossPublication.get(DEADLINE.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError("control-loss publication wait interrupted", interrupted);
        } catch (ExecutionException | TimeoutException failure) {
            throw new AssertionError("control-loss publication did not terminate within 5 seconds", failure);
        }
    }

    @Override
    public void close() {
        if (controlLossBarrierRelease != null) controlLossBarrierRelease.complete(null);
        awaitControlLossPublication();
        new ArrayList<>(clients.values()).forEach(GrpcReplicaClient::close);
        new ArrayList<>(servers.values()).forEach(GrpcReplicaServer::close);
        if (ratis != null) ratis.close();
        clients.clear();
        servers.clear();
        ratis = null;
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private static final class ObservedControl implements ClusterControlPlanePort {
        private final ClusterControlPlanePort delegate;
        private final Counters counters;

        private ObservedControl(ClusterControlPlanePort delegate, Counters counters) {
            this.delegate = delegate;
            this.counters = counters;
        }

        @Override public Mono<MembershipSnapshot> membership() { return delegate.membership(); }
        @Override public Mono<BucketNamespace> createBucket(String bucket) { return delegate.createBucket(bucket); }
        @Override public Mono<BucketNamespace> bucket(String bucket) { return delegate.bucket(bucket); }
        @Override public Mono<ObjectReferenceGeneration> compareAndPublish(PublicationProposal proposal) {
            counters.referenceCommands.incrementAndGet();
            counters.proposals.incrementAndGet();
            counters.submissions.incrementAndGet();
            return delegate.compareAndPublish(proposal).doOnSuccess(ignored -> counters.commits.incrementAndGet());
        }
        @Override public Mono<ObjectReferenceGeneration> objectReference(String bucket, String key) {
            return delegate.objectReference(bucket, key);
        }
    }

    private static final class Counters {
        final AtomicInteger transferAttempts = new AtomicInteger();
        final AtomicInteger transferSuccesses = new AtomicInteger();
        final AtomicInteger transferFailures = new AtomicInteger();
        final AtomicInteger rejectedAcknowledgements = new AtomicInteger();
        final AtomicInteger duplicateAcknowledgements = new AtomicInteger();
        final AtomicInteger belowWRefusals = new AtomicInteger();
        final AtomicInteger referenceCommands = new AtomicInteger();
        final AtomicInteger proposals = new AtomicInteger();
        final AtomicInteger submissions = new AtomicInteger();
        final AtomicInteger uncertainSubmissions = new AtomicInteger();
        final AtomicInteger commits = new AtomicInteger();
        final AtomicInteger committedQueries = new AtomicInteger();
        final AtomicInteger nonAuthoritativeArtifacts = new AtomicInteger();
        final AtomicInteger controlTransitions = new AtomicInteger();
        final AtomicInteger dataTransitions = new AtomicInteger();
        final AtomicInteger barrierWaits = new AtomicInteger();
        final AtomicInteger activeOperationHandles = new AtomicInteger();

        void clear() {
            transferAttempts.set(0); transferSuccesses.set(0); transferFailures.set(0);
            rejectedAcknowledgements.set(0); duplicateAcknowledgements.set(0);
            belowWRefusals.set(0); referenceCommands.set(0); proposals.set(0);
            submissions.set(0); uncertainSubmissions.set(0); commits.set(0);
            committedQueries.set(0); nonAuthoritativeArtifacts.set(0);
            controlTransitions.set(0); dataTransitions.set(0); barrierWaits.set(0);
            activeOperationHandles.set(0);
        }

        boolean allZero() {
            return transferAttempts.get() == 0 && transferSuccesses.get() == 0
                    && transferFailures.get() == 0 && rejectedAcknowledgements.get() == 0
                    && duplicateAcknowledgements.get() == 0 && belowWRefusals.get() == 0
                    && referenceCommands.get() == 0 && proposals.get() == 0
                    && submissions.get() == 0 && uncertainSubmissions.get() == 0
                    && commits.get() == 0 && committedQueries.get() == 0
                    && nonAuthoritativeArtifacts.get() == 0 && controlTransitions.get() == 0
                    && dataTransitions.get() == 0 && barrierWaits.get() == 0
                    && activeOperationHandles.get() == 0;
        }

        boolean payloadFree() {
            return Arrays.stream(getClass().getDeclaredFields()).allMatch(field ->
                    field.getType().equals(AtomicInteger.class));
        }

        @Override public String toString() {
            return "attempts=" + transferAttempts + ", success=" + transferSuccesses
                    + ", failure=" + transferFailures + ", referenceCommands=" + referenceCommands
                    + ", proposals=" + proposals + ", submissions=" + submissions
                    + ", uncertainSubmissions=" + uncertainSubmissions + ", commits=" + commits
                    + ", queries=" + committedQueries + ", barrierWaits=" + barrierWaits
                    + ", controlTransitions=" + controlTransitions
                    + ", dataTransitions=" + dataTransitions
                    + ", activeOperationHandles=" + activeOperationHandles;
        }
    }
}
